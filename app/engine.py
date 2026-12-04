"""Scrape-round engine for a quota-limited Prometheus shard migration drill.

Data model
----------
There are two *targets*: ``fixed`` (never migrated) and ``migrated`` (the one
being moved).  There are two *shards*: ``old`` and ``new``, each exposing a real
HTTP ``/metrics``.  The fixed target is only ever scraped from the old shard;
the migrated target starts on the old shard and moves to the new shard.

Rules implemented here (they mirror the on-call runbook):

* Each round reserves one slot for the fixed target.  The remaining
  ``cap - 1`` slots are a shared pool that the old and the new shard compete
  for, for the migrated target.
* While the old shard is still allowed to send and no cutover has happened, it
  gets first claim on one shared slot.  The new shard only gets leftover shared
  slots, which means a round cap of 2 (one fixed + one shared) is genuinely
  "only enough for one scrape".  The new shard can therefore only sample the
  migrated target before the cutover when the shared pool has at least 2
  slots (cap >= 3).
* Failed / timed-out requests consume their slot; nothing is refunded.  The
  reserved slot for the fixed target is not handed to anyone else, even when
  the old shard may no longer send.
* A target's first valid (HTTP 200 + parseable sample) response in a round is
  the only one admitted.  Late duplicates are dropped.
* The first new-shard sample admitted for the migrating target performs the
  cutover: the old shard is no longer scraped for that target and any old
  response still in flight is discarded when it arrives.
* A round may be opened while earlier rounds still have requests in flight.
"""
from __future__ import annotations

import re
import threading
import time
from dataclasses import dataclass, field
from typing import Optional

import requests

FIXED_TARGET = "fixed"
MIGRATED_TARGET = "migrated"
OLD = "old"
NEW = "new"

VALID_MODES = {"fast", "slow", "fail"}


class ConfigError(ValueError):
    pass


class SampleControlError(RuntimeError):
    """The drill could not apply a control action to a sample target."""


def _validate_config(old_last_round: int, cap: int, timeout_s: float,
                     old_mode: str, old_slow_ms: float,
                     new_mode: str, new_slow_ms: float) -> dict:
    if isinstance(old_last_round, bool) or not isinstance(old_last_round, int) or old_last_round < 0:
        raise ConfigError("旧分片最后可发请求的轮次必须是 >= 0 的整数")
    if isinstance(cap, bool) or not isinstance(cap, int) or cap < 1:
        raise ConfigError("每轮请求上限必须是 >= 1 的整数")
    if not isinstance(timeout_s, (int, float)) or timeout_s <= 0:
        raise ConfigError("超时必须是 > 0 的秒数")
    for name, mode in (("old", old_mode), ("new", new_mode)):
        if mode not in VALID_MODES:
            raise ConfigError(f"{name} shard 模拟模式必须是 {sorted(VALID_MODES)}")
    for name, ms in (("old", old_slow_ms), ("new", new_slow_ms)):
        if not isinstance(ms, (int, float)) or ms < 0:
            raise ConfigError(f"{name} shard 慢回包毫秒数必须 >= 0")
    return {
        "old_last_round": old_last_round,
        "cap": cap,
        "timeout_s": float(timeout_s),
        "old_mode": old_mode,
        "old_slow_ms": float(old_slow_ms),
        "new_mode": new_mode,
        "new_slow_ms": float(new_slow_ms),
    }


@dataclass
class Attempt:
    round_no: int
    target: str
    shard: str
    generation: int
    epoch: int
    started_at: float
    finished_at: Optional[float] = None
    status: str = "in_flight"   # in_flight | admitted | dropped | failed | timeout | invalid
    reason: str = ""
    http_status: Optional[int] = None
    seq: Optional[str] = None
    duration_ms: Optional[float] = None

    def public(self) -> dict:
        return {
            "round": self.round_no,
            "target": self.target,
            "shard": self.shard,
            "generation": self.generation,
            "status": self.status,
            "reason": self.reason,
            "http_status": self.http_status,
            "seq": self.seq,
            "duration_ms": self.duration_ms,
        }


@dataclass
class TargetRound:
    sample: Optional[dict] = None
    attempts: list = field(default_factory=list)

    @property
    def missing(self) -> bool:
        return self.sample is None


@dataclass
class Round:
    number: int
    cap: int
    opened_at: float
    shared_cap: int
    targets: dict = field(default_factory=lambda: {
        FIXED_TARGET: TargetRound(),
        MIGRATED_TARGET: TargetRound(),
    })
    finished_at: Optional[float] = None
    in_flight: int = 0
    dispatched: int = 0
    fixed_dispatched: int = 0
    shared_dispatched: int = 0
    unused_slots: int = 0
    takeover: bool = False

    def duration_ms(self) -> float:
        end = self.finished_at if self.finished_at is not None else time.monotonic()
        return round((end - self.opened_at) * 1000, 1)


def _prom_escape(value: str) -> str:
    return (str(value).replace("\\", "\\\\").replace('"', '\\"')
            .replace("\n", "\\n"))


class WorkLedger:
    """Confirmed ``demo_work_total`` increments built only from booked readings.

    Readings are the samples the round engine actually admitted (status
    ``admitted``); dropped, failed, timed-out and epoch-stale replies never
    reach the ledger.

    For each ``(shard, target, start_id)`` startup episode the source counter is
    monotone, so the growth *observed during that startup* is
    ``max(work) - min(work)`` over the booked readings of the episode:

    * a single reading sets min == max and contributes a baseline only (0);
    * readings may be booked out of source order -- a slow early snapshot can
      be admitted after a fast later one -- and an early reading arriving late
      only moves the min backwards, filling the missing increment;
    * duplicate readings leave the extrema untouched, so nothing is counted
      twice; episode growth and the summed total are monotone, i.e. the
      exported cumulative can never regress;
    * a simulated process restart mints a new ``start_id``: the old episode is
      frozen and a fresh baseline episode begins, and the per-shard / grand
      cumulative sums every episode instead of resetting.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._episodes: dict[tuple[str, str, str], dict] = {}
        self.reading_count = 0

    def record(self, shard: str, target: str, start_id: Optional[str],
               work_total: Optional[float], *, round_no: Optional[int] = None,
               seq: Optional[str] = None) -> Optional[dict]:
        if start_id is None or work_total is None:
            return None
        work = int(work_total)
        if work < 0:
            return None
        key = (shard, target, start_id)
        with self._lock:
            ep = self._episodes.get(key)
            if ep is None:
                ep = {
                    "shard": shard,
                    "target": target,
                    "start_id": start_id,
                    "min_work": work,
                    "max_work": work,
                    "readings": 0,
                    "first_round": round_no,
                    "last_round": round_no,
                    "seqs": [],
                }
                self._episodes[key] = ep
            ep["readings"] += 1
            if work < ep["min_work"]:
                ep["min_work"] = work
            if work > ep["max_work"]:
                ep["max_work"] = work
            if round_no is not None:
                if ep["first_round"] is None or round_no < ep["first_round"]:
                    ep["first_round"] = round_no
                if ep["last_round"] is None or round_no > ep["last_round"]:
                    ep["last_round"] = round_no
            if seq is not None and len(ep["seqs"]) < 32:
                ep["seqs"].append(str(seq))
            self.reading_count += 1
            return self._episode_public_locked(ep)

    @staticmethod
    def _growth(ep: dict) -> int:
        return ep["max_work"] - ep["min_work"]

    @classmethod
    def _episode_public_locked(cls, ep: dict) -> dict:
        return {
            "shard": ep["shard"],
            "target": ep["target"],
            "start_id": ep["start_id"],
            "baseline_work": ep["min_work"],
            "observed_min": ep["min_work"],
            "observed_max": ep["max_work"],
            "growth": cls._growth(ep),
            "readings": ep["readings"],
            "first_round": ep["first_round"],
            "last_round": ep["last_round"],
        }

    def snapshot(self) -> dict:
        with self._lock:
            episodes = [self._episode_public_locked(ep)
                        for ep in self._episodes.values()]
            reading_count = self.reading_count
        episodes.sort(key=lambda e: (
            e["shard"], e["target"], e["first_round"] is None,
            e["first_round"] or 0, e["start_id"]))
        by_st: dict[tuple[str, str], int] = {}
        by_shard: dict[str, int] = {}
        grand = 0
        for ep in episodes:
            growth = ep["growth"]
            grand += growth
            by_st[(ep["shard"], ep["target"])] = (
                by_st.get((ep["shard"], ep["target"]), 0) + growth)
            by_shard[ep["shard"]] = by_shard.get(ep["shard"], 0) + growth
        return {
            "confirmed_total": grand,
            "by_shard": {OLD: by_shard.get(OLD, 0), NEW: by_shard.get(NEW, 0)},
            "by_shard_target": {f"{s}/{t}": v for (s, t), v in by_st.items()},
            "episodes": episodes,
            "reading_count": reading_count,
        }

    def render_prometheus(self, unsettled: dict) -> str:
        snap = self.snapshot()
        episodes = snap["episodes"]
        lines: list[str] = [
            "# HELP drill_confirmed_work_increment_total "
            "本场已确认的 demo_work_total 累计增量：仅含演练已入账读数，"
            "按分片与启动标识分段计算增长后求和，跨重启单调不回退。",
            "# TYPE drill_confirmed_work_increment_total counter",
        ]
        # One labeled series per scrape route plus the label-less grand total
        # ("汇成同一条累计指标").  The unlabeled series is the sum of all
        # labeled series; episode gauges below are its components.
        route_keys = [(OLD, FIXED_TARGET), (OLD, MIGRATED_TARGET),
                      (NEW, MIGRATED_TARGET)]
        by_st = snap["by_shard_target"]
        for shard, target in route_keys:
            value = by_st.get(f"{shard}/{target}", 0)
            lines.append(
                'drill_confirmed_work_increment_total'
                f'{{shard="{_prom_escape(shard)}",target="{_prom_escape(target)}"}} '
                f"{value}")
        lines.append(f"drill_confirmed_work_increment_total {snap['confirmed_total']}")

        lines += [
            "# HELP drill_work_episode_increment "
            "每个分片每次启动期间由已入账读数观测到的增长（观测最大值减最小值；单读数为基线 0）。",
            "# TYPE drill_work_episode_increment gauge",
        ]
        for ep in episodes:
            labels = (
                f'shard="{_prom_escape(ep["shard"])}",'
                f'target="{_prom_escape(ep["target"])}",'
                f'start_id="{_prom_escape(ep["start_id"])}"'
            )
            lines.append(f"drill_work_episode_increment{{{labels}}} {ep['growth']}")

        lines += [
            "# HELP drill_work_episode_readings 该启动期内已入账的读数份数。",
            "# TYPE drill_work_episode_readings gauge",
        ]
        for ep in episodes:
            labels = (
                f'shard="{_prom_escape(ep["shard"])}",'
                f'target="{_prom_escape(ep["target"])}",'
                f'start_id="{_prom_escape(ep["start_id"])}"'
            )
            lines.append(f"drill_work_episode_readings{{{labels}}} {ep['readings']}")

        lines += [
            "# HELP drill_work_episode_observed_min 该启动期已入账读数中的最小 demo_work_total（基线）。",
            "# TYPE drill_work_episode_observed_min gauge",
        ]
        for ep in episodes:
            labels = (
                f'shard="{_prom_escape(ep["shard"])}",'
                f'target="{_prom_escape(ep["target"])}",'
                f'start_id="{_prom_escape(ep["start_id"])}"'
            )
            lines.append(
                f"drill_work_episode_observed_min{{{labels}}} {ep['observed_min']}")

        lines += [
            "# HELP drill_work_episode_observed_max 该启动期已入账读数中的最大 demo_work_total。",
            "# TYPE drill_work_episode_observed_max gauge",
        ]
        for ep in episodes:
            labels = (
                f'shard="{_prom_escape(ep["shard"])}",'
                f'target="{_prom_escape(ep["target"])}",'
                f'start_id="{_prom_escape(ep["start_id"])}"'
            )
            lines.append(
                f"drill_work_episode_observed_max{{{labels}}} {ep['observed_max']}")

        lines += [
            "# HELP drill_round_unsettled 是否还有未结轮：任一 Round 仍有在途请求时为 1，否则为 0。",
            "# TYPE drill_round_unsettled gauge",
            f"drill_round_unsettled {1 if unsettled.get('any') else 0}",
            "# HELP drill_rounds_unsettled_rounds 仍有在途请求的轮次数。",
            "# TYPE drill_rounds_unsettled_rounds gauge",
            f"drill_rounds_unsettled_rounds {int(unsettled.get('rounds', 0))}",
            "# HELP drill_scrape_attempts_in_flight 全部分片仍在等待回包的抓取尝试数。",
            "# TYPE drill_scrape_attempts_in_flight gauge",
            f"drill_scrape_attempts_in_flight {int(unsettled.get('attempts', 0))}",
        ]
        return "\n".join(lines) + "\n"


class MigrationDrill:
    def __init__(self, old_url: str, new_url: str):
        self.old_url = old_url
        self.new_url = new_url
        self._lock = threading.Lock()
        self.config: dict = _validate_config(0, 2, 3.0, "fast", 0.0,
                                            "fast", 0.0)
        self.routes = {
            (OLD, FIXED_TARGET): old_url,
            (OLD, MIGRATED_TARGET): old_url,
            (NEW, MIGRATED_TARGET): new_url,
        }
        # Confirmed work-increment accounting is process-session scoped: it
        # survives /api/config resets (which only clear the round table) so
        # the Prometheus cumulative never regresses on reconfiguration.
        self.ledger = WorkLedger()
        self._reset_locked()

    # -- state -----------------------------------------------------------
    def _reset_locked(self) -> None:
        self.rounds: list = []
        self.takeover_round: Optional[int] = None
        self.takeover_events: list = []
        self.generation = 1
        # Invalidate every request dispatched by an earlier configuration; a
        # reply that lands after the reset must not touch the new rounds.
        self.epoch = getattr(self, "epoch", 0) + 1

    def configure(self, **kwargs) -> dict:
        cfg = _validate_config(
            kwargs.get("old_last_round", 0),
            kwargs.get("cap", 2),
            kwargs.get("timeout_s", 3.0),
            kwargs.get("old_mode", "fast"),
            kwargs.get("old_slow_ms", 0.0),
            kwargs.get("new_mode", "fast"),
            kwargs.get("new_slow_ms", 0.0),
        )
        with self._lock:
            self.config = cfg
            self._reset_locked()
            return self._snapshot_locked()

    def state(self) -> dict:
        with self._lock:
            return self._snapshot_locked()

    # -- Prometheus / work accounting ------------------------------------
    def _unsettled_locked(self) -> dict:
        rounds_open = sum(1 for rnd in self.rounds if rnd.in_flight > 0)
        attempts = sum(rnd.in_flight for rnd in self.rounds)
        return {"any": rounds_open > 0, "rounds": rounds_open,
                "attempts": attempts}

    def metrics_snapshot(self) -> dict:
        with self._lock:
            unsettled = self._unsettled_locked()
        return {"ledger": self.ledger.snapshot(), "unsettled": unsettled}

    def metrics_text(self) -> str:
        with self._lock:
            unsettled = self._unsettled_locked()
        return self.ledger.render_prometheus(unsettled)

    # -- sample-target controls (forwarded to the real HTTP targets) ------
    def _control_base(self, shard: str) -> str:
        metric_url = self.routes[(shard, MIGRATED_TARGET)]
        if metric_url.endswith("/metrics"):
            return metric_url[: -len("/metrics")]
        return metric_url.rstrip("/")

    def sample_control(self, shard: str, action: str,
                       target: str = MIGRATED_TARGET,
                       amount: Optional[int] = None,
                       ms: Optional[float] = None) -> dict:
        if shard not in (OLD, NEW):
            raise ConfigError(f"shard 必须是 {OLD} 或 {NEW}")
        payload: dict = {"action": action, "target": target}
        if amount is not None:
            payload["amount"] = amount
        if ms is not None:
            payload["ms"] = ms
        url = self._control_base(shard) + "/control"
        try:
            resp = requests.post(url, json=payload, timeout=5.0)
        except requests.RequestException as exc:
            raise SampleControlError(
                f"无法连接样例目标 {url}：{exc.__class__.__name__}") from exc
        try:
            body = resp.json()
        except ValueError:
            body = {}
        if resp.status_code != 200 or not body.get("ok"):
            raise SampleControlError(
                body.get("error") or f"样例目标控制失败（HTTP {resp.status_code}）")
        return body

    def sample_states(self) -> dict:
        result = {}
        for shard in (OLD, NEW):
            url = self._control_base(shard) + "/state"
            try:
                resp = requests.get(url, timeout=5.0)
                resp.raise_for_status()
                result[shard] = resp.json()
            except (requests.RequestException, ValueError) as exc:
                raise SampleControlError(
                    f"无法读取 {shard} 样例状态 {url}：{exc.__class__.__name__}") from exc
        return result

    # -- rounds ----------------------------------------------------------
    def open_round(self) -> dict:
        """Open the next round and dispatch its requests asynchronously."""
        with self._lock:
            number = len(self.rounds) + 1
            cap = self.config["cap"]
            rnd = Round(number=number, cap=cap, opened_at=time.monotonic(),
                        shared_cap=max(0, cap - 1))
            self.rounds.append(rnd)
            plan = self._plan_locked(rnd)
            rnd.unused_slots = max(0, cap - rnd.dispatched)
            snapshot = self._snapshot_locked()

        # Network I/O happens outside the lock; quota is already reserved for
        # every planned request.  One thread per attempt keeps each round
        # independent, so a later round may open while earlier rounds still
        # have requests in flight.
        for shard, target, attempt in plan:
            threading.Thread(target=self._run_attempt,
                             args=(shard, target, attempt), daemon=True).start()
        return snapshot

    def _plan_locked(self, rnd: Round) -> list:
        """Reserve quota for this round and return (shard, target, attempt)."""
        jobs = []
        cfg = self.config
        old_alive = rnd.number <= cfg["old_last_round"]

        # Fixed target: one reserved slot every round, always on the old shard
        # (only one of the two targets is migrated).  Once the old shard's
        # last allowed round has passed nothing can fill this slot, so the
        # fixed target goes missing -- the visible cost of stopping old.
        if old_alive:
            attempt = self._new_attempt_locked(rnd, FIXED_TARGET, OLD)
            rnd.fixed_dispatched += 1
            rnd.dispatched += 1
            rnd.in_flight += 1
            jobs.append((OLD, FIXED_TARGET, attempt))

        # Shared quota for the migrating target.  Each shard sends at most one
        # request for the target per round (the target keeps only its first
        # valid sample, so a second request from the same shard could only
        # ever be a dropped duplicate and would burn quota):
        #   - after cutover: only new may send;
        #   - after old's last round, before cutover: only new may send;
        #   - before both: old takes one slot first, new still needs a slot
        #     of its own afterwards.  A one-slot pool therefore stays with
        #     old ("only enough for one scrape").
        old_allowed = old_alive and self.takeover_round is None
        old_takes = 1 if old_allowed and rnd.shared_cap >= 1 else 0
        # New may send only if a shared slot survives the old shard's
        # reservation.  A one-slot pool while old is still allowed therefore
        # stays with old ("only enough for one scrape"); new takes over once
        # old is retired or the pool has at least two slots.
        new_takes = 1 if rnd.shared_cap - old_takes >= 1 else 0

        if old_takes:
            attempt = self._new_attempt_locked(rnd, MIGRATED_TARGET, OLD)
            rnd.shared_dispatched += 1
            rnd.dispatched += 1
            rnd.in_flight += 1
            jobs.append((OLD, MIGRATED_TARGET, attempt))

        if new_takes:
            attempt = self._new_attempt_locked(rnd, MIGRATED_TARGET, NEW)
            rnd.shared_dispatched += 1
            rnd.dispatched += 1
            rnd.in_flight += 1
            jobs.append((NEW, MIGRATED_TARGET, attempt))

        return jobs

    def _new_attempt_locked(self, rnd: Round, target: str, shard: str) -> Attempt:
        attempt = Attempt(round_no=rnd.number, target=target, shard=shard,
                          generation=self.generation, epoch=self.epoch,
                          started_at=time.monotonic())
        rnd.targets[target].attempts.append(attempt)
        return attempt

    def route(self, shard: str, target: str) -> str:
        return self.routes[(shard, target)]

    def _url_for(self, shard: str, target: str) -> str:
        cfg = self.config
        base = self.route(shard, target)
        mode = cfg[f"{shard}_mode"]
        slow_ms = cfg[f"{shard}_slow_ms"]
        params = [f"target={target}"]
        if mode == "slow" and slow_ms:
            params.append(f"latency_ms={int(slow_ms)}")
        elif mode == "fail":
            params.append("fail=1")
            if slow_ms:
                params.append(f"latency_ms={int(slow_ms)}")
        return base + "?" + "&".join(params)

    # -- attempt lifecycle ----------------------------------------------
    def _run_attempt(self, shard: str, target: str, attempt: Attempt) -> None:
        url = self._url_for(shard, target)
        timeout = self.config["timeout_s"]
        parsed = None
        status = 200
        reason = ""
        try:
            resp = requests.get(url, timeout=timeout)
            status = resp.status_code
            if status != 200:
                reason = f"HTTP {status}"
            else:
                parsed = parse_sample(resp.text, shard, target)
                if parsed is None:
                    reason = "响应不是可解析的有效样本"
        except requests.Timeout:
            status = None
            reason = f"超时 {timeout}s"
        except requests.RequestException as exc:
            status = None
            reason = f"请求失败: {exc.__class__.__name__}"

        with self._lock:
            attempt.finished_at = time.monotonic()
            attempt.duration_ms = round(
                (attempt.finished_at - attempt.started_at) * 1000, 1)
            attempt.http_status = status
            attempt.reason = reason
            # A configuration reset while this request was in flight drops the
            # reply; its round objects no longer exist.
            if attempt.epoch != self.epoch or attempt.round_no > len(self.rounds):
                return
            self._settle_locked(attempt, parsed)
            rnd = self.rounds[attempt.round_no - 1]
            rnd.in_flight -= 1
            if rnd.in_flight == 0:
                rnd.finished_at = attempt.finished_at

    def _settle_locked(self, attempt: Attempt, parsed: Optional[dict]) -> None:
        rnd = self.rounds[attempt.round_no - 1]
        target_round = rnd.targets[attempt.target]

        if parsed is None:
            if attempt.http_status is None and "超时" in attempt.reason:
                attempt.status = "timeout"
            elif "有效样本" in attempt.reason:
                attempt.status = "invalid"
            else:
                attempt.status = "failed"
            return

        # Stale response: the cutover already retired the old shard for the
        # migrating target, so this reply must not be admitted.
        if (attempt.target == MIGRATED_TARGET and attempt.shard == OLD
                and self.takeover_round is not None):
            attempt.status = "dropped"
            attempt.reason = "接管后迟到的旧分片回包，不入账"
            attempt.seq = parsed.get("seq")
            return

        if target_round.sample is not None:
            attempt.status = "dropped"
            attempt.reason = "该目标本轮已有首份有效样本，重复样本丢弃"
            attempt.seq = parsed.get("seq")
            return

        # Admission.  The first admitted new-shard sample for the migrating
        # target performs the cutover.
        if (attempt.target == MIGRATED_TARGET and attempt.shard == NEW
                and self.takeover_round is None):
            self.takeover_round = attempt.round_no
            self.generation += 1
            rnd.takeover = True
            self.takeover_events.append({
                "round": attempt.round_no,
                "shard": NEW,
                "seq": parsed.get("seq"),
                "cut_over_at": round(attempt.finished_at, 3),
            })
        attempt.status = "admitted"
        attempt.seq = parsed.get("seq")
        target_round.sample = {
            "target": attempt.target,
            "shard": attempt.shard,
            "seq": parsed.get("seq"),
            "value": parsed.get("value"),
            "work_total": parsed.get("work_total"),
            "start_id": parsed.get("start_id"),
            "served_at": parsed.get("served_at"),
            "source": f"{attempt.shard}#{parsed.get('seq')}",
            "round": rnd.number,
        }
        # Only booked (admitted) readings feed the confirmed cumulative
        # increment.  The ledger is order-independent per startup episode, so
        # a slow early reading admitted after a fast later one still fills
        # the missing growth instead of being ignored.
        self.ledger.record(
            attempt.shard, attempt.target,
            parsed.get("start_id"), parsed.get("work_total"),
            round_no=attempt.round_no, seq=parsed.get("seq"),
        )

    # -- snapshot --------------------------------------------------------
    def _snapshot_locked(self) -> dict:
        cfg = self.config
        rounds = []
        totals = {"dispatched": 0, "missing": 0, "admitted": 0,
                  "failed": 0, "dropped": 0, "inflight": 0}
        for rnd in self.rounds:
            targets = {}
            for name, tr in rnd.targets.items():
                attempts = [a.public() for a in tr.attempts]
                admitted = [a for a in attempts if a["status"] == "admitted"]
                failed = [a for a in attempts
                          if a["status"] in ("failed", "timeout", "invalid")]
                dropped = [a for a in attempts if a["status"] == "dropped"]
                inflight = [a for a in attempts if a["status"] == "in_flight"]
                targets[name] = {
                    "sample": tr.sample,
                    "source": tr.sample["source"] if tr.sample else None,
                    "missing": tr.missing,
                    "attempts": attempts,
                    "admitted": len(admitted),
                    "failed": len(failed),
                    "dropped": len(dropped),
                    "inflight": len(inflight),
                }
                totals["failed"] += len(failed)
                totals["dropped"] += len(dropped)
                totals["admitted"] += len(admitted)
                totals["inflight"] += len(inflight)
                if tr.missing:
                    totals["missing"] += 1
            by_shard = {OLD: 0, NEW: 0}
            for tr in rnd.targets.values():
                for a in tr.attempts:
                    by_shard[a.shard] += 1
            totals["dispatched"] += rnd.dispatched
            rounds.append({
                "round": rnd.number,
                "cap": rnd.cap,
                "shared_cap": rnd.shared_cap,
                "dispatched": rnd.dispatched,
                "unused_slots": rnd.unused_slots,
                "by_shard": by_shard,
                "shared_dispatched": rnd.shared_dispatched,
                "fixed_dispatched": rnd.fixed_dispatched,
                "fixed_slot_used": rnd.fixed_dispatched > 0,
                "takeover": rnd.takeover,
                "in_flight": rnd.in_flight,
                "duration_ms": rnd.duration_ms(),
                "old_sent_for_migrated": any(
                    a.shard == OLD and a.target == MIGRATED_TARGET
                    for a in rnd.targets[MIGRATED_TARGET].attempts
                ),
                "targets": targets,
            })

        old_send_rounds = [
            r["round"] for r in rounds
            if r["by_shard"][OLD] > 0
        ]
        old_last_sent = max(old_send_rounds) if old_send_rounds else None
        missing_by_target = {FIXED_TARGET: [], MIGRATED_TARGET: []}
        for r in rounds:
            for name in missing_by_target:
                if r["targets"][name]["missing"]:
                    missing_by_target[name].append(r["round"])

        warnings = []
        if rounds:
            if cfg["old_last_round"] == 0:
                warnings.append(
                    "旧分片最后可发轮次为 0：所有轮次都不再发旧请求，"
                    f"固定目标从第 1 轮起缺样。")
            else:
                warnings.append(
                    f"旧分片按配置最多在第 {cfg['old_last_round']} 轮发请求；"
                    f"固定目标只挂在旧分片上，自第 {cfg['old_last_round'] + 1} 轮起"
                    "会缺样。旧分片要真正停止，需先处置固定目标。")
            if cfg["cap"] - 1 < 1:
                warnings.append(
                    "每轮上限只够固定目标，迁移目标拿不到任何共享名额，"
                    "不会产生新分片样本。")
            if cfg["cap"] - 1 == 1 and self.takeover_round is None and len(rounds) <= cfg["old_last_round"]:
                warnings.append(
                    "余量只有 1 个共享名额：旧分片仍可发时会先占用它，"
                    "新分片要等旧分片最后一轮之后才能拿到样本（接管随之发生）。")
            if not self.takeover_round and rounds:
                warnings.append("尚未接管：迁移目标仍由旧分片入账，新分片还没有首份有效样本。")
            if self.takeover_round is not None:
                after = [r for r in rounds if r["round"] >= self.takeover_round]
                late = sum(
                    1 for r in after
                    for a in r["targets"][MIGRATED_TARGET]["attempts"]
                    if a["shard"] == OLD and a["status"] == "dropped")
                if late:
                    warnings.append(
                        f"接管后收到并丢弃了 {late} 份旧分片迟到回包，均未入账。")

        return {
            "config": dict(cfg),
            "next_round": len(self.rounds) + 1,
            "takeover_round": self.takeover_round,
            "generation": self.generation,
            "takeover_events": list(self.takeover_events),
            "rounds": rounds,
            "totals": totals,
            "work_ledger": self.ledger.snapshot(),
            "unsettled": self._unsettled_locked(),
            "diagnostics": {
                "old_last_send_round": old_last_sent,
                "missing_rounds": {
                    k: v for k, v in missing_by_target.items() if v
                },
                "warnings": warnings,
            },
        }


_SAMPLE_LINE_RE = re.compile(
    r'^(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)'
    r'(?:\{(?P<labels>[^}]*)\})?'
    r'\s+(?P<value>[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)\s*$'
)


def _parse_labels(text: str) -> dict:
    labels: dict[str, str] = {}
    for pair in text.split(","):
        pair = pair.strip()
        if not pair:
            continue
        key, _, value = pair.partition("=")
        labels[key.strip()] = value.strip().strip('"')
    return labels


def parse_sample(text: str, shard: str, target: str) -> Optional[dict]:
    """Parse a Prometheus exposition and verify shard + target labels.

    Returns the sample dict only if the body is a valid exposition containing
    ``demo_seq`` whose ``shard``/``target`` labels match the request, so a
    wrong or fabricated body cannot be admitted.  When the exposition carries
    ``demo_work_total`` with a ``start_id`` label (the drill sample targets
    always do), both are returned together -- they are parsed from the same
    response, never from separate fetches.
    """
    seq = None
    value = None
    served_at = None
    work_total: Optional[float] = None
    start_id: Optional[str] = None
    seen_seq = False
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        match = _SAMPLE_LINE_RE.match(line)
        if match is None:
            return None
        name = match.group("name")
        labels = _parse_labels(match.group("labels") or "")
        val = float(match.group("value"))
        # Every sample line emitted by the drill targets carries the
        # shard/target identity; a body with mismatched labels is rejected.
        if labels.get("shard") != shard or labels.get("target") != target:
            return None
        if name == "demo_seq":
            seen_seq = True
            seq = labels.get("seq")
            value = val
        elif name == "demo_served_at":
            served_at = val
        elif name == "demo_work_total":
            work_total = val
            start_id = labels.get("start_id")
    if not seen_seq or seq is None:
        return None
    return {
        "seq": seq,
        "value": value,
        "served_at": served_at,
        "work_total": work_total,
        "start_id": start_id,
    }
