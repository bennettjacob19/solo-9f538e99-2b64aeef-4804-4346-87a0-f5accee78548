"""Two real HTTP /metrics endpoints acting as the old and new scrape shards.

A request may carry `target` (which fixed/migrating target is being scraped),
`latency_ms` (artificial slow reply) and `fail=1` (return 503).  Every valid
exposition carries:

* `demo_seq` -- a per-(shard, target) sample sequence number proving provenance;
* `demo_work_total` -- the cumulative business-processing count accumulated by
  that sample since the current simulated process start;
* `start_id` -- a startup identifier that changes on every simulated process
  restart (and is emitted as the `demo_start_time_seconds` gauge label too).

The work counter only moves when the drill page (or the control API) explicitly
adds counts; a simulated restart zeroes every counter/sequence of that shard and
mints a fresh `start_id`, exactly like a real process restart.

Slow-reply ordering contract (see docs/migration-drill.md): for a successful
reply the values that the body will carry -- seq, `demo_work_total` and
`start_id` -- are snapshotted at request entry, *before* the artificial delay.
A restart or an add-count that happens while the reply is sleeping therefore
cannot rewrite that in-flight body: the late reply still carries the early
reading's values and startup id, which is what makes "early reading arrives
late" observable end to end.
"""
from __future__ import annotations

import threading
import time
import uuid
from collections import defaultdict

from flask import Response, jsonify, request

SHARDS = ("old", "new")
TARGETS = ("fixed", "migrated")

_lock = threading.Lock()
_seq: dict[tuple[str, str], int] = defaultdict(int)
_work: dict[tuple[str, str], int] = defaultdict(int)
# One-shot "delay the next reply" control, keyed by (shard, target).
_pending_delay_ms: dict[tuple[str, str], float] = {}
# Shard-wide simulated process identity: one restart restarts the whole shard
# process, so every target served by that shard shares the same start_id.
_start: dict[str, dict] = {}


def _bootstrap_locked() -> None:
    for shard in SHARDS:
        if shard not in _start:
            _start[shard] = {
                "start_id": f"{shard}-boot-001-{uuid.uuid4().hex[:8]}",
                "boot": 1,
                "started_at": time.time(),
            }


_bootstrap_locked()


def _arg_float(name: str) -> float:
    try:
        return max(0.0, float(request.args.get(name, "0")))
    except ValueError:
        return 0.0


def _state_locked(shard: str) -> dict:
    boot = _start[shard]
    return {
        "shard": shard,
        "start_id": boot["start_id"],
        "boot": boot["boot"],
        "started_at": round(boot["started_at"], 3),
        "targets": {
            target: {
                "seq": _seq[(shard, target)],
                "work_total": _work[(shard, target)],
                "delay_next_ms": _pending_delay_ms.get((shard, target), 0.0),
            }
            for target in TARGETS
        },
    }


def _snapshot_locked(shard: str, target: str) -> dict:
    """Capture every value a successful reply will carry, atomically."""
    _seq[(shard, target)] += 1
    return {
        "seq": _seq[(shard, target)],
        "work_total": _work[(shard, target)],
        "start_id": _start[shard]["start_id"],
        "served_at": time.time(),
    }


def _exposition(shard: str, target: str, snap: dict) -> str:
    labels = (
        f'shard="{shard}",target="{target}",'
        f'start_id="{snap["start_id"]}",seq="{snap["seq"]}"'
    )
    start = _start[shard]
    return "\n".join([
        "# HELP demo_up Scrape target reachable",
        "# TYPE demo_up gauge",
        f'demo_up{{{labels}}} 1',
        "# HELP demo_seq Monotonic sample sequence on this shard for this target",
        "# TYPE demo_seq counter",
        f'demo_seq{{{labels}}} {snap["seq"]}',
        "# HELP demo_work_total Cumulative business processings on this sample since its current process start",
        "# TYPE demo_work_total counter",
        f'demo_work_total{{{labels}}} {snap["work_total"]}',
        "# HELP demo_start_time_seconds Unix time of this shard process start",
        "# TYPE demo_start_time_seconds gauge",
        f'demo_start_time_seconds{{shard="{shard}",target="{target}",'
        f'start_id="{snap["start_id"]}"}} {start["started_at"]:.6f}',
        "# HELP demo_served_at Unix time the sample values were snapshotted",
        "# TYPE demo_served_at gauge",
        f'demo_served_at{{{labels}}} {snap["served_at"]:.6f}',
    ]) + "\n"


def _scrape(shard: str) -> Response:
    target = request.args.get("target", "migrated")
    if target not in TARGETS:
        target = "migrated"
    query_delay_s = _arg_float("latency_ms") / 1000.0
    fail = request.args.get("fail") == "1"

    # Consume the one-shot control delay and (for a successful reply) snapshot
    # the payload values while holding the lock -- all before any waiting.
    with _lock:
        control_delay_ms = _pending_delay_ms.pop((shard, target), 0.0)
        snap = None if fail else _snapshot_locked(shard, target)

    delay_s = query_delay_s + max(0.0, control_delay_ms) / 1000.0
    if delay_s:
        time.sleep(delay_s)

    if fail:
        resp = Response(f'{shard} shard unavailable\n', status=503,
                        mimetype="text/plain")
        resp.headers["X-Sample-Shard"] = shard
        return resp

    assert snap is not None
    resp = Response(_exposition(shard, target, snap), status=200,
                    mimetype="text/plain")
    resp.headers["X-Sample-Shard"] = shard
    resp.headers["X-Sample-Start-Id"] = snap["start_id"]
    resp.headers["X-Sample-Work-Total"] = str(snap["work_total"])
    return resp


def _control(shard: str):
    data = request.get_json(silent=True) or {}
    action = data.get("action")
    target = data.get("target", "migrated")
    if target not in TARGETS:
        return jsonify({"error": f"target 必须是 {TARGETS} 之一"}), 400

    with _lock:
        if action == "add_work":
            amount = data.get("amount", 0)
            if isinstance(amount, bool) or not isinstance(amount, int) or amount < 0:
                return jsonify({"error": "amount 必须是 >= 0 的整数"}), 400
            if amount > 1_000_000_000:
                return jsonify({"error": "amount 过大"}), 400
            _work[(shard, target)] += amount
            return jsonify({"ok": True, "action": action, **_state_locked(shard)})

        if action == "restart":
            # Simulate a whole shard-process restart: new identity, counters and
            # sequences reset, pending one-shot delays dropped.  A reply that
            # already snapshotted its payload keeps the old identity/values.
            boot = _start[shard]["boot"] + 1
            _start[shard] = {
                "start_id": f"{shard}-boot-{boot:03d}-{uuid.uuid4().hex[:8]}",
                "boot": boot,
                "started_at": time.time(),
            }
            for key in [k for k in list(_work) if k[0] == shard]:
                del _work[key]
            for key in [k for k in list(_seq) if k[0] == shard]:
                del _seq[key]
            for key in [k for k in list(_pending_delay_ms) if k[0] == shard]:
                del _pending_delay_ms[key]
            return jsonify({"ok": True, "action": action, **_state_locked(shard)})

        if action == "delay_next":
            try:
                ms = float(data.get("ms", 0))
            except (TypeError, ValueError):
                return jsonify({"error": "ms 必须是 >= 0 的数字"}), 400
            if ms < 0 or ms > 60_000:
                return jsonify({"error": "ms 必须在 0..60000 之间"}), 400
            _pending_delay_ms[(shard, target)] = ms
            return jsonify({"ok": True, "action": action, **_state_locked(shard)})

    return jsonify({"error": f"未知操作 {action!r}；支持 add_work / restart / delay_next"}), 400


def register_targets(app) -> None:
    @app.get("/old/metrics")
    def old_metrics():
        return _scrape("old")

    @app.get("/new/metrics")
    def new_metrics():
        return _scrape("new")

    @app.post("/old/control")
    def old_control():
        return _control("old")

    @app.post("/new/control")
    def new_control():
        return _control("new")

    @app.get("/old/state")
    def old_state():
        with _lock:
            return jsonify(_state_locked("old"))

    @app.get("/new/state")
    def new_state():
        with _lock:
            return jsonify(_state_locked("new"))

    @app.get("/targets/state")
    def targets_state():
        with _lock:
            return {
                "seq": {f"{s}/{t}": n for (s, t), n in _seq.items()},
                "work_total": {f"{s}/{t}": n for (s, t), n in _work.items()},
                "start_id": {s: _start[s]["start_id"] for s in SHARDS},
            }
