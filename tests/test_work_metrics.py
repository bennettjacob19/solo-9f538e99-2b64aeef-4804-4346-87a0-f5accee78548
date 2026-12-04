"""Tests for the confirmed work-increment ledger and the Prometheus /metrics.

Covers the tricky semantics from the task brief:

* a single admitted reading is only a baseline (zero growth);
* an early reading admitted late (slow snapshot taken before the wait) fills
  the increment without regression or double counting;
* a simulated shard restart mints a new start_id and starts a fresh episode,
  while the cumulative across episodes keeps growing;
* takeover still only books admitted samples; a post-takeover late old reply
  is dropped and cannot move the ledger;
* /metrics is valid Prometheus text and carries the unsettled-round flag.

Run:  python -m pytest tests/test_work_metrics.py -q
"""
from __future__ import annotations

import threading
import time

import pytest
import requests
from werkzeug.serving import make_server

from app.engine import MigrationDrill, WorkLedger, parse_sample
from app.target_app import create_target_app


class LiveTarget:
    def __init__(self):
        self.app = create_target_app()
        self.server = make_server("127.0.0.1", 0, self.app, threaded=True)
        self.port = self.server.server_port
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        # Isolate module-global sample state from other tests: simulate a fresh
        # process start on both shards (zeroed counters/seq, new start ids).
        for shard in ("old", "new"):
            self.control(shard, {"action": "restart"})

    @property
    def old_url(self):
        return f"http://127.0.0.1:{self.port}/old/metrics"

    @property
    def new_url(self):
        return f"http://127.0.0.1:{self.port}/new/metrics"

    def base(self, shard):
        return f"http://127.0.0.1:{self.port}/{shard}"

    def control(self, shard, payload):
        return requests.post(f"{self.base(shard)}/control", json=payload, timeout=5)

    def state(self, shard):
        return requests.get(f"{self.base(shard)}/state", timeout=5).json()

    def stop(self):
        self.server.shutdown()


@pytest.fixture()
def live():
    t = LiveTarget()
    yield t
    t.stop()


def wait_idle(drill: MigrationDrill, rounds: int, timeout: float = 12.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        state = drill.state()
        if len(state["rounds"]) >= rounds:
            done = [r for r in state["rounds"][:rounds] if r["in_flight"] == 0]
            if len(done) == rounds:
                return state
        time.sleep(0.05)
    raise AssertionError("rounds did not settle")


def parse_prom_text(text: str) -> dict:
    """Minimal Prometheus exposition parser for assertions."""
    series = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if "{" in line:
            name, rest = line.split("{", 1)
            labels_text, value_s = rest.split("}", 1)
            labels = {}
            for pair in labels_text.split(","):
                if not pair:
                    continue
                k, _, v = pair.partition("=")
                labels[k.strip()] = v.strip().strip('"')
            key = (name.strip(), tuple(sorted(labels.items())))
        else:
            name, value_s = line.split(None, 1)
            key = (name.strip(), ())
        series[key] = float(value_s.strip())
    return series


# ---------------------------------------------------------------------------
# Ledger unit semantics (deterministic, no HTTP timing)
# ---------------------------------------------------------------------------

def test_ledger_single_reading_is_only_baseline():
    ledger = WorkLedger()
    ledger.record("old", "migrated", "old-boot-001-aaaa", 5, round_no=1)
    snap = ledger.snapshot()
    assert snap["confirmed_total"] == 0
    ep = snap["episodes"][0]
    assert ep["readings"] == 1
    assert ep["baseline_work"] == 5
    assert ep["observed_min"] == ep["observed_max"] == 5
    assert ep["growth"] == 0
    text = ledger.render_prometheus({"any": False, "rounds": 0, "attempts": 0})
    assert "drill_confirmed_work_increment_total 0" in text


def test_ledger_late_early_reading_fills_increment_and_never_double_counts():
    ledger = WorkLedger()
    # The later source reading (w=10) is booked first because its reply was
    # fast; the slow early snapshot (w=0) lands afterwards.
    ledger.record("old", "migrated", "A", 10, round_no=2, seq="2")
    ledger.record("old", "migrated", "A", 0, round_no=1, seq="1")
    snap = ledger.snapshot()
    assert snap["confirmed_total"] == 10
    ep = snap["episodes"][0]
    assert ep["observed_min"] == 0 and ep["observed_max"] == 10
    assert ep["growth"] == 10

    # Duplicate / repeated readings must not move the total.
    ledger.record("old", "migrated", "A", 10, round_no=2, seq="2")
    ledger.record("old", "migrated", "A", 0, round_no=1, seq="1")
    # A newer reading extends the observed span forward.
    ledger.record("old", "migrated", "A", 15, round_no=4, seq="3")
    snap = ledger.snapshot()
    assert snap["confirmed_total"] == 15
    assert snap["episodes"][0]["readings"] == 5

    text = ledger.render_prometheus({"any": True, "rounds": 1, "attempts": 2})
    series = parse_prom_text(text)
    assert series[("drill_confirmed_work_increment_total", ())] == 15.0
    assert series[("drill_round_unsettled", ())] == 1.0
    assert series[("drill_rounds_unsettled_rounds", ())] == 1.0
    assert series[("drill_scrape_attempts_in_flight", ())] == 2.0
    # Rendering again is stable (no regression / no duplication).
    assert parse_prom_text(ledger.render_prometheus(
        {"any": False, "rounds": 0, "attempts": 0}
    ))[("drill_confirmed_work_increment_total", ())] == 15.0


def test_ledger_restart_appends_episode_and_keeps_cumulative_monotonic():
    ledger = WorkLedger()
    ledger.record("old", "migrated", "A", 0, round_no=1)
    ledger.record("old", "migrated", "A", 10, round_no=2)
    assert ledger.snapshot()["confirmed_total"] == 10

    # Simulated restart: new start_id, counter back to zero.  The first
    # reading of the new episode is a baseline only, so the grand total holds.
    ledger.record("old", "migrated", "B", 0, round_no=3)
    assert ledger.snapshot()["confirmed_total"] == 10

    ledger.record("old", "migrated", "B", 7, round_no=4)
    snap = ledger.snapshot()
    assert snap["confirmed_total"] == 17
    assert snap["by_shard"]["old"] == 17
    assert [e["growth"] for e in snap["episodes"]] == [10, 7]

    # The new shard's episodes join the same cumulative metric.
    ledger.record("new", "migrated", "C", 0, round_no=1)
    ledger.record("new", "migrated", "C", 6, round_no=2)
    snap = ledger.snapshot()
    assert snap["confirmed_total"] == 23
    assert snap["by_shard"]["new"] == 6
    assert snap["by_shard"]["old"] == 17

    text = ledger.render_prometheus({"any": False, "rounds": 0, "attempts": 0})
    series = parse_prom_text(text)
    assert series[(
        "drill_confirmed_work_increment_total",
        (("shard", "old"), ("target", "migrated")),
    )] == 17.0
    assert series[(
        "drill_confirmed_work_increment_total",
        (("shard", "new"), ("target", "migrated")),
    )] == 6.0
    assert series[("drill_confirmed_work_increment_total", ())] == 23.0
    growth_by_start = {e["start_id"]: e["growth"] for e in snap["episodes"]}
    assert growth_by_start == {"A": 10, "B": 7, "C": 6}
    assert "A" in text and "B" in text and "C" in text


def test_parse_sample_captures_work_total_and_start_id_together():
    text = (
        'demo_seq{shard="old",target="migrated",start_id="x-1",seq="1"} 1\n'
        'demo_work_total{shard="old",target="migrated",start_id="x-1",seq="1"} 42\n'
    )
    parsed = parse_sample(text, "old", "migrated")
    assert parsed is not None
    assert parsed["seq"] == "1"
    assert parsed["work_total"] == 42
    assert parsed["start_id"] == "x-1"
    # Wrong shard/target identity still rejected.
    assert parse_sample(text, "new", "migrated") is None


# ---------------------------------------------------------------------------
# Sample-target controls and the snapshot-before-wait contract
# ---------------------------------------------------------------------------

def test_control_validation_and_add_work(live):
    ctrl = f"{live.base('old')}/control"
    assert requests.post(ctrl, json={"action": "add_work", "target": "migrated",
                                     "amount": -1}, timeout=5).status_code == 400
    assert requests.post(ctrl, json={"action": "add_work", "target": "migrated",
                                     "amount": 1.5}, timeout=5).status_code == 400
    assert requests.post(ctrl, json={"action": "add_work", "target": "bogus"},
                         timeout=5).status_code == 400
    assert requests.post(ctrl, json={"action": "delay_next", "ms": 999_999},
                         timeout=5).status_code == 400
    assert requests.post(ctrl, json={"action": "unknown"}, timeout=5).status_code == 400

    resp = requests.post(ctrl, json={"action": "add_work", "target": "migrated",
                                     "amount": 3}, timeout=5)
    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is True
    assert body["targets"]["migrated"]["work_total"] == 3
    assert live.state("old")["targets"]["migrated"]["work_total"] == 3


def test_slow_reply_snapshots_values_before_wait(live):
    start_state = live.state("old")
    start_id_a = start_state["start_id"]
    assert start_state["targets"]["migrated"]["work_total"] == 0

    assert live.control("old", {"action": "delay_next", "target": "migrated",
                                "ms": 900}).status_code == 200

    captured = {}

    def fetch():
        captured["resp"] = requests.get(
            live.old_url, params={"target": "migrated"}, timeout=5)

    thread = threading.Thread(target=fetch)
    thread.start()
    time.sleep(0.25)  # the delayed reply is sleeping after its entry snapshot

    # Mutate the sample while the slow reply is still in flight.
    assert live.control("old", {"action": "add_work", "target": "migrated",
                                "amount": 5}).status_code == 200
    assert live.control("old", {"action": "restart"}).status_code == 200

    thread.join(timeout=5)
    assert not thread.is_alive()
    body = captured["resp"].text

    # The in-flight reply was snapshotted before the add/restart: it must carry
    # the old startup id and the old work total (the "early reading").
    assert f'start_id="{start_id_a}"' in body
    parsed = parse_sample(body, "old", "migrated")
    assert parsed is not None
    assert parsed["start_id"] == start_id_a
    assert parsed["work_total"] == 0

    # The live target has since restarted: new identity, counters reset.
    after = live.state("old")
    assert after["start_id"] != start_id_a
    assert after["boot"] == start_state["boot"] + 1
    assert after["targets"]["migrated"]["work_total"] == 0


# ---------------------------------------------------------------------------
# End-to-end through the real scrape engine
# ---------------------------------------------------------------------------

def test_early_reading_late_arrival_fills_increment(live):
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=5, cap=2, timeout_s=5)

    # The next old/migrated reply is delayed once; its handler snapshots
    # work=0 / start A at entry and then sleeps.
    ctrl_resp = drill.sample_control("old", "delay_next", target="migrated", ms=1200)
    assert ctrl_resp["ok"] is True

    drill.open_round()  # round 1: slow early old reading (w=0) in flight
    time.sleep(0.25)
    # Advance the old sample counter while round 1's reply is delayed.
    drill.sample_control("old", "add_work", target="migrated", amount=10)
    drill.open_round()  # round 2: fast old reading (w=10) settles first

    state = wait_idle(drill, 2)
    assert [r["in_flight"] for r in state["rounds"]] == [0, 0]

    ledger = drill.metrics_snapshot()["ledger"]
    assert ledger["confirmed_total"] == 10
    episodes = [e for e in ledger["episodes"]
                if e["shard"] == "old" and e["target"] == "migrated"]
    assert len(episodes) == 1
    ep = episodes[0]
    assert ep["readings"] == 2
    assert ep["observed_min"] == 0
    assert ep["observed_max"] == 10
    assert ep["growth"] == 10

    r1_sample = state["rounds"][0]["targets"]["migrated"]["sample"]
    r2_sample = state["rounds"][1]["targets"]["migrated"]["sample"]
    assert r1_sample is not None and r2_sample is not None
    # Round 1's late reply is the early snapshot; round 2's fast reply is later
    # in source order but was booked first.
    assert r1_sample["work_total"] == 0
    assert r2_sample["work_total"] == 10
    assert r1_sample["start_id"] == r2_sample["start_id"] == ep["start_id"]
    assert r1_sample["seq"] == "1" and r2_sample["seq"] == "2"

    # /metrics text exposes the confirmed cumulative and no open rounds.
    text = drill.metrics_text()
    series = parse_prom_text(text)
    assert series[(
        "drill_confirmed_work_increment_total",
        (("shard", "old"), ("target", "migrated")),
    )] == 10.0
    assert series[("drill_confirmed_work_increment_total", ())] == 10.0
    assert series[("drill_round_unsettled", ())] == 0.0


def test_restart_and_repeated_scrapes_keep_cumulative_monotonic(live):
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=5, cap=2, timeout_s=5)

    drill.open_round()
    wait_idle(drill, 1)  # R1: old episode A baseline at work=0
    drill.sample_control("old", "add_work", target="migrated", amount=10)
    drill.open_round()
    wait_idle(drill, 2)  # R2: w=10 -> episode A growth 10
    assert drill.metrics_snapshot()["ledger"]["confirmed_total"] == 10

    drill.sample_control("old", "restart")  # new start_id B, counters zero
    drill.open_round()
    wait_idle(drill, 3)  # R3: episode B baseline w=0 -> total still 10
    snap = drill.metrics_snapshot()
    assert snap["ledger"]["confirmed_total"] == 10

    drill.sample_control("old", "add_work", target="migrated", amount=7)
    drill.open_round()
    state = wait_idle(drill, 4)  # R4: episode B w=7 -> growth 7

    snap = drill.metrics_snapshot()
    ledger = snap["ledger"]
    assert ledger["confirmed_total"] == 17
    assert ledger["by_shard"]["old"] == 17
    eps = [e for e in ledger["episodes"]
           if e["shard"] == "old" and e["target"] == "migrated"]
    assert len(eps) == 2
    assert sorted(e["growth"] for e in eps) == [7, 10]
    assert all(e["readings"] >= 1 for e in eps)

    # Every round settled and the metric flags no open round.
    assert all(r["in_flight"] == 0 for r in state["rounds"])
    text = drill.metrics_text()
    series = parse_prom_text(text)
    assert series[(
        "drill_confirmed_work_increment_total",
        (("shard", "old"), ("target", "migrated")),
    )] == 17.0
    assert series[("drill_confirmed_work_increment_total", ())] == 17.0
    assert series[("drill_round_unsettled", ())] == 0.0
    assert len({e["start_id"] for e in eps}) == 2


def test_takeover_merges_old_and_new_confirmed_growth(live):
    drill = MigrationDrill(live.old_url, live.new_url)
    # Phase A: cap=2 lets old own the only shared slot for two rounds, so the
    # old migrated sample builds observed growth 10 before any takeover.
    drill.configure(old_last_round=5, cap=2, timeout_s=5)
    drill.open_round()
    wait_idle(drill, 1)
    drill.sample_control("old", "add_work", target="migrated", amount=10)
    drill.open_round()
    wait_idle(drill, 2)
    assert drill.metrics_snapshot()["ledger"]["confirmed_total"] == 10

    # Phase B: cap=3 + slow old (400ms) + fast new.  Config resets the round
    # table and takeover state, but the confirmed ledger must survive.
    drill.configure(old_last_round=5, cap=3, timeout_s=5,
                    old_mode="slow", old_slow_ms=400, new_mode="fast")
    assert drill.metrics_snapshot()["ledger"]["confirmed_total"] == 10

    drill.open_round()  # new wins, admits, triggers takeover; old late dropped
    state = wait_idle(drill, 1)
    rnd = state["rounds"][0]
    assert rnd["takeover"] is True
    assert rnd["targets"]["migrated"]["sample"]["shard"] == "new"
    dropped_old = [a for a in rnd["targets"]["migrated"]["attempts"]
                   if a["shard"] == "old" and a["status"] == "dropped"]
    assert len(dropped_old) == 1

    # New episode: first reading is a baseline (w=0).  Add 8 and scrape again
    # after takeover; only new is dispatched for migrated now.
    drill.sample_control("new", "add_work", target="migrated", amount=8)
    drill.open_round()
    state = wait_idle(drill, 2)
    assert state["rounds"][1]["targets"]["migrated"]["sample"]["shard"] == "new"

    snap = drill.metrics_snapshot()
    ledger = snap["ledger"]
    assert ledger["by_shard"]["old"] == 10
    assert ledger["by_shard"]["new"] == 8
    assert ledger["confirmed_total"] == 18

    text = drill.metrics_text()
    series = parse_prom_text(text)
    assert series[(
        "drill_confirmed_work_increment_total",
        (("shard", "old"), ("target", "migrated")),
    )] == 10.0
    assert series[(
        "drill_confirmed_work_increment_total",
        (("shard", "new"), ("target", "migrated")),
    )] == 8.0
    assert series[("drill_confirmed_work_increment_total", ())] == 18.0
    # The dropped post-takeover old reading (w=10, same episode) was not booked
    # a second time: old episode still has exactly its two phase-A readings.
    old_eps = [e for e in ledger["episodes"]
               if e["shard"] == "old" and e["target"] == "migrated"]
    assert len(old_eps) == 1 and old_eps[0]["readings"] == 2


def test_metrics_http_endpoint_and_page_api(live, monkeypatch):
    monkeypatch.setenv("TARGET_HOST", "127.0.0.1")
    monkeypatch.setenv("TARGET_PORT", str(live.port))
    from app.main import create_app

    app = create_app()
    app.config["TESTING"] = True
    client = app.test_client()

    resp = client.get("/metrics")
    assert resp.status_code == 200
    assert "text/plain" in resp.content_type
    assert "version=0.0.4" in resp.content_type
    assert "# TYPE drill_confirmed_work_increment_total counter" in resp.get_data(as_text=True)

    # Page-style flow through the same-origin JSON API the UI uses.
    ok = client.post("/api/config", json={
        "old_last_round": 5, "cap": 2, "timeout_s": 5,
        "old_mode": "fast", "new_mode": "fast",
    })
    assert ok.status_code == 200
    assert client.post("/api/sample/control",
                       json={"shard": "old", "action": "add_work",
                             "target": "migrated", "amount": 4}).status_code == 200
    assert client.post("/api/round").status_code == 200
    wait_idle(app.extensions["drill"], 1)

    assert client.post("/api/sample/control",
                       json={"shard": "old", "action": "add_work",
                             "target": "migrated", "amount": 6}).status_code == 200
    client.post("/api/round")
    wait_idle(app.extensions["drill"], 2)

    metrics = client.get("/metrics")
    text = metrics.get_data(as_text=True)
    series = parse_prom_text(text)
    assert series[(
        "drill_confirmed_work_increment_total",
        (("shard", "old"), ("target", "migrated")),
    )] == 6.0
    assert series[("drill_confirmed_work_increment_total", ())] == 6.0

    api = client.get("/api/metrics").get_json()
    assert api["ledger"]["confirmed_total"] == 6
    assert api["unsettled"]["any"] is False
    state = client.get("/api/state").get_json()
    assert state["work_ledger"]["confirmed_total"] == 6
    assert "unsettled" in state

    sample_state = client.get("/api/sample/state")
    assert sample_state.status_code == 200
    assert sample_state.get_json()["old"]["targets"]["migrated"]["work_total"] == 10

    # An invalid control is reported as 400 by the drill API.
    bad = client.post("/api/sample/control",
                      json={"shard": "old", "action": "add_work", "amount": -2})
    assert bad.status_code == 400 and "error" in bad.get_json()


def test_metrics_flags_unsettled_round_while_in_flight(live, monkeypatch):
    monkeypatch.setenv("TARGET_HOST", "127.0.0.1")
    monkeypatch.setenv("TARGET_PORT", str(live.port))
    from app.main import create_app

    app = create_app()
    app.config["TESTING"] = True
    client = app.test_client()
    client.post("/api/config", json={
        "old_last_round": 5, "cap": 2, "timeout_s": 5,
        "old_mode": "slow", "old_slow_ms": 1200, "new_mode": "fast",
    })
    client.post("/api/round")  # in_flight counters are reserved synchronously

    text = client.get("/metrics").get_data(as_text=True)
    series = parse_prom_text(text)
    assert series[("drill_round_unsettled", ())] == 1.0
    assert series[("drill_rounds_unsettled_rounds", ())] >= 1.0
    assert series[("drill_scrape_attempts_in_flight", ())] >= 1.0

    wait_idle(app.extensions["drill"], 1)
    text = client.get("/metrics").get_data(as_text=True)
    series = parse_prom_text(text)
    assert series[("drill_round_unsettled", ())] == 0.0
    assert series[("drill_rounds_unsettled_rounds", ())] == 0.0
