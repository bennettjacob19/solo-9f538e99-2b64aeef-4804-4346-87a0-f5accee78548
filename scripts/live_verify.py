#!/usr/bin/env python3
"""Live end-to-end verification against the gunicorn stack on :8000/:8001.

Drives the SAME HTTP endpoints/payloads the original page's buttons use:
  POST /api/config, POST /api/round,
  POST /api/sample/control {shard, action, ...}, GET /api/state, GET /metrics.

Scenarios (matching the task's self-test ask):
  A. 早读数晚到: one-shot 1.5s delay on old/migrated; round 1 slow snapshot
     (w=0) in flight; add +10; round 2 fast reads w=10 and settles first;
     round 1's early reading lands late and fills the +10 increment.
  B. 重启: restart old sample (new start_id, counters zero); baseline round;
     add +7; next round -> new episode growth 7; old cumulative stays 10+7=17.
  C. 接管: cap=3 with old slow 500ms / new fast; new wins round and takes
     over; the old slow reply (w=7, same episode) is dropped after takeover;
     add +8 to new; next round books new growth 8; grand total 17+8=25.
"""
import re
import sys
import time

import requests

DRILL = "http://127.0.0.1:8000"
TARGET = "http://127.0.0.1:8001"
FAILURES = []


def check(name, cond, detail=""):
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {name}" + (f" -- {detail}" if detail else ""))
    if not cond:
        FAILURES.append(name)


def parse_metrics(text):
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
                if pair:
                    k, _, v = pair.partition("=")
                    labels[k.strip()] = v.strip().strip('"')
            series[(name.strip(), tuple(sorted(labels.items())))] = float(value_s.strip())
        else:
            name, value_s = line.split(None, 1)
            series[(name.strip(), ())] = float(value_s.strip())
    return series


def metric(series, name, **labels):
    key = (name, tuple(sorted(labels.items()))) if labels else (name, ())
    return series.get(key)


def wait_rounds(n, timeout=15):
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = requests.get(f"{DRILL}/api/state", timeout=5).json()
        if len(st["rounds"]) >= n and all(r["in_flight"] == 0 for r in st["rounds"][:n]):
            return st
        time.sleep(0.1)
    raise RuntimeError(f"rounds {n} did not settle")


def control(shard, payload):
    r = requests.post(f"{DRILL}/api/sample/control", json={"shard": shard, **payload}, timeout=10)
    assert r.status_code == 200, (r.status_code, r.text)
    return r.json()


def open_round():
    r = requests.post(f"{DRILL}/api/round", timeout=10)
    assert r.status_code == 200, r.text
    return r.json()


def configure(**kw):
    r = requests.post(f"{DRILL}/api/config", json=kw, timeout=10)
    assert r.status_code == 200, (r.status_code, r.text)
    return r.json()


def metrics():
    r = requests.get(f"{DRILL}/metrics", timeout=5)
    assert r.status_code == 200
    assert "version=0.0.4" in r.headers.get("Content-Type", "")
    return parse_metrics(r.text), r.text


print("== 0. page assets and initial state ==")
html = requests.get(f"{DRILL}/", timeout=5).text
check("index.html serves new control panel", 'id="sample-cards"' in html and "drill_confirmed_work_increment_total" in html)
js = requests.get(f"{DRILL}/static/app.js", timeout=5).text
check("app.js wires sample controls", "/api/sample/control" in js and "renderLedger" in js)
css = requests.get(f"{DRILL}/static/style.css", timeout=5).text
check("style.css has panel styles", ".sample-card" in css and ".ledger-table" in css)
ss = requests.get(f"{DRILL}/api/sample/state", timeout=5).json()
check("sample state proxy returns old/new", set(ss) == {"old", "new"}, str({k: v.get("start_id") for k, v in ss.items()}))

# Clean target-side sample state for a readable transcript (simulated restart
# of both sample processes; the drill ledger is fresh because this drill
# process was just started).
for shard in ("old", "new"):
    requests.post(f"{TARGET}/{shard}/control", json={"action": "restart"}, timeout=5).raise_for_status()
configure(old_last_round=5, cap=2, timeout_s=5, old_mode="fast", new_mode="fast")
print("    target restarted + drill configured cap=2 old_last_round=5")

print("\n== A. 早读数晚到 (slow early snapshot lands after fast later reading) ==")
control("old", {"action": "delay_next", "target": "migrated", "ms": 1500})
open_round()  # R1
time.sleep(0.3)
control("old", {"action": "add_work", "target": "migrated", "amount": 10})
open_round()  # R2
# Capture the unsettled flag while R1's slow reply is still outstanding.
mid_series, _ = metrics()
print(f"    in-flight /metrics right after R2 opened: drill_round_unsettled="
      f"{metric(mid_series, 'drill_round_unsettled')} attempts="
      f"{metric(mid_series, 'drill_scrape_attempts_in_flight')}")
check("unsettled flag observed while rounds in flight",
      metric(mid_series, "drill_round_unsettled") == 1,
      f"unsettled={metric(mid_series, 'drill_round_unsettled')}")
st = wait_rounds(2)
r1m, r2m = st["rounds"][0]["targets"]["migrated"], st["rounds"][1]["targets"]["migrated"]
print(f"    R1 migrated sample: {r1m['sample']['source']} work_total={r1m['sample']['work_total']} "
      f"start={r1m['sample']['start_id']}")
print(f"    R2 migrated sample: {r2m['sample']['source']} work_total={r2m['sample']['work_total']} "
      f"start={r2m['sample']['start_id']}")
check("R1 late reply carries early work=0", r1m["sample"]["work_total"] == 0)
check("R2 fast reply carries later work=10", r2m["sample"]["work_total"] == 10)
check("both readings share one start episode",
      r1m["sample"]["start_id"] == r2m["sample"]["start_id"])
series, text = metrics()
check("A: old/migrated confirmed increment == 10",
      metric(series, "drill_confirmed_work_increment_total", shard="old", target="migrated") == 10.0)
check("A: unified cumulative == 10",
      metric(series, "drill_confirmed_work_increment_total") == 10.0)
check("A: no open rounds after settle", metric(series, "drill_round_unsettled") == 0.0)
ep_lines = [l for l in text.splitlines() if l.startswith("drill_work_episode_increment")]
print("    episode lines:", ep_lines)

print("\n== B. 模拟旧样例进程重启 (new start_id, cumulative keeps growing) ==")
old_id_a = r1m["sample"]["start_id"]
restart_resp = control("old", {"action": "restart", "target": "migrated"})
old_id_b = restart_resp["start_id"]
print(f"    old start_id: {old_id_a} -> {old_id_b}")
check("restart mints a new start_id", old_id_b != old_id_a)
open_round()  # R3: baseline of new episode
st = wait_rounds(3)
series, _ = metrics()
check("B: new episode single reading is baseline; total still 10",
      metric(series, "drill_confirmed_work_increment_total") == 10.0,
      f"total={metric(series, 'drill_confirmed_work_increment_total')}")
control("old", {"action": "add_work", "target": "migrated", "amount": 7})
open_round()  # R4
st = wait_rounds(4)
r4 = st["rounds"][3]["targets"]["migrated"]["sample"]
print(f"    R4 migrated sample: {r4['source']} work_total={r4['work_total']} start={r4['start_id']}")
check("R4 carries new-episode work=7", r4["work_total"] == 7 and r4["start_id"] == old_id_b)
series, text = metrics()
check("B: old shard cumulative == 17 (10 + 7 across restarts)",
      metric(series, "drill_confirmed_work_increment_total", shard="old", target="migrated") == 17.0)
check("B: unified cumulative == 17",
      metric(series, "drill_confirmed_work_increment_total") == 17.0)
n_old_eps = sum(1 for k in series if k[0] == "drill_work_episode_increment"
                and dict(k[1]).get("shard") == "old" and dict(k[1]).get("target") == "migrated")
check("B: two old startup episodes exported", n_old_eps == 2, f"episodes={n_old_eps}")

print("\n== C. 接管 (new shard cutover; late old reply dropped; both shards merged) ==")
configure(old_last_round=5, cap=3, timeout_s=5,
          old_mode="slow", old_slow_ms=500, new_mode="fast")
print("    reconfigured cap=3 old slow=500ms new fast (round table cleared, ledger retained)")
open_round()  # R5 (new round numbering after reset): new wins + takeover
time.sleep(0.05)
mid_series2, _ = metrics()
print(f"    during R5: drill_round_unsettled={metric(mid_series2, 'drill_round_unsettled')}")
st = wait_rounds(1)
r5 = st["rounds"][0]
mig5 = r5["targets"]["migrated"]
dropped = [a for a in mig5["attempts"] if a["shard"] == "old" and a["status"] == "dropped"]
print(f"    R5 takeover={r5['takeover']} migrated={mig5['sample']['source']} "
      f"work={mig5['sample']['work_total']} start={mig5['sample']['start_id']}")
print(f"    R5 old migrated attempts: {[(a['status'], a['duration_ms']) for a in mig5['attempts'] if a['shard']=='old']}")
check("C: round 1 of new config is takeover round", r5["takeover"] is True)
check("C: admitted migrated sample is new", mig5["sample"]["shard"] == "new")
check("C: post-takeover slow old reply dropped", len(dropped) == 1 and dropped[0]["duration_ms"] >= 450)
series, _ = metrics()
check("C: ledger survived config reset (total still 17 before new growth)",
      metric(series, "drill_confirmed_work_increment_total") == 17.0,
      f"total={metric(series, 'drill_confirmed_work_increment_total')}")

control("new", {"action": "add_work", "target": "migrated", "amount": 8})
open_round()  # R6 after takeover: new migrated only (+ old fixed slow)
st = wait_rounds(2)
r6m = st["rounds"][1]["targets"]["migrated"]["sample"]
print(f"    R6 migrated sample: {r6m['source']} work_total={r6m['work_total']} start={r6m['start_id']}")
check("C: R6 migrated admitted from new with work=8",
      r6m["shard"] == "new" and r6m["work_total"] == 8)
series, text = metrics()
check("C: old/migrated stays 17 (dropped late old reading not booked)",
      metric(series, "drill_confirmed_work_increment_total", shard="old", target="migrated") == 17.0)
check("C: new/migrated confirmed increment == 8",
      metric(series, "drill_confirmed_work_increment_total", shard="new", target="migrated") == 8.0)
check("C: unified same cumulative metric == 25",
      metric(series, "drill_confirmed_work_increment_total") == 25.0)
check("C: no unsettled rounds", metric(series, "drill_round_unsettled") == 0.0)

print("\n== Final /metrics exposition ==")
print(text)

print("== Sample state after scenario ==")
print(requests.get(f"{DRILL}/api/sample/state", timeout=5).text)

if FAILURES:
    print(f"\n{len(FAILURES)} CHECK(S) FAILED: {FAILURES}")
    sys.exit(1)
print("\nALL LIVE CHECKS PASSED")
