(() => {
  const STATUS = {
    "in_flight": "在途",
    "admitted": "入账",
    "dropped": "丢弃",
    "failed": "失败",
    "timeout": "超时",
    "invalid": "无效",
  };
  const TARGET = { fixed: "固定目标", migrated: "迁移目标" };
  const SHARD = { old: "旧分片", new: "新分片" };

  const form = document.getElementById("config-form");
  const tbody = document.querySelector("#rounds tbody");
  const attemptsBox = document.getElementById("attempts");
  const takeoversBox = document.getElementById("takeovers");
  const summary = document.getElementById("summary");
  const warnBox = document.getElementById("warnings");
  const ledgerBox = document.getElementById("ledger");
  const unsettledBadge = document.getElementById("unsettled-badge");
  const sampleCards = document.getElementById("sample-cards");

  function fmtMs(ms) {
    if (ms == null) return "—";
    return `${ms.toFixed(0)} ms`;
  }

  function shortStartId(id) {
    if (!id) return "—";
    const parts = id.split("-");
    return parts.length >= 3 ? `${parts[0]}/${parts[2]}` : id;
  }

  function attemptCell(target, round, showSlot) {
    const t = round.targets[target];
    if (t.sample) {
      const a = t.sample;
      const work = a.work_total == null ? "—" : a.work_total;
      const start = a.start_id ? ` · start=${shortStartId(a.start_id)}` : "";
      return `<strong class="ok">${a.source}</strong><br><span class="muted">demo_seq=${a.value} · work_total=${work}${start}${showSlot && !round.fixed_slot_used ? " · 名额未用" : ""}</span>`;
    }
    if (t.inflight > 0) return `<em class="wait">在途 ${t.inflight}</em>`;
    if (showSlot && !round.fixed_slot_used) return `<strong class="bad">缺样</strong><br><span class="muted">本挂旧分片，名额未用</span>`;
    return `<strong class="bad">缺样</strong>`;
  }

  function durationCell(round) {
    const base = fmtMs(round.duration_ms);
    return round.in_flight > 0 ? `${base} <em class="wait">(未完成)</em>` : base;
  }

  function renderLedger(ledger, unsettled) {
    const total = ledger ? ledger.confirmed_total : 0;
    const byShard = ledger ? ledger.by_shard : { old: 0, new: 0 };
    const episodes = ledger ? ledger.episodes : [];

    unsettledBadge.className = `unsettled-badge ${unsettled && unsettled.any ? "open" : "closed"}`;
    unsettledBadge.textContent = unsettled && unsettled.any
      ? `● 还有未结轮：${unsettled.rounds} 轮 / ${unsettled.attempts} 个在途请求（已确认增长可先供出）`
      : "○ 无未结轮";

    const rows = episodes.map(e => `
      <tr>
        <td><span class="pill ${e.shard}">${SHARD[e.shard] || e.shard}</span></td>
        <td>${TARGET[e.target] || e.target}</td>
        <td><code title="${e.start_id}">${shortStartId(e.start_id)}</code></td>
        <td>${e.readings}</td>
        <td>${e.observed_min}</td>
        <td>${e.observed_max}</td>
        <td><strong class="ok">+${e.growth}</strong></td>
        <td class="muted">${e.first_round == null ? "—" : `第 ${e.first_round} 轮`}${e.last_round != null && e.last_round !== e.first_round ? `–${e.last_round} 轮` : ""}</td>
      </tr>`).join("");

    ledgerBox.innerHTML = `
      <div class="ledger-totals">
        <div class="ledger-total"><span class="k">同一条累计指标 <code>drill_confirmed_work_increment_total</code></span><strong>${total}</strong></div>
        <div class="ledger-sub"><span class="pill old">旧分片累计 +${byShard.old}</span>
          <span class="pill new">新分片累计 +${byShard.new}</span>
          <span class="muted">已入账读数 ${ledger ? ledger.reading_count : 0} 份 · 每个启动期单行；单读数只作基线，迟到早读数补齐增量，重启另开一行</span>
        </div>
      </div>
      <table class="ledger-table">
        <thead><tr><th>分片</th><th>目标</th><th>启动标识</th><th>入账读数</th><th>基线 min</th><th>观测 max</th><th>期间增长</th><th>轮次范围</th></tr></thead>
        <tbody>${rows || `<tr><td colspan="8" class="muted">还没有已入账的 work 读数：先加数，再点“发起下一轮”抓取。</td></tr>`}</tbody>
      </table>`;
  }

  function render(state) {
    const ledger = state.work_ledger || { confirmed_total: 0, by_shard: { old: 0, new: 0 }, episodes: [], reading_count: 0 };
    const unsettled = state.unsettled || { any: false, rounds: 0, attempts: 0 };

    // summary
    const missingRounds = state.rounds
      .filter(r => Object.values(r.targets).some(t => t.missing))
      .map(r => `第 ${r.round} 轮`);
    summary.innerHTML = `
      <div class="card"><span class="k">当前配置</span>
        <span>上限 ${state.config.cap} / 超时 ${state.config.timeout_s}s / 旧分片最后轮次 ${state.config.old_last_round}</span></div>
      <div class="card"><span class="k">接管轮次</span>
        <span>${state.takeover_round ?? "未接管"}</span></div>
      <div class="card"><span class="k">累计实发</span><span>${state.totals.dispatched}</span></div>
      <div class="card"><span class="k">已确认累计增量</span>
        <span class="big-ok">${ledger.confirmed_total}</span><br><span class="muted">旧 +${ledger.by_shard.old} · 新 +${ledger.by_shard.new}</span></div>
      <div class="card"><span class="k">未结轮</span>
        <span class="${unsettled.any ? "wait" : "ok"}">${unsettled.any ? `是（${unsettled.rounds} 轮）` : "无"}</span></div>
      <div class="card"><span class="k">缺样目标轮次</span>
        <span>${missingRounds.length ? missingRounds.join("、") : "无"}</span></div>
      <div class="card"><span class="k">在途</span><span>${state.totals.inflight}</span></div>
      ${state.diagnostics && state.diagnostics.old_last_send_round != null
        ? `<div class="card"><span class="k">旧分片最后实发轮次</span><span>${state.diagnostics.old_last_send_round}</span></div>` : ""}`;
    warnBox.innerHTML = (state.diagnostics?.warnings || []).map(w => `<li>${w}</li>`).join("");

    renderLedger(ledger, unsettled);

    // table rows (newest last)
    tbody.innerHTML = state.rounds.map(r => `
      <tr class="${r.takeover ? "takeover" : ""}">
        <td>${r.round}</td>
        <td>${r.cap} / <strong>${r.dispatched}</strong>${r.unused_slots ? `<br><span class="muted">空额 ${r.unused_slots}</span>` : ""}</td>
        <td><span class="pill old">旧 ${r.by_shard.old}</span> <span class="pill new">新 ${r.by_shard.new}</span></td>
        <td>${attemptCell("fixed", r, true)}</td>
        <td>${attemptCell("migrated", r)}</td>
        <td>${Object.entries(r.targets).filter(([, t]) => t.missing).map(([k]) => TARGET[k] || k).join("、") || "<span class='muted'>—</span>"}</td>
        <td>${durationCell(r)}</td>
        <td>${r.takeover ? "是" : "<span class='muted'>—</span>"}</td>
        <td>${r.in_flight}</td>
      </tr>`).join("") || `<tr><td colspan="9" class="muted">还没有轮次，点“发起下一轮”。</td></tr>`;

    attemptsBox.innerHTML = state.rounds.map(r => {
      const rows = [];
      for (const [name, t] of Object.entries(r.targets)) {
        for (const a of t.attempts) {
          rows.push(`<tr>
            <td>${a.round}</td>
            <td>${TARGET[a.target] || a.target}</td>
            <td>${SHARD[a.shard] || a.shard}</td>
            <td><span class="status ${a.status}">${STATUS[a.status] || a.status}</span>${a.reason ? `<br><span class="muted">${a.reason}</span>` : ""}</td>
            <td>${a.http_status ?? "—"}</td>
            <td>${a.seq ?? "—"}</td>
            <td>${fmtMs(a.duration_ms)}</td>
          </tr>`);
        }
      }
      if (!rows.length) return "";
      return `<h3>第 ${r.round} 轮 <span class="muted">（上限 ${r.cap}，固定保留 1，共享名额 ${r.shared_cap}）</span></h3>
        <table class="attempts">
          <thead><tr><th>轮次</th><th>目标</th><th>分片</th><th>结果</th><th>HTTP</th><th>样本 seq</th><th>用时</th></tr></thead>
          <tbody>${rows.join("")}</tbody>
        </table>`;
    }).join("") || `<p class="muted">暂无请求。</p>`;

    takeoversBox.innerHTML = state.takeover_events.map(e =>
      `<li>第 ${e.round} 轮由新分片样本 <strong>new#${e.seq}</strong> 触发接管；此后旧分片不再抓迁移目标，迟到回包不入账。</li>`
    ).join("") || `<li class="muted">尚未接管。</li>`;
  }

  async function refresh() {
    try {
      const res = await fetch("/api/state", { cache: "no-store" });
      render(await res.json());
    } catch (err) {
      console.error(err);
    }
  }

  async function refreshSampleState() {
    try {
      const res = await fetch("/api/sample/state", { cache: "no-store" });
      if (!res.ok) return;
      const data = await res.json();
      for (const shard of ["old", "new"]) {
        const box = document.getElementById(`sample-state-${shard}`);
        const s = data[shard];
        if (!s || !box) continue;
        const m = s.targets.migrated;
        box.innerHTML =
          `<div>启动标识 <code title="${s.start_id}">${s.start_id}</code>（第 ${s.boot} 次启动）</div>` +
          `<div>迁移样例：<strong class="ok">demo_work_total=${m.work_total}</strong> · seq=${m.seq}` +
          (m.delay_next_ms ? ` · <span class="wait">待发延迟 ${m.delay_next_ms} ms</span>` : "") +
          `</div>`;
      }
    } catch (err) {
      console.error(err);
    }
  }

  async function postSampleControl(payload) {
    const res = await fetch("/api/sample/control", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const body = await res.json().catch(() => ({}));
    if (!res.ok) {
      alert(body.error || "样例操作失败");
      return null;
    }
    return body;
  }

  sampleCards.addEventListener("click", async (ev) => {
    const btn = ev.target.closest("button.sample-action");
    if (!btn) return;
    const card = btn.closest(".sample-card");
    const shard = card.dataset.shard;
    const action = btn.dataset.action;
    btn.disabled = true;
    try {
      if (action === "add_work") {
        const amount = parseInt(card.querySelector(".add-amount").value, 10);
        if (!Number.isInteger(amount) || amount < 1) {
          alert("加数必须是 >= 1 的整数");
          return;
        }
        await postSampleControl({ shard, action, target: "migrated", amount });
      } else if (action === "delay_next") {
        const ms = parseFloat(card.querySelector(".delay-ms").value);
        if (!Number.isFinite(ms) || ms < 0) {
          alert("延迟毫秒必须是 >= 0 的数字");
          return;
        }
        await postSampleControl({ shard, action, target: "migrated", ms });
      } else if (action === "restart") {
        if (!window.confirm(`确认模拟${SHARD[shard]}进程重启？该分片所有目标的计数与 seq 清零并换新启动标识；现有轮次保留。`)) {
          return;
        }
        await postSampleControl({ shard, action, target: "migrated" });
      }
      await Promise.all([refreshSampleState(), refresh()]);
    } finally {
      btn.disabled = false;
    }
  });

  form.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const data = Object.fromEntries(new FormData(form).entries());
    const res = await fetch("/api/config", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(data),
    });
    const body = await res.json();
    if (!res.ok) {
      alert(body.error || "配置无效");
      return;
    }
    render(body);
    refreshSampleState();
  });

  document.getElementById("next-round").addEventListener("click", async () => {
    // Always allowed: an earlier round with requests still in flight does not
    // block the next round.
    const res = await fetch("/api/round", { method: "POST" });
    render(await res.json());
  });

  refresh();
  refreshSampleState();
  setInterval(refresh, 300);
  setInterval(refreshSampleState, 1500);
})();
