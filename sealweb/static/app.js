"use strict";

const STAGE_TEXT = {
  DUAL_WRITE: "双写阶段（读旧库）",
  CATCHING_UP: "追平同步中",
  READ_NEW: "已切读新库（仍双写）",
  CUTOVER: "停写旧库完成（单写新库）",
  FALLBACK: "故障退回（单写旧库）",
};

async function postAction(path) {
  try {
    const resp = await fetch(path, { method: "POST" });
    const body = await resp.json();
    if (!resp.ok) throw new Error(body.error || `HTTP ${resp.status}`);
    showToast(`操作成功：${path} → ${JSON.stringify(body)}`, true);
  } catch (err) {
    showToast(`操作失败：${err.message}`, false);
  }
  refresh();
}

function showToast(text, ok) {
  const el = document.getElementById("toast");
  const line = document.createElement("div");
  line.className = ok ? "msg-ok" : "msg-err";
  line.textContent = `[${new Date().toLocaleTimeString()}] ${text}`;
  el.prepend(line);
  while (el.childNodes.length > 8) el.removeChild(el.lastChild);
}

function renderReconcile(r) {
  const el = document.getElementById("reconcile");
  if (!r) {
    el.textContent = "尚未执行对账（可点击“立即对账”，页面每 3 秒自动刷新）";
    return;
  }
  const dbCls = r.db_match ? "ok" : "bad";
  const ledCls = r.ledger_match ? "ok" : "bad";
  el.innerHTML = `
    <div>对账时间：${r.ts} ｜ 阶段：${r.stage}</div>
    <div>旧库封签数：<b>${r.old_count}</b> ｜ 新库封签数：<b>${r.new_count}</b>
      ｜ 停写后新库新签：<b>${r.new_only_count ?? 0}</b></div>
    <div class="${dbCls}">旧库快照 → 新库：${r.db_match ? "零丢失、零版本回退 ✓" : `存在差异 ✗（${r.db_mismatch_count} 单）`}</div>
    <div class="${ledCls}">压测已确认台账 ↔ 新库逐单：${r.ledger_match ? "全部一致 ✓（核对 " + r.ledger_checked + " 单）" : `不一致 ✗（${r.ledger_mismatch_count} 单）`}</div>
    <pre>${JSON.stringify({db_mismatch_sample: r.db_mismatch_sample, ledger_mismatch_sample: r.ledger_mismatch_sample, new_only_sample: r.new_only_sample}, null, 2)}</pre>`;
}

function renderLoadStats(stats) {
  const body = document.getElementById("load-stats-body");
  const ids = Object.keys(stats || {});
  if (!ids.length) {
    body.innerHTML = '<tr><td colspan="10">暂无数据</td></tr>';
    return;
  }
  body.innerHTML = ids.map((cid) => {
    const s = stats[cid];
    return `<tr>
      <td>${cid}</td><td>${s.running ? "运行中" : "已停"}</td><td>${s.stage || "-"}</td>
      <td>${s.ok ?? 0}</td><td class="${s.failed ? "fail" : ""}">${s.failed ?? 0}</td>
      <td>${s.issue ?? 0}</td><td>${s.reweigh ?? 0}</td><td>${s.void ?? 0}</td>
      <td>${s.query ?? 0}</td><td>${s.retries ?? 0}</td></tr>`;
  }).join("");
}

async function refresh() {
  let data;
  try {
    const resp = await fetch("/admin/status");
    data = await resp.json();
  } catch (err) {
    showToast(`状态刷新失败：${err.message}`, false);
    return;
  }
  const badge = document.getElementById("stage-badge");
  badge.textContent = data.stage;
  badge.className = `badge ${data.stage}`;
  document.getElementById("stage").textContent = STAGE_TEXT[data.stage] || data.stage;
  document.getElementById("fault").textContent = data.fault ? "故障中（退回旧库）" : "正常";
  document.getElementById("load-control").textContent =
    data.load_control === "RUNNING" ? "压测运行中" : "压测已停止";
  document.getElementById("queue-pending").textContent = data.queue_pending;
  document.getElementById("old-frozen").textContent = data.old_frozen ? "已冻结（只读）" : "可写";
  document.getElementById("refresh-ts").textContent = new Date().toLocaleTimeString();

  const c = data.counters || {};
  document.getElementById("c-issue").textContent = c.issue_ok || 0;
  document.getElementById("c-reweigh").textContent = c.reweigh_ok || 0;
  document.getElementById("c-void").textContent = c.void_ok || 0;
  document.getElementById("c-fail").textContent = c.api_fail || 0;

  renderLoadStats(data.load_stats);
  renderReconcile(data.reconcile);
}

refresh();
setInterval(refresh, 3000);
