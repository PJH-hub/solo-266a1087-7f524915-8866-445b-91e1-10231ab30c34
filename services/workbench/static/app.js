/* 存储集群多池 LUN 工作台前端（原生 JS，无依赖） */
(function () {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const els = {
    activeBadge: $("activeBadge"), wbHealth: $("wbHealth"),
    stActive: $("stActive"), stActiveUrl: $("stActiveUrl"),
    stLatency: $("stLatency"), stLatencyDetail: $("stLatencyDetail"),
    oldDot: $("oldDot"), stOld: $("stOld"), stOldLat: $("stOldLat"),
    newDot: $("newDot"), stNew: $("stNew"), stNewLat: $("stNewLat"),
    stressDot: $("stressDot"), stStress: $("stStress"), stStressSub: $("stStressSub"),
    stLiveVols: $("stLiveVols"), stDelVols: $("stDelVols"),
    switchStatusPill: $("switchStatusPill"), switchBar: $("switchBar"),
    switchPhase: $("switchPhase"), switchCount: $("switchCount"),
    switchMsg: $("switchMsg"), switchLog: $("switchLog"),
    btnSwitchStart: $("btnSwitchStart"), btnSwitchCancel: $("btnSwitchCancel"),
    btnSwitchRefresh: $("btnSwitchRefresh"),
    btnVerify: $("btnVerify"), verifyResult: $("verifyResult"),
    poolCards: $("poolCards"),
    filterPool: $("filterPool"), filterDeleted: $("filterDeleted"),
    btnRefreshVols: $("btnRefreshVols"),
    createForm: $("createForm"), createPool: $("createPool"), createSize: $("createSize"),
    volTbody: $("volTbody"), toastHost: $("toastHost"),
  };

  let STATUS = null;
  let VOLUMES = [];
  let stressSummary = null;
  let lastSwitchStatus = "idle";
  let verifyInFlight = false;
  let uiCounter = 0;

  const PHASE_TEXT = {
    idle: "空闲", checking: "正在探测新旧状态库…", resetting: "正在初始化新状态库…",
    replaying: "正在重放迁移历史请求…", cutover: "写闸门内最终追平并切换…",
    done: "切换完成", cancelled: "已取消（留用旧库）", failed: "失败（留用旧库）",
  };

  function uid(prefix) {
    uiCounter += 1;
    return `ui-${prefix}-${Date.now().toString(36)}-${uiCounter}-${Math.random().toString(36).slice(2, 7)}`;
  }

  function esc(v) {
    if (v === null || v === undefined) return "";
    return String(v).replace(/[&<>"']/g, (c) => ({
      "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
    }[c]));
  }

  function toast(title, body, kind) {
    const node = document.createElement("div");
    node.className = `toast ${kind || ""}`;
    node.innerHTML = `<div class="t-title">${esc(title)}</div>` +
      (body ? `<div class="t-body">${esc(body)}</div>` : "");
    els.toastHost.appendChild(node);
    setTimeout(() => {
      node.style.opacity = "0";
      node.style.transition = "opacity .3s";
      setTimeout(() => node.remove(), 320);
    }, 5200);
  }

  async function apiGet(path) {
    const resp = await fetch(path, { headers: { Accept: "application/json" } });
    let data = null;
    try { data = await resp.json(); } catch (e) { data = null; }
    return { status: resp.status, data };
  }

  async function apiPost(path, body) {
    const resp = await fetch(path, {
      method: "POST",
      headers: { "Content-Type": "application/json", Accept: "application/json" },
      body: JSON.stringify(body || {}),
    });
    let data = null;
    const text = await resp.text();
    try { data = JSON.parse(text); } catch (e) { data = { _raw: text }; }
    return { status: resp.status, data };
  }

  /* ---------------- 写操作统一入口 ---------------- */

  async function submitWrite(body, okTitle) {
    let r;
    try {
      r = await apiPost("/api/write", body);
    } catch (e) {
      toast("请求发送失败", String(e), "err");
      return null;
    }
    const d = r.data || {};
    if (r.status >= 200 && r.status < 300 && d.ok) {
      const rc = d.receipt || {};
      const detail = [
        `请求号 ${body.request_id}`,
        rc.volume_id ? `卷号 ${rc.volume_id}` : "",
        rc.version ? `版号 ${rc.version}` : "",
        rc.host !== undefined ? `主机 ${rc.host || "未绑定"}` : "",
        rc.deleted ? `已删除，退回 ${rc.freed_mib || ""} MiB` : "",
      ].filter(Boolean).join(" · ");
      toast(okTitle || "操作成功", detail, "ok");
    } else {
      const err = d.error || {};
      toast(`操作被拒：${err.code || r.status}`,
        `${err.message || ""}（请求号 ${body.request_id}）`, "err");
    }
    refreshVolumes();
    refreshStatus();
    return r;
  }

  /* ---------------- 状态卡片 / 换库面板 ---------------- */

  function dotClass(reachable) {
    return reachable === true ? "dot dot-ok" : reachable === false ? "dot dot-bad" : "dot dot-unk";
  }

  function renderStatus(s) {
    STATUS = s;
    const active = s.active;
    const adb = s.dbs[active] || {};
    els.activeBadge.textContent = `活动库：${s.active_label || active}`;
    els.activeBadge.classList.toggle("is-new", active === "new");
    els.stActive.textContent = s.active_label || active;
    els.stActiveUrl.textContent = `${s.active_url} · ${adb.container || ""}`;
    els.stLatency.textContent = adb.latency_ms != null ? adb.latency_ms : "—";
    els.stLatencyDetail.textContent = adb.reachable
      ? `探测 ${adb.probe_ms ?? "—"} ms · seq ${adb.seq ?? "—"} · 请求日志 ${adb.requests ?? "—"} 条`
      : "活动库当前不可达！";

    for (const name of ["old", "new"]) {
      const db = s.dbs[name] || {};
      const dot = $(`${name}Dot`);
      dot.className = dotClass(db.reachable);
      $(`st${name === "old" ? "Old" : "New"}`).textContent =
        db.reachable ? `${db.label} 可达` : `${db.label} 不可达/已停止`;
      $(`st${name === "old" ? "Old" : "New"}Lat`).textContent =
        `${db.url} · 延迟 ${db.latency_ms ?? "—"} ms` +
        (db.reachable && db.seq != null ? ` · seq ${db.seq}` : "");
    }

    // 池下拉（保留当前选择）
    const pools = s.pools || [];
    const curPool = els.createPool.value;
    els.createPool.innerHTML = pools.length
      ? pools.map((p) => `<option value="${esc(p.id)}">${esc(p.id)}（总额 ${p.total_mib} MiB）</option>`).join("")
      : '<option value="">（活动库无池数据）</option>';
    if (pools.some((p) => p.id === curPool)) els.createPool.value = curPool;
    const curFilter = els.filterPool.value;
    els.filterPool.innerHTML = '<option value="">全部池</option>' +
      pools.map((p) => `<option value="${esc(p.id)}">${esc(p.id)}</option>`).join("");
    if (pools.some((p) => p.id === curFilter)) els.filterPool.value = curFilter;

    renderSwitch(s.switch);
    renderPools(pools);
  }

  function renderStress(sum) {
    stressSummary = sum;
    if (!sum) {
      els.stressDot.className = "dot dot-unk";
      els.stStress.textContent = "报告不可达";
      els.stStressSub.textContent = "压测端报告服务未连接";
      return;
    }
    if (sum.ok === false) {
      els.stressDot.className = "dot dot-bad";
      els.stStress.textContent = "压测端不可达";
      els.stStressSub.textContent = sum.reason || "";
      return;
    }
    const st = sum.stats || {};
    els.stressDot.className = sum.running ? "dot dot-run" : "dot dot-ok";
    els.stStress.textContent = sum.running ? "压测进行中" : "压测已停止";
    els.stStressSub.innerHTML =
      `已发 <b>${st.sends ?? 0}</b> · 成功 <b style="color:#86efac">${st.ok ?? 0}</b> · ` +
      `业务拒绝 ${st.business_reject ?? 0} · 5xx ${st.server_error ?? 0} · ` +
      `传输失败 ${st.transport_error_final ?? 0}<br>` +
      `重送一致 ${st.resend_ok ?? 0}/${st.resend_sent ?? 0} · 冲突探测 ${st.conflict_expected ?? 0}/${st.conflict_probes ?? 0}`;
  }

  function renderSwitch(sw) {
    if (!sw) return;
    const pill = els.switchStatusPill;
    pill.textContent = ({
      idle: "空闲", running: "换库进行中", done: "已完成",
      cancelled: "已取消", failed: "失败（留旧库）",
    })[sw.status] || sw.status;
    pill.className = "pill pill-" + sw.status;

    let pct = 0;
    els.switchBar.classList.remove("indeterminate");
    if (sw.status === "done") { pct = 100; }
    else if (sw.status === "running") {
      if (sw.phase === "cutover") { pct = 100; els.switchBar.classList.add("indeterminate"); }
      else if (sw.total > 0) { pct = Math.max(3, Math.min(96, (sw.replayed / sw.total) * 100)); }
      else { pct = 8; els.switchBar.classList.add("indeterminate"); }
    } else if (sw.status === "cancelled" || sw.status === "failed") {
      pct = Math.max(2, Math.min(99, sw.total ? (sw.replayed / sw.total) * 100 : 0));
    }
    els.switchBar.style.width = pct + "%";

    els.switchPhase.textContent = PHASE_TEXT[sw.phase] || sw.phase || "—";
    els.switchCount.textContent = `${sw.replayed || 0} / ${sw.total || 0} 条请求` +
      (sw.elapsed_ms != null ? ` · 耗时 ${(sw.elapsed_ms / 1000).toFixed(1)}s` : "");
    els.switchMsg.textContent = sw.message || "";
    els.switchMsg.style.color = sw.status === "failed"
      ? "#fca5a5" : sw.status === "cancelled" ? "#fcd34d" : "#cfe0ff";
    if (sw.error) {
      els.switchMsg.textContent += `（原因：${sw.error}）`;
    }
    const logText = (sw.log || []).join("\n");
    if (els.switchLog.textContent !== logText) {
      const nearBottom = els.switchLog.scrollTop + els.switchLog.clientHeight >
        els.switchLog.scrollHeight - 30;
      els.switchLog.textContent = logText;
      if (nearBottom) els.switchLog.scrollTop = els.switchLog.scrollHeight;
    }

    els.btnSwitchCancel.disabled = !(sw.status === "running" &&
      ["checking", "resetting", "replaying"].includes(sw.phase));
    els.btnSwitchStart.disabled = sw.status === "running" || STATUS?.active === "new";
    els.btnSwitchStart.textContent = STATUS?.active === "new"
      ? "当前活动库已是新状态库" : "发起换库（切换到新状态库）";

    // 状态跃迁提示 + 自动核对
    if (lastSwitchStatus === "running" && sw.status === "done") {
      toast("换库完成", `活动库已切换为${STATUS?.active_label || "新库"}，开始自动核对…`, "ok");
      runVerify();
    } else if (lastSwitchStatus === "running" && sw.status === "failed") {
      toast("换库失败，已留用旧库", sw.error || sw.message, "err");
    } else if (lastSwitchStatus === "running" && sw.status === "cancelled") {
      toast("换库已取消", "继续使用旧状态库", "warn");
    }
    lastSwitchStatus = sw.status;
  }

  /* ---------------- 池卡片 ---------------- */

  function renderPools(pools) {
    if (!pools || !pools.length) {
      els.poolCards.innerHTML = '<div class="verify-empty">活动库暂未返回池数据（活动库可能不可达）。</div>';
      return;
    }
    els.poolCards.innerHTML = pools.map((p) => {
      const pct = p.total_mib > 0 ? Math.min(100, (p.used_mib / p.total_mib) * 100) : 0;
      const warn = pct >= 85 ? " warn" : "";
      return `<div class="pool-card">
        <h3><span>🗃️ ${esc(p.id)}</span><span class="pool-total">总额 ${p.total_mib} MiB</span></h3>
        <div class="cap-bar"><div class="cap-fill${warn}" style="width:${pct.toFixed(2)}%"></div></div>
        <div class="cap-nums">
          <span>已用（未删卷之和）<b>${p.used_mib}</b> MiB</span>
          <span>余量 <b>${p.free_mib}</b> MiB · ${pct.toFixed(1)}%</span>
        </div>
        <div class="cap-nums" style="margin-top:6px">
          <span>未删卷 <b>${p.live_count}</b> 个</span>
          <span>已删墓碑 <b>${p.deleted_count}</b> 个</span>
        </div>
      </div>`;
    }).join("");
  }

  /* ---------------- 卷表格 ---------------- */

  function findVol(id) {
    return VOLUMES.find((v) => v.id === Number(id));
  }

  // 轮询会整体重绘表格，重绘前后保留行内输入草稿与焦点，避免打字被打断
  function captureDrafts() {
    const drafts = {};
    let focusId = null;
    els.volTbody.querySelectorAll("input.mini").forEach((inp) => {
      drafts[inp.id] = inp.value;
      if (document.activeElement === inp) focusId = inp.id;
    });
    return { drafts, focusId };
  }

  function restoreDrafts(saved) {
    Object.keys(saved.drafts).forEach((id) => {
      const inp = document.getElementById(id);
      if (inp) inp.value = saved.drafts[id];
    });
    if (saved.focusId) {
      const inp = document.getElementById(saved.focusId);
      if (inp) {
        inp.focus();
        try { inp.setSelectionRange(inp.value.length, inp.value.length); } catch (e) { /* number input */ }
      }
    }
  }

  function renderVolumes() {
    const drafts = captureDrafts();
    const poolFilter = els.filterPool.value;
    const showDeleted = els.filterDeleted.checked;
    const list = VOLUMES
      .filter((v) => (showDeleted || !v.deleted))
      .filter((v) => !poolFilter || v.pool === poolFilter)
      .sort((a, b) => a.id - b.id);

    els.stLiveVols.textContent = VOLUMES.filter((v) => !v.deleted).length;
    els.stDelVols.textContent = VOLUMES.filter((v) => v.deleted).length;

    if (!list.length) {
      els.volTbody.innerHTML = `<tr><td colspan="7" class="table-empty">
        ${VOLUMES.length ? "当前筛选条件下没有卷" : "还没有卷，使用上方表单申请第一个卷（卷号从 1 开始）"}</td></tr>`;
      return;
    }

    els.volTbody.innerHTML = list.map((v) => {
      const statusTag = v.deleted
        ? '<span class="tag tag-deleted">已删除</span>'
        : v.host
          ? `<span class="tag tag-bound">已绑定</span>`
          : '<span class="tag tag-free">未绑定</span>';
      const hostCell = v.deleted ? '<span class="host-cell">—</span>'
        : v.host ? `<span class="host-cell">${esc(v.host)}</span>`
        : '<span style="color:var(--muted)">—</span>';

      let actions;
      if (v.deleted) {
        actions = '<span class="hint-inline">已删除并退回容量，拒收后续改动；旧请求号仍可返原回执</span>';
      } else {
        actions = `<div class="row-actions">
          <input class="mini" id="rsize-${v.id}" type="number" min="1" step="1"
                 placeholder="新容量MiB" title="调容后的目标 MiB（正整数，池余量内）">
          <button class="btn btn-sm btn-blue-sm" data-act="resize" data-id="${v.id}">调容</button>
          <input class="mini" id="rhost-${v.id}" type="text" maxlength="64"
                 placeholder="主机名" title="独占绑定的主机名">
          <button class="btn btn-sm btn-ok-sm" data-act="bind" data-id="${v.id}">绑定</button>
          ${v.host ? `<button class="btn btn-sm btn-ghost" data-act="unbind" data-id="${v.id}">解绑</button>` : ""}
          ${!v.host ? `<button class="btn btn-sm btn-danger-sm" data-act="delete" data-id="${v.id}">删除</button>`
                    : '<span class="hint-inline">已绑卷禁删</span>'}
        </div>`;
      }

      return `<tr class="${v.deleted ? "row-deleted" : ""}">
        <td><span class="vid-cell">#${v.id}</span></td>
        <td>${esc(v.pool)}</td>
        <td>${v.size_mib} MiB</td>
        <td><span class="ver-cell">v${v.version}</span></td>
        <td>${hostCell}</td>
        <td>${statusTag}</td>
        <td class="col-actions">${actions}</td>
      </tr>`;
    }).join("");
    restoreDrafts(drafts);
  }

  /* ---------------- 核对结果 ---------------- */

  function renderVerify(res) {
    if (!res) return;
    if (res.reason) {
      els.verifyResult.innerHTML = `<div class="verify-bad">
        <div class="verify-title">⚠️ 核对未能完成</div><div>${esc(res.reason)}</div></div>`;
      return;
    }
    if (!res.stress_reachable) {
      els.verifyResult.innerHTML = `<div class="verify-bad">
        <div class="verify-title">⚠️ 压测端不可达</div><div>${esc(res.reason || "")}</div></div>`;
      return;
    }

    const c = res.counts || {};
    const inv = res.invariants || {};
    const stressStats = (res.stress && res.stress.stats) || {};

    let html = res.ok
      ? `<div class="verify-ok"><div class="verify-title">✅ 核对一致：库内状态与压测确认回执完全吻合</div>
         <div>活动库：<b>${esc(res.active)}</b> · 压测记录 ${c.stress_records} 条 ·
         与库内回执逐字段匹配 <b>${c.receipts_matched}</b> 条（含重送 ${c.resend_records_matched} 条）·
         改参冲突探测 ${c.conflict_probes_ok}/${c.conflict_probes} 符合预期</div></div>`
      : `<div class="verify-bad"><div class="verify-title">❌ 发现 ${res.mismatches.length} 处不一致</div></div>`;

    html += `<div class="count-grid">
      <div class="count-cell"><div class="n">${c.db_requests ?? "—"}</div><div class="k">库内请求号日志</div></div>
      <div class="count-cell"><div class="n">${c.receipts_matched ?? 0}</div><div class="k">回执逐字段匹配</div></div>
      <div class="count-cell"><div class="n">${inv.live_volumes ?? 0} / ${inv.deleted_volumes ?? 0}</div><div class="k">未删 / 已删卷</div></div>
      <div class="count-cell"><div class="n" style="color:${inv.volume_id_check_ok ? "#86efac" : "#fca5a5"}">${inv.volume_id_check_ok ? "连续唯一" : "异常"}</div><div class="k">卷号 1..${inv.next_volume_id ? inv.next_volume_id - 1 : "?"} 不重不复用</div></div>
      <div class="count-cell"><div class="n" style="color:${c.stress_transport_errors === 0 ? "#86efac" : "#fca5a5"}">${c.stress_transport_errors ?? 0}</div><div class="k">压测传输最终失败</div></div>
      <div class="count-cell"><div class="n" style="color:${c.stress_server_errors === 0 ? "#86efac" : "#fca5a5"}">${c.stress_server_errors ?? 0}</div><div class="k">压测 5xx 错误</div></div>
    </div>`;

    html += `<table class="mini-table"><thead><tr><th>池</th><th>总额 MiB</th><th>未删卷之和</th><th>余量</th><th>未删/已删</th><th>校验</th></tr></thead><tbody>`;
    (inv.pools || []).forEach((p) => {
      html += `<tr>
        <td>${esc(p.pool)}</td><td>${p.total_mib}</td>
        <td><b>${p.used_by_live_volumes_mib}</b></td><td>${p.free_mib}</td>
        <td>${p.live_count} / ${p.deleted_count}</td>
        <td>${p.within_total ? '<span style="color:#86efac">✔ 恒等且不超总额</span>' : '<span style="color:#fca5a5">✘ 超额</span>'}</td>
      </tr>`;
    });
    html += `</tbody></table>`;

    html += `<div class="hint-inline" style="margin-top:8px">压测统计：发送 ${stressStats.sends ?? 0} · 成功 ${stressStats.ok ?? 0} ·
      业务拒绝 ${stressStats.business_reject ?? 0} · 重送一致 ${stressStats.resend_ok ?? 0}/${stressStats.resend_sent ?? 0} ·
      重送不一致 ${stressStats.resend_mismatch ?? 0} · 冲突探测 ${stressStats.conflict_expected ?? 0}/${stressStats.conflict_probes ?? 0}</div>`;

    if (!res.ok && res.mismatches.length) {
      html += `<div class="mismatch-list">` + res.mismatches.map((m, i) => `
        <div class="mismatch-item"><code>[${i + 1}] ${esc(m.type)}</code>
          <div>${esc(m.detail || "")} ${m.rid ? `· 请求号 ${esc(m.rid)}` : ""}</div>
          <details class="detail"><summary>原始数据</summary><pre>${esc(JSON.stringify(m, null, 2))}</pre></details>
        </div>`).join("") + `</div>`;
    }
    els.verifyResult.innerHTML = html;
  }

  async function runVerify() {
    if (verifyInFlight) return;
    verifyInFlight = true;
    els.btnVerify.disabled = true;
    els.btnVerify.textContent = "核对中…";
    els.verifyResult.innerHTML = '<div class="verify-empty">正在拉取压测回执并比对库内状态（压测记录较多时约需数秒）…</div>';
    try {
      const r = await apiGet("/api/verify");
      renderVerify(r.data);
      if (r.data && r.data.ok) toast("核对通过", "库内状态与压测确认回执一致，容量不变量成立", "ok");
      else if (r.data && r.data.mismatches) toast("核对发现不一致", `${r.data.mismatches.length} 处`, "err");
      else toast("核对未完成", r.data?.reason || `HTTP ${r.status}`, "err");
    } catch (e) {
      els.verifyResult.innerHTML = `<div class="verify-bad"><div class="verify-title">核对请求失败</div><div>${esc(String(e))}</div></div>`;
    } finally {
      verifyInFlight = false;
      els.btnVerify.disabled = false;
      els.btnVerify.textContent = "立即核对";
    }
  }

  /* ---------------- 数据刷新 ---------------- */

  async function refreshStatus() {
    try {
      const r = await apiGet("/api/status");
      if (r.data) renderStatus(r.data);
    } catch (e) {
      els.wbHealth.textContent = "状态获取失败";
      els.wbHealth.className = "badge badge-bad";
    }
  }

  async function refreshVolumes() {
    try {
      const r = await apiGet("/api/volumes?include_deleted=1");
      if (r.data && Array.isArray(r.data.volumes)) {
        VOLUMES = r.data.volumes;
        renderVolumes();
      }
    } catch (e) {
      els.volTbody.innerHTML = `<tr><td colspan="7" class="table-empty">卷列表获取失败：${esc(String(e))}</td></tr>`;
    }
  }

  async function refreshStress() {
    try {
      const r = await apiGet("/api/stress/summary");
      renderStress(r.data);
    } catch (e) {
      renderStress(null);
    }
  }

  /* ---------------- 事件绑定 ---------------- */

  els.createForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const pool = els.createPool.value;
    const size = Number(els.createSize.value);
    if (!pool) { toast("无法建卷", "活动库池列表为空", "err"); return; }
    if (!Number.isInteger(size) || size <= 0) {
      toast("参数错误", "容量必须是正整数 MiB", "err"); return;
    }
    const btn = els.createForm.querySelector("button[type=submit]");
    btn.disabled = true;
    await submitWrite({
      request_id: uid("create"), op: "create", pool, size_mib: size,
    }, `已在 ${pool} 申请 ${size} MiB 卷`);
    btn.disabled = false;
  });

  els.volTbody.addEventListener("click", async (e) => {
    const btn = e.target.closest("button[data-act]");
    if (!btn) return;
    const id = Number(btn.dataset.id);
    const v = findVol(id);
    if (!v) { toast("卷数据已过期", "请刷新列表", "warn"); return; }
    const act = btn.dataset.act;
    if (act === "resize") {
      const input = $(`rsize-${id}`);
      const newSize = Number(input.value);
      if (!Number.isInteger(newSize) || newSize <= 0) {
        toast("参数错误", "新容量必须是正整数 MiB", "err"); return;
      }
      btn.disabled = true;
      await submitWrite({
        request_id: uid("resize"), op: "resize", volume_id: id,
        version: v.version, size_mib: newSize,
      }, `卷 #${id} 调容至 ${newSize} MiB`);
      btn.disabled = false;
    } else if (act === "bind") {
      const input = $(`rhost-${id}`);
      const host = input.value.trim();
      if (!host) { toast("参数错误", "请输入主机名", "err"); return; }
      btn.disabled = true;
      await submitWrite({
        request_id: uid("bind"), op: "bind", volume_id: id,
        version: v.version, host,
      }, `卷 #${id} 绑定主机 ${host}`);
      btn.disabled = false;
    } else if (act === "unbind") {
      btn.disabled = true;
      await submitWrite({
        request_id: uid("unbind"), op: "unbind", volume_id: id, version: v.version,
      }, `卷 #${id} 已解绑`);
      btn.disabled = false;
    } else if (act === "delete") {
      if (!window.confirm(`确认删除卷 #${id}（${v.pool}，${v.size_mib} MiB）？\n仅未绑定卷可删除，删除后容量退回池且不可恢复。`)) return;
      btn.disabled = true;
      await submitWrite({
        request_id: uid("delete"), op: "delete", volume_id: id, version: v.version,
      }, `卷 #${id} 已删除，容量退回 ${v.pool}`);
      btn.disabled = false;
    }
  });

  els.btnSwitchStart.addEventListener("click", async () => {
    if (!window.confirm("将把【旧状态库】的全部状态与请求回执在线迁移到【新状态库】，\n迁移期间写不中断；新库不可达或取消将留用旧库。\n\n确认发起换库？")) return;
    els.btnSwitchStart.disabled = true;
    const r = await apiPost("/api/switch/start", { target: "new" });
    toast(r.data?.ok ? "换库已发起" : "换库发起失败", r.data?.message || `HTTP ${r.status}`,
      r.data?.ok ? "warn" : "err");
    refreshStatus();
  });

  els.btnSwitchCancel.addEventListener("click", async () => {
    const r = await apiPost("/api/switch/cancel", {});
    toast(r.data?.ok ? "取消信号已发送" : "无法取消", r.data?.message,
      r.data?.ok ? "warn" : "err");
    refreshStatus();
  });

  els.btnSwitchRefresh.addEventListener("click", refreshStatus);
  els.btnRefreshVols.addEventListener("click", refreshVolumes);
  els.btnVerify.addEventListener("click", runVerify);
  els.filterPool.addEventListener("change", renderVolumes);
  els.filterDeleted.addEventListener("change", renderVolumes);

  /* ---------------- 启动与轮询 ---------------- */

  async function tick() {
    await Promise.all([refreshStatus(), refreshVolumes(), refreshStress()]);
  }

  tick();
  setInterval(tick, 2000);
  // 换库进行中提高进度刷新频率
  setInterval(() => {
    if (STATUS && STATUS.switch && STATUS.switch.status === "running") refreshStatus();
  }, 800);
})();
