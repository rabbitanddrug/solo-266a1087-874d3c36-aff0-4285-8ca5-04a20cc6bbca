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
    stCpSeq: $("stCpSeq"), stOpenSnaps: $("stOpenSnaps"), stWalDetail: $("stWalDetail"),
    batchId: $("batchId"), batchPreset: $("batchPreset"), btnBatchAdd: $("btnBatchAdd"),
    btnBatchRun: $("btnBatchRun"), btnBatchJsonToggle: $("btnBatchJsonToggle"),
    batchSteps: $("batchSteps"), batchJsonWrap: $("batchJsonWrap"), batchJson: $("batchJson"),
    btnBatchRunJson: $("btnBatchRunJson"), batchResult: $("batchResult"),
    walStats: $("walStats"), btnCheckpoint: $("btnCheckpoint"), btnWalRefresh: $("btnWalRefresh"),
    btnSnapOpen: $("btnSnapOpen"), snapId: $("snapId"), snapLimit: $("snapLimit"),
    btnSnapLoad: $("btnSnapLoad"), btnSnapFirst: $("btnSnapFirst"),
    btnSnapNext: $("btnSnapNext"), btnSnapClose: $("btnSnapClose"),
    snapMeta: $("snapMeta"), snapTbody: $("snapTbody"), snapPageMeta: $("snapPageMeta"),
  };

  let STATUS = null;
  let VOLUMES = [];
  let stressSummary = null;
  let lastSwitchStatus = "idle";
  let verifyInFlight = false;
  let uiCounter = 0;

  // 批事务构建器模型：每步一个对象；字段值为数字/字符串，或 {refStep, field} 引用
  let batchModel = [];
  let lastBatchBody = null;
  // 读快照游标分页状态
  let snapState = { id: null, seq: null, cursor: 0, nextCursor: 0, hasMore: false };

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
    renderWal(adb.wal || null);
  }

  /* ---------------- WAL / 读快照统计 ---------------- */

  function fmtBytes(n) {
    n = Number(n) || 0;
    if (n < 1024) return `${n} B`;
    if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`;
    return `${(n / 1024 / 1024).toFixed(2)} MiB`;
  }

  function renderWal(wal) {
    if (!wal) {
      els.stCpSeq.textContent = "—";
      els.stOpenSnaps.textContent = "—";
      els.stWalDetail.textContent = "WAL 统计不可用（活动库不可达？）";
      els.walStats.innerHTML = '<div class="wal-cell wal-empty">活动库 WAL 统计暂不可用</div>';
      return;
    }
    els.stCpSeq.textContent = wal.checkpoint_seq ?? 0;
    els.stOpenSnaps.textContent = wal.open_snapshots ?? 0;
    els.stWalDetail.textContent =
      `WAL ${wal.wal_entries ?? 0} 条 / ${fmtBytes(wal.wal_bytes)} · seq ${wal.seq ?? "—"} · 快照号计数 ${wal.snapshot_counter ?? 0}`;
    els.walStats.innerHTML = `
      <div class="wal-cell"><div class="n">${wal.checkpoint_seq ?? 0}</div><div class="k">检查点序号</div></div>
      <div class="wal-cell"><div class="n">${wal.open_snapshots ?? 0}</div><div class="k">未关读快照数</div></div>
      <div class="wal-cell"><div class="n">${wal.wal_entries ?? 0}</div><div class="k">WAL 条数</div></div>
      <div class="wal-cell"><div class="n">${fmtBytes(wal.wal_bytes)}</div><div class="k">WAL 字节</div></div>
      <div class="wal-cell"><div class="n">${wal.seq ?? 0}</div><div class="k">当前 seq</div></div>`;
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
      `重送一致 ${st.resend_ok ?? 0}/${st.resend_sent ?? 0} · 冲突探测 ${st.conflict_expected ?? 0}/${st.conflict_probes ?? 0}<br>` +
      `批事务成功 <b style="color:#86efac">${st.batch_ok ?? 0}</b>/${st.batch_sent ?? 0} · ` +
      `原子失败批 ${st.batch_reject ?? 0} · 批重送一致 ${st.batch_resend_ok ?? 0}/${st.batch_resend_sent ?? 0} · ` +
      `批改参冲突 ${st.batch_conflict_expected ?? 0}/${st.batch_conflict_probes ?? 0}`;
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
         改参冲突探测 ${c.conflict_probes_ok}/${c.conflict_probes} 符合预期<br>
         批事务：成功批回执匹配 <b>${c.batch_matched ?? 0}</b> 条（其中批重送 ${c.batch_resend_matched ?? 0}）·
         原子失败批步号/原因形状合格 <b>${c.batch_rejects ?? 0}</b> 条 ·
         批改参冲突 ${c.batch_conflict_ok ?? 0}/${c.batch_conflict_probes ?? 0} 符合预期</div></div>`
      : `<div class="verify-bad"><div class="verify-title">❌ 发现 ${res.mismatches.length} 处不一致</div></div>`;

    html += `<div class="count-grid">
      <div class="count-cell"><div class="n">${c.db_requests ?? "—"}</div><div class="k">库内请求号/批号日志</div></div>
      <div class="count-cell"><div class="n">${c.receipts_matched ?? 0}</div><div class="k">单步回执逐字段匹配</div></div>
      <div class="count-cell"><div class="n">${c.batch_matched ?? 0}</div><div class="k">批事务回执逐字段匹配</div></div>
      <div class="count-cell"><div class="n">${inv.live_volumes ?? 0} / ${inv.deleted_volumes ?? 0}</div><div class="k">未删 / 已删卷</div></div>
      <div class="count-cell"><div class="n" style="color:${inv.volume_id_check_ok ? "#86efac" : "#fca5a5"}">${inv.volume_id_check_ok ? "连续唯一" : "异常"}</div><div class="k">卷号 1..${inv.next_volume_id ? inv.next_volume_id - 1 : "?"} 不重不复用</div></div>
      <div class="count-cell"><div class="n" style="color:${c.stress_transport_errors === 0 ? "#86efac" : "#fca5a5"}">${c.stress_transport_errors ?? 0}</div><div class="k">压测传输最终失败</div></div>
      <div class="count-cell"><div class="n" style="color:${c.stress_server_errors === 0 ? "#86efac" : "#fca5a5"}">${c.stress_server_errors ?? 0}</div><div class="k">压测 5xx 错误</div></div>
      <div class="count-cell"><div class="n">${c.batch_rejects ?? 0}</div><div class="k">原子失败批（已回滚）</div></div>
      <div class="count-cell"><div class="n">${c.batch_conflict_ok ?? 0}/${c.batch_conflict_probes ?? 0}</div><div class="k">批改参冲突符合预期</div></div>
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
      重送不一致 ${stressStats.resend_mismatch ?? 0} · 冲突探测 ${stressStats.conflict_expected ?? 0}/${stressStats.conflict_probes ?? 0} ·
      批事务 ${stressStats.batch_ok ?? 0}/${stressStats.batch_sent ?? 0} 成功 · 批重送 ${stressStats.batch_resend_ok ?? 0}/${stressStats.batch_resend_sent ?? 0} ·
      批改参冲突 ${stressStats.batch_conflict_expected ?? 0}/${stressStats.batch_conflict_probes ?? 0}</div>`;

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

  /* ---------------- 多卷批事务构建器 ---------------- */

  const FIELD_LABELS = { volume_id: "卷号", version: "版号", size_mib: "容量 MiB", host: "主机" };
  const NUMERIC_FIELDS = ["size", "volume_id", "version"];

  function defaultBatchStep(op) {
    const pool = (STATUS && STATUS.pools && STATUS.pools.length)
      ? STATUS.pools[0].id : "pool-ssd";
    if (op === "create") return { op: "create", pool, size: "128" };
    if (op === "resize") return { op: "resize", size: "64", volume_id: "", version: "1", volume_ref: null, version_ref: null };
    if (op === "bind") return { op: "bind", host: `host-${Date.now().toString(36)}`, volume_id: "", version: "1", volume_ref: null, version_ref: null };
    if (op === "unbind") return { op: "unbind", volume_id: "", version: "1", volume_ref: null, version_ref: null };
    return { op: "delete", volume_id: "", version: "1", volume_ref: null, version_ref: null };
  }

  function presetModel(name) {
    const pools = (STATUS && STATUS.pools) || [];
    const poolA = pools[0]?.id || "pool-ssd";
    const poolB = pools[1]?.id || poolA;
    const live = VOLUMES.filter((v) => !v.deleted);
    const firstUnbound = live.find((v) => !v.host) || live[0];
    if (name === "lifecycle") {
      return [
        { op: "create", pool: poolA, size: "128" },
        { op: "resize", size: "64", volume_id: "", version: "", volume_ref: 0, version_ref: 0 },
        { op: "bind", host: `batch-host-${uiCounter}`, volume_id: "", version: "", volume_ref: 0, version_ref: 1 },
        { op: "unbind", volume_id: "", version: "", volume_ref: 0, version_ref: 2 },
        { op: "delete", volume_id: "", version: "", volume_ref: 0, version_ref: 3 },
      ];
    }
    if (name === "switch") {
      // 优先用当前列表里跨池的两块已存在卷做主机切换；否则用批内两池建卷再切换
      const byPool = {};
      live.forEach((v) => { (byPool[v.pool] ||= []).push(v); });
      const picked = [];
      Object.values(byPool).forEach((arr) => { if (picked.length < 2) picked.push(arr[0]); });
      while (picked.length < 2 && live.length) picked.push(live[picked.length]);
      if (picked.length >= 2) {
        const steps = [];
        picked.slice(0, 2).forEach((v) => {
          if (v.host) {
            steps.push({ op: "unbind", volume_id: String(v.id), version: String(v.version), volume_ref: null, version_ref: null });
            steps.push({ op: "bind", host: `switch-host-${uiCounter}`, volume_id: String(v.id), version: String(v.version + 1), volume_ref: null, version_ref: null });
          } else {
            steps.push({ op: "bind", host: `switch-host-${uiCounter}`, volume_id: String(v.id), version: String(v.version), volume_ref: null, version_ref: null });
          }
        });
        return steps;
      }
      return [
        { op: "create", pool: poolA, size: "64" },
        { op: "create", pool: poolB, size: "64" },
        { op: "bind", host: `switch-host-${uiCounter}`, volume_id: "", version: "", volume_ref: 0, version_ref: 0 },
        { op: "bind", host: `switch-host-${uiCounter}`, volume_id: "", version: "", volume_ref: 1, version_ref: 1 },
      ];
    }
    if (name === "handoff") {
      if (firstUnbound && !firstUnbound.host) {
        return [
          { op: "delete", volume_id: String(firstUnbound.id), version: String(firstUnbound.version), volume_ref: null, version_ref: null },
          { op: "create", pool: firstUnbound.pool, size: String(firstUnbound.size_mib) },
        ];
      }
      // 批内自包含：先建 256，再删（释放 256），再同池重建 256
      return [
        { op: "create", pool: poolA, size: "256" },
        { op: "delete", volume_id: "", version: "", volume_ref: 0, version_ref: 0 },
        { op: "create", pool: poolA, size: "256" },
      ];
    }
    if (name === "atomicfail") {
      const biggest = pools.slice().sort((a, b) => (b.free_mib || 0) - (a.free_mib || 0))[0];
      return [
        { op: "create", pool: biggest?.id || poolA, size: "64" },
        { op: "create", pool: biggest?.id || poolA, size: "999999" },
      ];
    }
    return [defaultBatchStep("create")];
  }

  function refOptions(field, stepIndex) {
    let html = '<option value="">手填数值</option>';
    for (let j = 0; j < stepIndex; j += 1) {
      html += `<option value="${j}">↩ 引用第 ${j + 1} 步回执的 ${FIELD_LABELS[field] || field}</option>`;
    }
    return html;
  }

  function fieldCell(i, m, field) {
    const refKey = `${field}_ref`;
    const refStep = m[refKey] != null ? m[refKey] : null;
    const val = m[field] === undefined || m[field] === null ? "" : m[field];
    const disabled = refStep != null ? "disabled" : "";
    return `<div class="bf-field">
      <span class="bf-label">${FIELD_LABELS[field] || field}</span>
      <input class="mini bf-input" data-i="${i}" data-f="${field}" type="number" min="1" step="1"
             value="${esc(val)}" ${disabled} placeholder="正整数">
      <select class="bf-ref" data-i="${i}" data-rf="${refKey}" title="承接前步回执字段">
        ${refOptions(field, i).replace(`value="${refStep}"`, `value="${refStep}" selected`)}
      </select>
    </div>`;
  }

  function renderBatchSteps() {
    if (!batchModel.length) batchModel = [defaultBatchStep("create")];
    const poolOptions = (STATUS?.pools || []).map((p) =>
      `<option value="${esc(p.id)}"${p.id === batchModel[0]?.pool ? " selected" : ""}>${esc(p.id)}（余 ${p.free_mib} MiB）</option>`).join("")
      || ['pool-ssd', 'pool-hdd', 'pool-nvme'].map((p) => `<option value="${p}">${p}</option>`).join("");
    els.batchSteps.innerHTML = batchModel.map((m, i) => {
      let fields = "";
      if (m.op === "create") {
        fields = `<div class="bf-field"><span class="bf-label">存储池</span>
          <select class="sel bf-pool" data-i="${i}">${(STATUS?.pools || []).map((p) =>
            `<option value="${esc(p.id)}"${p.id === m.pool ? " selected" : ""}>${esc(p.id)}（总额 ${p.total_mib} / 余 ${p.free_mib}）</option>`).join("")
            || ['pool-ssd', 'pool-hdd', 'pool-nvme'].map((p) => `<option value="${p}"${p === m.pool ? " selected" : ""}>${p}</option>`).join("")}
          </select></div>`
          + fieldCell(i, m, "size");
      } else {
        fields = fieldCell(i, m, "volume_id") + fieldCell(i, m, "version");
        if (m.op === "resize") fields += fieldCell(i, m, "size");
        if (m.op === "bind") {
          fields += `<div class="bf-field"><span class="bf-label">主机名</span>
            <input class="mini bf-input" data-i="${i}" data-f="host" type="text" maxlength="64" value="${esc(m.host || "")}" placeholder="host-xxx"></div>`;
        }
      }
      const opOptions = ["create", "resize", "bind", "unbind", "delete"].map((op) =>
        `<option value="${op}"${m.op === op ? " selected" : ""}>${op}</option>`).join("");
      return `<div class="batch-row" data-row="${i}">
        <div class="batch-row-head">
          <span class="batch-step-no">步骤 ${i + 1}</span>
          <select class="sel bf-op" data-i="${i}">${opOptions}</select>
          <button class="btn btn-sm btn-danger-sm" type="button" data-remove="${i}" ${batchModel.length <= 1 ? "disabled" : ""}>删除该步</button>
        </div>
        <div class="batch-row-fields">${fields}</div>
      </div>`;
    }).join("");
    // 让 create 行的池下拉选中当前模型值（上方模板已按行处理，这里无需额外动作）
    void poolOptions;
  }

  function stepBodyFromModel(m) {
    const b = { op: m.op };
    if (m.op === "create") {
      b.pool = m.pool;
      b.size_mib = Number(m.size);
      if (!Number.isInteger(b.size_mib) || b.size_mib <= 0) throw new Error("建卷容量必须是正整数");
      if (!b.pool) throw new Error("请选择存储池");
      return b;
    }
    const vidRef = m.volume_ref != null ? m.volume_ref : null;
    const verRef = m.version_ref != null ? m.version_ref : null;
    if (vidRef != null) b.volume_id = { $ref: `${vidRef}.volume_id` };
    else {
      b.volume_id = Number(m.volume_id);
      if (!Number.isInteger(b.volume_id) || b.volume_id <= 0) throw new Error("卷号必须是正整数，或选择引用前步卷号");
    }
    if (verRef != null) b.version = { $ref: `${verRef}.version` };
    else {
      b.version = Number(m.version);
      if (!Number.isInteger(b.version) || b.version <= 0) throw new Error("版号必须是正整数，或选择引用前步版号");
    }
    if (m.op === "resize") {
      b.size_mib = Number(m.size);
      if (!Number.isInteger(b.size_mib) || b.size_mib <= 0) throw new Error("调容目标必须是正整数");
    }
    if (m.op === "bind") {
      b.host = (m.host || "").trim();
      if (!b.host) throw new Error("绑定主机名不能为空");
    }
    return b;
  }

  function buildBatchBodyFromModel() {
    const steps = batchModel.map(stepBodyFromModel);
    const bid = els.batchId.value.trim() || uid("batch");
    els.batchId.value = bid;
    return { request_id: bid, op: "batch", steps };
  }

  function batchStepSummary(rc) {
    const parts = [];
    if (rc.volume_id != null) parts.push(`卷#${rc.volume_id}`);
    if (rc.version != null) parts.push(`版号v${rc.version}`);
    if (rc.pool) parts.push(rc.pool);
    if (rc.size_mib != null) parts.push(`${rc.size_mib}MiB`);
    if (rc.host !== undefined) parts.push(rc.host ? `主机 ${esc(rc.host)}` : "未绑定");
    if (rc.deleted) parts.push(`已删除退回 ${rc.freed_mib || "?"} MiB`);
    return parts.join(" · ");
  }

  function renderBatchResult(r, body) {
    const d = r.data || {};
    if (r.status >= 200 && r.status < 300 && d.ok) {
      const rc = d.receipt || {};
      const steps = rc.steps || [];
      const rows = steps.map((s) =>
        `<li><span class="batch-step-tag">#${s.step}</span> <code>${esc(s.op)}</code> → ${batchStepSummary(s.receipt || {})}</li>`).join("");
      els.batchResult.innerHTML = `<div class="batch-ok">
        <div class="batch-result-title">✅ 批事务 ${esc(body.request_id)} 全部 ${rc.step_count || steps.length} 步成功，已作为单笔 WAL 条目落盘</div>
        <ul class="batch-receipts">${rows}</ul>
        <div class="btn-row">
          <button class="btn btn-sm btn-ghost" type="button" data-batch-action="resend">原样重发同批号（验幂等返各步回执）</button>
          <button class="btn btn-sm btn-warn" type="button" data-batch-action="conflict">同批号改参重发（验 REQUEST_CONFLICT）</button>
        </div>
        <details class="detail"><summary>查看完整批回执 JSON</summary><pre>${esc(JSON.stringify(d, null, 2))}</pre></details>
      </div>`;
      toast("批事务全部成功", `${body.request_id} · ${rc.step_count || steps.length} 步各有回执`, "ok");
    } else {
      const err = d.error || {};
      const stepNo = d.step ?? d.failed_step?.step ?? "?";
      const stepOp = d.failed_step?.op || "";
      els.batchResult.innerHTML = `<div class="batch-bad">
        <div class="batch-result-title">❌ 批事务在第 <b>${esc(String(stepNo))}</b> 步${stepOp ? `（${esc(stepOp)}）` : ""}失败，整批已回滚</div>
        <div class="batch-err-line"><code>${esc(err.code || r.status)}</code>：${esc(err.message || "请求失败")}</div>
        <div class="hint-inline">权威卷号 / 版号 / 池容量均未改变；该批号未登记、WAL 未追加。可修正后用新批号重跑。</div>
        <div class="btn-row" style="margin-top:8px">
          <button class="btn btn-sm btn-ghost" type="button" data-batch-action="resend">用原批体原样重发（重新执行）</button>
        </div>
        <details class="detail"><summary>查看失败响应 JSON</summary><pre>${esc(JSON.stringify(d, null, 2))}</pre></details>
      </div>`;
      toast(`批事务第 ${stepNo} 步失败：${err.code || r.status}`, err.message || "", "err");
    }
  }

  async function executeBatchBody(body) {
    lastBatchBody = body;
    els.batchResult.innerHTML = '<div class="batch-pending">批事务按序执行中（全过才落盘）…</div>';
    let r;
    try {
      r = await apiPost("/api/batch", body);
    } catch (e) {
      els.batchResult.innerHTML = `<div class="batch-bad"><div class="batch-result-title">批事务请求发送失败</div><div>${esc(String(e))}</div></div>`;
      return null;
    }
    renderBatchResult(r, body);
    refreshVolumes();
    refreshStatus();
    return r;
  }

  // 构建器事件委托
  els.batchSteps.addEventListener("input", (e) => {
    const inp = e.target.closest("input[data-f]");
    if (!inp) return;
    const i = Number(inp.dataset.i);
    batchModel[i][inp.dataset.f] = inp.value;
  });
  els.batchSteps.addEventListener("change", (e) => {
    const opSel = e.target.closest("select.bf-op");
    if (opSel) {
      const i = Number(opSel.dataset.i);
      const next = defaultBatchStep(opSel.value);
      // 保留已填的池/主机等可迁移字段
      next.pool = batchModel[i].pool || next.pool;
      next.host = batchModel[i].host || next.host;
      batchModel[i] = next;
      renderBatchSteps();
      return;
    }
    const poolSel = e.target.closest("select.bf-pool");
    if (poolSel) {
      batchModel[Number(poolSel.dataset.i)].pool = poolSel.value;
      return;
    }
    const refSel = e.target.closest("select.bf-ref");
    if (refSel) {
      const i = Number(refSel.dataset.i);
      const key = refSel.dataset.rf;
      batchModel[i][key] = refSel.value === "" ? null : Number(refSel.value);
      const field = key.replace("_ref", "");
      const manual = els.batchSteps.querySelector(
        `input[data-i="${i}"][data-f="${field}"]`);
      if (manual) manual.disabled = batchModel[i][key] != null;
    }
  });
  els.batchSteps.addEventListener("click", (e) => {
    const btn = e.target.closest("button[data-remove]");
    if (!btn) return;
    const i = Number(btn.dataset.remove);
    if (batchModel.length <= 1) return;
    batchModel.splice(i, 1);
    renderBatchSteps();
  });

  els.btnBatchAdd.addEventListener("click", () => {
    batchModel.push(defaultBatchStep("create"));
    renderBatchSteps();
  });
  els.batchPreset.addEventListener("change", () => {
    const name = els.batchPreset.value;
    if (!name) return;
    batchModel = presetModel(name);
    els.batchId.value = "";
    renderBatchSteps();
    els.batchResult.innerHTML = "";
  });
  els.btnBatchJsonToggle.addEventListener("click", () => {
    const wrap = els.batchJsonWrap;
    wrap.hidden = !wrap.hidden;
    if (!wrap.hidden && !els.batchJson.value.trim()) {
      try {
        els.batchJson.value = JSON.stringify(buildBatchBodyFromModel(), null, 2);
      } catch (e) {
        els.batchJson.value = JSON.stringify({ request_id: uid("batch"), steps: presetModel("lifecycle")
          .map((m) => m.op === "create" ? { op: "create", pool: m.pool, size_mib: Number(m.size) } : m) }, null, 2);
      }
    }
  });
  els.btnBatchRun.addEventListener("click", async () => {
    let body;
    try {
      body = buildBatchBodyFromModel();
    } catch (e) {
      toast("批事务参数不完整", String(e.message || e), "err");
      return;
    }
    els.btnBatchRun.disabled = true;
    try { await executeBatchBody(body); } finally { els.btnBatchRun.disabled = false; }
  });
  els.btnBatchRunJson.addEventListener("click", async () => {
    let body;
    try {
      body = JSON.parse(els.batchJson.value);
      if (!body || typeof body !== "object" || !Array.isArray(body.steps)) throw new Error("JSON 必须是含 steps 数组的对象");
      if (!body.request_id) body.request_id = uid("batch");
    } catch (e) {
      toast("批 JSON 解析失败", String(e.message || e), "err");
      return;
    }
    await executeBatchBody(body);
  });
  els.batchResult.addEventListener("click", async (e) => {
    const btn = e.target.closest("button[data-batch-action]");
    if (!btn || !lastBatchBody) return;
    const action = btn.dataset.batchAction;
    if (action === "resend") {
      await executeBatchBody(JSON.parse(JSON.stringify(lastBatchBody)));
    } else if (action === "conflict") {
      const mutated = JSON.parse(JSON.stringify(lastBatchBody));
      if (mutated.steps && mutated.steps.length) {
        mutated.steps[0] = mutated.steps[0] || {};
        mutated.steps[0]["_conflict_probe"] = Date.now() % 100000;
      }
      const r = await apiPost("/api/batch", mutated);
      const d = r.data || {};
      const code = d.error?.code;
      if (r.status === 409 && code === "REQUEST_CONFLICT") {
        toast("批改参冲突符合预期", `批号 ${mutated.request_id} 首次回执未被覆盖`, "ok");
      } else {
        toast("批冲突探测异常", `status=${r.status} code=${code || "—"}`, "err");
      }
      refreshStatus();
    }
  });

  /* ---------------- 读快照 / WAL 检查点 ---------------- */

  async function refreshWal() {
    try {
      const r = await apiGet("/api/admin/wal");
      if (r.data && r.data.ok) renderWal(r.data);
      else toast("WAL 统计获取失败", r.data?.error?.message || `HTTP ${r.status}`, "err");
    } catch (e) {
      toast("WAL 统计请求失败", String(e), "err");
    }
  }

  function renderSnapRows(vols) {
    if (!vols.length) {
      els.snapTbody.innerHTML = '<tr><td colspan="6" class="table-empty">该游标页没有卷记录</td></tr>';
      return;
    }
    els.snapTbody.innerHTML = vols.map((v) => {
      const statusTag = v.deleted
        ? '<span class="tag tag-deleted">已删除（定格墓碑）</span>'
        : v.host ? `<span class="tag tag-bound">已绑定 ${esc(v.host)}</span>`
          : '<span class="tag tag-free">未绑定</span>';
      return `<tr class="${v.deleted ? "row-deleted" : ""}">
        <td><span class="vid-cell">#${v.id}</span></td>
        <td>${esc(v.pool)}</td>
        <td>${v.size_mib} MiB</td>
        <td><span class="ver-cell">v${v.version}</span></td>
        <td>${v.host ? `<span class="host-cell">${esc(v.host)}</span>` : '<span style="color:var(--muted)">—</span>'}</td>
        <td>${statusTag}</td>
      </tr>`;
    }).join("");
  }

  async function loadSnapPage(cursor) {
    const id = Number(els.snapId.value);
    if (!Number.isInteger(id) || id <= 0) { toast("请先打开或填写快照号", ""); return; }
    const limit = Math.max(1, Math.min(2000, Number(els.snapLimit.value) || 20));
    els.snapTbody.innerHTML = '<tr><td colspan="6" class="table-empty">正在读取定格快照页…</td></tr>';
    try {
      const r = await apiGet(`/api/snapshots/${id}/volumes?cursor=${cursor}&limit=${limit}`);
      const d = r.data || {};
      if (r.status !== 200 || !d.ok) {
        els.snapTbody.innerHTML = `<tr><td colspan="6" class="table-empty">${esc(d.error?.code || `HTTP ${r.status}`)}：${esc(d.error?.message || "快照读取失败（可能已关闭）")}</td></tr>`;
        els.snapMeta.textContent = "";
        els.snapPageMeta.textContent = "";
        snapState.id = null;
        return;
      }
      snapState = { id, seq: d.seq, cursor: d.cursor, nextCursor: d.next_cursor, hasMore: d.has_more };
      els.snapMeta.innerHTML = `快照 <b>#${id}</b> · 定格序号 <b>seq=${d.seq}</b> · 快照内卷记录 ${d.total_volumes} 条（含当时墓碑）· 游标 ${d.cursor} → ${d.next_cursor}`;
      renderSnapRows(d.volumes || []);
      els.snapPageMeta.textContent = d.has_more
        ? `本页 ${(d.volumes || []).length} 条且还有更多；点“下一页”继续（下一页 cursor=${d.next_cursor}）`
        : `本页 ${(d.volumes || []).length} 条，已按卷号游标到达末尾`;
    } catch (e) {
      els.snapTbody.innerHTML = `<tr><td colspan="6" class="table-empty">快照查询失败：${esc(String(e))}</td></tr>`;
    }
  }

  els.btnSnapOpen.addEventListener("click", async () => {
    els.btnSnapOpen.disabled = true;
    try {
      const r = await apiPost("/api/snapshots/open", {});
      const d = r.data || {};
      if (r.status === 200 && d.ok) {
        const id = d.snapshot_id ?? d.id ?? d.snapshot?.id;
        els.snapId.value = id;
        toast("读快照已打开", `快照号 #${id} 定格 seq=${d.seq ?? d.snapshot?.seq}；此后并发写与截断不影响它`, "ok");
        await loadSnapPage(0);
        refreshStatus();
      } else {
        toast("打开快照失败", d.error?.message || `HTTP ${r.status}`, "err");
      }
    } catch (e) {
      toast("打开快照请求失败", String(e), "err");
    } finally {
      els.btnSnapOpen.disabled = false;
    }
  });
  els.btnSnapLoad.addEventListener("click", () => loadSnapPage(0));
  els.btnSnapFirst.addEventListener("click", () => loadSnapPage(0));
  els.btnSnapNext.addEventListener("click", () => {
    if (snapState.id == null) { toast("请先打开或查询快照", ""); return; }
    loadSnapPage(snapState.hasMore ? snapState.nextCursor : snapState.nextCursor);
  });
  els.btnSnapClose.addEventListener("click", async () => {
    const id = Number(els.snapId.value);
    if (!Number.isInteger(id) || id <= 0) { toast("请填写要关闭的快照号", ""); return; }
    if (!window.confirm(`确认关闭读快照 #${id}？关闭后该快照的游标读取将被拒绝。`)) return;
    const r = await apiPost(`/api/snapshots/${id}/close`, {});
    const d = r.data || {};
    if (r.status === 200 && d.ok) {
      toast("快照已关闭", `#${id} 此后拒读（换库迁移到新库的快照同样可在此关闭）`, "ok");
      els.snapTbody.innerHTML = '<tr><td colspan="6" class="table-empty">快照已关闭，读取将被拒绝</td></tr>';
      els.snapMeta.textContent = "";
      els.snapPageMeta.textContent = "";
      snapState = { id: null, seq: null, cursor: 0, nextCursor: 0, hasMore: false };
      refreshStatus();
    } else {
      toast("关闭快照失败", d.error?.message || `HTTP ${r.status}`, "err");
    }
  });
  els.btnWalRefresh.addEventListener("click", refreshWal);
  els.btnCheckpoint.addEventListener("click", async () => {
    if (!window.confirm("执行检查点：把完整状态原子写入 checkpoint.json，并把旧 WAL 截断为 0 条/0 字节。\n若存在未关读快照，状态库会拒绝（需先关闭全部快照）。\n\n确认执行？")) return;
    els.btnCheckpoint.disabled = true;
    try {
      const r = await apiPost("/api/admin/checkpoint", {});
      const d = r.data || {};
      if (r.status === 200 && d.ok) {
        const cp = d.checkpoint || {};
        toast("检查点完成", `检查点序号 ${cp.checkpoint_seq} · WAL ${cp.wal_entries} 条 / ${cp.wal_bytes} 字节 · 未关快照 ${cp.open_snapshots}`, "ok");
        renderWal(cp);
        refreshStatus();
      } else if (r.status === 409 && d.error?.code === "SNAPSHOTS_OPEN") {
        toast("检查点被拒绝：仍有未关快照", d.error.message || "", "warn");
        if (d.wal) renderWal(d.wal);
        refreshStatus();
      } else {
        toast("检查点失败", d.error?.message || `HTTP ${r.status}`, "err");
      }
    } catch (e) {
      toast("检查点请求失败", String(e), "err");
    } finally {
      els.btnCheckpoint.disabled = false;
    }
  });

  renderBatchSteps();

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
