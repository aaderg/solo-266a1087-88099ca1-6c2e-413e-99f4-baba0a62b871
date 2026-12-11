/* Streaming load generator + live read-only diagnostics.
 *
 * Every upload is a real streaming PUT built on fetch() with a ReadableStream
 * body.  A "slow" stream is a custom stream whose controller we hold on to, so
 * it can be paused, resumed, disconnected, or fed a single extra chunk by hand.
 */
(() => {
  "use strict";

  const $ = (sel) => document.querySelector(sel);
  const tbody = (sel) => $(sel).querySelector("tbody");

  let lastStatus = null;
  let loadSeq = 0;

  // ------------------------------------------------------------- helpers
  const fmtBytes = (n) => {
    if (n === null || n === undefined) return "–";
    n = Number(n);
    if (!isFinite(n)) return "–";
    if (n < 1024) return `${n} B`;
    const units = ["KiB", "MiB", "GiB", "TiB"];
    let v = n / 1024, i = 0;
    while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
    return `${v.toFixed(v >= 100 ? 0 : 1)} ${units[i]} (${n} B)`;
  };
  const fmtMs = (ms) => {
    if (ms === null || ms === undefined) return "–";
    ms = Math.max(0, Math.round(ms));
    if (ms < 1000) return `${ms} ms`;
    if (ms < 60000) return `${(ms / 1000).toFixed(1)} s`;
    return `${Math.floor(ms / 60000)}m ${Math.floor((ms % 60000) / 1000)}s`;
  };
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => (
    { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  const note = (el, text, bad = false) => {
    el.textContent = text;
    el.style.color = bad ? "var(--bad)" : "";
  };

  async function sha256Hex(bytes) {
    const digest = await crypto.subtle.digest("SHA-256", bytes);
    return [...new Uint8Array(digest)].map((b) => b.toString(16).padStart(2, "0")).join("");
  }
  const randomBytes = (n) => {
    const out = new Uint8Array(n);
    for (let off = 0; off < n; off += 65536) {
      crypto.getRandomValues(out.subarray(off, Math.min(n, off + 65536)));
    }
    return out;
  };
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

  // ------------------------------------------------------------------ put
  /**
   * Stream `total` bytes from `source`. `source.next()` resolves to the next
   * Uint8Array (or null at end). Resolves with {seq} or throws.
   */
  async function streamUpload(total, sha, source, label) {
    const body = new ReadableStream({
      async pull(controller) {
        try {
          const piece = await source.next();
          if (piece === null) { controller.close(); return; }
          controller.enqueue(piece);
        } catch (err) {
          controller.error(err);
        }
      },
      cancel() { source.cancel && source.cancel(); },
    });
    const res = await fetch("/api/chunks", {
      method: "PUT",
      headers: {
        "X-Chunk-Length": String(total),
        "X-Chunk-SHA256": sha,
        "X-Request-Label": label,
      },
      body,
      duplex: "half",
    });
    let data = {};
    try { data = await res.json(); } catch { /* empty body */ }
    if (!res.ok) {
      const err = new Error(data.error || `HTTP ${res.status}`);
      err.status = res.status;
      throw err;
    }
    return data;
  }

  // A rate-limited byte source over a fixed payload.
  function pacedSource(payload, rate, chunkSize) {
    let off = 0;
    const size = chunkSize || 32768;
    return {
      async next() {
        if (off >= payload.length) return null;
        if (rate > 0) await sleep((Math.min(size, payload.length - off) / rate) * 1000);
        const piece = payload.subarray(off, Math.min(payload.length, off + size));
        off = piece.length + off;
        return piece;
      },
      get sent() { return off; },
    };
  }

  // ----------------------------------------------------------------- load
  const loads = new Map(); // local id -> {type,total,sent,state,seq,error,...}

  async function runLoad() {
    const fastN = parseInt($("#load-fast").value, 10) || 0;
    const fastSize = parseInt($("#load-fast-size").value, 10) || 1;
    const slowN = parseInt($("#load-slow").value, 10) || 0;
    const slowSize = parseInt($("#load-slow-size").value, 10) || 1;
    const slowRate = parseInt($("#load-slow-rate").value, 10) || 1;
    const fastRate = parseInt($("#load-fast-rate").value, 10) || 0;
    note($("#load-note"), `已提交 ${fastN} 个快请求与 ${slowN} 条慢流`);

    // Slow streams are started first so they occupy slots/batches.
    const slowJobs = [];
    for (let i = 0; i < slowN; i++) slowJobs.push(startSlowStream(slowSize, slowRate));
    const fastJobs = [];
    for (let i = 0; i < fastN; i++) {
      fastJobs.push(startFastUpload(fastSize, fastRate));
    }
    // Fire and forget; the table tracks progress.
    return Promise.allSettled([...slowJobs, ...fastJobs]);
  }

  async function startFastUpload(size, rate) {
    const id = `F${++loadSeq}`;
    const entry = { id, type: "快", total: size, sent: 0, state: "准备", seq: null, error: "" };
    loads.set(id, entry);
    renderLoads();
    try {
      const payload = randomBytes(size);
      entry.state = "计算摘要"; renderLoads();
      const sha = await sha256Hex(payload);
      const src = pacedSource(payload, rate, 65536);
      entry.state = "上传"; renderLoads();
      const timer = setInterval(() => { entry.sent = src.sent; renderLoads(); }, 150);
      try {
        const data = await streamUpload(size, sha, src, id);
        entry.seq = data.seq;
        entry.state = "已回执";
      } finally {
        clearInterval(timer);
        entry.sent = size;
        renderLoads();
      }
    } catch (err) {
      entry.state = "失败";
      entry.error = `${err.status ? err.status + " " : ""}${err.message}`;
      renderLoads();
    }
  }

  /**
   * A manually driven slow stream. The fetch is issued right away with a
   * ReadableStream whose controller stays here, so upload progress is fully
   * under UI control: paused streams have already opened their request and
   * occupy a slot, which is what makes them block a legacy batch.
   */
  function startSlowStream(total, rate) {
    const id = `S${++loadSeq}`;
    const payload = randomBytes(total);
    const entry = {
      id, type: "慢", total, sent: 0, state: "计算摘要", seq: null, error: "",
      mode: "paused", payload, sha: null, controller: null, aborted: false,
    };
    loads.set(id, entry);
    renderLoads();
    return sha256Hex(payload).then((sha) => {
      entry.sha = sha;
      const started = launchSlow(entry, rate);
      entry.state = "已暂停";
      renderLoads();
      return started;
    }).catch((err) => {
      entry.state = "失败";
      entry.error = err.message;
      renderLoads();
    });
  }

  function launchSlow(entry, rate) {
    const id = entry.id;
    let off = 0;

    const stream = new ReadableStream({
      start(controller) { entry.controller = controller; },
      async pull(controller) {
        if (entry.aborted) { try { controller.error(new Error("aborted")); } catch {} return; }
        if (entry.mode === "paused") {
          await waitForResume(entry);
          if (entry.aborted) { try { controller.error(new Error("aborted")); } catch {} return; }
        }
        if (off >= entry.payload.length) { controller.close(); return; }
        if (rate > 0) await sleep((Math.min(32768, entry.payload.length - off) / rate) * 1000);
        if (entry.aborted) { try { controller.error(new Error("disconnected")); } catch {} return; }
        const piece = entry.payload.subarray(off, Math.min(entry.payload.length, off + 32768));
        off += piece.length;
        entry.sent = off;
        renderLoads();
        try { controller.enqueue(piece); } catch { /* stream already gone */ }
      },
      cancel() { entry.aborted = true; },
    });

    return streamUpload(entry.total, entry.sha, wrapStream(entry, stream), id).then(
      (data) => {
        entry.seq = data.seq;
        entry.state = "已回执";
        entry.mode = "done";
        renderLoads();
      },
      (err) => {
        if (entry.aborted) {
          entry.state = entry.state === "已断开" ? "已断开" : "已中止";
        } else {
          entry.state = "失败";
          entry.error = `${err.status ? err.status + " " : ""}${err.message}`;
        }
        renderLoads();
      },
    );
  }

  // Build a source object around an already-created ReadableStream.
  function wrapStream(entry, stream) {
    const reader = stream.getReader();
    return {
      async next() {
        const { value, done } = await reader.read();
        return done ? null : value;
      },
      cancel() { entry.aborted = true; try { reader.cancel(); } catch {} },
    };
  }

  function waitForResume(entry) {
    return new Promise((resolve) => {
      const tick = () => {
        if (entry.aborted || entry.mode !== "paused") resolve();
        else setTimeout(tick, 60);
      };
      tick();
    });
  }

  // ---------------------------------------------------- slow stream controls
  function slowById(id) { return loads.get(id); }

  function slowResume(id) {
    const e = slowById(id);
    if (!e) return;
    if (e.mode === "done") return;
    e.mode = "running";
    e.state = "续传中";
    renderLoads();
  }
  function slowPause(id) {
    const e = slowById(id);
    if (!e) return;
    e.mode = "paused";
    e.state = "已暂停";
    renderLoads();
  }
  function slowDisconnect(id) {
    const e = slowById(id);
    if (!e) return;
    e.aborted = true;
    e.mode = "disconnected";
    e.state = "已断开";
    // Erroring the controller tears down the fetch body, which makes the
    // browser close the TCP connection: the server sees a real disconnect.
    try { e.controller && e.controller.error(new Error("client disconnected")); } catch {}
    renderLoads();
  }
  function slowInject(id) {
    const e = slowById(id);
    if (!e) return;
    // Send a single extra chunk that the server will count; because the
    // declared total/digest no longer match, it must be rejected without a
    // sequence number. This is the "坏块" path.
    e.state = "自传块";
    const bad = randomBytes(4096);
    fetch("/api/chunks", {
      method: "PUT",
      headers: {
        "X-Chunk-Length": String(bad.length),
        "X-Chunk-SHA256": "0".repeat(64),
        "X-Request-Label": `${id}-badblock`,
      },
      body: bad,
    }).then(async (res) => {
      const data = await res.json().catch(() => ({}));
      e.badResult = `${res.status} ${data.error || "?"}`;
      e.state = "坏块已拒";
      renderLoads();
    }).catch((err) => {
      e.badResult = err.message;
      renderLoads();
    });
  }
  function slowSelfBlock(id) {
    const e = slowById(id);
    if (!e) return;
    // Feed one legitimate block with an honest digest, from the browser.
    const piece = randomBytes(2048);
    sha256Hex(piece).then((sha) => fetch("/api/chunks", {
      method: "PUT",
      headers: {
        "X-Chunk-Length": String(piece.length),
        "X-Chunk-SHA256": sha,
        "X-Request-Label": `${id}-selfblock`,
      },
      body: piece,
    })).then(async (res) => {
      const data = await res.json().catch(() => ({}));
      e.badResult = `${res.status} seq=${data.seq ?? "?"}`;
      e.state = "自传块完成";
      renderLoads();
    }).catch((err) => { e.badResult = err.message; renderLoads(); });
  }

  // -------------------------------------------------------------- renders
  function renderLoads() {
    const body = tbody("#loads");
    const rows = [...loads.values()].reverse();
    body.innerHTML = rows.map((e) => {
      const pct = e.total ? Math.min(100, (100 * e.sent) / e.total) : 0;
      const canSlow = e.type === "慢";
      const ops = canSlow ? [
        `<button class="small" data-op="resume" data-id="${e.id}" ${e.mode === "done" || e.mode === "disconnected" ? "disabled" : ""}>续传</button>`,
        `<button class="small secondary" data-op="pause" data-id="${e.id}" ${e.mode === "done" || e.mode === "disconnected" ? "disabled" : ""}>暂停</button>`,
        `<button class="small secondary" data-op="disconnect" data-id="${e.id}" ${e.mode === "done" || e.mode === "disconnected" ? "disabled" : ""}>断连</button>`,
        `<button class="small secondary" data-op="bad" data-id="${e.id}">坏块</button>`,
        `<button class="small secondary" data-op="self" data-id="${e.id}">自传块</button>`,
      ].join(" ") : "–";
      return `<tr>
        <td>${esc(e.id)}</td>
        <td>${esc(e.type)}</td>
        <td><div class="bar"><i style="width:${pct.toFixed(1)}%"></i></div>
            <span class="note">${fmtBytes(e.sent)} / ${fmtBytes(e.total)}</span></td>
        <td>${esc(e.state)}${e.badResult ? `<div class="note">${esc(e.badResult)}</div>` : ""}</td>
        <td>${e.seq !== null ? `<a href="/api/chunks/${e.seq}" target="_blank">#${e.seq}</a>` : (e.error ? `<span class="tag bad">${esc(e.error)}</span>` : "–")}</td>
        <td>${ops}</td>
      </tr>`;
    }).join("");
  }

  document.querySelector("#loads").addEventListener("click", (ev) => {
    const btn = ev.target.closest("button[data-op]");
    if (!btn) return;
    const { op, id } = btn.dataset;
    if (op === "resume") slowResume(id);
    if (op === "pause") slowPause(id);
    if (op === "disconnect") slowDisconnect(id);
    if (op === "bad") slowInject(id);
    if (op === "self") slowSelfBlock(id);
  });

  // ------------------------------------------------------------- status UI
  function renderStatus(st) {
    lastStatus = st;
    $("#pid").textContent = st.pid;
    $("#mode").textContent = st.hotfix_enabled ? "热修开启" : "批提交";
    $("#mode").className = st.hotfix_enabled ? "tag good" : "tag warn";
    $("#slots").textContent = `${st.slots.used} / ${st.slots.capacity}${st.slots.queued ? ` (+${st.slots.queued} 排队)` : ""}`;
    $("#inflight").textContent = st.streams.length + st.queued.length;
    $("#link-dot").className = "dot ok";
    $("#link-text").textContent = "已连接";

    $("#bytes-payload").textContent = fmtBytes(st.stored.payload_bytes);
    $("#bytes-mem").textContent = fmtBytes(st.staging.memory_bytes + st.staging.spill_bytes);
    $("#staging-sub").textContent = `内存 ${fmtBytes(st.staging.memory_bytes)} · 溢出 ${fmtBytes(st.staging.spill_bytes)} · 上限 ${fmtBytes(st.staging.limit)}`;
    $("#bytes-volume").textContent = fmtBytes(st.volume_bytes);
    $("#volume-sub").textContent = `载荷 ${fmtBytes(st.stored.payload_bytes)} · 块数 ${st.stored.count} · 下一序号 ${st.stored.next_seq}`;

    const eager = document.activeElement !== $("#staging-input");
    if (eager) $("#staging-input").value = st.staging.limit;

    // streams
    const sb = tbody("#streams");
    sb.innerHTML = st.streams.map((s) => {
      const stallCls = s.state === "streaming" && s.stall_ms > 1200 ? "bad" : (s.stall_ms > 300 ? "warn" : "");
      return `<tr>
        <td>${s.id}</td><td>${esc(s.label)}</td>
        <td>${tagFor(s.state)}</td>
        <td>${s.batch_id || "–"}</td>
        <td>${s.slot ? '<span class="tag info">占用</span>' : (st.hotfix_enabled ? '<span class="tag good">免槽</span>' : '–')}</td>
        <td>${fmtBytes(s.received)} / ${fmtBytes(s.declared_total)}
            <div class="bar"><i style="width:${s.declared_total ? Math.min(100, 100 * s.received / s.declared_total).toFixed(1) : 0}%"></i></div></td>
        <td><span class="tag ${stallCls}">${s.stall_ms > 0 ? fmtMs(s.stall_ms) : "–"}</span></td>
        <td>${s.wait_ms > 0 ? fmtMs(s.wait_ms) : "–"}</td>
        <td>${fmtBytes(s.mem_bytes + s.spill_bytes)}</td>
        <td>${s.seq >= 0 ? `#${s.seq}` : "–"}</td>
      </tr>`;
    }).join("");
    $("#streams-empty").style.display = st.streams.length ? "none" : "block";

    // batches
    const open = st.batches.filter((b) => b.state !== "closed");
    $("#batches").innerHTML = open.length ? open.map((b) => {
      const slow = b.blocked_slow.length ? b.blocked_slow.map((m) =>
        `#${m.id} ${esc(m.label)} ${fmtBytes(m.received)}/${fmtBytes(m.declared_total)} 停顿 ${fmtMs(m.stall_ms)}`).join("<br>") : "无";
      const fast = b.waiting_fast.length ? b.waiting_fast.map((m) =>
        `#${m.id} ${esc(m.label)} 已等 ${fmtMs(m.wait_ms)}`).join("<br>") : "无";
      return `<div class="card" style="margin-bottom:10px">
        <div class="row" style="margin:0 0 8px"><b>批 #${b.id}</b>
          <span class="tag ${b.state === "committing" ? "warn" : "info"}">${b.state}</span>
          <span class="note">成员 ${b.size}</span></div>
        <div class="grid">
          <div><div class="note">卡批慢流</div>${slow}</div>
          <div><div class="note">陪等快请求</div>${fast}</div>
        </div></div>`;
    }).join("") : '<p class="empty">没有开放的批次</p>';

    // queue
    tbody("#queued").innerHTML = st.queued.map((q) => `<tr>
      <td>${q.id}</td><td>${esc(q.label)}</td><td>${fmtBytes(q.declared_total)}</td>
      <td>${fmtMs(q.wait_ms)}</td></tr>`).join("");
    $("#queued-empty").style.display = st.queued.length ? "none" : "block";

    $("#btn-hotfix-off").disabled = !st.hotfix_enabled;
    $("#btn-hotfix-on").disabled = !!st.hotfix_enabled;
  }

  function tagFor(state) {
    const map = {
      streaming: "", waiting: "warn", ready: "info", queued: "warn",
      done: "good", rejected: "bad", aborted: "bad", failed: "bad",
    };
    return `<span class="tag ${map[state] ?? ""}">${esc(state)}</span>`;
  }

  async function pollStatus() {
    try {
      const res = await fetch("/api/status", { cache: "no-store" });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      renderStatus(await res.json());
    } catch (err) {
      $("#link-dot").className = "dot";
      $("#link-text").textContent = "断开";
    }
  }

  // ------------------------------------------------------------- actions
  async function setHotfix(enabled) {
    try {
      const res = await fetch("/api/hotfix", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ enabled }),
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
      note($("#action-note"), enabled ? `热修已开启 (PID ${data.pid})` : "热修已关闭");
    } catch (err) {
      note($("#action-note"), err.message, true);
    }
    pollStatus();
  }

  async function applyStaging() {
    const value = parseInt($("#staging-input").value, 10);
    if (!(value > 0)) return note($("#action-note"), "暂存上限必须是正整数", true);
    try {
      const res = await fetch("/api/staging", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ limit: value }),
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
      note($("#action-note"), `暂存上限已设为 ${fmtBytes(data.staging_limit)}`);
    } catch (err) {
      note($("#action-note"), err.message, true);
    }
    pollStatus();
  }

  async function refreshDiag() {
    try {
      const res = await fetch("/api/status", { cache: "no-store" });
      const st = await res.json();
      $("#diag").textContent = JSON.stringify({
        pid: st.pid,
        hotfix_enabled: st.hotfix_enabled,
        idle: st.idle,
        slots: st.slots,
        staging: st.staging,
        batches: st.batches,
        queued: st.queued,
        stored: st.stored,
        volume_bytes: st.volume_bytes,
        streams: st.streams,
      }, null, 2);
      note($("#diag-note"), `采样于 ${new Date().toLocaleTimeString()}`);
    } catch (err) {
      note($("#diag-note"), err.message, true);
    }
  }

  // ---------------------------------------------------------------- wiring
  $("#btn-hotfix-on").addEventListener("click", () => setHotfix(true));
  $("#btn-hotfix-off").addEventListener("click", () => setHotfix(false));
  $("#btn-staging").addEventListener("click", applyStaging);
  $("#btn-run").addEventListener("click", runLoad);
  $("#btn-stop").addEventListener("click", () => {
    for (const e of loads.values()) {
      if (e.type === "慢" && e.mode !== "done" && e.mode !== "disconnected") slowDisconnect(e.id);
    }
    note($("#load-note"), "已断开所有慢流");
  });
  $("#btn-selfup").addEventListener("click", () => {
    const id = `B${++loadSeq}`;
    const entry = { id, type: "自传", total: 0, sent: 0, state: "上传", seq: null, error: "" };
    loads.set(id, entry);
    renderLoads();
    const piece = randomBytes(4096);
    sha256Hex(piece).then((sha) => {
      entry.total = piece.length;
      return fetch("/api/chunks", {
        method: "PUT",
        headers: {
          "X-Chunk-Length": String(piece.length),
          "X-Chunk-SHA256": sha,
          "X-Request-Label": id,
        },
        body: piece,
      });
    }).then(async (res) => {
      const data = await res.json().catch(() => ({}));
      if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
      entry.seq = data.seq; entry.sent = entry.total; entry.state = "已回执";
      renderLoads();
    }).catch((err) => { entry.state = "失败"; entry.error = err.message; renderLoads(); });
  });
  $("#btn-refresh").addEventListener("click", refreshDiag);

  pollStatus();
  setInterval(pollStatus, 700);
  setInterval(renderLoads, 400);
})();
