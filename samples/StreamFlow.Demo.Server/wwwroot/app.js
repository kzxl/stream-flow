// StreamFlow Live Orders — zero-dependency SSE client with a 100 ms coalescing buffer.
(function () {
  "use strict";

  var TOPIC = "orders";
  var FLUSH_MS = 100;
  var METRICS_DEBOUNCE_MS = 250;
  var RECONNECT_MS = 1500;
  var SKELETON_ROWS = 16;
  var DEMO_BURST = 2000;
  var DEMO_TIMEOUT_MS = 15000;

  var params = new URLSearchParams(window.location.search);
  var demoMode = params.get("demo") === "1";

  var fmtInt = new Intl.NumberFormat("en-US");
  var fmtMoney = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
  var fmtPct = new Intl.NumberFormat("en-US", { style: "percent", minimumFractionDigits: 2, maximumFractionDigits: 2 });

  var state = {
    rows: new Map(),       // code -> row
    order: [],             // sorted codes
    rowEls: new Map(),     // code -> <tr>
    pending: new Map(),    // code -> { op, ver, fields }
    flushTimer: 0,
    epoch: null,
    seq: 0,
    connId: null,
    es: null,
    streamToken: 0,
    reconnectTimer: 0,
    raw: 0,
    batches: 0,
    stale: 0,
    lastFlushSize: 0,
    metricsTimer: 0,
    busy: false,
    snapshotLoaded: false,
    subscribed: false
  };

  var el = {
    panel: byId("panel"),
    rows: byId("rows"),
    skeleton: byId("rows-skeleton"),
    connPill: byId("conn-pill"),
    connText: byId("conn-text"),
    cursor: byId("cursor-value"),
    banner: byId("error-banner"),
    bannerText: byId("error-text"),
    log: byId("event-log"),
    rowCount: byId("row-count"),
    lastFlush: byId("last-flush"),
    mRaw: byId("m-raw"),
    mBatches: byId("m-batches"),
    mSaved: byId("m-saved"),
    mStale: byId("m-stale"),
    mSerialized: byId("m-serialized"),
    mSerializedSub: byId("m-serialized-sub"),
    mWritten: byId("m-written"),
    mWrittenSub: byId("m-written-sub"),
    btnBurst: byId("btn-burst"),
    btnGap: byId("btn-gap"),
    btnReset: byId("btn-reset"),
    btnRetry: byId("btn-retry"),
    btnReload: byId("btn-reload")
  };

  function byId(id) { return document.getElementById(id); }

  // ---------------------------------------------------------------- HTTP

  function request(method, url, body) {
    var init = { method: method, headers: { "Accept": "application/json" }, cache: "no-store" };
    if (body !== undefined) {
      init.headers["Content-Type"] = "application/json";
      init.body = JSON.stringify(body);
    }
    return fetch(url, init).then(function (res) {
      if (!res.ok) {
        throw new Error(method + " " + url.split("?")[0] + " failed (HTTP " + res.status + ")");
      }
      var type = res.headers.get("Content-Type") || "";
      return type.indexOf("json") >= 0 ? res.json() : null;
    });
  }

  // ---------------------------------------------------------------- Event log

  function log(message, level) {
    var li = document.createElement("li");
    var t = document.createElement("span");
    t.className = "t";
    t.textContent = new Date().toLocaleTimeString("en-GB", { hour12: false });
    var m = document.createElement("span");
    if (level) { m.className = "lvl-" + level; }
    m.textContent = message;
    li.appendChild(t);
    li.appendChild(m);
    el.log.insertBefore(li, el.log.firstChild);
    while (el.log.children.length > 3) {
      el.log.removeChild(el.log.lastChild);
    }
  }

  // ---------------------------------------------------------------- UI state

  function setPanelState(name) { el.panel.dataset.state = name; }

  function showError(message) {
    el.bannerText.textContent = message;
    el.banner.hidden = false;
  }

  function clearError() { el.banner.hidden = true; }

  function setConn(kind, text) {
    el.connPill.dataset.state = kind;
    el.connText.textContent = text;
    document.body.dataset.conn = kind;
    updateButtons();
  }

  function updateButtons() {
    var live = state.subscribed && !state.busy;
    el.btnBurst.disabled = !live;
    el.btnGap.disabled = !live;
    el.btnReset.disabled = !live;
  }

  function updateCursor() {
    el.cursor.textContent = state.epoch ? state.epoch + ":" + state.seq : "—:—";
  }

  function renderSkeleton() {
    var widths = [62, 78, 54, 46, 28, 52, 24, 56];
    var html = "";
    for (var i = 0; i < SKELETON_ROWS; i++) {
      html += "<tr>";
      for (var c = 0; c < widths.length; c++) {
        var w = c === 1 ? 40 + ((i * 13) % 45) : widths[c];
        html += "<td" + (c >= 4 ? " class=\"num\"" : "") + "><span class=\"skeleton-bar\" style=\"width:" + w + "%\"></span></td>";
      }
      html += "</tr>";
    }
    el.skeleton.innerHTML = html;
  }

  // ---------------------------------------------------------------- Table rendering

  function statusClass(status) {
    return "status status-" + String(status || "").toLowerCase();
  }

  function formatTime(value) {
    var d = new Date(value);
    return isNaN(d.getTime()) ? "—" : d.toLocaleTimeString("en-GB", { hour12: false });
  }

  function createRow(code) {
    var tr = document.createElement("tr");
    tr.dataset.key = code;
    var classes = ["code", "customer", "wh", "status-cell", "num qty", "num amount", "num ver", "num updated"];
    for (var i = 0; i < classes.length; i++) {
      var td = document.createElement("td");
      td.className = classes[i];
      tr.appendChild(td);
    }
    var badge = document.createElement("span");
    tr.children[3].appendChild(badge);
    return tr;
  }

  function fillRow(tr, row) {
    var c = tr.children;
    setText(c[0], row.code);
    setText(c[1], row.customer);
    c[1].title = row.customer || "";
    setText(c[2], row.warehouse);
    var badge = c[3].firstChild;
    setText(badge, row.status);
    var cls = statusClass(row.status);
    if (badge.className !== cls) { badge.className = cls; }
    setText(c[4], fmtInt.format(row.quantity));
    setText(c[5], fmtMoney.format(row.amount));
    setText(c[6], fmtInt.format(row.version));
    setText(c[7], formatTime(row.updatedUtc));
  }

  function setText(node, value) {
    var text = value == null ? "" : String(value);
    if (node.textContent !== text) { node.textContent = text; }
  }

  function flashRow(tr) {
    // Alternate between two identical keyframe sets so the animation restarts without a forced reflow.
    var next = tr.classList.contains("flash-a") ? "flash-b" : "flash-a";
    tr.classList.remove("flash-a", "flash-b");
    tr.classList.add(next);
  }

  function renderAll() {
    state.order = Array.from(state.rows.keys()).sort();
    state.rowEls.clear();
    var frag = document.createDocumentFragment();
    for (var i = 0; i < state.order.length; i++) {
      var code = state.order[i];
      var tr = createRow(code);
      fillRow(tr, state.rows.get(code));
      state.rowEls.set(code, tr);
      frag.appendChild(tr);
    }
    el.rows.replaceChildren(frag);
    el.rowCount.textContent = fmtInt.format(state.order.length) + " orders · topic " + TOPIC;
    setPanelState(state.order.length > 0 ? "populated" : "empty");
  }

  // ---------------------------------------------------------------- Snapshot

  function loadSnapshot() {
    return request("GET", "/api/demo/snapshot").then(function (snap) {
      state.rows.clear();
      state.pending.clear();
      var rows = Array.isArray(snap.rows) ? snap.rows : [];
      for (var i = 0; i < rows.length; i++) {
        state.rows.set(rows[i].code, rows[i]);
      }
      state.epoch = snap.epoch;
      state.seq = snap.seq;
      state.snapshotLoaded = true;
      updateCursor();
      renderAll();
      return snap;
    });
  }

  // ---------------------------------------------------------------- Coalescer

  function onData(ev) {
    var d;
    try { d = JSON.parse(ev.data); } catch (e) { return; }
    state.raw++;
    if (d.epoch) { state.epoch = d.epoch; }
    if (typeof d.seq === "number") { state.seq = d.seq; }

    if (d.topic === TOPIC && d.key) {
      var existing = state.rows.get(d.key);
      var pend = state.pending.get(d.key);
      var currentVer = Math.max(existing ? existing.version : 0, pend ? pend.ver : 0);
      var ver = typeof d.ver === "number" ? d.ver : 0;

      if (ver <= currentVer) {
        state.stale++;
      } else if (d.op === "delete") {
        state.pending.set(d.key, { op: "delete", ver: ver, fields: null });
      } else if (d.op === "upsert") {
        state.pending.set(d.key, { op: "upsert", ver: ver, fields: Object.assign({}, d.payload) });
      } else if (d.op === "patch") {
        var base = pend && pend.op !== "delete" ? pend : { op: "patch", fields: {} };
        state.pending.set(d.key, { op: base.op, ver: ver, fields: Object.assign({}, base.fields, d.payload) });
      }
    }

    scheduleFlush();
  }

  function scheduleFlush() {
    if (!state.flushTimer) {
      state.flushTimer = window.setTimeout(flush, FLUSH_MS);
    }
  }

  function flush() {
    state.flushTimer = 0;
    var size = state.pending.size;
    if (size > 0) {
      var structural = false;
      var changed = [];
      state.pending.forEach(function (p, key) {
        var existing = state.rows.get(key);
        if (p.op === "delete") {
          if (existing) { state.rows.delete(key); structural = true; }
          return;
        }
        if (!existing && p.op === "patch") {
          return; // Patch for an unknown row; a resync will reconcile it.
        }
        var next = Object.assign({}, existing, p.fields);
        next.version = p.ver;
        state.rows.set(key, next);
        if (!existing) { structural = true; }
        changed.push(key);
      });
      state.pending.clear();
      state.batches++;
      state.lastFlushSize = size;

      if (structural) {
        renderAll();
      }
      for (var i = 0; i < changed.length; i++) {
        var tr = state.rowEls.get(changed[i]);
        if (tr) {
          fillRow(tr, state.rows.get(changed[i]));
          flashRow(tr);
        }
      }
      el.lastFlush.textContent = "Last flush: " + fmtInt.format(size) + " row" + (size === 1 ? "" : "s") + " in batch #" + fmtInt.format(state.batches);
    }

    updateCursor();
    renderTelemetry();
    scheduleMetrics();
  }

  function renderTelemetry() {
    setText(el.mRaw, fmtInt.format(state.raw));
    setText(el.mBatches, fmtInt.format(state.batches));
    setText(el.mSaved, state.raw > 0 ? fmtPct.format(Math.max(0, 1 - state.batches / state.raw)) : "—");
    setText(el.mStale, fmtInt.format(state.stale));
    el.mStale.classList.toggle("metric-warn", state.stale > 0);
  }

  // ---------------------------------------------------------------- Server metrics

  function formatBytes(n) {
    if (n < 1024) { return fmtInt.format(n) + " B"; }
    if (n < 1024 * 1024) { return (n / 1024).toFixed(1) + " KB"; }
    return (n / (1024 * 1024)).toFixed(2) + " MB";
  }

  function scheduleMetrics() {
    if (state.metricsTimer) { window.clearTimeout(state.metricsTimer); }
    state.metricsTimer = window.setTimeout(function () {
      state.metricsTimer = 0;
      fetchMetrics().catch(function () { /* Non-fatal: telemetry keeps the previous values. */ });
    }, METRICS_DEBOUNCE_MS);
  }

  function fetchMetrics() {
    return request("GET", "/api/demo/metrics").then(function (m) {
      setText(el.mSerialized, formatBytes(m.bytesSerialized));
      setText(el.mSerializedSub, fmtInt.format(m.publishedEvents) + " published events");
      setText(el.mWritten, formatBytes(m.bytesWritten));
      setText(el.mWrittenSub, fmtInt.format(m.fanoutFrames) + " frames · " + fmtInt.format(m.replayHits) + " replay");
      return m;
    });
  }

  // ---------------------------------------------------------------- Stream

  function closeStream() {
    state.streamToken++;
    state.subscribed = false;
    state.connId = null;
    if (state.reconnectTimer) {
      window.clearTimeout(state.reconnectTimer);
      state.reconnectTimer = 0;
    }
    if (state.es) {
      state.es.close();
      state.es = null;
    }
    updateButtons();
  }

  // Resolves once the stream is connected and subscribed to the topic.
  function connect() {
    closeStream();
    var token = state.streamToken;
    setConn("connecting", "Connecting");

    return request("POST", "/rt/ticket").then(function (t) {
      if (token !== state.streamToken) { return null; }
      return new Promise(function (resolve, reject) {
        var settled = false;
        var es = new EventSource("/rt/stream?ticket=" + encodeURIComponent(t.ticket));
        state.es = es;

        es.addEventListener("connected", function (ev) {
          var info = JSON.parse(ev.data);
          state.connId = info.connId;
          subscribe(token).then(function () {
            if (token !== state.streamToken) { return; }
            setConn("connected", "Connected · " + String(info.connId).slice(0, 8));
            el.connPill.title = "Connection " + info.connId;
            clearError();
            if (!settled) { settled = true; resolve(); }
          }, function (err) {
            if (!settled) { settled = true; reject(err); }
          });
        });

        ["upsert", "patch", "delete", "signal"].forEach(function (name) {
          es.addEventListener(name, onData);
        });

        es.addEventListener("resync", function (ev) {
          var d = {};
          try { d = JSON.parse(ev.data); } catch (e) { /* ignore */ }
          log("Resync received for " + TOPIC + " → epoch " + (d.epoch || "?") + "; reloading snapshot", "warn");
          loadSnapshot().then(function () {
            log("Snapshot reloaded at " + state.epoch + ":" + state.seq, "ok");
          }, function (err) { showError(err.message); });
        });

        es.onerror = function () {
          if (token !== state.streamToken) { return; }
          // Tickets are single-use, so the browser's built-in retry cannot succeed: reconnect with a fresh ticket.
          closeStream();
          setConn("offline", "Disconnected");
          log("Stream dropped; reconnecting from " + (state.epoch || "?") + ":" + state.seq, "err");
          if (!settled) { settled = true; reject(new Error("Stream connection failed")); }
          state.reconnectTimer = window.setTimeout(function () {
            connect().catch(function (e) { showError(e.message); });
          }, RECONNECT_MS);
        };
      });
    });
  }

  function subscribe(token) {
    var item = { topic: TOPIC };
    if (state.epoch) {
      item.sinceEpoch = state.epoch;
      item.sinceSeq = state.seq;
    }
    return request("POST", "/rt/sessions/" + encodeURIComponent(state.connId) + "/subs", { add: [item] })
      .then(function (res) {
        if (token !== state.streamToken) { return; }
        var r = res && res.results && res.results[0];
        state.subscribed = true;
        updateButtons();
        if (r && r.replayed) {
          log("Subscribed to " + TOPIC + "; gap replayed up to " + r.epoch + ":" + r.seq, "ok");
        } else if (r && r.resyncRequired) {
          log("Subscribed to " + TOPIC + "; cursor outside ring buffer, resync requested", "warn");
        } else {
          log("Subscribed to " + TOPIC + " at " + (r ? r.epoch + ":" + r.seq : "?"), "ok");
        }
      });
  }

  // ---------------------------------------------------------------- Actions

  function runAction(fn) {
    if (state.busy) { return Promise.resolve(); }
    state.busy = true;
    updateButtons();
    return Promise.resolve()
      .then(fn)
      .catch(function (err) {
        showError(err.message);
        log(err.message, "err");
      })
      .then(function () {
        state.busy = false;
        updateButtons();
      });
  }

  function runBurst(count) {
    log("Publishing " + fmtInt.format(count) + " events across 25 keys…");
    return request("POST", "/api/demo/burst?count=" + count + "&keys=25").then(function (r) {
      log("Burst published " + fmtInt.format(r.published) + " events (" + fmtInt.format(r.staleSent) + " stale) in " +
        r.elapsedMs.toFixed(1) + " ms → " + r.epoch + ":" + r.seq, "ok");
      return r;
    });
  }

  function runGap() {
    var from = state.epoch + ":" + state.seq;
    closeStream();
    setConn("paused", "Paused");
    log("Stream paused at " + from + "; publishing 50 events while offline", "warn");
    return request("POST", "/api/demo/gap?count=50").then(function (r) {
      log("Server advanced to " + r.epoch + ":" + r.seq + " (" + fmtInt.format(r.published) + " missed); reconnecting");
      return connect();
    });
  }

  function runReset() {
    return request("POST", "/api/demo/reset-epoch").then(function (r) {
      log("Epoch reset requested → " + r.epoch + ":" + r.seq, "warn");
    });
  }

  // Waits until `count` frames beyond `baseline` arrived and the coalescing buffer is empty.
  function waitForDrain(baseline, count, timeoutMs) {
    var started = Date.now();
    return new Promise(function (resolve) {
      (function poll() {
        var arrived = state.raw - baseline >= count;
        var drained = state.pending.size === 0 && !state.flushTimer;
        if ((arrived && drained) || Date.now() - started > timeoutMs) {
          resolve(arrived && drained);
          return;
        }
        window.setTimeout(poll, 50);
      })();
    });
  }

  function runDemo() {
    var baseline = state.raw;
    return runAction(function () {
      return runBurst(DEMO_BURST).then(function (r) {
        return waitForDrain(baseline, r.published, DEMO_TIMEOUT_MS);
      }).then(function (complete) {
        if (!complete) { log("Demo burst did not fully drain before timeout", "warn"); }
        return fetchMetrics();
      });
    }).then(function () {
      document.body.dataset.demoReady = "1";
    });
  }

  // ---------------------------------------------------------------- Boot

  function boot() {
    clearError();
    closeStream();
    renderSkeleton();
    setPanelState("loading");
    setConn("connecting", "Connecting");

    return loadSnapshot()
      .then(function () {
        log("Snapshot loaded: " + fmtInt.format(state.rows.size) + " orders at " + state.epoch + ":" + state.seq, "ok");
        return connect();
      })
      .then(function () {
        fetchMetrics().catch(function () { /* Non-fatal. */ });
        if (demoMode) { return runDemo(); }
        return null;
      })
      .catch(function (err) {
        if (!state.snapshotLoaded) { setPanelState("error"); }
        setConn("offline", "Offline");
        showError(err.message || "Unable to reach the StreamFlow demo server.");
        log(err.message || "Boot failed", "err");
        if (demoMode) { document.body.dataset.demoReady = "error"; }
      });
  }

  el.btnBurst.addEventListener("click", function () {
    runAction(function () { return runBurst(DEMO_BURST); });
  });
  el.btnGap.addEventListener("click", function () { runAction(runGap); });
  el.btnReset.addEventListener("click", function () { runAction(runReset); });
  el.btnRetry.addEventListener("click", function () { boot(); });
  el.btnReload.addEventListener("click", function () {
    loadSnapshot().catch(function (err) { showError(err.message); });
  });

  window.addEventListener("beforeunload", closeStream);

  renderTelemetry();
  boot();
})();
