"use strict";
(function () {
  const REFRESH_MS = 30000;
  const $ = (s) => document.querySelector(s);
  const csrf = document.querySelector('meta[name="csrf-token"]').content;

  const state = {
    window: "24h",
    overview: null,
    chats: [],
    defaults: null,
    limits: null,
    selected: null, // chat_id
    dirty: false,
  };

  // ---------- helpers ----------
  function esc(v) {
    return String(v == null ? "" : v)
      .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;").replace(/'/g, "&#39;");
  }
  function fmtNum(n) { return Number(n || 0).toLocaleString("en-US"); }
  function hhmm(ts) { return ts ? new Date(ts * 1000).toISOString().slice(11, 16) : "—"; }
  function hhmmss(ts) { return ts ? new Date(ts * 1000).toISOString().slice(11, 19) : "—"; }
  function dayStamp(ts) {
    const d = new Date(ts * 1000);
    const today = new Date();
    if (d.toISOString().slice(0, 10) === today.toISOString().slice(0, 10)) return hhmmss(ts);
    return d.toISOString().slice(5, 10) + " " + hhmm(ts);
  }
  function ago(ts) {
    if (!ts) return "—";
    let s = Math.max(0, Math.floor(Date.now() / 1000 - ts));
    if (s < 60) return s + "s";
    if (s < 3600) return Math.floor(s / 60) + "m";
    if (s < 86400) return Math.floor(s / 3600) + "h " + String(Math.floor((s % 3600) / 60)).padStart(2, "0") + "m";
    return Math.floor(s / 86400) + "d " + String(Math.floor((s % 86400) / 3600)).padStart(2, "0") + "h";
  }
  function dur(sec) {
    if (sec == null) return '<span class="na">n/a</span>';
    if (sec < 60) return sec + "s";
    if (sec < 3600) return Math.round(sec / 60) + "m";
    if (sec < 86400) return (sec / 3600).toFixed(1).replace(/\.0$/, "") + "h";
    return (sec / 86400).toFixed(1).replace(/\.0$/, "") + "d";
  }
  async function api(path, opts) {
    const res = await fetch(path, Object.assign({ credentials: "same-origin" }, opts || {}));
    if (res.status === 401) { location.href = "/login"; throw new Error("unauthorized"); }
    const body = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(body.detail || ("HTTP " + res.status));
    return body;
  }

  // ---------- sources ----------
  function renderSources(data) {
    const sources = data.sources || [];
    const down = sources.filter((s) => s.status === "down");
    const strip = $("#strip");
    if (down.length) {
      const s = down[0];
      strip.className = "strip";
      strip.setAttribute("role", "alert");
      const others = sources.filter((x) => x.status === "ok").map((x) => x.label);
      $("#strip-text").innerHTML =
        "<b>" + down.length + " SOURCE" + (down.length > 1 ? "S" : "") + " DOWN</b> &nbsp;" +
        esc(s.label) + " failing since " + hhmm(s.down_since) + " UTC (" + ago(s.down_since) + ")" +
        ' <span class="dim">· ' + (others.length ? esc(others.join(", ")) + " covering lookups" : "no healthy source") +
        (s.alerted ? " · alert delivered to admin DM" : "") + "</span>";
    } else {
      strip.className = "strip ok";
      strip.setAttribute("role", "status");
      const off = sources.filter((x) => x.status === "disabled").map((x) => x.label);
      $("#strip-text").innerHTML = "all active sources answering" +
        (off.length ? ' <span class="dim">· disabled: ' + esc(off.join(", ")) + "</span>" : "");
    }

    const badge = { ok: ["b-ok", "HEALTHY"], down: ["b-down", "DOWN"], disabled: ["b-off", "DISABLED"] };
    $("#sources").innerHTML = sources.map((s) => {
      const [cls, label] = badge[s.status] || ["b-off", "NO DATA"];
      const rows = [];
      rows.push(["last ok", s.last_ok_ts ? hhmmss(s.last_ok_ts) + ' <span class="dim">(' + ago(s.last_ok_ts) + " ago)</span>" : '<span class="dim">never</span>']);
      if (s.status === "down") {
        rows.push(["last error", '<span class="err">' + esc(s.last_error) + "</span>"]);
        rows.push(["down since", '<span class="err">' + hhmmss(s.down_since) + " · " + ago(s.down_since) + "</span>"]);
      } else if (s.status === "disabled") {
        rows.push(["reason", '<span class="muted">' + esc(s.last_error || "not configured") + "</span>"]);
      } else {
        rows.push(["last error", s.last_error_ts ? '<span class="muted">' + esc(s.last_error.slice(0, 90)) + " · " + ago(s.last_error_ts) + " ago</span>" : '<span class="dim">—</span>']);
        rows.push(["down since", '<span class="dim">—</span>']);
      }
      rows.push(["errors 24h", fmtNum(s.errors_24h)]);
      if (s.key_hint !== undefined) rows.push(["key", s.key_hint ? "CAS_API_KEY=" + esc(s.key_hint) : '<span class="err">not set</span>']);

      const ticks = (s.ticks || []).map((t) => '<span class="' + esc(t) + '"></span>').join("");
      const note = s.status === "down"
        ? '<div class="note"><span aria-hidden="true">↳</span><span>' +
          (s.alerted ? "Alert sent to admin DM. " : "Alert goes out after the configured delay. ") +
          (s.name === "cas" && /401|403/.test(s.last_error) ? 'Check CAS_API_KEY in <span class="mono">.env</span> and restart the bot.' : "Detection continues with the remaining sources.") +
          "</span></div>"
        : "";
      return '<article class="src ' + (s.status === "down" ? "down" : s.status === "disabled" ? "disabled" : "") + '">' +
        '<div class="src-h"><h3>' + esc(s.label) + '</h3><span class="kind">' + esc(s.kind) + '</span><span class="badge ' + cls + '">' + label + "</span></div>" +
        '<dl class="kv">' + rows.map((r) => "<dt>" + r[0] + "</dt><dd>" + r[1] + "</dd>").join("") + "</dl>" +
        '<div class="ticks" aria-label="errors per hour, last 24 hours">' + ticks + "</div>" +
        '<div class="ticks-l"><span>-24h</span><span>now</span></div>' + note + "</article>";
    }).join("") || '<div class="empty">no source data yet</div>';
    // two sources: keep the three-column grid look without an empty third column
    $("#sources").style.gridTemplateColumns = window.matchMedia("(max-width:760px)").matches ? "1fr" : "repeat(" + Math.max(1, sources.length) + ",1fr)";
    $("#poll").textContent = "auto-refresh 30s · last poll " + hhmmss(data.server_ts);
  }

  // ---------- overview ----------
  function renderWindow() {
    const o = state.overview;
    if (!o) return;
    const w = o.windows[state.window];
    $("#k-total").textContent = fmtNum(w.total);
    $("#k-qb").textContent = fmtNum(w.quickban);
    $("#k-nt").textContent = fmtNum(w.notify);
    $("#k-u").textContent = fmtNum(w.unique_users);
    const parts = [["lols", w.lols], ["cas", w.cas], ["channel", w.channel]];
    if (w.export) parts.push(["export", w.export]);
    $("#by-source").innerHTML = parts.map(([name, n]) => {
      const pct = w.total ? (n / w.total) * 100 : 0;
      return '<div class="bar"><span>' + name + '</span><span class="t"><i style="width:' + pct.toFixed(1) + '%"></i></span><span class="num" style="text-align:right">' + fmtNum(n) + "</span></div>";
    }).join("");
    $("#p50").innerHTML = dur(w.p50);
    $("#p90").innerHTML = dur(w.p90);
    $("#lat-note").textContent = "first seen → ban/notify · " + w.samples + " samples";
    document.querySelectorAll("#window-seg button").forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.w === state.window)));
  }

  function renderChart(daily) {
    const H = 220, top = 14, bot = 26, L = 34, R = 8, n = daily.length || 30, w = (600 - L - R) / n;
    const peak = Math.max(4, ...daily.map((d) => d.quickban + d.notify));
    const step = Math.max(1, Math.ceil(peak / 4));
    const max = step * 4;
    const y = (v) => H - bot - (v / max) * (H - top - bot);
    let s = "";
    for (let g = 0; g <= max; g += step) {
      s += '<line x1="' + L + '" x2="' + (600 - R) + '" y1="' + y(g) + '" y2="' + y(g) + '" stroke="#1f252d"/>' +
        '<text x="' + (L - 6) + '" y="' + (y(g) + 3) + '" fill="#5f6874" font-size="10" font-family="IBM Plex Mono,monospace" text-anchor="end">' + g + "</text>";
    }
    daily.forEach((d, i) => {
      const x = L + i * w + 2, bw = Math.max(1, w - 4), today = i === n - 1;
      const qb = d.quickban, nt = d.notify;
      const date = new Date(d.day_ts * 1000).toISOString().slice(0, 10);
      s += "<g><title>" + date + ": " + qb + " quickban, " + nt + " notify</title>";
      if (qb) s += '<rect x="' + x + '" y="' + y(qb) + '" width="' + bw + '" height="' + (y(0) - y(qb)) + '" fill="' + (today ? "#ffffff" : "#aeb6c0") + '"/>';
      if (nt) s += '<rect x="' + x + '" y="' + y(qb + nt) + '" width="' + bw + '" height="' + Math.max(0, y(qb) - y(qb + nt) - 1) + '" fill="#3a424d"/>';
      s += '<rect x="' + x + '" y="' + top + '" width="' + bw + '" height="' + (y(0) - top) + '" fill="transparent"/></g>';
    });
    [0, 7, 14, 21, n - 1].forEach((i) => {
      s += '<text x="' + (L + i * w + w / 2) + '" y="' + (H - 8) + '" fill="#5f6874" font-size="10" font-family="IBM Plex Mono,monospace" text-anchor="middle">' + (i === n - 1 ? "today" : "-" + (n - 1 - i) + "d") + "</text>";
    });
    $("#chart").innerHTML = s;
  }

  // ---------- chats ----------
  function spark(a) {
    const m = Math.max(1, ...a);
    // 24 hourly buckets collapsed into 12 bars
    const bars = [];
    for (let i = 0; i < a.length; i += 2) bars.push(a[i] + (a[i + 1] || 0));
    return '<span class="spark" aria-hidden="true">' + bars.map((v) => '<i style="height:' + (2 + (v / Math.max(1, m * 2)) * 12).toFixed(1) + 'px"></i>').join("") + "</span>";
  }
  function recheckLabel(c) {
    const e = c.effective_recheck;
    if (!e.enabled) return '<span class="dot off"></span><span class="dim">disabled</span>';
    return '<span class="dot"></span>' + Math.round(e.interval_sec / 60) + "m · " + e.window_hours + "h · " + (e.max_users > 0 ? "≤" + e.max_users : "all");
  }
  function renderChats() {
    $("#chats-count").textContent = state.chats.length + " chats · select to edit";
    $("#chat-body").innerHTML = state.chats.map((c) =>
      '<tr class="chat-row" tabindex="0" data-id="' + c.chat_id + '" aria-selected="' + (c.chat_id === state.selected) + '">' +
      '<td class="ttl">' + esc(c.title) + "</td>" +
      '<td class="mono dim hide-m">' + c.chat_id + "</td>" +
      '<td><span class="pill ' + (c.mode === "quickban" ? "qb" : "") + '">' + esc(c.mode) + "</span></td>" +
      '<td class="mono hide-m">' + (c.silent ? "on" : '<span class="dim">off</span>') + "</td>" +
      '<td class="mono hide-m">' + (c.block_channels ? "block" : '<span class="dim">allow</span>') + "</td>" +
      '<td class="mono hide-m">' + recheckLabel(c) + "</td>" +
      '<td class="num">' + spark(c.activity_24h) + c.total_24h + "</td></tr>"
    ).join("") || '<tr><td colspan="7" class="empty">no chats yet</td></tr>';
  }

  // ---------- edit panel ----------
  const sw = {
    get: (id) => $(id).getAttribute("aria-checked") === "true",
    set: (id, v) => $(id).setAttribute("aria-checked", String(!!v)),
  };
  function currentMode() {
    const b = document.querySelector("#e-mode button[aria-pressed=true]");
    return b ? b.dataset.mode : "quickban";
  }
  function setMode(mode) {
    document.querySelectorAll("#e-mode button").forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.mode === mode)));
    $("#e-silent").disabled = mode !== "quickban";
  }
  function syncRecheckInputs() {
    const on = sw.get("#e-en");
    ["#e-int", "#e-win", "#e-max"].forEach((s) => ($(s).disabled = !on));
  }
  function setSaveState(kind, text) {
    const e = $("#save-state");
    e.className = kind === "saved" ? "saved" : kind === "dirty" ? "dirty" : kind === "error" ? "error" : "dim";
    e.textContent = text;
    state.dirty = kind === "dirty" || kind === "error";
  }
  function fillEdit(resetStatus) {
    const c = state.chats.find((x) => x.chat_id === state.selected);
    $("#edit-empty").hidden = !!c;
    $("#edit-form").hidden = !c;
    if (!c) return;
    const d = state.defaults;
    $("#e-title").textContent = c.title;
    $("#e-id").textContent = c.chat_id;
    setMode(c.mode);
    sw.set("#e-silent", c.silent);
    sw.set("#e-chan", c.block_channels);
    sw.set("#e-en", c.recheck.enabled);
    $("#e-int").value = c.recheck.interval_sec ? Math.round(c.recheck.interval_sec / 60) : "";
    $("#e-int").placeholder = Math.round(d.interval_sec / 60);
    $("#e-win").value = c.recheck.window_hours || "";
    $("#e-win").placeholder = d.window_hours;
    $("#e-win").max = state.limits.max_window_hours;
    $("#e-max").value = c.recheck.max_users == null ? "" : c.recheck.max_users;
    $("#e-max").placeholder = d.max_users;
    syncRecheckInputs();
    $("#e-lastrun").textContent = c.recheck.last_run_ts ? "last recheck " + ago(c.recheck.last_run_ts) + " ago" : "no recheck run yet";
    if (resetStatus) setSaveState("saved", "");
  }
  function select(id) {
    if (state.dirty && id !== state.selected && !confirm("Discard unsaved changes?")) return;
    state.selected = id;
    renderChats();
    fillEdit(true);
  }
  function intOrNull(sel, mult) {
    const raw = $(sel).value.trim();
    if (raw === "") return null;
    const n = Number(raw);
    if (!Number.isInteger(n)) throw new Error("whole numbers only");
    return n * (mult || 1);
  }
  async function save(ev) {
    ev.preventDefault();
    const id = state.selected;
    let body;
    try {
      body = {
        mode: currentMode(),
        silent: sw.get("#e-silent"),
        block_channels: sw.get("#e-chan"),
        recheck: {
          enabled: sw.get("#e-en"),
          interval_sec: intOrNull("#e-int", 60),
          window_hours: intOrNull("#e-win"),
          max_users: intOrNull("#e-max"),
        },
      };
    } catch (e) { setSaveState("error", "✕ " + e.message); return; }
    setSaveState("saving", "saving…");
    $("#save").disabled = true;
    try {
      const res = await api("/api/chats/" + id + "/settings", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-CSRF-Token": csrf },
        body: JSON.stringify(body),
      });
      const i = state.chats.findIndex((c) => c.chat_id === id);
      if (i >= 0 && res.chat) state.chats[i] = res.chat;
      state.dirty = false;
      renderChats();
      fillEdit();
      setSaveState("saved", "✓ saved");
    } catch (e) {
      setSaveState("error", "✕ " + e.message);
    } finally {
      $("#save").disabled = false;
    }
  }

  // ---------- feeds ----------
  function renderActions(items) {
    $("#act-body").innerHTML = items.map((a) =>
      '<tr><td class="num dim">' + dayStamp(a.ts) + '</td><td class="ttl">' + esc(a.chat_title) + '</td><td class="mono">' + a.user_id +
      '</td><td class="mono ' + (a.action === "quickban" ? "act-qb" : "act-nt") + '">' + esc(a.action) +
      '</td><td class="src-tag hide-m">' + esc(a.source) + '</td><td class="muted hide-m">' + esc(a.reason) + "</td></tr>"
    ).join("") || '<tr><td colspan="6" class="empty">no actions yet</td></tr>';
  }
  function groupErrors(items) {
    // an outage logs the same error every minute: collapse consecutive repeats
    const groups = [];
    for (const e of items) {
      const last = groups[groups.length - 1];
      if (last && last.source === e.source && last.message === e.message) {
        last.count += 1;
        last.first_ts = e.ts;
      } else {
        groups.push({ source: e.source, message: e.message, last_ts: e.ts, first_ts: e.ts, count: 1 });
      }
    }
    return groups;
  }
  function renderErrors(items) {
    $("#errs").innerHTML = groupErrors(items).slice(0, 10).map((g) =>
      '<li><span class="num dim">' + hhmm(g.last_ts) + '</span><span class="s ' + esc(g.source) + '">' + esc(g.source) +
      '</span><span class="m">' + esc(g.message) +
      (g.count > 1 ? ' <span class="rep">×' + g.count + " since " + hhmm(g.first_ts) + "</span>" : "") +
      "</span></li>"
    ).join("") || '<li class="empty">no errors in the last 24h</li>';
  }

  // ---------- loading ----------
  async function refresh() {
    const jobs = [
      api("/api/sources").then(renderSources),
      api("/api/overview").then((o) => { state.overview = o; renderWindow(); renderChart(o.daily); }),
      api("/api/actions").then((r) => renderActions(r.items)),
      api("/api/errors").then((r) => renderErrors(r.items)),
      api("/api/chats").then((r) => {
        state.chats = r.items;
        state.defaults = r.defaults;
        state.limits = r.limits;
        renderChats();
        if (!state.dirty) fillEdit();
      }),
    ];
    const results = await Promise.allSettled(jobs);
    const failed = results.filter((r) => r.status === "rejected").length;
    $("#poll").textContent = failed ? "refresh failed (" + failed + ") · retrying in 30s" : $("#poll").textContent;
  }

  // ---------- wiring ----------
  $("#window-seg").addEventListener("click", (e) => {
    const b = e.target.closest("button");
    if (!b) return;
    state.window = b.dataset.w;
    renderWindow();
  });
  $("#chat-body").addEventListener("click", (e) => {
    const r = e.target.closest("tr[data-id]");
    if (r) select(Number(r.dataset.id));
  });
  $("#chat-body").addEventListener("keydown", (e) => {
    if (e.key !== "Enter" && e.key !== " ") return;
    const r = e.target.closest("tr[data-id]");
    if (!r) return;
    e.preventDefault();
    select(Number(r.dataset.id));
    const again = document.querySelector('tr[data-id="' + r.dataset.id + '"]');
    if (again) again.focus();
  });
  $("#e-mode").addEventListener("click", (e) => {
    const b = e.target.closest("button");
    if (!b) return;
    setMode(b.dataset.mode);
    setSaveState("dirty", "● unsaved changes");
  });
  ["#e-silent", "#e-chan", "#e-en"].forEach((id) => $(id).addEventListener("click", () => {
    sw.set(id, !sw.get(id));
    if (id === "#e-en") syncRecheckInputs();
    setSaveState("dirty", "● unsaved changes");
  }));
  ["#e-int", "#e-win", "#e-max"].forEach((s) => $(s).addEventListener("input", () => setSaveState("dirty", "● unsaved changes")));
  $("#edit-form").addEventListener("submit", save);
  window.addEventListener("beforeunload", (e) => { if (state.dirty) e.preventDefault(); });

  setInterval(() => { $("#clock").textContent = "UTC " + new Date().toISOString().slice(11, 19); }, 1000);
  refresh();
  setInterval(refresh, REFRESH_MS);
})();
