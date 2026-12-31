/* Ricochet UI — dependency-free SPA served by the Rust binary. */
(() => {
  "use strict";

  const app = document.getElementById("app");
  const toastEl = document.getElementById("toast");

  const state = {
    token: localStorage.getItem("ricochet_token") || "",
    me: null,
    connections: [],
    syncs: [],
    runs: [],
    notifications: [],
    notificationDeliveries: [],
    notificationKind: "slack",
    overview: null,
    demo: null,
    route: "/overview",
    theme: localStorage.getItem("ricochet_theme") || "auto",
    form: null,
    schema: { raw: [], model: [], dest: [] },
    activeRun: null,
    activeLogs: [],
    logFilter: { action: "", key: "" },
    connKind: "snowflake",
    pollTimer: null,
  };

  // ---------- tiny utilities ----------

  const $ = (id) => document.getElementById(id);

  function esc(value) {
    return String(value ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  }

  function attr(value) {
    return esc(value);
  }

  function fmtDate(iso) {
    if (!iso) return "—";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return "—";
    const sameYear = d.getFullYear() === new Date().getFullYear();
    return d.toLocaleString(undefined, {
      ...(sameYear ? {} : { year: "numeric" }),
      month: "short",
      day: "numeric",
      hour: "2-digit",
      minute: "2-digit",
    });
  }

  function fmtFullDate(iso) {
    if (!iso) return "—";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return "—";
    return d.toLocaleString(undefined, { year: "numeric", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit" });
  }

  function fmtDuration(start, end) {
    if (!start || !end) return "—";
    const ms = new Date(end).getTime() - new Date(start).getTime();
    if (!Number.isFinite(ms) || ms < 0) return "—";
    if (ms < 1000) return `${ms}ms`;
    if (ms < 60000) return `${(ms / 1000).toFixed(1)}s`;
    return `${Math.floor(ms / 60000)}m ${Math.round((ms % 60000) / 1000)}s`;
  }

  function fmtNumber(n) {
    return Number(n ?? 0).toLocaleString();
  }

  function displayValue(value) {
    if (value === null || value === undefined) return "null";
    if (typeof value === "string") return JSON.stringify(value);
    try {
      return JSON.stringify(value);
    } catch {
      return String(value);
    }
  }

  function truncate(text, max) {
    const s = String(text ?? "");
    return s.length > max ? `${s.slice(0, max - 1)}…` : s;
  }

  function shortId(id) {
    return String(id || "").slice(0, 8);
  }

  let toastTimer = null;
  function toast(message, kind = "") {
    if (!toastEl) return;
    toastEl.textContent = message;
    toastEl.className = `toast show${kind === "error" ? " error" : ""}`;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => {
      toastEl.className = "toast";
    }, 4200);
  }

  function setBusy(button, label) {
    if (!button) return;
    if (!button.dataset.original) button.dataset.original = button.innerHTML;
    button.disabled = true;
    button.innerHTML = esc(label);
  }

  function clearBusy(button) {
    if (!button) return;
    button.disabled = false;
    if (button.dataset.original) button.innerHTML = button.dataset.original;
  }

  function applyTheme() {
    if (state.theme === "auto") document.documentElement.removeAttribute("data-theme");
    else document.documentElement.setAttribute("data-theme", state.theme);
  }

  function cycleTheme() {
    state.theme = { auto: "dark", dark: "light", light: "auto" }[state.theme] || "auto";
    localStorage.setItem("ricochet_theme", state.theme);
    applyTheme();
    const btn = $("theme-btn");
    if (btn) btn.textContent = `Theme: ${state.theme}`;
  }

  // ---------- API ----------

  async function api(path, options = {}) {
    const headers = { Accept: "application/json", ...(options.headers || {}) };
    if (state.token) headers.Authorization = `Bearer ${state.token}`;
    let body = options.body;
    if (body !== undefined && typeof body !== "string") {
      headers["Content-Type"] = "application/json";
      body = JSON.stringify(body);
    }
    const res = await fetch(path, { ...options, headers, body });
    if (res.status === 401) {
      if (state.token) {
        logout(false);
        toast("Session token was rejected. Sign in again.", "error");
      }
      throw new Error("Unauthorized. Check your API token.");
    }
    if (res.status === 204) return null;
    const text = await res.text();
    let data = null;
    try {
      data = text ? JSON.parse(text) : null;
    } catch {
      data = null;
    }
    if (!res.ok) {
      throw new Error((data && data.error) || `Request failed (${res.status})`);
    }
    return data;
  }

  async function refreshAll() {
    const [me, connections, syncs, runs, overview, notifications, notificationDeliveries] = await Promise.all([
      api("/api/me"),
      api("/api/connections"),
      api("/api/syncs"),
      api("/api/runs?limit=100"),
      api("/api/overview"),
      api("/api/notifications").catch(() => []),
      api("/api/notifications/deliveries?limit=50").catch(() => []),
    ]);
    Object.assign(state, {
      me,
      connections,
      syncs,
      runs,
      overview,
      notifications: notifications || [],
      notificationDeliveries: notificationDeliveries || [],
    });
    try {
      state.demo = await api("/api/demo/status");
    } catch {
      state.demo = null;
    }
  }

  function connection(id) {
    return state.connections.find((c) => c.id === id) || null;
  }

  function sync(id) {
    return state.syncs.find((s) => s.id === id) || null;
  }

  function syncName(id) {
    return sync(id)?.name || "Deleted sync";
  }

  function latestRun(syncId) {
    return (state.overview?.latest_runs || []).find((r) => r.sync_id === syncId) || state.runs.find((r) => r.sync_id === syncId) || null;
  }

  // ---------- shared HTML fragments ----------

  function brandMark(size = 28) {
    return `<svg class="mark" style="width:${size}px;height:${size}px" viewBox="0 0 32 32" aria-hidden="true">
      <path d="M5.5 7.5 L16 18 L26 8" fill="none" stroke="currentColor" stroke-width="3.2" stroke-linecap="butt" stroke-linejoin="miter"/>
      <path d="M19.5 7.5 L26.5 7.5 L26.5 14.5" fill="none" stroke="currentColor" stroke-width="3.2" stroke-linecap="square" stroke-linejoin="miter"/>
      <rect x="5.5" y="23" width="21" height="3.2" fill="var(--rc-accent)"/>
    </svg>`;
  }

  function routeTag() {
    return `<span class="route-tag"><span class="src">Warehouse</span><span aria-hidden="true">→</span><span class="dst">Salesforce</span></span>`;
  }

  const STATUS_LABELS = { success: "Success", partial: "Partial", failed: "Failed", running: "Running" };
  function statusPill(status) {
    const label = STATUS_LABELS[status] || status || "Unknown";
    return `<span class="pill ${esc(status || "")}"><i></i>${esc(label)}</span>`;
  }

  const KIND_LABELS = { snowflake: "Snowflake", postgres: "Postgres", bigquery: "BigQuery", databricks: "Databricks", redshift: "Redshift", clickhouse: "ClickHouse", duckdb: "DuckDB", salesforce: "Salesforce", demo: "Demo", slack: "Slack", teams: "Microsoft Teams", email: "Email" };
  const WAREHOUSE_KINDS = ["snowflake", "postgres", "bigquery", "databricks", "redshift", "clickhouse", "duckdb"];
  function kindPill(kind) {
    return `<span class="pill kind-${esc(kind)}">${esc(KIND_LABELS[kind] || kind)}</span>`;
  }

  function actionPill(action) {
    const cls = { upsert: "accent", insert: "success", update: "info", delete: "warning", clear: "warning", ignore: "outline" }[action] || "outline";
    return `<span class="pill ${cls}">${esc(action)}</span>`;
  }

  function inlineCounts(run) {
    const parts = [];
    if (run.rows_inserted) parts.push(`<span class="c-ins">+${fmtNumber(run.rows_inserted)} ins</span>`);
    if (run.rows_updated) parts.push(`<span class="c-upd">~${fmtNumber(run.rows_updated)} upd</span>`);
    if (run.rows_deleted) parts.push(`<span class="c-del">−${fmtNumber(run.rows_deleted)} del</span>`);
    if (run.rows_cleared) parts.push(`<span class="c-del">∅${fmtNumber(run.rows_cleared)} clr</span>`);
    if (run.rows_skipped) parts.push(`<span class="c-skip">=${fmtNumber(run.rows_skipped)} skip</span>`);
    if (run.rows_failed) parts.push(`<span class="c-fail">!${fmtNumber(run.rows_failed)} fail</span>`);
    if (!parts.length) return `<span class="c-skip">no moves</span>`;
    return `<span class="inline-counts">${parts.join("")}</span>`;
  }

  function countsStrip(run) {
    const cells = [
      ["ins", "+", "Inserted", run.rows_inserted],
      ["upd", "~", "Updated", run.rows_updated],
      ["del", "−", "Deleted", run.rows_deleted],
      ["clr", "∅", "Cleared", run.rows_cleared],
      ["skip", "=", "Skipped", run.rows_skipped],
      ["fail", "!", "Failed", run.rows_failed],
    ];
    return `<div class="counts">${cells
      .map(([cls, sym, label, value]) => `<div class="count-cell ${cls}"><div class="k"><span aria-hidden="true">${sym}</span>${label}</div><div class="v">${fmtNumber(value)}</div></div>`)
      .join("")}</div>`;
  }

  function modeLabel(mode) {
    return { insert: "Insert only", update: "Update only", upsert: "Upsert" }[mode] || mode;
  }
  function deleteLabel(behavior) {
    return { ignore: "Keep destination records", delete: "Delete removed records", clear: "Clear mapped fields", }[behavior] || behavior;
  }
  function initialLabel(mode) {
    return { hash_diff: "Hash diff", full_reload: "Full reload" }[mode] || mode;
  }

  // ---------- shell + login ----------

  function shell(inner, active) {
    const ws = state.me?.name || "Workspace";
    const initials = ws.replace(/[^a-zA-Z0-9 ]/g, "").split(/\s+/).filter(Boolean).slice(0, 2).map((w) => w[0].toUpperCase()).join("") || "RC";
    const nav = (href, code, label, badge = "") =>
      `<a href="#${href}" class="${active === href ? "active" : ""}"${active === href ? ' aria-current="page"' : ""}><span class="nav-code">${code}</span>${label}${badge}</a>`;
    return `<div class="shell">
      <aside class="sidebar">
        <a class="sidebar-brand" href="#/overview" aria-label="Ricochet overview">
          <span class="brand">${brandMark(28)}<span class="wordmark">Ricochet</span></span>
          ${routeTag()}
        </a>
        <nav class="nav" aria-label="Primary">
          <div class="nav-section mono-label">Operate</div>
          ${nav("/overview", "00", "Overview")}
          ${nav("/syncs", "01", "Syncs")}
          ${nav("/runs", "02", "Runs")}
          <div class="nav-section mono-label">Configure</div>
          ${nav("/connections", "03", "Connections")}
          ${nav("/notifications", "05", "Notifications")}
          ${nav("/demo", "06", "Demo lab", '<span class="nav-badge">sandbox</span>')}
          <div class="nav-section mono-label">Learn</div>
          ${nav("/open-source", "L1", "Open source vs Cloud")}
          ${nav("/runtime-lineage", "L2", "Runtime &amp; lineage")}
          ${nav("/deploy-security", "L3", "Deploy &amp; security")}
        </nav>
        <div class="sidebar-foot">
          <div class="ws-chip"><span class="ws-avatar" aria-hidden="true">${esc(initials)}</span><div style="min-width:0"><div class="ws-name">${esc(ws)}</div><div class="ws-sub">Workspace</div></div></div>
          <div class="sidebar-actions">
            <button class="btn btn-sm btn-ghost theme-btn" id="theme-btn" type="button" title="Cycle color theme">Theme: ${esc(state.theme)}</button>
            <button class="btn btn-sm btn-ghost" id="logout-btn" type="button">Sign out</button>
          </div>
        </div>
      </aside>
      <main class="main"><div class="page">${inner}</div></main>
    </div>`;
  }

  function bindShell() {
    const theme = $("theme-btn");
    if (theme) theme.addEventListener("click", cycleTheme);
    const logoutBtn = $("logout-btn");
    if (logoutBtn) logoutBtn.addEventListener("click", () => logout(true));
  }

  function mount(inner, active) {
    app.innerHTML = shell(inner, active);
    bindShell();
  }

  function pageHead(eyebrow, title, sub, actions = "") {
    return `<div class="page-head">
      <div><div class="eyebrow">${eyebrow}</div><h1>${title}</h1>${sub ? `<p class="sub">${sub}</p>` : ""}</div>
      ${actions ? `<div class="page-actions">${actions}</div>` : ""}
    </div>`;
  }

  function renderLogin(message = "") {
    clearPoll();
    app.innerHTML = `<div class="login">
      <section class="login-art">
        <div>
          <div class="login-top">
            <span class="brand">${brandMark(34)}<span class="wordmark" style="font-size:22px">Ricochet</span></span>
            ${routeTag()}
          </div>
          <h1 class="login-title">Warehouse truth, <em>deflected</em> into action.</h1>
          <p class="login-copy">Open-source reverse ETL for deterministic warehouse → Salesforce syncs. Hash-diffed rows, three-level field lineage, and audit tables you can query in your own warehouse.</p>
        </div>
        <div class="login-diagram" aria-hidden="true">
          <svg viewBox="0 0 560 132" role="img">
            <rect x="1" y="34" width="170" height="64" rx="3" fill="var(--rc-bg-surface)" stroke="var(--rc-border-strong)"/>
            <rect x="1" y="34" width="4" height="64" fill="var(--rc-secondary)"/>
            <text x="18" y="58" font-family="IBM Plex Mono, monospace" font-size="11" font-weight="600" letter-spacing="1.2" fill="var(--rc-ink-primary)">WAREHOUSE</text>
            <text x="18" y="77" font-family="IBM Plex Mono, monospace" font-size="9.5" fill="var(--rc-ink-muted)">Snowflake · Postgres · more</text>
            <path d="M171 66 H262 L322 26 H388" fill="none" stroke="var(--rc-ink-secondary)" stroke-width="1.5" stroke-dasharray="4 4"/>
            <path d="M322 26 L388 26" fill="none" stroke="var(--rc-accent)" stroke-width="2"/>
            <rect x="314" y="66" width="7" height="7" fill="var(--rc-accent)"/>
            <rect x="388" y="6" width="171" height="64" rx="3" fill="var(--rc-bg-surface)" stroke="var(--rc-border-strong)"/>
            <rect x="388" y="6" width="4" height="64" fill="var(--rc-accent)"/>
            <text x="405" y="30" font-family="IBM Plex Mono, monospace" font-size="11" font-weight="600" letter-spacing="1.2" fill="var(--rc-ink-primary)">SALESFORCE</text>
            <text x="405" y="49" font-family="IBM Plex Mono, monospace" font-size="9.5" fill="var(--rc-ink-muted)">Bulk API 2.0 · upsert / clear</text>
            <path d="M322 66 V96 H388" fill="none" stroke="var(--rc-ink-muted)" stroke-width="1" stroke-dasharray="3 3"/>
            <text x="18" y="118" font-family="IBM Plex Mono, monospace" font-size="9" letter-spacing="1.1" fill="var(--rc-ink-muted)">EVERY MOVE LOGGED BACK TO RICOCHET_SYNC_RUNS / RECORD_LOGS / RECORD_HISTORY</text>
          </svg>
        </div>
      </section>
      <section class="login-panel">
        <div class="login-card">
          <div class="eyebrow">Workspace access</div>
          <h2>Sign in to the control plane</h2>
          <p>Paste the API token for a workspace. Local and hosted deployments use the same bearer-token flow.</p>
          <form class="login-form" id="login-form" novalidate>
            <label class="field">
              <span class="label">API token</span>
              <input class="input mono" id="login-token" name="token" type="password" autocomplete="off" spellcheck="false" placeholder="rc_… or your RICOCHET_API_TOKEN" required>
            </label>
            ${message ? `<div class="form-error" role="alert">${esc(message)}</div>` : ""}
            <button class="btn btn-primary btn-block" id="login-submit" type="submit">Enter workspace <span class="arrow" aria-hidden="true">→</span></button>
          </form>
          <div class="login-note">
            <strong>Local stack:</strong> use the value of <code>RICOCHET_API_TOKEN</code> from your <code>.env</code> file.<br>
            <strong>Hosted or provisioned:</strong> run <code>ricochet create-workspace --name "Acme"</code>; the token is printed once.
          </div>
          <nav class="login-public" aria-label="About Ricochet">
            <div class="mono-label">About Ricochet</div>
            ${Object.entries(PUBLIC_PAGES).map(([path, page]) => `<a href="#${esc(path)}"><span>${esc(page.nav)}</span><span aria-hidden="true">→</span></a>`).join("")}
          </nav>
        </div>
      </section>
    </div>`;
    const form = $("login-form");
    form.addEventListener("submit", async (event) => {
      event.preventDefault();
      const token = $("login-token").value.trim();
      if (!token) return;
      const btn = $("login-submit");
      setBusy(btn, "Checking token…");
      try {
        const res = await fetch("/api/me", { headers: { Authorization: `Bearer ${token}`, Accept: "application/json" } });
        if (res.status === 401) throw new Error("Token was not accepted. Check RICOCHET_API_TOKEN or create a new workspace token.");
        if (!res.ok) throw new Error(`Login failed (${res.status})`);
        const me = await res.json();
        state.token = token;
        localStorage.setItem("ricochet_token", token);
        state.me = me;
        await refreshAll();
        if (!location.hash || location.hash === "#/" || location.hash === "#/login") location.hash = "#/overview";
        else handleRoute();
      } catch (err) {
        renderLogin(err.message);
      }
    });
  }

  function logout(showToast = true) {
    clearPoll();
    state.token = "";
    localStorage.removeItem("ricochet_token");
    state.me = null;
    state.form = null;
    state.activeRun = null;
    state.activeLogs = [];
    if (isPublicRoute(state.route)) renderPublic(state.route);
    else renderLogin();
    if (showToast) toast("Signed out.");
  }

  // ---------- public information pages ----------

  function codeBlock(code) {
    return `<pre class="code-block"><code>${esc(code)}</code></pre>`;
  }

  function publicShell(inner, active) {
    const signedIn = !!(state.token && state.me);
    const navLinks = Object.entries(PUBLIC_PAGES)
      .map(([path, page]) => `<a href="#${esc(path)}" class="${active === path ? "active" : ""}"${active === path ? ' aria-current="page"' : ""}>${esc(page.nav)}</a>`)
      .join("");
    const cta = signedIn
      ? `<a class="btn btn-sm btn-primary" href="#/overview">Open workspace <span class="arrow" aria-hidden="true">→</span></a>`
      : `<a class="btn btn-sm btn-primary" href="#/login">Sign in</a>`;
    return `<div class="public-shell">
      <header class="public-header">
        <a class="brand" href="#/open-source" aria-label="Ricochet home">${brandMark(28)}<span class="wordmark">Ricochet</span></a>
        <nav class="public-nav" aria-label="Public information">${navLinks}</nav>
        <div class="public-actions">
          <button class="btn btn-sm btn-ghost" id="theme-btn" type="button" title="Cycle color theme">Theme: ${esc(state.theme)}</button>
          ${cta}
        </div>
      </header>
      <main class="public-main">${inner}</main>
      <footer class="public-footer">
        <div class="public-footer-inner">
          <div class="row" style="gap:10px"><span class="brand">${brandMark(20)}<span class="wordmark" style="font-size:15px">Ricochet</span></span><span class="note">Apache-2.0 core · source, README, and docs live in the repository.</span></div>
          <div class="public-footer-links">${navLinks}</div>
        </div>
      </footer>
    </div>`;
  }

  function renderPublic(path) {
    const page = PUBLIC_PAGES[path];
    if (!page) return renderLogin();
    app.innerHTML = publicShell(page.html(), path);
    const theme = $("theme-btn");
    if (theme) theme.addEventListener("click", cycleTheme);
  }

  function heroHtml(eyebrow, title, sub, pills) {
    return `<section class="public-hero">
      <div class="eyebrow">${esc(eyebrow)}</div>
      <h1>${esc(title)}</h1>
      ${sub ? `<p class="sub">${esc(sub)}</p>` : ""}
      ${pills ? `<div class="hero-meta">${pills.map((p) => `<span class="pill ${p.cls || "outline"}">${esc(p.label)}</span>`).join("")}</div>` : ""}
    </section>`;
  }

  function openSourceHtml() {
    const ossItems = [
      "Rust sync engine — one binary serves the API, UI, and scheduler.",
      "Warehouse sources: Snowflake, Postgres, BigQuery, Databricks, Redshift, ClickHouse, and DuckDB (local-only, self-hosted feature).",
      "Salesforce destination (Bulk API 2.0), plus demo source and destination.",
      "Sync modes insert, update, and upsert; initial hash-diff or full reload; removal behavior delete, clear, or keep.",
      "Three-level mappings: raw → model → destination.",
      "ricochet.yml + ricochet apply with strict schema validation, ${ENV_VAR} secrets, and dry-run.",
      "Slack, Teams, and SMTP notifications with a delivery log.",
      "Self-hosted UI and API, with Docker Compose.",
      "Local audit logs in Postgres plus configurable warehouse audit mirroring into RICOCHET_SYNC_RUNS, RICOCHET_RECORD_LOGS, and RICOCHET_RECORD_HISTORY (source warehouse or dedicated logging connection).",
      "Core helpers for hosted callers: warehouse query reader and dbt stats/log writer (RICOCHET_DBT_RUNS, RICOCHET_DBT_NODE_RUNS, RICOCHET_DBT_LOGS).",
      "Mapping-based lineage in record logs.",
    ];
    const cloudItems = [
      "Managed multi-tenant hosting with encrypted multi-warehouse connections (Snowflake, Postgres, BigQuery, Databricks, Redshift, ClickHouse; DuckDB local-only and rejected).",
      "Hosted reverse-ETL sync API (/api/syncs) with manual runs through a worker using the core engine and reverse_etl observability target.",
      "Observability targets: reverse_etl audit tables and dbt stats/logs via the core writer, with per-runner and dbt-target credential injection.",
      "dlt native load metadata in the destination schema (_dlt_loads, _dlt_pipeline_state, _dlt_version) with an /api/dlt/loads reader.",
      "Generic isolated HTTP sandbox runner (SANDBOX_BACKEND=http + runner/ service; fail-closed disabled default). Provider-specific Cloudflare/Fly lifecycle wrappers are optional deployment work.",
      "Rendered hosted dbt docs and lineage from sandbox-generated artifacts.",
      "OIDC/SSO/RBAC, GitHub App config pickup, and cross-system column-level lineage are on the hosted roadmap.",
      "Billing and entitlement enforcement are not implemented in this build.",
    ];
    return `${heroHtml(
      "Open core",
      "The sync engine is open source. The hosted runtime and collaboration layer are the paid product.",
      "Open-core, with a portable YAML boundary.",
      [
        { label: "Core · Apache-2.0", cls: "success" },
        { label: "Cloud · private companion", cls: "info" },
        { label: "Billing not yet open", cls: "outline" },
      ]
    )}
    <div class="doc-section">
      <div class="alert info"><div><div class="a-title">Scope of this build</div>This repository ships the Apache-2.0 core and self-hosted app. The private cloud companion adds managed hosting, multi-warehouse connections, hosted sync/dlt/dbt runners, and rendered docs + lineage; it is not required to self-host. Billing and entitlement enforcement are not implemented in this build yet.</div></div>
    </div>
    <div class="info-grid">
      <article class="card card-pad info-card">
        <div class="row-between"><div class="mono-label">OSS · available now</div><span class="pill success">Apache-2.0</span></div>
        <h3>What stays free</h3>
        <p class="help">Everything in this repository, usable on your own infrastructure today.</p>
        <ul class="info-list oss">${ossItems.map((item) => `<li>${esc(item)}</li>`).join("")}</ul>
      </article>
      <article class="card card-pad info-card">
        <div class="row-between"><div class="mono-label">Cloud · private companion</div><span class="pill info">Private companion</span></div>
        <h3>What we charge for</h3>
        <p class="help">Hosted automation, managed runtime, observability, and team controls. Not part of this OSS build.</p>
        <ul class="info-list cloud">${cloudItems.map((item) => `<li>${esc(item)}</li>`).join("")}</ul>
      </article>
    </div>
    <section class="doc-section">
      <div class="eyebrow">Side by side</div>
      <h2>The boundary, capability by capability</h2>
      <p class="section-sub">The YAML format and CLI stay open. The hosted companion builds on the same engine and the same <code class="code-inline">ricochet.yml</code> contract.</p>
      <div class="card table-wrap" style="margin-top:16px">
        <table class="compare-table">
          <thead><tr><th>Capability</th><th>Open-source core</th><th>Cloud companion <span class="pill sm info">private</span></th></tr></thead>
          <tbody>
            <tr><td>Sync engine and CLI</td><td>In this repo, Apache-2.0</td><td>Same engine; hosted <code class="code-inline">/api/syncs</code> and worker runs (manual runs use the reverse_etl target)</td></tr>
            <tr><td>Configuration</td><td><code class="code-inline">ricochet.yml</code> + <code class="code-inline">ricochet apply</code></td><td>Same YAML contract; GitHub App pickup and previews are roadmap</td></tr>
            <tr><td>Connectors</td><td>Snowflake, Postgres, BigQuery, Databricks, Redshift, ClickHouse, DuckDB (self-hosted), Salesforce, demo</td><td>Encrypted multi-warehouse connections; DuckDB rejected (local-only)</td></tr>
            <tr><td>Authentication and roles</td><td>Workspace API bearer tokens</td><td>Multi-tenant workspaces; OIDC/SSO/RBAC are roadmap</td></tr>
            <tr><td>Lineage</td><td>Mapping-based record-log lineage</td><td>Rendered hosted dbt docs + lineage graph; cross-system column-level lineage is roadmap</td></tr>
            <tr><td>dbt and dlt</td><td>Bring your own, run it yourself; core helpers for query and stats</td><td>Isolated HTTP sandbox runner (fail-closed default), per-job credential injection, dlt load metadata reader</td></tr>
            <tr><td>Observability</td><td>Postgres logs + configurable warehouse audit mirror (RICOCHET_* tables)</td><td>reverse_etl and dbt targets (RICOCHET_DBT_* stats/logs)</td></tr>
            <tr><td>Operations</td><td>Self-hosted, Docker Compose</td><td>Managed hosting and observability; GitHub App previews, drift detection, approvals, and rollback are roadmap</td></tr>
            <tr><td>Runtime and retention</td><td>Your infrastructure, your retention</td><td>Managed hosting and support; retention and pricing to be announced</td></tr>
            <tr><td>Billing and entitlement enforcement</td><td>Not implemented in this build</td><td>Not implemented in this build</td></tr>
            <tr><td>Pricing</td><td>Free</td><td>Plans to be announced</td></tr>
          </tbody>
        </table>
      </div>
    </section>
    <section class="doc-section">
      <article class="card card-pad info-card">
        <div class="eyebrow">Principle</div>
        <h3>Open format, paid leverage</h3>
        <p class="secondary" style="margin-top:8px;max-width:74ch">The YAML format and CLI stay open. We charge for hosted automation, managed runtime, full lineage, and team controls — not for locking down your sync configuration.</p>
        <div class="row" style="margin-top:16px"><a class="btn btn-primary" href="#/runtime-lineage">Runtime &amp; lineage <span class="arrow" aria-hidden="true">→</span></a><a class="btn" href="#/deploy-security">Deploy &amp; security</a></div>
      </article>
    </section>`;
  }

  function runtimeLineageHtml() {
    return `${heroHtml(
      "Runtime & lineage",
      "Bring your own project. We run it in a sandbox and show the whole path.",
      "BYO dbt and dlt projects execute in an isolated runner, observability lands in your warehouse, and rendered docs plus lineage show the path from raw sources to Salesforce fields.",
      [
        { label: "Isolated HTTP runner", cls: "success" },
        { label: "dbt/dlt observability", cls: "success" },
        { label: "Hosted docs + lineage", cls: "success" },
      ]
    )}
    <div class="doc-section">
      <div class="alert info"><div><div class="a-title">Cloud companion capabilities</div>The OSS build ships mapping-based record-log lineage and core query/stats helpers. The hosted runner, sync API, observability targets, and rendered docs + lineage live in the private cloud companion and are not part of this OSS build.</div></div>
    </div>
    <div class="info-grid">
      <article class="card card-pad info-card">
        <div class="row-between"><div class="mono-label">dbt</div><span class="pill success">Available in Cloud</span></div>
        <h3>Bring your own dbt</h3>
        <p class="help">Connect a dbt repo or upload build artifacts. Cloud runs open-source <code class="code-inline">dbt-oss</code> tooling in the isolated runner; the runner is disabled by default (fail-closed) until an operator enables <code class="code-inline">SANDBOX_BACKEND=http</code> with the <code class="code-inline">runner/</code> service.</p>
        <ul class="info-list cloud">
          <li>With repo access, the runner executes <code class="code-inline">dbt compile</code> and <code class="code-inline">dbt docs generate</code> automatically — no manual artifact upload needed.</li>
          <li>Set an optional dbt root path (<code class="code-inline">project_path</code>) for monorepos, and register multiple dbt projects per repo (one runner project per workspace/kind/name, with <code class="code-inline">project_path</code> as the dbt root).</li>
          <li>Manifest upload remains an optional fallback for projects without Cloud repo access and does not use the sandbox.</li>
          <li>Cloud renders the hosted docs site and lineage graph from the generated artifacts; column-level lineage from compiled SQL remains planned.</li>
          <li>Per-run and per-node stats plus stdout/stderr can be written to your warehouse as <code class="code-inline">RICOCHET_DBT_RUNS</code>, <code class="code-inline">RICOCHET_DBT_NODE_RUNS</code>, and <code class="code-inline">RICOCHET_DBT_LOGS</code> through the core <code class="code-inline">write_dbt_stats</code> helper.</li>
          <li>No dbt platform or dbt Cloud resale: only open-source dbt tooling is used.</li>
        </ul>
      </article>
      <article class="card card-pad info-card">
        <div class="row-between"><div class="mono-label">dlt</div><span class="pill success">Available in Cloud</span></div>
        <h3>Bring your own dlt</h3>
        <p class="help">Run open-source <code class="code-inline">dlt</code> (Apache-2.0) pipelines in an isolated runner; native load metadata is read back from the destination schema.</p>
        <ul class="info-list cloud">
          <li>dlt writes <code class="code-inline">_dlt_loads</code>, <code class="code-inline">_dlt_pipeline_state</code>, and <code class="code-inline">_dlt_version</code> in the destination schema; Cloud reads them through <code class="code-inline">/api/dlt/loads</code>.</li>
          <li>Capture pipeline schema and load metadata so dlt assets join the lineage graph.</li>
          <li>dltHub commercial toolkits and platform offerings are not bundled.</li>
          <li>Each pipeline run is isolated and receives credentials injected per runner.</li>
        </ul>
      </article>
    </div>
    <section class="doc-section">
      <div class="eyebrow">Sandbox model</div>
      <h2>Disposable runner, scoped access</h2>
      <p class="section-sub">BYO code never runs inside the control plane. Each job gets its own isolated environment with the minimum it needs.</p>
      <div class="info-grid">
        <article class="card card-pad info-card"><div class="mono-label">01 / Isolation</div><h3>Isolated runner per job</h3><p class="help">BYO scripts execute in the separate <code class="code-inline">runner/</code> service, not in the control-plane container with the encryption key or control-plane database URL.</p></article>
        <article class="card card-pad info-card"><div class="mono-label">02 / Secrets</div><h3>Scoped credential injection</h3><p class="help">Per-runner and dbt-target credential injection supplies only the connection config a job needs. No control-plane master key enters the sandbox.</p></article>
        <article class="card card-pad info-card"><div class="mono-label">03 / Fail-closed</div><h3>Disabled by default</h3><p class="help"><code class="code-inline">SANDBOX_BACKEND</code> defaults to <code class="code-inline">disabled</code>; operators must deploy the runner service and opt in to <code class="code-inline">http</code> before any job can execute.</p></article>
        <article class="card card-pad info-card"><div class="mono-label">04 / Providers</div><h3>Bring your own runtime</h3><p class="help">The HTTP runner is backend-agnostic. Provider-specific Cloudflare/Fly lifecycle wrappers are optional deployment work.</p></article>
      </div>
    </section>
    <section class="doc-section">
      <div class="eyebrow">Unified lineage</div>
      <h2>One graph from raw source to Salesforce field</h2>
      <p class="section-sub">Rendered dbt docs and lineage join raw sources, dbt/dlt assets, Ricochet models, and Salesforce fields.</p>
      <div class="lineage-flow" role="img" aria-label="Lineage path from raw sources through dbt or dlt assets and Ricochet model to Salesforce fields">
        <div class="flow-node src"><div class="k">Raw</div><div class="v">Sources &amp; tables</div></div>
        <span class="flow-arrow" aria-hidden="true">→</span>
        <div class="flow-node mid"><div class="k">Transform</div><div class="v">dbt / dlt assets</div></div>
        <span class="flow-arrow" aria-hidden="true">→</span>
        <div class="flow-node mid"><div class="k">Model</div><div class="v">Ricochet model</div></div>
        <span class="flow-arrow" aria-hidden="true">→</span>
        <div class="flow-node dst"><div class="k">Destination</div><div class="v">Salesforce fields</div></div>
      </div>
      <div class="info-grid">
        <article class="card card-pad info-card"><div class="row-between"><div class="mono-label">Graph</div><span class="pill success">Available in Cloud</span></div><h3>Rendered docs + lineage</h3><p class="help">Hosted dbt docs and a lineage graph built from sandbox-generated artifacts; cross-system column-level lineage remains planned.</p></article>
        <article class="card card-pad info-card"><div class="row-between"><div class="mono-label">History</div><span class="pill warning">Planned</span></div><h3>Run history overlay</h3><p class="help">See which runs touched an asset and which fields changed, backed by record logs.</p></article>
        <article class="card card-pad info-card"><div class="row-between"><div class="mono-label">Impact</div><span class="pill warning">Planned</span></div><h3>What breaks if this column changes?</h3><p class="help">Trace downstream models and Salesforce fields before a dbt change or sync update ships.</p></article>
      </div>
    </section>
    <section class="doc-section">
      <div class="eyebrow">Runtime data &amp; docs</div>
      <h2>Stats go to your warehouse. Docs stay under your control.</h2>
      <p class="section-sub">Cloud companion features, not part of this OSS build. The control plane keeps orchestration metadata; customer data stays under customer controls.</p>
      <div class="info-grid">
        <article class="card card-pad info-card">
          <div class="row-between"><div class="mono-label">dbt stats &amp; logs</div><span class="pill success">Available in Cloud</span></div>
          <h3>Logs go to your warehouse</h3>
          <p class="help">When warehouse log/stats sync is enabled, per-run and per-node stats plus stdout/stderr are written into customer-owned warehouse tables (Snowflake, Postgres, Redshift, BigQuery, Databricks, ClickHouse, and feature-enabled DuckDB).</p>
          <ul class="info-list cloud">
            <li><code class="code-inline">RICOCHET_DBT_*</code> tables hold runtime, status, rows affected where available, thread, and log excerpts or errors.</li>
            <li>The hosted control plane retains only the orchestration metadata it needs: run id, status, timestamps, and config/commit reference.</li>
            <li>Raw manifests and full dbt logs and profiles are not retained in the control plane. Retention and access stay under the customer's warehouse controls.</li>
          </ul>
          <div class="runtime-flow" role="img" aria-label="dbt run flows to node timings, status, and logs, then to customer warehouse stats tables">
            <span class="rf-node src">dbt run</span><span class="rf-arrow" aria-hidden="true">→</span><span class="rf-node">node timings / status / logs</span><span class="rf-arrow" aria-hidden="true">→</span><span class="rf-node dst">customer warehouse stats tables</span>
          </div>
        </article>
        <article class="card card-pad info-card">
          <div class="row-between"><div class="mono-label">dbt docs</div><span class="pill success">Available in Cloud</span></div>
          <h3>Versioned hosted docs site</h3>
          <p class="help">Docs generated from the customer's dbt project, tied to a commit, and served at a workspace docs URL with access control.</p>
          <ul class="info-list cloud">
            <li>When Cloud has repo access, the runner executes <code class="code-inline">dbt compile</code> and <code class="code-inline">dbt docs generate</code> from the connected repository, then returns the manifest/catalog; Cloud renders the hosted docs site and lineage graph from those artifacts.</li>
            <li>Supports an optional <code class="code-inline">project_path</code> dbt root for monorepos and multiple dbt projects per repo.</li>
            <li>Manifest upload remains an optional fallback for projects without Cloud repo access and does not use the sandbox.</li>
            <li>Versioned by commit; private by default if desired, with auth in front of the workspace docs URL (for example Cloudflare Access).</li>
            <li>Generated docs HTML, lineage metadata, and capability URLs are kept in Cloud Postgres for the MVP; raw manifests and logs are not stored.</li>
          </ul>
          <div class="runtime-flow" role="img" aria-label="Connected dbt repo is compiled and docs-generated in the sandbox, then Cloud renders the hosted docs site and lineage from the returned artifacts">
            <span class="rf-node src">connected dbt repo</span><span class="rf-arrow" aria-hidden="true">→</span><span class="rf-node">runner: dbt compile + docs generate</span><span class="rf-arrow" aria-hidden="true">→</span><span class="rf-node dst">Cloud renders docs + lineage</span>
          </div>
        </article>
      </div>
      <div class="card table-wrap" style="margin-top:16px">
        <table class="compare-table">
          <thead><tr><th>Data</th><th>Where it lives</th></tr></thead>
          <tbody>
            <tr><td>Orchestration metadata</td><td>Hosted control plane: run id, status, timestamps, config/commit reference</td></tr>
            <tr><td>Per-run / per-node stats, timings, log excerpts, errors</td><td>Customer-owned warehouse tables (<code class="code-inline">RICOCHET_DBT_*</code>) when warehouse log/stats sync is enabled</td></tr>
            <tr><td>dlt load metadata</td><td>Native <code class="code-inline">_dlt_loads</code>, <code class="code-inline">_dlt_pipeline_state</code>, and <code class="code-inline">_dlt_version</code> in the destination schema, read by <code class="code-inline">/api/dlt/loads</code></td></tr>
            <tr><td>Raw dbt manifests and full dbt logs/profiles</td><td>Not retained in the hosted control plane; customer-side retention and access controls apply</td></tr>
            <tr><td>Generated docs HTML, lineage metadata, capability URLs</td><td>Stored in Cloud Postgres for the MVP; docs HTML is rendered by Cloud from artifacts returned by the sandbox (or optional manifest upload)</td></tr>
          </tbody>
        </table>
      </div>
    </section>
    <section class="doc-section">
      <article class="card card-pad info-card">
        <div class="eyebrow">Why sandboxing first</div>
        <h3>No BYO code execution without a sandbox</h3>
        <p class="secondary" style="margin-top:8px;max-width:78ch">BYO dbt and dlt mean running user-supplied code near warehouse credentials and customer data. Each job runs in an isolated sandbox with credentials injected per runner/dbt target, no access to control-plane secrets, and resource limits. The generic HTTP runner (<code class="code-inline">SANDBOX_BACKEND=http</code> plus the <code class="code-inline">runner/</code> service) is fail-closed: <code class="code-inline">SANDBOX_BACKEND</code> defaults to <code class="code-inline">disabled</code> until an operator deploys and enables it. Provider-specific Cloudflare/Fly lifecycle wrappers are optional deployment work.</p>
        <div class="row" style="margin-top:16px"><a class="btn btn-primary" href="#/deploy-security">Deploy &amp; security <span class="arrow" aria-hidden="true">→</span></a><a class="btn" href="#/open-source">Open source vs Cloud</a></div>
      </article>
    </section>`;
  }

  function deploySecurityHtml() {
    const envRows = [
      ["DATABASE_URL", "Postgres connection string for the control plane.", "Required"],
      ["RICOCHET_ENCRYPTION_KEY", "Encrypts connection and notification configs at rest with workspace-bound AAD.", "Required"],
      ["RICOCHET_API_TOKEN", "Local or single-tenant bootstrap token only. Never use in hosted multi-tenant.", "Local only"],
      ["RICOCHET_ALLOW_LOOPBACK_CONNECTORS", "Must be false in production.", "false in production"],
    ];
    const controls = [
      "API bearer tokens are hashed at rest.",
      "Workloads are scoped to a workspace.",
      "CSP and security headers, with no third-party web assets.",
      "No-store API responses.",
      "Connector validation: Slack/Teams/Microsoft hosts, Salesforce and Databricks domains, Snowflake identifiers, Postgres/Redshift host rules, ClickHouse endpoints, and DuckDB local file paths (with loopback test overrides disabled by default).",
      "Connection and notification configs encrypted at rest with workspace-bound AAD.",
    ];
    const limits = [
      "Long-lived, full-scope API tokens; no OIDC sessions yet.",
      "Sync state, logs, and demo rows are plaintext in Postgres; only connection and notification configs are encrypted at rest.",
      "One deployment-wide encryption key.",
      "The self-hosted app has no sandboxed runner; the cloud companion's generic HTTP runner is fail-closed (SANDBOX_BACKEND=disabled by default).",
      "Live cloud connectors and provider-specific sandbox wrappers have not been verified against production accounts here.",
      "Cloudflare origin, Tunnel, and Access settings are operator-managed.",
    ];
    return `${heroHtml(
      "Deploy & security",
      "Run it yourself, or let us host it.",
      "One Docker image works everywhere: self-host with Docker Compose, or run the hosted beta on Render, then Fly.io + Neon behind Cloudflare at scale.",
      [
        { label: "Self-host now", cls: "success" },
        { label: "Hosted beta · Render", cls: "info" },
        { label: "Apache-2.0", cls: "outline" },
      ]
    )}
    <div class="doc-section">
      <div class="eyebrow">Deploy options</div>
      <h2>Same image, three operating models</h2>
      <div class="info-grid">
        <article class="card card-pad info-card">
          <div class="row-between"><div class="mono-label">Self-host</div><span class="pill success">Available</span></div>
          <h3>Docker Compose</h3>
          <p class="help">App binds to 127.0.0.1, runs as a read-only container, requires a Postgres password, and reads secrets from the environment.</p>
          ${codeBlock("docker compose up --build")}
          <p class="help">Apply a sync config once the stack is up:</p>
          ${codeBlock("ricochet apply --file ricochet.yml --dry-run\nricochet apply --file ricochet.yml")}
        </article>
        <article class="card card-pad info-card">
          <div class="row-between"><div class="mono-label">Hosted beta</div><span class="pill info">First beta</span></div>
          <h3>Render</h3>
          <p class="help">The recommended hosted path for the first beta: the same Docker image on Render with managed Postgres.</p>
          <ul class="info-list oss">
            <li>Always managed Postgres with backups and TLS.</li>
            <li>Cloudflare Access, WAF, and rate limits in front.</li>
            <li>Secrets supplied as environment variables, never baked into the image.</li>
          </ul>
        </article>
        <article class="card card-pad info-card">
          <div class="row-between"><div class="mono-label">At scale</div><span class="pill outline">Path</span></div>
          <h3>Fly.io + Neon + Cloudflare Tunnel</h3>
          <p class="help">When you outgrow a single Render service, run the same Docker image on Fly.io with Neon Postgres behind Cloudflare Tunnel.</p>
          <ul class="info-list cloud">
            <li>Keep managed Postgres backups and TLS.</li>
            <li>Keep Cloudflare Access, WAF, and rate limits in front.</li>
            <li>Cloudflare origin, Tunnel, and Access settings remain operator-managed.</li>
          </ul>
        </article>
      </div>
    </div>
    <section class="doc-section">
      <div class="eyebrow">Configuration</div>
      <h2>Environment variables that matter</h2>
      <div class="card table-wrap" style="margin-top:16px">
        <table class="compare-table">
          <thead><tr><th>Variable</th><th>Purpose</th><th>Notes</th></tr></thead>
          <tbody>${envRows.map(([name, purpose, note]) => `<tr><td><code class="code-inline">${esc(name)}</code></td><td>${esc(purpose)}</td><td>${esc(note)}</td></tr>`).join("")}</tbody>
        </table>
      </div>
    </section>
    <section class="doc-section">
      <div class="eyebrow">Security controls</div>
      <h2>What is in place today</h2>
      <div class="info-grid">
        <article class="card card-pad info-card">
          <div class="row-between"><div class="mono-label">Present</div><span class="pill success">Shipped</span></div>
          <h3>Controls in this build</h3>
          <ul class="info-list oss">${controls.map((item) => `<li>${esc(item)}</li>`).join("")}</ul>
        </article>
        <article class="card card-pad info-card">
          <div class="row-between"><div class="mono-label">Limits</div><span class="pill warning">Honest</span></div>
          <h3>Known limits today</h3>
          <ul class="info-list limits">${limits.map((item) => `<li>${esc(item)}</li>`).join("")}</ul>
        </article>
      </div>
    </section>
    <section class="doc-section">
      <article class="card card-pad info-card">
        <div class="eyebrow">In the cloud companion</div>
        <h3>What the private cloud adds</h3>
        <p class="secondary" style="margin-top:8px;max-width:78ch">Encrypted multi-warehouse connections (Snowflake, Postgres, BigQuery, Databricks, Redshift, ClickHouse; DuckDB rejected as local-only), a hosted <code class="code-inline">/api/syncs</code> API with worker runs using the <code class="code-inline">reverse_etl</code> target, <code class="code-inline">reverse_etl</code> and <code class="code-inline">dbt</code> observability targets, dlt native load metadata via <code class="code-inline">/api/dlt/loads</code>, a generic isolated HTTP runner (fail-closed <code class="code-inline">disabled</code> default), rendered hosted dbt docs + lineage, and per-runner/dbt-target credential injection. OIDC/SSO/RBAC, GitHub App pickup, provider-specific Cloudflare/Fly sandbox wrappers, and billing/entitlements remain roadmap or optional deployment work. None of this is required for self-hosting; live connectors are mock/local-tested, not live-provider-verified in this build.</p>
        <div class="row" style="margin-top:16px"><a class="btn btn-primary" href="#/open-source">Open source vs Cloud <span class="arrow" aria-hidden="true">→</span></a><a class="btn" href="#/runtime-lineage">Runtime &amp; lineage</a></div>
      </article>
    </section>`;
  }

  const PUBLIC_PAGES = {
    "/open-source": { nav: "Open source vs Cloud", html: openSourceHtml },
    "/runtime-lineage": { nav: "Runtime & lineage", html: runtimeLineageHtml },
    "/deploy-security": { nav: "Deploy & security", html: deploySecurityHtml },
  };

  function isPublicRoute(path) {
    return Object.prototype.hasOwnProperty.call(PUBLIC_PAGES, path);
  }

  // ---------- overview ----------

  function overviewHtml() {
    const o = state.overview || { connections: 0, syncs: 0, enabled_syncs: 0, runs: 0, failed_runs: 0, recent_runs: [] };
    const warehouseCounts = {};
    state.connections.forEach((c) => {
      if (WAREHOUSE_KINDS.includes(c.kind)) warehouseCounts[c.kind] = (warehouseCounts[c.kind] || 0) + 1;
    });
    const warehouseKinds = Object.keys(warehouseCounts);
    const salesforceCount = state.connections.filter((c) => c.kind === "salesforce").length;
    const demoCount = state.connections.filter((c) => c.kind === "demo").length;
    const warehouseLabel = warehouseKinds.length === 1 ? KIND_LABELS[warehouseKinds[0]] : "Warehouse";
    const warehouseMeta = warehouseKinds.length
      ? warehouseKinds.map((k) => `${warehouseCounts[k]} ${KIND_LABELS[k]}`).join(" · ")
      : demoCount ? "demo connector · hash diff" : "Snowflake, Postgres, BigQuery + more";
    const hasDemo = !!state.demo;
    const heroActions = [
      hasDemo
        ? `<a class="btn btn-primary" href="#/demo">Open demo sync <span class="arrow" aria-hidden="true">→</span></a>`
        : `<button class="btn btn-primary" id="quick-demo" type="button">Set up demo lab <span class="arrow" aria-hidden="true">→</span></button>`,
      `<a class="btn" href="#/syncs/new">New sync</a>`,
    ].join("");

    const recent = (o.recent_runs || []).map((run) => `<tr>
        <td><div class="td-main">${esc(syncName(run.sync_id))}</div><div class="td-sub mono">${esc(shortId(run.id))} · ${esc(run.trigger)}</div></td>
        <td>${statusPill(run.status)}</td>
        <td class="nowrap">${esc(fmtDate(run.started_at))}</td>
        <td class="nowrap num">${esc(fmtDuration(run.started_at, run.finished_at))}</td>
        <td>${inlineCounts(run)}</td>
        <td class="td-actions"><a class="btn btn-sm btn-ghost" href="#/runs/${esc(run.id)}">Inspect</a></td>
      </tr>`).join("");

    const onboarding = !state.syncs.length ? `<div class="card" style="margin-top:16px">
      <div class="card-head"><h2>Bring up your first route</h2><span class="mono-label">3 moves</span></div>
      <div class="card-body grid" style="grid-template-columns:repeat(auto-fit,minmax(220px,1fr))">
        <div><div class="mono-label">01 / Connect</div><p style="margin-top:6px;font-weight:500">Add a warehouse + Salesforce</p><p class="help" style="margin-top:4px">Snowflake, Postgres, BigQuery, Databricks, Redshift, ClickHouse, or self-hosted DuckDB. Salesforce uses client-credentials OAuth. Configs are encrypted at rest.</p></div>
        <div><div class="mono-label">02 / Map</div><p style="margin-top:6px;font-weight:500">Raw → model → destination</p><p class="help" style="margin-top:4px">Load schemas and let smart mapping line up columns; review every row before saving.</p></div>
        <div><div class="mono-label">03 / Sync</div><p style="margin-top:6px;font-weight:500">Pick a mode and schedule</p><p class="help" style="margin-top:4px">Upsert, insert, or update; hash-diff or full reload; deletes, clears, or keep.</p></div>
      </div>
    </div>` : "";

    return `${pageHead(
      "Control plane",
      "Overview",
      "Routes from warehouse models into operational tools, with every move accounted for.",
      `<a class="btn" href="#/connections">Connections</a><a class="btn" href="#/syncs/new">New sync</a>`
    )}
    <section class="hero">
      <div>
        <div class="eyebrow">${hasDemo ? "Demo lab ready" : "Warehouse → Salesforce"}</div>
        <h2>${state.syncs.length ? "Your routes are armed." : "Route warehouse truth into the tools your team uses."}</h2>
        <p>${state.syncs.length ? "Hash-diffed pushes, explicit field lineage, and warehouse audit tables. Pick a sync, run it, and inspect exactly which records moved." : "Start with the local demo lab to exercise a full sync loop, or connect a warehouse (Snowflake, Postgres, BigQuery, Databricks, Redshift, ClickHouse, or self-hosted DuckDB) and Salesforce org."}</p>
        <div class="hero-actions">${heroActions}</div>
      </div>
      <div class="hero-panel">
        <div class="mono-label" style="margin-bottom:10px">Active route</div>
        <div class="route-diagram">
          <div class="route-node src"><span class="dot" aria-hidden="true"></span><span class="route-label">${warehouseLabel}</span><span class="route-meta">${warehouseMeta}</span></div>
          <div class="route-wire accent" aria-hidden="true"></div>
          <div class="route-node dst"><span class="dot" aria-hidden="true"></span><span class="route-label">Salesforce</span><span class="route-meta">${salesforceCount ? `${salesforceCount} conn · Bulk API 2.0` : demoCount ? "demo connector · bulk upsert" : "Bulk API 2.0"}</span></div>
        </div>
      </div>
    </section>
    <div class="grid grid-4">
      <div class="card stat"><span class="stat-edge"></span><div class="stat-label">Syncs</div><div class="stat-value">${fmtNumber(o.enabled_syncs)}<span class="muted" style="font-size:16px;font-weight:400"> / ${fmtNumber(o.syncs)}</span></div><div class="stat-meta">enabled / total</div></div>
      <div class="card stat"><span class="stat-edge"></span><div class="stat-label">Connections</div><div class="stat-value">${fmtNumber(o.connections)}</div><div class="stat-meta">warehouse, CRM, sandbox</div></div>
      <div class="card stat"><span class="stat-edge"></span><div class="stat-label">Runs</div><div class="stat-value">${fmtNumber(o.runs)}</div><div class="stat-meta">all recorded sync runs</div></div>
      <div class="card stat ${o.failed_runs ? "alert" : ""}"><span class="stat-edge"></span><div class="stat-label">Needs attention</div><div class="stat-value">${fmtNumber(o.failed_runs)}</div><div class="stat-meta">partial or failed runs</div></div>
    </div>
    <div class="card" style="margin-top:16px">
      <div class="card-head"><h2>Recent runs</h2><a class="btn btn-sm btn-ghost" href="#/runs">All runs <span class="arrow" aria-hidden="true">→</span></a></div>
      ${recent ? `<div class="table-wrap"><table><thead><tr><th>Sync</th><th>Status</th><th>Started</th><th>Duration</th><th>Moves</th><th></th></tr></thead><tbody>${recent}</tbody></table></div>` : `<div class="inline-empty">No runs yet. ${hasDemo ? "Open the demo sync and run it to see your first diff." : "Set up the demo lab for a 30-second end-to-end test."}</div>`}
    </div>
    ${onboarding}`;
  }

  function viewOverview() {
    mount(overviewHtml(), "/overview");
    const quick = $("quick-demo");
    if (quick) quick.addEventListener("click", () => setupDemo(quick));
  }

  // ---------- syncs list ----------

  function syncCard(s) {
    const latest = latestRun(s.id);
    const src = connection(s.source_connection_id);
    const dst = connection(s.destination_connection_id);
    const schedule = s.schedule_cron ? `<span class="mono">${esc(s.schedule_cron)}</span>` : "Manual / API only";
    const logTarget = s.logging_connection_id ? connection(s.logging_connection_id) : null;
    const logLine = s.logging_enabled
      ? (s.logging_connection_id
          ? `${esc(logTarget?.name || "configured connection")}${s.logging_database ? ` · ${esc(s.logging_database)}` : ""}${s.logging_schema ? `.${esc(s.logging_schema)}` : ""}`
          : "Source connection")
      : "Disabled";
    const next = s.schedule_cron && s.enabled ? (s.next_run_at ? fmtDate(s.next_run_at) : "—") : "—";
    const latestLine = latest ? `${statusPill(latest.status)} ${inlineCounts(latest)}` : `<span class="muted">Never run</span>`;
    return `<article class="card sync-card ${s.enabled ? "active" : ""}">
      <div class="row-between" style="align-items:flex-start">
        <div style="min-width:0">
          <div class="mono-label">${esc(src?.kind || "source")} → ${esc(dst?.kind || "destination")}</div>
          <h3 style="margin-top:4px">${esc(s.name)}</h3>
        </div>
        <div class="row" style="gap:6px">${s.enabled ? `<span class="pill success">Enabled</span>` : `<span class="pill outline">Paused</span>`}</div>
      </div>
      <div class="route" aria-label="Data route"><span class="node src">${esc(s.raw_table)}</span><span aria-hidden="true">→</span><span class="node">${esc(s.model_table)}</span><span aria-hidden="true">→</span><span class="node dst">${esc(s.destination_object)}</span></div>
      <div class="sync-meta">
        <div><div class="k">Mode</div><div class="v">${esc(modeLabel(s.sync_mode))} · ${esc(initialLabel(s.initial_sync_mode))}</div></div>
        <div><div class="k">On removal</div><div class="v">${esc(deleteLabel(s.delete_behavior))}</div></div>
        <div><div class="k">Schedule (UTC)</div><div class="v">${schedule}</div></div>
        <div><div class="k">Next run</div><div class="v">${esc(next)}</div></div>
        <div><div class="k">Batch / workers</div><div class="v num">${fmtNumber(s.batch_size)} rows × ${fmtNumber(s.parallelism)}</div></div>
        <div><div class="k">Audit log target</div><div class="v">${logLine}</div></div>
        <div><div class="k">Last run</div><div class="v" style="margin-top:3px">${latestLine}</div></div>
      </div>
      <div class="sync-card-foot">
        <button class="btn btn-sm btn-primary" type="button" data-run-sync="${esc(s.id)}">Run now <span class="arrow" aria-hidden="true">→</span></button>
        <a class="btn btn-sm" href="#/syncs/${esc(s.id)}">Edit</a>
        ${latest ? `<a class="btn btn-sm btn-ghost" href="#/runs/${esc(latest.id)}">Last run</a>` : ""}
        <span class="spacer"></span>
        <button class="btn btn-sm btn-danger" type="button" data-delete-sync="${esc(s.id)}" data-sync-name="${attr(s.name)}">Delete</button>
      </div>
    </article>`;
  }

  function viewSyncs() {
    const body = state.syncs.length
      ? `<div class="sync-grid">${state.syncs.map(syncCard).join("")}</div>`
      : `<div class="card"><div class="empty-state"><div class="es-mark" aria-hidden="true">→</div><h3>No syncs configured yet</h3><p>Connect a warehouse and Salesforce, point at a modeled table, and preview the exact destination diff before writing a single record.</p><div class="row" style="justify-content:center"><a class="btn btn-primary" href="#/syncs/new">New sync</a>${state.demo ? "" : `<button class="btn" id="syncs-demo" type="button">Set up demo lab</button>`}</div></div></div>`;
    mount(
      `${pageHead("Routes", "Syncs", "Each sync maps a raw table through a modeled table into one destination object, then tracks what has already landed.", `<a class="btn" href="#/demo">Demo lab</a><a class="btn btn-primary" href="#/syncs/new">New sync <span class="arrow" aria-hidden="true">→</span></a>`)}${body}`,
      "/syncs"
    );
    const demoBtn = $("syncs-demo");
    if (demoBtn) demoBtn.addEventListener("click", () => setupDemo(demoBtn));
    app.querySelectorAll("[data-run-sync]").forEach((btn) => btn.addEventListener("click", () => runSyncAndOpen(btn.dataset.runSync, btn)));
    app.querySelectorAll("[data-delete-sync]").forEach((btn) =>
      btn.addEventListener("click", async () => {
        if (!confirm(`Delete sync "${btn.dataset.syncName}"? Its run history and logs will also be removed.`)) return;
        setBusy(btn, "Deleting…");
        try {
          await api(`/api/syncs/${btn.dataset.deleteSync}`, { method: "DELETE" });
          await refreshAll();
          toast("Sync deleted.");
          renderCurrent();
        } catch (err) {
          toast(err.message, "error");
          clearBusy(btn);
        }
      })
    );
  }

  async function setupDemo(button) {
    setBusy(button, "Setting up demo…");
    try {
      await api("/api/demo/setup", { method: "POST" });
      await refreshAll();
      toast("Demo lab ready: 10 modeled accounts are staged for the Account object.");
      navigate("/demo");
    } catch (err) {
      toast(err.message, "error");
      clearBusy(button);
    }
  }

  async function runSyncAndOpen(syncId, button) {
    setBusy(button, "Starting…");
    try {
      const res = await api(`/api/syncs/${syncId}/run`, { method: "POST" });
      toast("Run queued. The engine is executing it now.");
      navigate(`/runs/${res.run_id}`);
    } catch (err) {
      toast(err.message, "error");
      clearBusy(button);
    }
  }

  // ---------- runs list + detail ----------

  function viewRuns() {
    const rows = state.runs.map((run) => `<tr>
        <td><div class="td-main">${esc(syncName(run.sync_id))}</div><div class="td-sub mono">${esc(run.id)}</div></td>
        <td>${statusPill(run.status)}</td>
        <td><span class="pill outline">${esc(run.trigger)}</span></td>
        <td class="nowrap">${esc(fmtDate(run.started_at))}</td>
        <td class="nowrap num">${esc(fmtDuration(run.started_at, run.finished_at))}</td>
        <td>${inlineCounts(run)}</td>
        <td class="td-actions"><a class="btn btn-sm btn-ghost" href="#/runs/${esc(run.id)}">Inspect</a></td>
      </tr>`).join("");
    const body = state.runs.length
      ? `<div class="card"><div class="table-wrap"><table><thead><tr><th>Sync / run</th><th>Status</th><th>Trigger</th><th>Started</th><th>Duration</th><th>Moves</th><th></th></tr></thead><tbody>${rows}</tbody></table></div></div>`
      : `<div class="card"><div class="empty-state"><div class="es-mark" aria-hidden="true">≡</div><h3>No runs recorded yet</h3><p>Run a sync manually, trigger it from the API, or let the UTC scheduler fire it. Every run appears here with record-level logs.</p><div class="row" style="justify-content:center"><a class="btn btn-primary" href="#/syncs">Go to syncs</a><a class="btn" href="#/demo">Demo lab</a></div></div></div>`;
    mount(`${pageHead("Execution", "Runs", "Every attempt is recorded, including per-record outcomes, changed fields, row hashes, and errors.")}${body}`, "/runs");
  }

  function clearPoll() {
    if (state.pollTimer) {
      clearTimeout(state.pollTimer);
      state.pollTimer = null;
    }
  }

  function fieldValueHtml(value, kind) {
    if (value === null || value === undefined) return `<span class="${kind} null">null</span>`;
    return `<span class="${kind}">${esc(displayValue(value))}</span>`;
  }

  function changeTableHtml(changed) {
    const entries = Object.entries(changed || {});
    if (!entries.length) return `<p class="help">No field-level diffs recorded for this row.</p>`;
    return `<div class="table-wrap"><table class="change-table"><thead><tr><th>Field</th><th>Before</th><th>After</th></tr></thead><tbody>${entries
      .map(([field, diff]) => `<tr><td class="fname">${esc(field)}</td><td>${fieldValueHtml(diff?.from, "from")}</td><td>${fieldValueHtml(diff?.to, "to")}</td></tr>`)
      .join("")}</tbody></table></div>`;
  }

  function lineageHtml(lineage) {
    if (!Array.isArray(lineage) || !lineage.length) return `<span class="help">No mapping lineage recorded.</span>`;
    return `<div class="lineage">${lineage
      .map((m) => `<span class="lineage-chip"><span class="raw">${esc(m.raw_column)}</span><span aria-hidden="true">→</span>${esc(m.model_column)}<span aria-hidden="true">→</span><span class="dst">${esc(m.destination_field)}</span></span>`)
      .join("")}</div>`;
  }

  function changeSummary(log) {
    const fields = Object.keys(log.changed_fields || {});
    if (!fields.length) return log.action === "ignore" ? "Removed from model; destination left untouched" : "No field changes";
    if (fields.length === 1) return `${fields[0]} changed`;
    if (fields.length === 2) return `${fields[0]}, ${fields[1]} changed`;
    return `${fields[0]}, ${fields[1]} +${fields.length - 2} more changed`;
  }

  function logRowHtml(log) {
    const changedKeys = Object.keys(log.changed_fields || {});
    return `<details class="log-row">
      <summary>
        <div class="log-key"><span>${esc(log.record_key)}</span>${log.error ? `<span><span class="pill failed sm">error</span></span>` : ""}</div>
        <div>${actionPill(log.action)}</div>
        <div class="log-summary">${esc(changeSummary(log))}</div>
        <div class="log-dest" title="${attr(log.destination_record_id || "not written")}">${log.destination_record_id ? esc(log.destination_record_id) : "not written"}</div>
        <div class="log-chevron" aria-hidden="true">+</div>
      </summary>
      <div class="log-body">
        ${log.error ? `<div class="alert log-error"><div><div class="a-title">Destination rejected this record</div><div>${esc(log.error)}</div></div></div>` : ""}
        ${log.action === "ignore" ? `<p class="help">The row left the model. Delete behavior is set to keep, so the destination record and its fields were not touched.</p>` : changeTableHtml(log.changed_fields)}
        <div><div class="section-title" style="margin-bottom:7px">Mapping lineage · ${changedKeys.length} changed field${changedKeys.length === 1 ? "" : "s"}</div>${lineageHtml(log.lineage)}</div>
        <div class="log-meta">
          <span>destination id: ${esc(log.destination_record_id || "not written")}</span>
          <span title="${attr(log.row_hash || "")}">row hash: ${esc((log.row_hash || "—").slice(0, 16))}${log.row_hash ? "…" : ""}</span>
          <span>at: ${esc(fmtFullDate(log.occurred_at))}</span>
          ${log.created === true ? "<span>created: yes</span>" : log.created === false ? "<span>created: no</span>" : ""}
        </div>
      </div>
    </details>`;
  }

  function filteredLogsHtml() {
    const logs = state.activeLogs || [];
    if (!logs.length) {
      return `<div class="inline-empty">No individual record logs for this run. That usually means every row was unchanged and skipped, or the run failed before records were processed.</div>`;
    }
    const action = state.logFilter.action;
    const key = state.logFilter.key.trim().toLowerCase();
    const filtered = logs.filter((l) => (!action || l.action === action) && (!key || String(l.record_key || "").toLowerCase().includes(key)));
    if (!filtered.length) return `<div class="inline-empty">No record logs match these filters.</div>`;
    return `<div class="logs">${filtered.map(logRowHtml).join("")}</div>`;
  }

  function renderRunDetail() {
    const run = state.activeRun;
    if (!run) return;
    const logs = state.activeLogs || [];
    const running = run.status === "running";

    const inner = `<a class="crumb" href="#/runs"><span aria-hidden="true">←</span> All runs</a>
      <div class="run-head">
        <div>
          <div class="eyebrow">Run detail</div>
          <div class="run-title" style="margin-top:6px"><h1>${esc(syncName(run.sync_id))}</h1>${statusPill(run.status)}${running ? "" : `<a class="btn btn-sm" href="#/syncs/${esc(run.sync_id)}">Edit sync</a>`}</div>
          <div class="help" style="margin-top:8px"><span class="mono">${esc(run.id)}</span> · ${esc(run.trigger)} trigger · started ${esc(fmtFullDate(run.started_at))}${run.finished_at ? ` · finished ${esc(fmtFullDate(run.finished_at))}` : ""} · ${fmtNumber(run.rows_read)} rows read</div>
        </div>
        <div class="page-actions">${sync(run.sync_id) ? `<button class="btn btn-primary" id="run-again" type="button">Run again <span class="arrow" aria-hidden="true">→</span></button>` : ""}</div>
      </div>
      ${running ? `<div class="alert info" style="margin-bottom:16px"><div><div class="a-title">Run in progress</div><div>The engine is pushing rows in batches. This view refreshes when the run completes.</div></div></div>` : ""}
      ${run.error ? `<div class="alert" style="margin-bottom:16px"><div><div class="a-title">Run failed before completion</div><div>${esc(run.error)}</div></div></div>` : ""}
      ${run.logging_error ? `<div class="alert warning" style="margin-bottom:16px"><div><div class="a-title">Warehouse audit writeback failed</div><div>${esc(run.logging_error)}</div><div class="help" style="margin-top:4px">The destination sync result above still stands. The control-plane record log below is intact.</div></div></div>` : ""}
      <div style="margin-bottom:16px">${countsStrip(run)}</div>
      <div class="card">
        <div class="card-head">
          <div><h2>Record log</h2><div class="help" style="margin-top:2px">${running ? "Partial logs appear as batches finish." : `${fmtNumber(logs.length)} record${logs.length === 1 ? "" : "s"} with an action. Unchanged rows are skipped and not logged.`}</div></div>
          <span class="pill outline"><span class="mono">${fmtNumber(state.activeLogs.length)}</span> rows</span>
        </div>
        <div class="filter-bar">
          <label class="field"><span class="label">Action</span>
            <select class="input" id="log-action-filter">
              ${["", "upsert", "insert", "update", "delete", "clear", "ignore"].map((a) => `<option value="${a}" ${state.logFilter.action === a ? "selected" : ""}>${a || "All actions"}</option>`).join("")}
            </select>
          </label>
          <label class="field" style="flex:1;max-width:340px"><span class="label">Record key</span>
            <input class="input mono" id="log-key-filter" type="search" placeholder="Filter by key, e.g. ACC-002" value="${attr(state.logFilter.key)}" autocomplete="off" spellcheck="false">
          </label>
          <span class="help" id="log-filter-count" style="padding-bottom:8px"></span>
        </div>
        <div id="log-list">${filteredLogsHtml()}</div>
        ${logs.length >= 1000 ? `<div class="inline-empty">Showing the first 1,000 log rows. Page through the rest with <span class="code-inline">GET /api/runs/${esc(run.id)}/logs?limit=500&amp;offset=1000</span>.</div>` : ""}
      </div>`;

    mount(inner, "/runs");
    updateLogFilterCount();
    const actionFilter = $("log-action-filter");
    const keyFilter = $("log-key-filter");
    if (actionFilter) actionFilter.addEventListener("change", () => { state.logFilter.action = actionFilter.value; refreshLogList(); });
    if (keyFilter) keyFilter.addEventListener("input", () => { state.logFilter.key = keyFilter.value; refreshLogList(); });
    const again = $("run-again");
    if (again) again.addEventListener("click", () => runSyncAndOpen(run.sync_id, again));
  }

  function refreshLogList() {
    const list = $("log-list");
    if (list) list.innerHTML = filteredLogsHtml();
    updateLogFilterCount();
  }

  function updateLogFilterCount() {
    const el = $("log-filter-count");
    if (!el) return;
    const action = state.logFilter.action;
    const key = state.logFilter.key.trim().toLowerCase();
    const matched = state.activeLogs.filter((l) => (!action || l.action === action) && (!key || String(l.record_key || "").toLowerCase().includes(key))).length;
    el.textContent = `Showing ${fmtNumber(matched)} of ${fmtNumber(state.activeLogs.length)}`;
  }

  async function showRunDetail(id) {
    clearPoll();
    mount(`<div class="card card-pad"><span class="mono-label">Loading run…</span></div>`, "/runs");
    const path = `/runs/${id}`;
    let run;
    try {
      const [runRes, logsRes] = await Promise.all([api(`/api/runs/${id}`), api(`/api/runs/${id}/logs?limit=1000`)]);
      if (state.route !== path) return;
      run = runRes;
      state.activeRun = runRes;
      state.activeLogs = logsRes;
      state.logFilter = { action: "", key: "" };
      renderRunDetail();
    } catch (err) {
      if (state.route === path) renderRouteError(err.message);
      return;
    }
    if (run.status === "running") pollRun(id);
  }

  function pollRun(id) {
    clearPoll();
    state.pollTimer = setTimeout(async () => {
      if (state.route !== `/runs/${id}`) return;
      try {
        const run = await api(`/api/runs/${id}`);
        if (state.route !== `/runs/${id}`) return;
        if (run.status === "running") {
          state.activeRun = run;
          pollRun(id);
          return;
        }
        const logs = await api(`/api/runs/${id}/logs?limit=1000`);
        if (state.route !== `/runs/${id}`) return;
        state.activeRun = run;
        state.activeLogs = logs;
        await refreshAll().catch(() => {});
        if (state.route !== `/runs/${id}`) return;
        renderRunDetail();
        toast(run.status === "success" ? "Run finished cleanly." : run.status === "partial" ? "Run finished with rejected records." : "Run failed. Inspect the log and error above.", run.status === "success" ? "" : "error");
      } catch {
        pollRun(id);
      }
    }, 1000);
  }

  // ---------- connections ----------

  function connectionCard(c) {
    const usage = state.syncs.filter((s) => s.source_connection_id === c.id || s.destination_connection_id === c.id || s.logging_connection_id === c.id).length;
    return `<article class="card conn-card">
      <div class="conn-top">${kindPill(c.kind)}<button class="btn btn-sm btn-ghost" type="button" data-delete-connection="${esc(c.id)}" data-conn-name="${attr(c.name)}">Remove</button></div>
      <div><h3>${esc(c.name)}</h3><div class="conn-detail" style="margin-top:4px">${esc(c.detail || "—")}</div></div>
      <div class="row-between"><span class="help">Added ${esc(fmtDate(c.created_at))}</span><span class="help">${usage ? `${usage} sync${usage === 1 ? "" : "s"}` : "Not used yet"}</span></div>
    </article>`;
  }

  function connectionFieldsHtml(kind) {
    if (kind === "postgres") {
      return `<div class="form-grid">
        <label class="field"><span class="label">Host</span><input class="input mono" name="host" placeholder="db.internal.example.com" autocomplete="off" required></label>
        <label class="field"><span class="label">Port</span><input class="input mono" name="port" type="number" min="1" max="65535" step="1" value="5432" autocomplete="off" required></label>
        <label class="field"><span class="label">Database</span><input class="input mono" name="database" placeholder="analytics" autocomplete="off" required></label>
        <label class="field"><span class="label">Schema</span><input class="input mono" name="schema" value="public" autocomplete="off" required></label>
        <label class="field"><span class="label">User</span><input class="input mono" name="user" placeholder="ricochet_reader" autocomplete="off" required></label>
        <label class="field"><span class="label">Password</span><input class="input mono" name="password" type="password" autocomplete="new-password" required></label>
        <label class="field"><span class="label">SSL mode</span><select class="input" name="ssl_mode">
          <option value="prefer" selected>prefer · TLS if available</option>
          <option value="require">require · TLS required</option>
          <option value="disable">disable · no TLS</option>
        </select></label>
        <div class="span-all help">Uses password authentication. Loopback hosts (localhost / 127.0.0.1) are disabled unless the test-only loopback flag is set. Use <span class="code-inline">require</span> for hosted Postgres.</div>
      </div>`;
    }
    if (kind === "snowflake") {
      return `<div class="form-grid">
        <label class="field"><span class="label">Account identifier</span><input class="input mono" name="account" placeholder="org-account" autocomplete="off" required></label>
        <label class="field"><span class="label">User</span><input class="input mono" name="user" placeholder="RICOCHET_LOADER" autocomplete="off" required></label>
        <label class="field"><span class="label">Warehouse</span><input class="input mono" name="warehouse" placeholder="COMPUTE_WH" autocomplete="off" required></label>
        <label class="field"><span class="label">Role <span class="opt">optional</span></span><input class="input mono" name="role" placeholder="RICOCHET_ROLE" autocomplete="off"></label>
        <label class="field"><span class="label">Database</span><input class="input mono" name="database" placeholder="ANALYTICS" autocomplete="off" required></label>
        <label class="field"><span class="label">Schema</span><input class="input mono" name="schema" placeholder="MART" autocomplete="off" required></label>
        <label class="field span-all"><span class="label">RSA private key (PKCS#8 PEM) <span class="opt">used for key-pair JWT</span></span><textarea class="input code" name="private_key_pem" rows="5" placeholder="-----BEGIN PRIVATE KEY-----&#10;…&#10;-----END PRIVATE KEY-----" autocomplete="off" spellcheck="false" required></textarea></label>
      </div>`;
    }
    if (kind === "salesforce") {
      return `<div class="form-grid">
        <label class="field"><span class="label">My Domain login URL</span><input class="input mono" name="login_url" value="https://login.salesforce.com" autocomplete="off" required></label>
        <label class="field"><span class="label">API version</span><input class="input mono" name="api_version" value="63.0" autocomplete="off" required></label>
        <label class="field"><span class="label">Client ID</span><input class="input mono" name="client_id" autocomplete="off" required></label>
        <label class="field"><span class="label">Client secret</span><input class="input mono" name="client_secret" type="password" autocomplete="new-password" required></label>
        <div class="span-all help">Uses the OAuth 2.0 client-credentials flow. Enable “Run As” / server-to-server for the connected app, then grant the integration user access to the target objects and external IDs.</div>
      </div>`;
    }
    return `<div class="help">The demo connector stores rows in Ricochet’s local metadata database. It has no external credentials and is meant for trying the sync engine end to end. The demo lab sets up its own pair; add one here only if you want extra sandbox connections.</div>`;
  }

  function viewConnections() {
    const cards = state.connections.length
      ? `<div class="conn-grid">${state.connections.map(connectionCard).join("")}</div>`
      : `<div class="card"><div class="inline-empty">No connections yet. Add Snowflake, Postgres, or Salesforce below, create other warehouse kinds via the API or ricochet.yml, or let the demo lab create sandbox connectors.</div></div>`;
    const kind = state.connKind;
    const tabs = [["snowflake", "Snowflake"], ["postgres", "Postgres"], ["salesforce", "Salesforce"], ["demo", "Demo"]]
      .map(([k, label]) => `<button class="kind-tab ${kind === k ? "active" : ""}" type="button" data-kind-tab="${k}">${label}</button>`)
      .join("");
    const inner = `${pageHead("Connections", "Connections", "Credentials are encrypted at rest with ChaCha20-Poly1305 and never returned by the API. Supported source kinds: Snowflake, Postgres, BigQuery, Databricks, Redshift, ClickHouse, and self-hosted DuckDB; destinations: Salesforce and Demo. Forms below cover Snowflake, Postgres, Salesforce, and Demo; add other warehouse kinds via POST /api/connections or ricochet.yml.")}
      ${cards}
      <div class="card" style="margin-top:18px" id="add-connection">
        <div class="card-head"><div><h2>Add a connection</h2><div class="help" style="margin-top:2px">One connection can back many syncs. Names are unique per workspace.</div></div></div>
        <div class="card-body add-conn">
          <div class="kind-tabs" role="tablist" aria-label="Connection kind">${tabs}</div>
          <form id="connection-form" novalidate>
            <div class="form-grid">
              <label class="field span-all"><span class="label">Connection name</span><input class="input" name="name" placeholder="${kind === "snowflake" ? "Production Snowflake" : kind === "postgres" ? "Production Postgres" : kind === "salesforce" ? "Sales Cloud" : "Sandbox demo"}" autocomplete="off" required></label>
              <div class="span-all">${connectionFieldsHtml(kind)}</div>
            </div>
            <div class="form-error" id="conn-error" style="display:none;margin-top:14px" role="alert"></div>
            <div class="form-actions" style="margin-top:18px">
              <span class="help">After saving, syncs can read columns or describe destination fields using this connection.</span>
              <span class="spacer"></span>
              <button class="btn btn-primary" id="conn-submit" type="submit">Save connection</button>
            </div>
          </form>
        </div>
      </div>`;
    mount(inner, "/connections");
    app.querySelectorAll("[data-kind-tab]").forEach((tab) => tab.addEventListener("click", () => { state.connKind = tab.dataset.kindTab; viewConnections(); }));
    app.querySelectorAll("[data-delete-connection]").forEach((btn) =>
      btn.addEventListener("click", async () => {
        if (!confirm(`Remove connection "${btn.dataset.connName}"?`)) return;
        setBusy(btn, "Removing…");
        try {
          await api(`/api/connections/${btn.dataset.deleteConnection}`, { method: "DELETE" });
          await refreshAll();
          toast("Connection removed.");
          renderCurrent();
        } catch (err) {
          toast(err.message, "error");
          clearBusy(btn);
        }
      })
    );
    const form = $("connection-form");
    form.addEventListener("submit", async (event) => {
      event.preventDefault();
      const errorEl = $("conn-error");
      errorEl.style.display = "none";
      const fd = new FormData(form);
      const name = String(fd.get("name") || "").trim();
      let config = {};
      if (kind === "snowflake") {
        config = {
          account: String(fd.get("account") || "").trim(),
          user: String(fd.get("user") || "").trim(),
          private_key_pem: String(fd.get("private_key_pem") || "").trim(),
          warehouse: String(fd.get("warehouse") || "").trim(),
          database: String(fd.get("database") || "").trim(),
          schema: String(fd.get("schema") || "").trim(),
        };
        const role = String(fd.get("role") || "").trim();
        if (role) config.role = role;
      } else if (kind === "postgres") {
        config = {
          host: String(fd.get("host") || "").trim(),
          port: Number(fd.get("port") || 5432),
          database: String(fd.get("database") || "").trim(),
          schema: String(fd.get("schema") || "").trim(),
          user: String(fd.get("user") || "").trim(),
          password: String(fd.get("password") || ""),
          ssl_mode: String(fd.get("ssl_mode") || "prefer").trim(),
        };
      } else if (kind === "salesforce") {
        config = {
          login_url: String(fd.get("login_url") || "").trim() || "https://login.salesforce.com",
          client_id: String(fd.get("client_id") || "").trim(),
          client_secret: String(fd.get("client_secret") || "").trim(),
          api_version: String(fd.get("api_version") || "63.0").trim(),
        };
      }
      const btn = $("conn-submit");
      setBusy(btn, "Encrypting & saving…");
      try {
        await api("/api/connections", { method: "POST", body: { kind, name, config } });
        await refreshAll();
        toast("Connection saved. Secrets are encrypted at rest.");
        viewConnections();
      } catch (err) {
        errorEl.textContent = err.message;
        errorEl.style.display = "flex";
        clearBusy(btn);
      }
    });
  }

  // ---------- notifications ----------

  const NOTIFICATION_EVENTS = ["failed", "partial", "success"];

  function notificationCard(n) {
    const events = (n.events || []).map((ev) => `<span class="pill ${ev === "failed" ? "failed" : ev === "partial" ? "partial" : "success"}">${esc(ev)}</span>`).join("");
    return `<article class="card conn-card notification-card">
      <div class="conn-top">
        <div class="row" style="gap:6px">${kindPill(n.kind)}${n.enabled ? `<span class="pill success"><i></i>Enabled</span>` : `<span class="pill outline"><i></i>Paused</span>`}</div>
        <div class="row" style="gap:6px">
          <button class="btn btn-sm" type="button" data-test-notification="${esc(n.id)}" data-notify-name="${attr(n.name)}">Test</button>
          <button class="btn btn-sm btn-ghost" type="button" data-delete-notification="${esc(n.id)}" data-notify-name="${attr(n.name)}">Remove</button>
        </div>
      </div>
      <div><h3>${esc(n.name)}</h3><div class="conn-detail" style="margin-top:4px">${esc(n.detail || "—")}</div></div>
      <div class="row notify-events" aria-label="Events">${events || `<span class="help">No events selected</span>`}</div>
    </article>`;
  }

  function notificationFieldsHtml(kind) {
    if (kind === "slack") {
      return `<div class="form-grid">
        <label class="field span-all"><span class="label">Webhook URL</span><input class="input mono" name="webhook_url" type="password" placeholder="https://hooks.slack.com/services/..." autocomplete="off" spellcheck="false" required></label>
        <div class="span-all help">Create an Incoming Webhook from a Slack app and paste its URL here. The URL is encrypted at rest and never returned by the API.</div>
      </div>`;
    }
    if (kind === "teams") {
      return `<div class="form-grid">
        <label class="field span-all"><span class="label">Workflow webhook URL</span><input class="input mono" name="webhook_url" type="password" placeholder="https://...logic.azure.com/workflows/..." autocomplete="off" spellcheck="false" required></label>
        <div class="span-all help">In Microsoft Teams: channel → Workflows → “When a Teams webhook request is received”, then post an Adaptive Card. Old Office 365 connector webhooks were retired in May 2026. Set the trigger to “Anyone” — Ricochet sends no auth header.</div>
      </div>`;
    }
    return `<div class="form-grid">
      <label class="field"><span class="label">SMTP host</span><input class="input mono" name="host" placeholder="smtp.example.com" autocomplete="off" spellcheck="false" required></label>
      <label class="field"><span class="label">Port</span><input class="input mono" name="port" type="number" min="1" max="65535" step="1" value="587" required></label>
      <label class="field"><span class="label">Username <span class="opt">optional</span></span><input class="input mono" name="username" autocomplete="off" spellcheck="false"></label>
      <label class="field"><span class="label">Password <span class="opt">optional</span></span><input class="input mono" name="password" type="password" autocomplete="new-password"></label>
      <label class="field"><span class="label">From address</span><input class="input mono" name="from" type="email" placeholder="alerts@example.com" autocomplete="off" spellcheck="false" required></label>
      <label class="field"><span class="label">To addresses <span class="opt">comma-separated</span></span><input class="input mono" name="to" placeholder="ops@example.com, oncall@example.com" autocomplete="off" spellcheck="false" required></label>
      <label class="field"><span class="label">TLS</span><select class="input" name="tls"><option value="starttls" selected>STARTTLS (port 587)</option><option value="implicit">Implicit TLS (port 465)</option></select></label>
      <div class="span-all help">Username and password are optional together and encrypted at rest. Use an app password if your SMTP provider requires one.</div>
    </div>`;
  }

  function viewNotifications() {
    const list = Array.isArray(state.notifications) ? state.notifications : [];
    const deliveries = Array.isArray(state.notificationDeliveries) ? state.notificationDeliveries : [];
    const cards = list.length
      ? `<div class="conn-grid">${list.map(notificationCard).join("")}</div>`
      : `<div class="card"><div class="empty-state"><div class="es-mark" aria-hidden="true">!</div><h3>No notification channels yet</h3><p>By default Ricochet notifies on failed and partial runs (success is optional). Add a Slack webhook, a Microsoft Teams Workflow webhook, or an SMTP email channel below.</p></div></div>`;
    const kind = state.notificationKind || "slack";
    const tabs = [["slack", "Slack"], ["teams", "Microsoft Teams"], ["email", "Email"]]
      .map(([k, label]) => `<button class="kind-tab ${kind === k ? "active" : ""}" type="button" data-notify-tab="${k}">${label}</button>`)
      .join("");
    const deliveryRows = deliveries.map((d) => `<tr>
        <td class="nowrap">${esc(fmtDate(d.attempted_at))}</td>
        <td class="td-main">${esc(d.channel_name || "Deleted channel")}</td>
        <td class="mono">${d.run_id ? esc(shortId(d.run_id)) : "test"}</td>
        <td>${d.status === "sent" ? `<span class="pill success"><i></i>sent</span>` : `<span class="pill failed"><i></i>${esc(d.status || "failed")}</span>`}</td>
        <td class="help" title="${attr(d.error || "")}">${d.error ? esc(truncate(d.error, 90)) : "—"}</td>
      </tr>`).join("");
    const deliveriesCard = `<div class="card" style="margin-top:18px">
      <div class="card-head"><div><h2>Recent deliveries</h2><div class="help" style="margin-top:2px">Last 50 notification attempts. Delivery failures are logged here and never change sync status.</div></div></div>
      ${deliveries.length
        ? `<div class="table-wrap"><table><thead><tr><th>Time</th><th>Channel</th><th>Run</th><th>Status</th><th>Error</th></tr></thead><tbody>${deliveryRows}</tbody></table></div>`
        : `<div class="inline-empty">No notifications sent yet.</div>`}
    </div>`;
    const inner = `${pageHead("Configure", "Notifications", "Send sync failures, partial runs, and optionally successes to Slack, Microsoft Teams, or email via SMTP. Webhook URLs and SMTP passwords are encrypted at rest and never returned by the API.")}
      ${cards}
      <div class="card" style="margin-top:18px" id="add-notification">
        <div class="card-head"><div><h2>Add a notification channel</h2><div class="help" style="margin-top:2px">Choose which run outcomes trigger a message. Names are unique per workspace.</div></div></div>
        <div class="card-body add-conn">
          <div class="kind-tabs" role="tablist" aria-label="Notification kind">${tabs}</div>
          <form id="notification-form" novalidate>
            <div class="form-grid">
              <label class="field span-all"><span class="label">Channel name</span><input class="input" name="name" placeholder="${kind === "slack" ? "ops-slack" : kind === "teams" ? "ops-teams" : "ops-email"}" autocomplete="off" required></label>
              <div class="span-all">${notificationFieldsHtml(kind)}</div>
              <div class="span-all">
                <div class="label" style="margin-bottom:8px">Notify on</div>
                <div class="notify-event-checks">
                  <label class="check"><input type="checkbox" name="failed" checked><span><strong>Failed</strong><small>Run failed before completion.</small></span></label>
                  <label class="check"><input type="checkbox" name="partial" checked><span><strong>Partial</strong><small>Run finished with rejected rows.</small></span></label>
                  <label class="check"><input type="checkbox" name="success"><span><strong>Success</strong><small>Optional: every clean run.</small></span></label>
                </div>
              </div>
              <div class="span-all">
                <label class="check"><input type="checkbox" name="enabled" checked><span><strong>Enabled</strong><small>When off, this channel is paused and skipped during runs.</small></span></label>
              </div>
            </div>
            <div class="form-error" id="notif-error" style="display:none;margin-top:14px" role="alert"></div>
            <div class="form-actions" style="margin-top:18px">
              <span class="help">Secrets are encrypted at rest. Test any channel after saving.</span>
              <span class="spacer"></span>
              <button class="btn btn-primary" id="notif-submit" type="submit">Save notification</button>
            </div>
          </form>
        </div>
      </div>
      ${deliveriesCard}`;
    mount(inner, "/notifications");
    app.querySelectorAll("[data-notify-tab]").forEach((tab) => tab.addEventListener("click", () => {
      state.notificationKind = tab.dataset.notifyTab;
      viewNotifications();
    }));
    app.querySelectorAll("[data-test-notification]").forEach((btn) =>
      btn.addEventListener("click", async () => {
        setBusy(btn, "Sending…");
        try {
          const res = await api(`/api/notifications/${btn.dataset.testNotification}/test`, { method: "POST" });
          if (res && res.ok) toast("Test notification sent.");
          else toast(`Test failed: ${res && res.error ? res.error : "unknown error"}`, "error");
          await refreshAll();
          if (state.route === "/notifications") viewNotifications();
        } catch (err) {
          toast(err.message, "error");
          clearBusy(btn);
        }
      })
    );
    app.querySelectorAll("[data-delete-notification]").forEach((btn) =>
      btn.addEventListener("click", async () => {
        if (!confirm(`Remove notification channel "${btn.dataset.notifyName}"? Delivery history is kept.`)) return;
        setBusy(btn, "Removing…");
        try {
          await api(`/api/notifications/${btn.dataset.deleteNotification}`, { method: "DELETE" });
          await refreshAll();
          toast("Notification channel removed.");
          if (state.route === "/notifications") viewNotifications();
        } catch (err) {
          toast(err.message, "error");
          clearBusy(btn);
        }
      })
    );
    const form = $("notification-form");
    form.addEventListener("submit", async (event) => {
      event.preventDefault();
      const errorEl = $("notif-error");
      errorEl.style.display = "none";
      const fd = new FormData(form);
      const fail = (message) => {
        errorEl.textContent = message;
        errorEl.style.display = "flex";
      };
      const name = String(fd.get("name") || "").trim();
      if (!name) return fail("Give the notification channel a name.");
      let config = {};
      if (kind === "slack" || kind === "teams") {
        const webhook = String(fd.get("webhook_url") || "").trim();
        if (!webhook) return fail(kind === "slack" ? "Webhook URL is required." : "Workflow webhook URL is required.");
        config = { webhook_url: webhook };
      } else {
        const host = String(fd.get("host") || "").trim();
        const port = Number(fd.get("port"));
        const from = String(fd.get("from") || "").trim();
        const to = String(fd.get("to") || "").split(",").map((s) => s.trim()).filter(Boolean);
        const username = String(fd.get("username") || "").trim();
        const password = String(fd.get("password") || "");
        if (!host) return fail("SMTP host is required.");
        if (!Number.isInteger(port) || port < 1 || port > 65535) return fail("SMTP port must be a whole number between 1 and 65535.");
        if (!from) return fail("From address is required.");
        if (!to.length) return fail("Add at least one recipient address.");
        if ((username && !password) || (!username && password)) return fail("Enter both an SMTP username and password, or leave both blank.");
        config = { host, port, from, to, tls: String(fd.get("tls") || "starttls") };
        if (username && password) {
          config.username = username;
          config.password = password;
        }
      }
      const events = NOTIFICATION_EVENTS.filter((ev) => fd.get(ev) === "on");
      const payload = { name, kind, config, events, enabled: fd.get("enabled") === "on" };
      const btn = $("notif-submit");
      setBusy(btn, "Encrypting & saving…");
      try {
        await api("/api/notifications", { method: "POST", body: payload });
        await refreshAll();
        toast("Notification channel saved. Secrets are encrypted at rest.");
        if (state.route === "/notifications") viewNotifications();
      } catch (err) {
        fail(err.message);
        clearBusy(btn);
      }
    });
  }

  // ---------- demo lab ----------

  function viewDemo() {
    const info = state.demo;
    if (!info) {
      const inner = `${pageHead("Sandbox", "Demo lab", "Exercise the real sync engine, state table, and audit log without warehouse credentials.")}
        <div class="card"><div class="empty-state"><div class="es-mark" aria-hidden="true">06</div><h3>Demo lab not set up</h3><p>Ricochet creates two demo connectors, a raw table, a modeled accounts table, and an upsert sync wired to the Account object. Ten baseline accounts are staged and ready.</p><div class="row" style="justify-content:center"><button class="btn btn-primary" id="demo-setup-main" type="button">Set up demo lab <span class="arrow" aria-hidden="true">→</span></button></div></div></div>`;
      mount(inner, "/demo");
      const btn = $("demo-setup-main");
      btn.addEventListener("click", () => setupDemo(btn));
      return;
    }

    const growth = info.variant === "growth";
    const latest = latestRun(info.sync_id);
    const inner = `${pageHead("Sandbox", "Demo lab", "A deterministic loop for testing baseline loads, hash-diff skips, deltas, and record-level audit history.", `<a class="btn" href="#/syncs/${esc(info.sync_id)}">Edit demo sync</a>${latest ? `<a class="btn" href="#/runs/${esc(latest.id)}">Last run <span class="arrow" aria-hidden="true">→</span></a>` : ""}`)}
      <div class="demo-grid">
        <div class="stack">
          <div class="card">
            <div class="card-head"><div><h2>Source data stage</h2><div class="help" style="margin-top:2px">Demo Warehouse → accounts_model → Demo CRM.Account</div></div><span class="pill ${growth ? "accent" : "info"}"><i></i>${growth ? "Growth variant live" : "Baseline"}</span></div>
            <div class="card-body">
              <div class="stage-track">
                <div class="stage-box ${growth ? "" : "active"}"><div class="stage-tag">Stage 01</div><h4>Baseline · 10 accounts</h4><p>ACC-001 through ACC-010, all mapped fields populated.</p></div>
                <div class="stage-arrow" aria-hidden="true">→</div>
                <div class="stage-box ${growth ? "active" : ""}"><div class="stage-tag">Stage 02</div><h4>Growth · 10 accounts</h4><p>2 changed (ACC-002, ACC-004), 1 added (ACC-011), 1 removed (ACC-010).</p></div>
              </div>
              <p class="help">${growth ? "The growth variant is installed in the source table. Run the sync to see one batch of field-level upserts plus a removal according to your delete behavior." : "Run the baseline first. A second run should push nothing. Then apply the growth variant and run again to see the delta."}</p>
              <div class="demo-facts">
                <div class="demo-fact"><div class="k">Source rows</div><div class="v">${fmtNumber(info.source_rows)}</div></div>
                <div class="demo-fact"><div class="k">Dest records</div><div class="v">${fmtNumber(info.destination_rows)}</div></div>
                <div class="demo-fact"><div class="k">Variant</div><div class="v" style="font-size:14px;padding-top:4px">${esc(info.variant)}</div></div>
              </div>
              <div class="form-actions" style="justify-content:flex-start;margin-top:20px">
                <button class="btn btn-primary" id="demo-run" type="button">Run sync <span class="arrow" aria-hidden="true">→</span></button>
                <button class="btn" id="demo-advance" type="button" ${growth ? "disabled" : ""}>${growth ? "Growth variant applied" : "Apply growth variant"}</button>
                <span class="spacer"></span>
                <button class="btn btn-danger" id="demo-reset" type="button">Reset demo</button>
              </div>
            </div>
          </div>
          ${latest ? `<div class="card"><div class="card-head"><h2>Latest run</h2><a class="btn btn-sm btn-ghost" href="#/runs/${esc(latest.id)}">Open log <span class="arrow" aria-hidden="true">→</span></a></div><div class="card-body"><div class="row-between"><div class="row">${statusPill(latest.status)}<span class="help">${esc(fmtDate(latest.started_at))} · ${esc(fmtDuration(latest.started_at, latest.finished_at))}</span></div>${inlineCounts(latest)}</div></div></div>` : ""}
        </div>
        <div class="stack">
          <div class="card">
            <div class="card-head"><h2>The test loop</h2><span class="mono-label">~30 seconds</span></div>
            <div class="card-body">
              <ol class="checklist" style="margin:0;padding:0">
                <li>Reset if needed, then run the baseline: 10 records are inserted.</li>
                <li>Run again with no source changes: 0 writes, 10 rows skipped.</li>
                <li>Apply the growth variant, then run: 1 inserted, 2 updated, 1 deleted, 7 skipped.</li>
                <li>Open the run log and expand ACC-002 to see its four changed fields and raw → model → destination lineage.</li>
                <li>Edit the sync: change delete behavior to Clear or Keep, or load schema and add a mapping.</li>
              </ol>
            </div>
          </div>
          <div class="card">
            <div class="card-head"><h2>What is real here?</h2></div>
            <div class="card-body stack-sm">
              <p class="help">The engine, control-plane state, batch/parallel scheduler, run records, and log rows are the production code paths. Only external warehouse and Salesforce network calls are replaced by the demo connectors backed by this workspace’s metadata database.</p>
              <p class="help">Demo destination keys beginning with <span class="code-inline">FAIL-</span> or website values containing <span class="code-inline">fail.example</span> are rejected on purpose so you can test failures and retries.</p>
            </div>
          </div>
        </div>
      </div>`;
    mount(inner, "/demo");

    $("demo-setup-main")?.addEventListener("click", (e) => setupDemo(e.currentTarget));
    $("demo-run").addEventListener("click", (e) => runSyncAndOpen(info.sync_id, e.currentTarget));
    $("demo-advance").addEventListener("click", async (e) => {
      const btn = e.currentTarget;
      setBusy(btn, "Applying growth data…");
      try {
        await api("/api/demo/advance", { method: "POST" });
        await refreshAll();
        toast("Growth source applied: 2 accounts changed, ACC-011 added, ACC-010 removed. Run the sync to see the delta.");
        viewDemo();
      } catch (err) {
        toast(err.message, "error");
        clearBusy(btn);
      }
    });
    $("demo-reset").addEventListener("click", async (e) => {
      if (!confirm("Reset the demo lab? This removes all demo connections, the demo sync, destination records, saved sync state, run history, and logs for this workspace.")) return;
      const btn = e.currentTarget;
      setBusy(btn, "Resetting demo…");
      try {
        await api("/api/demo/reset", { method: "POST" });
        await refreshAll();
        toast("Demo reset to the baseline stage.");
        viewDemo();
      } catch (err) {
        toast(err.message, "error");
        clearBusy(btn);
      }
    });
  }

  // ---------- sync builder ----------

  function emptyMapping() {
    return { raw_column: "", model_column: "", destination_field: "" };
  }

  function usableAsSource(c) {
    return WAREHOUSE_KINDS.includes(c.kind) || (c.kind === "demo" && c.demo_role !== "destination");
  }
  function usableAsDestination(c) {
    return c.kind === "salesforce" || (c.kind === "demo" && c.demo_role !== "source");
  }
  function defaultSourceId() {
    const c = state.connections.find((x) => WAREHOUSE_KINDS.includes(x.kind)) || state.connections.find(usableAsSource);
    return c?.id || "";
  }
  function defaultDestId() {
    const c = state.connections.find((x) => x.kind === "salesforce") || state.connections.find(usableAsDestination);
    return c?.id || "";
  }

  function formFromSync(s) {
    if (!s) {
      return {
        id: null,
        name: "",
        source_connection_id: defaultSourceId(),
        destination_connection_id: defaultDestId(),
        raw_table: "",
        model_table: "",
        destination_object: "Account",
        key_column: "",
        key_field: "",
        mappings: [emptyMapping()],
        sync_mode: "upsert",
        delete_behavior: "ignore",
        initial_sync_mode: "hash_diff",
        schedule_cron: "",
        batch_size: 200,
        parallelism: 4,
        logging_enabled: true,
        logging_connection_id: "",
        logging_database: "",
        logging_schema: "",
        enabled: true,
      };
    }
    return {
      id: s.id,
      name: s.name,
      source_connection_id: s.source_connection_id,
      destination_connection_id: s.destination_connection_id,
      raw_table: s.raw_table,
      model_table: s.model_table,
      destination_object: s.destination_object,
      key_column: s.key_column,
      key_field: s.key_field,
      mappings: Array.isArray(s.mappings) && s.mappings.length ? s.mappings.map((m) => ({ ...m })) : [emptyMapping()],
      sync_mode: s.sync_mode,
      delete_behavior: s.delete_behavior,
      initial_sync_mode: s.initial_sync_mode,
      schedule_cron: s.schedule_cron || "",
      batch_size: s.batch_size,
      parallelism: s.parallelism,
      logging_enabled: s.logging_enabled,
      logging_connection_id: s.logging_connection_id || "",
      logging_database: s.logging_database || "",
      logging_schema: s.logging_schema || "",
      enabled: s.enabled,
    };
  }

  function syncFormPath() {
    return state.form?.id ? `/syncs/${state.form.id}` : "/syncs/new";
  }

  function readForm() {
    const f = state.form;
    if (!f) return;
    f.name = $("f-name")?.value ?? f.name;
    f.source_connection_id = $("f-source")?.value ?? f.source_connection_id;
    f.destination_connection_id = $("f-dest")?.value ?? f.destination_connection_id;
    f.raw_table = $("f-raw-table")?.value ?? f.raw_table;
    f.model_table = $("f-model-table")?.value ?? f.model_table;
    f.destination_object = $("f-object")?.value ?? f.destination_object;
    f.key_column = $("f-key-column")?.value ?? f.key_column;
    f.key_field = $("f-key-field")?.value ?? f.key_field;
    f.sync_mode = $("f-sync-mode")?.value ?? f.sync_mode;
    f.delete_behavior = $("f-delete-behavior")?.value ?? f.delete_behavior;
    f.initial_sync_mode = $("f-initial-mode")?.value ?? f.initial_sync_mode;
    f.schedule_cron = $("f-cron")?.value ?? f.schedule_cron;
    f.batch_size = $("f-batch-size")?.value ?? f.batch_size;
    f.parallelism = $("f-parallelism")?.value ?? f.parallelism;
    f.logging_enabled = $("f-logging")?.checked ?? f.logging_enabled;
    f.logging_connection_id = $("f-logging-connection")?.value ?? f.logging_connection_id;
    f.logging_database = $("f-logging-db")?.value ?? f.logging_database;
    f.logging_schema = $("f-logging-schema")?.value ?? f.logging_schema;
    f.enabled = $("f-enabled")?.checked ?? f.enabled;
    const rows = Array.from(app.querySelectorAll(".mapping-row"));
    if (rows.length) {
      f.mappings = rows.map((row) => ({
        raw_column: row.querySelector(".map-raw")?.value ?? "",
        model_column: row.querySelector(".map-model")?.value ?? "",
        destination_field: row.querySelector(".map-dest")?.value ?? "",
      }));
    }
  }

  function formError(message) {
    const el = $("form-error");
    if (!el) return;
    if (!message) {
      el.style.display = "none";
      el.textContent = "";
      return;
    }
    el.textContent = message;
    el.style.display = "flex";
    el.scrollIntoView({ block: "nearest", behavior: "smooth" });
  }

  function modeHelpHtml() {
    const f = state.form;
    const mode = f.sync_mode;
    const initial = f.initial_sync_mode;
    const del = f.delete_behavior;
    const modeText = {
      upsert: "<strong>Upsert</strong> creates missing records and updates existing ones by the external ID field. Changed rows only send mapped fields.",
      insert: "<strong>Insert only</strong> creates records for keys not already synced. Existing keys are skipped, even if their source data changed.",
      update: "<strong>Update only</strong> updates records already known to Ricochet (it needs their destination ID). New keys are skipped — use upsert to create them.",
    }[mode];
    const initialText = initial === "hash_diff"
      ? "<strong>Hash diff</strong> compares mapped fields against saved per-record state (shared per destination object). Unchanged rows are skipped; a second model reuses state from the first."
      : "<strong>Full reload</strong> pushes every source row on every run. Use it for deliberate rebuilds; it ignores saved field state when deciding what to send.";
    const delText = {
      ignore: "Removed rows stay in the destination untouched (and are still logged once).",
      delete: "Removed rows are deleted from the destination by their saved destination ID. Requires delete permission.",
      clear: "Removed rows stay put, but fields managed by this sync are set to null. The key field is kept.",
    }[del];
    const note = mode === "insert"
      ? "Insert ignores the initial-sync choice: a record that already has state is never inserted again."
      : (initial === "hash_diff" && mode === "update" ? "With update + hash diff, only known records with changed mapped fields are sent." : "");
    return `<div class="mode-help"><div>${modeText} ${initialText}</div><div style="margin-top:6px">${delText}${note ? ` <strong>Note:</strong> ${note}` : ""}</div></div>`;
  }

  function mappingRowsHtml() {
    const rows = state.form.mappings;
    if (!rows.length) return `<div class="mapping-empty">No mapping rows yet. Load schema to suggest matches, or add a row manually.</div>`;
    return rows
      .map((m, i) => `<div class="mapping-row" data-row="${i}">
        <input class="input map-raw" list="raw-column-list" value="${attr(m.raw_column)}" placeholder="acct_name" aria-label="Raw column ${i + 1}" autocomplete="off" spellcheck="false">
        <span class="arrow-cell" aria-hidden="true">→</span>
        <input class="input map-model" list="model-column-list" value="${attr(m.model_column)}" placeholder="account_name" aria-label="Model column ${i + 1}" autocomplete="off" spellcheck="false">
        <span class="arrow-cell" aria-hidden="true">→</span>
        <input class="input map-dest" list="dest-field-list" value="${attr(m.destination_field)}" placeholder="Name" aria-label="Destination field ${i + 1}" autocomplete="off" spellcheck="false">
        <button class="btn remove-row" type="button" data-remove-mapping="${i}" aria-label="Remove mapping row ${i + 1}" title="Remove row">×</button>
      </div>`)
      .join("");
  }

  function datalistOptions(items) {
    return items.map((x) => `<option value="${attr(x)}"></option>`).join("");
  }

  function syncFormHtml() {
    const f = state.form;
    const editing = !!f.id;
    const sourceOptions = state.connections
      .filter(usableAsSource)
      .map((c) => `<option value="${esc(c.id)}" ${f.source_connection_id === c.id ? "selected" : ""}>${esc(c.name)} · ${esc(c.kind)}</option>`)
      .join("");
    const destOptions = state.connections
      .filter(usableAsDestination)
      .map((c) => `<option value="${esc(c.id)}" ${f.destination_connection_id === c.id ? "selected" : ""}>${esc(c.name)} · ${esc(c.kind)}</option>`)
      .join("");
    const loggingOptions = state.connections
      .filter((c) => WAREHOUSE_KINDS.includes(c.kind))
      .map((c) => `<option value="${esc(c.id)}" ${f.logging_connection_id === c.id ? "selected" : ""}>${esc(c.name)} · ${esc(c.kind)}</option>`)
      .join("");
    const noConnections = !sourceOptions || !destOptions;
    const schema = state.schema || { raw: [], model: [], dest: [] };
    const hasSchema = schema.raw.length || schema.model.length || schema.dest.length;

    return `<a class="crumb" href="#/syncs"><span aria-hidden="true">←</span> All syncs</a>
      ${pageHead(editing ? "Sync builder / edit" : "Sync builder / new", editing ? `Edit ${esc(f.name || "sync")}` : "New sync", "Define the route, the write contract, and the raw → model → destination mapping. Save, then run it from the sync list or demo lab.")}
      ${noConnections ? `<div class="alert info" style="margin-bottom:16px"><div><div class="a-title">Connections needed</div><div>Add one warehouse source (Snowflake, Postgres, BigQuery, Databricks, Redshift, ClickHouse, self-hosted DuckDB, or the demo lab) and one destination connection (Salesforce, or the demo lab) before saving. <a href="#/connections" style="text-decoration:underline">Open connections</a> or <a href="#/demo" style="text-decoration:underline">set up the demo lab</a>.</div></div></div>` : ""}
      <form id="sync-form" novalidate>
        <div class="stack">
          <section class="card">
            <div class="card-head"><div><h2>01 · Route</h2><div class="help" style="margin-top:2px">Where the rows come from and where they land.</div></div></div>
            <div class="card-body">
              <div class="form-grid">
                <label class="field span-all"><span class="label">Sync name</span><input class="input" id="f-name" value="${attr(f.name)}" placeholder="Accounts → Salesforce" autocomplete="off" required></label>
                <label class="field"><span class="label">Source connection <span class="opt">Warehouse / demo</span></span><select class="input" id="f-source" required>${sourceOptions || `<option value="">No source connections</option>`}</select></label>
                <label class="field"><span class="label">Destination connection <span class="opt">Salesforce / demo</span></span><select class="input" id="f-dest" required>${destOptions || `<option value="">No destination connections</option>`}</select></label>
                <label class="field"><span class="label">Raw table <span class="opt">lineage origin</span></span><input class="input mono" id="f-raw-table" value="${attr(f.raw_table)}" placeholder="RAW.ACCOUNTS" autocomplete="off" spellcheck="false" required></label>
                <label class="field"><span class="label">Model table <span class="opt">queried from warehouse</span></span><input class="input mono" id="f-model-table" value="${attr(f.model_table)}" placeholder="MART.ACCOUNTS" autocomplete="off" spellcheck="false" required></label>
                <label class="field"><span class="label">Destination object</span><input class="input mono" id="f-object" value="${attr(f.destination_object)}" placeholder="Account" autocomplete="off" spellcheck="false" required></label>
                <label class="field"><span class="label">Key column <span class="opt">unique in model</span></span><input class="input mono" id="f-key-column" value="${attr(f.key_column)}" placeholder="account_key" autocomplete="off" spellcheck="false" required></label>
                <label class="field"><span class="label">Destination key field <span class="opt">external ID</span></span><input class="input mono" id="f-key-field" value="${attr(f.key_field)}" placeholder="External_Id__c" list="dest-field-list" autocomplete="off" spellcheck="false" required></label>
              </div>
              <p class="help" style="margin-top:12px">Tables and columns must be simple identifiers (letters, digits, <span class="code-inline">_</span>, <span class="code-inline">$</span>; up to three dot-separated parts). The key column is the record identity; the destination key field must be an external ID writable by the integration user. Neither is listed in the field mapping below.</p>
            </div>
          </section>

          <section class="card">
            <div class="card-head"><div><h2>02 · Write contract</h2><div class="help" style="margin-top:2px">What to do with new, changed, and removed rows.</div></div></div>
            <div class="card-body stack">
              <div class="form-grid">
                <label class="field"><span class="label">Sync mode</span><select class="input" id="f-sync-mode">
                  <option value="upsert" ${f.sync_mode === "upsert" ? "selected" : ""}>Upsert · create or update</option>
                  <option value="insert" ${f.sync_mode === "insert" ? "selected" : ""}>Insert only · create new keys</option>
                  <option value="update" ${f.sync_mode === "update" ? "selected" : ""}>Update only · known records</option>
                </select></label>
                <label class="field"><span class="label">When a row is removed from the model</span><select class="input" id="f-delete-behavior">
                  <option value="ignore" ${f.delete_behavior === "ignore" ? "selected" : ""}>Keep destination record</option>
                  <option value="delete" ${f.delete_behavior === "delete" ? "selected" : ""}>Delete destination record</option>
                  <option value="clear" ${f.delete_behavior === "clear" ? "selected" : ""}>Clear mapped fields</option>
                </select></label>
                <label class="field"><span class="label">Initial / re-sync strategy</span><select class="input" id="f-initial-mode">
                  <option value="hash_diff" ${f.initial_sync_mode === "hash_diff" ? "selected" : ""}>Hash diff · send only changes</option>
                  <option value="full_reload" ${f.initial_sync_mode === "full_reload" ? "selected" : ""}>Full reload · push every row</option>
                </select></label>
                <label class="field"><span class="label">Schedule cron <span class="opt">UTC · optional</span></span><input class="input mono" id="f-cron" value="${attr(f.schedule_cron)}" placeholder="*/15 * * * *" autocomplete="off" spellcheck="false"></label>
                <label class="field"><span class="label">Batch size <span class="opt">rows per request</span></span><input class="input num" id="f-batch-size" type="number" min="1" max="10000" step="1" value="${attr(f.batch_size)}"></label>
                <label class="field"><span class="label">Parallel workers <span class="opt">concurrent batches</span></span><input class="input num" id="f-parallelism" type="number" min="1" max="32" step="1" value="${attr(f.parallelism)}"></label>
              </div>
              <div id="mode-help">${modeHelpHtml()}</div>
              <div class="form-grid">
                <label class="check"><input type="checkbox" id="f-logging" ${f.logging_enabled ? "checked" : ""}><span><strong>Write audit tables back to warehouse</strong><small>Mirror sync runs, record logs, and change history into RICOCHET_* tables in the source warehouse or a dedicated logging connection and optional database/schema. Control-plane logs are always kept locally.</small></span></label>
                <label class="check"><input type="checkbox" id="f-enabled" ${f.enabled ? "checked" : ""}><span><strong>Enable scheduled runs</strong><small>When off, the scheduler skips this sync; manual and API runs still work.</small></span></label>
              </div>
              <div class="form-grid">
                <label class="field"><span class="label">Audit log target <span class="opt">defaults to source connection</span></span><select class="input" id="f-logging-connection">
                  <option value="" ${!f.logging_connection_id ? "selected" : ""}>Source connection (default)</option>
                  ${loggingOptions}
                </select></label>
                <label class="field"><span class="label">Logging database override <span class="opt">optional</span></span><input class="input mono" id="f-logging-db" value="${attr(f.logging_database)}" placeholder="ANALYTICS" autocomplete="off" spellcheck="false"></label>
                <label class="field"><span class="label">Logging schema override <span class="opt">optional</span></span><input class="input mono" id="f-logging-schema" value="${attr(f.logging_schema)}" placeholder="AUDIT" autocomplete="off" spellcheck="false"></label>
              </div>
              <p class="help">Schedule expressions use standard 5-field cron in UTC, e.g. <span class="code-inline">*/15 * * * *</span> (every 15 minutes) or <span class="code-inline">0 6 * * 1-5</span> (weekdays at 06:00). Leave blank for manual or API-triggered runs only.</p>
            </div>
          </section>

          <section class="card mapping-card">
            <div class="card-head">
              <div><h2>03 · Three-level mapping</h2><div class="help" style="margin-top:2px">Raw column → modeled column → destination field. Every log row carries this lineage, plus a before/after diff and row hash.</div></div>
              <div class="mapping-tools">
                <button class="btn btn-sm" type="button" id="load-schema">Load schema &amp; suggest</button>
                <button class="btn btn-sm btn-ghost" type="button" id="add-mapping">+ Add row</button>
              </div>
            </div>
            <div class="mapping-wrap">
              <div class="mapping-head" aria-hidden="true">
                <span class="lvl"><b>01</b> Raw column</span><span></span><span class="lvl"><b>02</b> Model column</span><span></span><span class="lvl"><b>03</b> Destination field</span><span></span>
              </div>
              <div id="mapping-list">${mappingRowsHtml()}</div>
              ${f.suggestNote ? `<div class="mode-help" style="margin-top:12px">${esc(f.suggestNote)}</div>` : ""}
              <div class="mapping-foot">
                <span class="help">${hasSchema ? `Schema loaded: ${schema.raw.length} raw columns · ${schema.model.length} model columns · ${schema.dest.length} destination fields.` : "Load schema to fetch columns and fields from the selected connections, then fill the form and let smart mapping propose rows. You can always edit names or add rows manually."}</span>
                <span class="pill outline"><span class="mono" id="mapping-count">${state.form.mappings.length}</span> mapped rows</span>
              </div>
            </div>
          </section>

          <div class="card card-pad">
            <div class="form-error" id="form-error" style="display:none" role="alert"></div>
            <div class="form-actions" style="border-top:0;margin-top:0;padding-top:0">
              <span class="help">Saving validates every identifier, mode, and cron expression before anything is stored.</span>
              <span class="spacer"></span>
              <a class="btn btn-ghost" href="#/syncs">Cancel</a>
              <button class="btn btn-primary" id="sync-save" type="submit">${editing ? "Save changes" : "Create sync"} <span class="arrow" aria-hidden="true">→</span></button>
            </div>
          </div>
        </div>
      </form>
      <div class="datalists" aria-hidden="true">
        <datalist id="raw-column-list">${datalistOptions(schema.raw)}</datalist>
        <datalist id="model-column-list">${datalistOptions(schema.model)}</datalist>
        <datalist id="dest-field-list">${datalistOptions(schema.dest)}</datalist>
      </div>`;
  }

  function updateModeHelp() {
    const el = $("mode-help");
    if (el && state.form) el.innerHTML = modeHelpHtml();
  }

  function renderSyncForm() {
    const f = state.form;
    if (!f) return;
    mount(syncFormHtml(), "/syncs");
    const path = syncFormPath();

    const form = $("sync-form");
    form.addEventListener("submit", async (event) => {
      event.preventDefault();
      readForm();
      formError("");
      const payload = {
        name: String(f.name || "").trim(),
        source_connection_id: f.source_connection_id,
        destination_connection_id: f.destination_connection_id,
        raw_table: String(f.raw_table || "").trim(),
        model_table: String(f.model_table || "").trim(),
        destination_object: String(f.destination_object || "").trim(),
        key_column: String(f.key_column || "").trim(),
        key_field: String(f.key_field || "").trim(),
        mappings: (f.mappings || []).filter((m) => m.raw_column.trim() || m.model_column.trim() || m.destination_field.trim()).map((m) => ({
          raw_column: m.raw_column.trim(),
          model_column: m.model_column.trim(),
          destination_field: m.destination_field.trim(),
        })),
        sync_mode: f.sync_mode,
        delete_behavior: f.delete_behavior,
        initial_sync_mode: f.initial_sync_mode,
        schedule_cron: String(f.schedule_cron || "").trim() || null,
        batch_size: Number(f.batch_size),
        parallelism: Number(f.parallelism),
        logging_enabled: !!f.logging_enabled,
        logging_connection_id: f.logging_connection_id || null,
        logging_database: String(f.logging_database || "").trim() || null,
        logging_schema: String(f.logging_schema || "").trim() || null,
        enabled: !!f.enabled,
      };
      if (!payload.name) return formError("Give the sync a name.");
      if (!payload.source_connection_id || !payload.destination_connection_id) return formError("Choose a source and a destination connection.");
      if (!payload.raw_table || !payload.model_table || !payload.destination_object) return formError("Raw table, model table, and destination object are required.");
      if ((payload.logging_database || payload.logging_schema) && !payload.logging_connection_id) return formError("Choose an audit log target connection before setting database or schema overrides.");
      if (!payload.key_column || !payload.key_field) return formError("Key column and destination key field are required.");
      if (!Number.isInteger(payload.batch_size) || payload.batch_size < 1 || payload.batch_size > 10000) return formError("Batch size must be a whole number between 1 and 10,000.");
      if (!Number.isInteger(payload.parallelism) || payload.parallelism < 1 || payload.parallelism > 32) return formError("Parallel workers must be a whole number between 1 and 32.");
      if (!payload.mappings.length) return formError("Add at least one raw → model → destination mapping row.");
      const incomplete = payload.mappings.findIndex((m) => !m.raw_column || !m.model_column || !m.destination_field);
      if (incomplete >= 0) return formError(`Mapping row ${incomplete + 1} needs a raw column, a model column, and a destination field.`);
      const btn = $("sync-save");
      setBusy(btn, "Saving…");
      try {
        await api(f.id ? `/api/syncs/${f.id}` : "/api/syncs", { method: f.id ? "PUT" : "POST", body: payload });
        await refreshAll();
        toast(f.id ? "Sync updated." : "Sync created. Run it from the sync list when ready.");
        navigate("/syncs");
      } catch (err) {
        formError(err.message);
        clearBusy(btn);
      }
    });

    $("load-schema").addEventListener("click", async (event) => {
      const btn = event.currentTarget;
      readForm();
      formError("");
      if (!f.source_connection_id || !f.destination_connection_id) return formError("Choose source and destination connections before loading schema.");
      if (!f.raw_table.trim() || !f.model_table.trim() || !f.destination_object.trim()) return formError("Enter raw table, model table, and destination object before loading schema.");
      setBusy(btn, "Reading schemas…");
      try {
        const [rawRes, modelRes, destRes] = await Promise.all([
          api(`/api/connections/${f.source_connection_id}/columns?table=${encodeURIComponent(f.raw_table.trim())}`),
          api(`/api/connections/${f.source_connection_id}/columns?table=${encodeURIComponent(f.model_table.trim())}`),
          api(`/api/connections/${f.destination_connection_id}/fields?object=${encodeURIComponent(f.destination_object.trim())}`),
        ]);
        if (state.route !== path) return;
        const raw = [...new Set((rawRes.columns || []).map((c) => c.name))];
        const model = [...new Set((modelRes.columns || []).map((c) => c.name))];
        const dest = [...new Set((destRes.fields || []).map((x) => x.name))];
        state.schema = { raw, model, dest };
        const modelForSuggest = model.filter((c) => c !== f.key_column.trim());
        const destForSuggest = dest.filter((x) => x !== f.key_field.trim());
        const triples = await api("/api/mapping/suggest-triple", {
          method: "POST",
          body: { raw_columns: raw, model_columns: modelForSuggest, destination_fields: destForSuggest },
        });
        if (state.route !== path) return;
        const rows = (triples || [])
          .filter((t) => t.destination_field)
          .map((t) => ({ raw_column: t.raw_column || t.model_column, model_column: t.model_column, destination_field: t.destination_field }));
        if (rows.length) f.mappings = rows;
        f.suggestNote = rows.length
          ? `Smart mapping proposed ${rows.length} row${rows.length === 1 ? "" : "s"} from ${destForSuggest.length} destination fields. Medium-confidence matches (token subsets or spelling) are included — review every row before saving.`
          : "No confident name matches were found. Add mapping rows manually or adjust the names.";
        renderSyncForm();
        toast(`Loaded ${raw.length} raw, ${model.length} model, and ${dest.length} destination fields.`);
      } catch (err) {
        if (state.route !== path) return;
        formError(`Schema lookup failed: ${err.message} You can still fill mapping rows manually.`);
        clearBusy(btn);
      }
    });

    $("add-mapping").addEventListener("click", () => {
      readForm();
      f.mappings.push(emptyMapping());
      f.suggestNote = "";
      renderSyncForm();
      const inputs = app.querySelectorAll(".mapping-row .map-raw");
      inputs[inputs.length - 1]?.focus();
    });

    $("mapping-list").addEventListener("click", (event) => {
      const btn = event.target.closest("[data-remove-mapping]");
      if (!btn) return;
      readForm();
      const index = Number(btn.dataset.removeMapping);
      f.mappings.splice(index, 1);
      f.suggestNote = "";
      renderSyncForm();
    });

    ["f-sync-mode", "f-delete-behavior", "f-initial-mode"].forEach((id) => {
      $(id)?.addEventListener("change", () => {
        readForm();
        updateModeHelp();
      });
    });
  }

  // ---------- routing ----------

  function renderRouteError(message) {
    const inner = `<a class="crumb" href="#/overview"><span aria-hidden="true">←</span> Overview</a>
      <div class="card"><div class="empty-state"><div class="es-mark" aria-hidden="true">!</div><h3>Could not load this view</h3><p>${esc(message)}</p><div class="row" style="justify-content:center"><a class="btn btn-primary" href="#/overview">Back to overview</a></div></div></div>`;
    mount(inner, "/overview");
  }

  function navigate(hash) {
    const target = `#${hash}`;
    if (location.hash === target) {
      handleRoute();
    } else {
      location.hash = target;
    }
  }

  function renderCurrent() {
    handleRoute();
  }

  async function handleRoute() {
    clearPoll();
    const path = location.hash.slice(1) || "/overview";
    state.route = path;
    applyTheme();
    if (isPublicRoute(path)) {
      renderPublic(path);
      return;
    }
    if (path === "/login") {
      if (state.token && state.me) {
        navigate("/overview");
        return;
      }
      renderLogin();
      return;
    }
    if (!state.token || !state.me) {
      renderLogin();
      return;
    }

    try {
      if (["/overview", "/syncs", "/runs", "/connections", "/notifications", "/demo"].includes(path)) {
        await refreshAll();
        if (state.route !== path) return;
        if (path === "/overview") viewOverview();
        else if (path === "/syncs") viewSyncs();
        else if (path === "/runs") viewRuns();
        else if (path === "/connections") viewConnections();
        else if (path === "/notifications") viewNotifications();
        else viewDemo();
        return;
      }

      if (path === "/syncs/new") {
        if (!state.connections.length) await refreshAll().catch(() => {});
        if (state.route !== path) return;
        state.form = formFromSync(null);
        state.schema = { raw: [], model: [], dest: [] };
        renderSyncForm();
        return;
      }

      const syncMatch = path.match(/^\/syncs\/([0-9a-fA-F-]{36})$/);
      if (syncMatch) {
        if (!state.syncs.length) await refreshAll().catch(() => {});
        if (state.route !== path) return;
        const existing = sync(syncMatch[1]);
        if (!existing) return renderRouteError("That sync does not exist in this workspace, or it was deleted.");
        state.form = formFromSync(existing);
        state.schema = { raw: [], model: [], dest: [] };
        renderSyncForm();
        return;
      }

      const runMatch = path.match(/^\/runs\/([0-9a-fA-F-]{36})$/);
      if (runMatch) {
        await showRunDetail(runMatch[1]);
        return;
      }

      location.hash = "#/overview";
    } catch (err) {
      // api() renders the login screen for 401s and clears the token; don't overwrite it.
      if (!state.token) return;
      if (state.route === path) renderRouteError(err.message);
    }
  }

  // ---------- boot ----------

  window.addEventListener("hashchange", handleRoute);

  async function boot() {
    applyTheme();
    const path = location.hash.slice(1) || "/overview";
    if (isPublicRoute(path)) {
      state.route = path;
      if (!state.token) {
        renderPublic(path);
        return;
      }
      try {
        state.me = await api("/api/me");
      } catch {
        state.me = null;
      }
      if (state.route !== path) return;
      renderPublic(path);
      return;
    }
    if (!state.token) {
      renderLogin();
      return;
    }
    try {
      state.me = await api("/api/me");
      await refreshAll();
      await handleRoute();
    } catch {
      // api() already signed out on a 401; for anything else fall back to login.
      if (!state.token) renderLogin();
      else renderLogin("Could not reach Ricochet. Check that the server is running.");
    }
  }

  boot();
})();
