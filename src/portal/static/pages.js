/* One function per page: load data, return HTML. */
"use strict";

const PAGES = {
  async map() {
    const d = await load("products", "edges", "feeds", "columns", "links", "controls", "rules");
    const zones = by(d.products, "SCHEMA_NAME"), systems = Object.entries(by(d.feeds, "SOURCE_SYSTEM"));
    const todo = pending(d.columns, d.links), passed = d.controls.filter(c => c.STATUS === "PASS").length;
    const failing = d.rules.filter(r => r.ROWS_FAILED > 0).length, breaks = d.feeds.filter(f => f.CONTROL_STATUS === "BREAK").length;
    const zone = (s, name, what) => html`<a class="zone" href="#/catalog?zone=${s}"><span class="label">${name}</span><span class="big">${zones[s]?.length || 0} <small>tables</small></span><span class="small muted">${what}</span></a>`;
    const views = {
      zones: () => html`<div class="zones"><div class="zone"><span class="label">Source systems</span><span class="big">${systems.length} <small>systems</small></span><span class="small muted">${plural(d.feeds.length, "feed")} landed</span></div>
        ${zone("bronze", "Bronze", "Raw, as delivered")}${zone("silver", "Silver", `Checked by ${d.rules.length} rules`)}${zone("gold", "Gold", `${(zones.gold || []).filter(p => p.CERTIFIED).length} certified`)}</div>`,
      tables: () => flow(d.edges.filter(e => layer(e.TARGET_TABLE) !== "governance" && layer(e.SOURCE_TABLE) !== "governance")),
    };
    after(() => {
      const draw = v => {
        $("#lin").innerHTML = views[v]();
        $$("[data-view]").forEach(b => b.setAttribute("aria-pressed", b.dataset.view === v));
      };
      $$("[data-view]").forEach(b => { b.onclick = () => draw(b.dataset.view); });
      draw("zones");
    });
    const system = ([s, feeds]) => {
      const broken = feeds.filter(f => f.CONTROL_STATUS === "BREAK" || f.BRONZE_STATUS !== "OK");
      return html`<div class="card stack" style="align-content:start"><div class="row"><h3>${SYSTEMS[s] || s}</h3>${broken.length ? pill("! Attention", "warn") : pill("✓ Healthy", "good")}</div>
        <p class="muted small">${feeds.map(f => words(f.FEED)).join(", ")}</p>
        <div class="row"><div><div class="label">Rows landed</div><b>${num(feeds.reduce((a, f) => a + f.LANDED_ROWS, 0))}</b></div><div><div class="label">Last landed</div><b>${day(feeds.map(f => f.LANDED_AT).sort().at(-1))}</b></div></div>
        ${broken.map(f => html`<p class="small note warn">${words(f.FEED)}: vendor control says ${num(f.VENDOR_CONTROL_COUNT)} lines, file has ${num(f.PHYSICAL_LINES)}.</p>`)}</div>`;
    };
    return html`${title("Unified data map", "Every connected source, the zones its data moves through, and the governance work it needs.")}
      <section class="card"><div class="row"><h2>Data flow</h2><div class="tabs"><button data-view="zones">Zones</button><button data-view="tables">Table lineage</button></div></div><div id="lin" style="margin-top:16px"></div></section>
      <section class="stack"><h2>Source systems</h2><div class="grid">${systems.map(system)}</div></section>
      <section class="stack"><h2>Governance today</h2><div class="grid">
        ${tile("Awaiting steward review", todo.length, "", "Descriptions and issuer links", "#/stewardship")}
        ${tile("Policy controls passing", passed, `of ${d.controls.length}`, `${plural(d.controls.length - passed, "control")} not met`, "#/policies")}
        ${tile("Quality rules with failures", failing, `of ${d.rules.length}`, "Measured on the latest run", "#/quality")}
        ${tile("Vendor file breaks", breaks, `of ${d.feeds.length} feeds`, "Control total against lines received", "#/quality")}</div></section>`;
  },

  async catalog([schema, name], params) {
    if (schema) return productPage(schema, name);
    const {products} = await load("products");
    const select = (id, all, k) => html`<select id="${id}" aria-label="${all}"><option value="">${all}</option>${[...new Set(products.map(p => p[k]))].sort().map(o => html`<option value="${o}">${words(o)}</option>`)}</select>`;
    const line = p => html`<tr><td><a href="${link(p.TABLE_FULL_NAME)}"><code>${p.TABLE_NAME}</code></a></td><td>${p.SCHEMA_NAME}</td><td>${p.PURPOSE}</td><td>${words(p.DOMAIN)}</td><td>${cls(p.CLASSIFICATION)}</td><td>${p.STEWARD}</td><td>${certified(p)}</td></tr>`;
    after(() => {
      const draw = () => {
        const [t, z, c, m] = ["f", "fz", "fc", "fm"].map(i => $("#" + i).value);
        const rows = products.filter(p => `${p.TABLE_NAME} ${p.PURPOSE} ${p.STEWARD}`.toLowerCase().includes(t.toLowerCase())
          && (!z || p.SCHEMA_NAME === z) && (!c || p.CLASSIFICATION === c) && (!m || p.DOMAIN === m));
        $("#count").textContent = plural(rows.length, "table");
        $("#list").innerHTML = table(["Table", "Zone", "Purpose", "Domain", "Classification", "Steward", "Status"], rows.map(line), "No tables match these filters.");
      };
      $("#fz").value = params.get("zone") || "";
      ["f", "fz", "fc", "fm"].forEach(i => { $("#" + i).oninput = draw; });
      draw();
    });
    return html`${title("Catalog", "Every registered table, with its owner, steward, classification and certification.")}
      <section class="card stack"><div class="row"><div class="filters"><input id="f" type="search" placeholder="Filter tables" aria-label="Filter tables">${select("fz", "All zones", "SCHEMA_NAME")}${select("fc", "All classifications", "CLASSIFICATION")}${select("fm", "All domains", "DOMAIN")}</div><span class="muted" id="count"></span></div><div id="list"></div></section>`;
  },

  async glossary([id]) {
    const d = await load("glossary", "columns", "products", "edges");
    const g = d.glossary.find(t => t.TERM_ID === id) || d.glossary[0], cols = g.LINKED_COLUMNS || [];
    const names = new Set(d.columns.filter(c => cols.includes(c.COLUMN_NAME)).flatMap(c => c.TABLES));
    const assets = d.products.filter(p => names.has(`${p.SCHEMA_NAME}.${p.TABLE_NAME}`)).sort((a, b) => b.CERTIFIED - a.CERTIFIED || a.TABLE_NAME.localeCompare(b.TABLE_NAME));
    const uniq = k => [...new Set(assets.map(a => a[k]))];
    const roots = (assets.some(a => a.CERTIFIED) ? assets.filter(a => a.CERTIFIED) : assets).map(a => a.TABLE_FULL_NAME);
    after(() => {
      $("#tf").oninput = e => $$(".terms a").forEach(a => { a.hidden = !a.textContent.toLowerCase().includes(e.target.value.toLowerCase()); });
      const box = $(".terms"), on = $("[aria-current]", box);
      if (on) box.scrollTop = on.offsetTop - box.offsetTop - 60;
    });
    return html`${title("Business glossary", "One agreed meaning per term, linked to the columns and tables that carry it.")}
      <div class="gloss">
        <section class="card" style="padding:12px"><input id="tf" type="search" placeholder="Filter ${d.glossary.length} terms" aria-label="Filter terms"><div class="terms">${d.glossary.map(t => html`<a href="#/glossary/${t.TERM_ID}" ${t === g ? new Raw('aria-current="true"') : ""}><b>${t.TERM}</b><small>${t.DEFINITION || "No definition yet"}</small></a>`)}</div></section>
        <div class="stack" style="gap:20px">
          <section class="card stack"><div class="row"><h2 style="font-size:22px">${g.TERM}</h2><span>${status(g.STATUS)} ${g.CERTIFIED_METRIC ? pill("✓ Certified metric", "good") : ""}</span></div>
            <p>${g.DEFINITION || "This term came from the Data Office dictionary without a definition. The Data Office needs to supply one."}</p>
            <div class="half"><div><h3 style="margin-bottom:8px">Linked tables</h3>${assets.length ? html`<ul style="margin:0;padding-left:18px">${assets.map(a => html`<li><a href="${link(a.TABLE_FULL_NAME)}"><code>${a.SCHEMA_NAME}.${a.TABLE_NAME}</code></a> ${certified(a)}</li>`)}</ul>` : html`<p class="muted">Not linked to a Silver or Gold column.</p>`}</div>
              <dl><dt>Source</dt><dd>${g.SOURCE}</dd>${cols.length ? html`<dt>Columns</dt><dd><code>${cols.join(", ")}</code></dd>` : ""}${g.CERTIFIED_METRIC ? html`<dt>Metric</dt><dd>${g.CERTIFIED_METRIC}</dd>` : ""}${assets.length ? html`<dt>Owner</dt><dd>${uniq("OWNER").join(", ")}</dd><dt>Steward</dt><dd>${uniq("STEWARD").join(", ")}</dd><dt>Classification</dt><dd>${uniq("CLASSIFICATION").map(c => html`${cls(c)} `)}</dd>` : ""}</dl></div></section>
          ${assets.length ? html`<section class="card"><h2>Data lineage</h2><p class="muted small" style="margin-bottom:12px">Sources and uses of the ${assets.some(a => a.CERTIFIED) ? "certified " : ""}tables that carry this term.</p>${flow(around(d.edges, roots))}</section>` : ""}
        </div></div>`;
  },

  async policies() {
    const d = await load("policies", "controls", "history", "products", "columns", "links");
    const good = cs => cs.filter(c => c.STATUS === "PASS").length, groups = by(d.controls, "POLICY_ID"), todo = pending(d.columns, d.links);
    const pct = 100 * good(d.controls) / d.controls.length, runs = d.history.slice(-8), last = runs.at(-1), prev = runs.at(-2);
    const move = prev ? last.PASSED - prev.PASSED : 0, sensitive = c => d.products.filter(p => p.CLASSIFICATION === c).length;
    const known = new Set(d.products.map(p => `${p.SCHEMA_NAME}.${p.TABLE_NAME}`));
    const evidence = e => known.has(e) ? html`<a href="#/catalog/${e.replace(".", "/")}"><code>${e}</code></a>` : html`<code>${e}</code>`;
    const line = c => html`<tr><td class="nw">${c.CONTROL_ID}</td><td>${c.CONTROL_NAME}</td><td class="num">${num(c.VALUE)}</td><td class="num">${c.PASS_WHEN.replace(">=", "≥").replace("<=", "≤")}</td><td>${status(c.STATUS)}</td><td>${evidence(c.EVIDENCE)}</td></tr>`;
    const policy = p => {
      const cs = groups[p.POLICY_ID] || [], tip = `${good(cs)} of ${cs.length} controls pass`;
      return html`<div class="card stack"><div class="row top"><div style="flex:1;min-width:240px"><h2>${p.POLICY_NAME}</h2><p class="muted small">${p.CATEGORY} · Owner: ${p.OWNER}</p></div><div style="width:160px"><div class="row small"><span>Adherence</span><b>${good(cs)} of ${cs.length}</b></div>${meter(100 * good(cs) / cs.length, tip)}</div></div>
        <p>${p.STATEMENT}</p><p class="muted small">Regulatory driver: ${p.REGULATION}</p>${table(["Control", "What it checks", "#Result", "#Target", "Status", "Evidence"], cs.map(line))}</div>`;
    };
    return html`${title("Policy and compliance", "Each policy is evidenced by controls that run as queries on the real data. A control that fails here is a real finding.", html`<span class="muted small">Evaluated ${when(last?.EVALUATED_AT)}</span>`)}
      <div class="grid"><section class="card stack"><div class="label">Controls passing</div><div class="row"><div class="big">${num(Math.round(pct * 10) / 10)}% <small>${good(d.controls)} of ${d.controls.length}</small></div>${prev ? pill(move ? `${move > 0 ? "↑" : "↓"} ${Math.abs(move)} since last run` : "No change", move > 0 ? "good" : move < 0 ? "bad" : "") : ""}</div>${meter(pct, `${good(d.controls)} of ${d.controls.length} controls pass`)}</section>
        ${tile("Awaiting steward review", todo.length, "", "Descriptions and issuer links", "#/stewardship")}
        ${tile("Sensitive tables", sensitive("confidential") + sensitive("restricted"), "", `${sensitive("confidential")} confidential, ${sensitive("restricted")} restricted`)}</div>
      <div class="two"><section class="stack" style="gap:20px">${d.policies.map(policy)}</section>
        <div class="stack" style="gap:20px"><section class="card tint stack"><h2>Pending requests</h2>${todo.length ? todo.slice(0, 6).map(t => html`<div class="task"><div class="label">${t.c ? "Description" : "Issuer link"}</div><code>${t.c ? t.id : t.l.SM_ISSUER_NAME}</code><a href="#/stewardship">Review</a></div>`) : html`<p class="muted">Nothing is waiting for a steward.</p>`}</section>
          <section class="card"><h2>Controls passing by run</h2><div class="bars">${runs.map(r => html`<i style="height:${100 * r.PASSED / r.TOTAL}%" data-tip="${when(r.EVALUATED_AT)}: ${r.PASSED} of ${r.TOTAL}"><b>${r.PASSED}</b></i>`)}</div><p class="muted small" style="margin-top:8px">Out of ${last?.TOTAL}. ${day(runs[0]?.EVALUATED_AT)} to ${day(last?.EVALUATED_AT)}.</p></section></div></div>`;
  },

  async stewardship() {
    const d = await load("columns", "links", "decisions"), todo = pending(d.columns, d.links);
    const approved = d.columns.filter(c => c.STEWARD_STATUS === "APPROVED"), waiting = approved.filter(c => c.APPROVED_TEXT !== c.APPLIED_TEXT);
    const revise = (type, id) => {
      const c = type === "COLUMN_DESCRIPTION" && d.columns.find(x => x.COLUMN_NAME === id), l = type === "ISSUER_RATING_LINK" && d.links.find(x => x.LINK_ID === id);
      if (!c && !l) return toast("This item no longer exists.");
      const box = $("#rev");
      box.innerHTML = html`<h2>Revise a decision</h2>${task({type, id, c, l})}`;
      box.hidden = false;
      wire($("form", box));
      box.scrollIntoView({block: "center"});
    };
    const line = x => html`<tr><td class="nw">${when(x.DECIDED_AT)}</td><td><code>${x.SUBJECT_ID}</code></td><td>${status(x.DECISION)}</td><td>${x.EDITED_TEXT}${x.EDITED_TEXT && x.RATIONALE ? new Raw("<br>") : ""}<span class="muted">${x.RATIONALE || (x.EDITED_TEXT ? "" : "Accepted as drafted")}</span></td><td>${x.DECIDED_BY}</td><td>${x.CHANNEL}</td><td>${ME?.IS_STEWARD ? html`<button class="link" data-type="${x.SUBJECT_TYPE}" data-id="${x.SUBJECT_ID}">Revise</button>` : ""}</td></tr>`;
    after(() => {
      $$("form.task").forEach(wire);
      const draw = () => {
        const t = $("#df").value.toLowerCase();
        const rows = d.decisions.filter(x => [x.SUBJECT_ID, x.DECIDED_BY, x.RATIONALE, x.EDITED_TEXT, x.CHANNEL].join(" ").toLowerCase().includes(t));
        $("#dl").innerHTML = table(["When", "Subject", "Decision", "Wording or reason", "Steward", "Channel", ""], rows.slice(0, 25).map(line), "No decisions match.");
        $$("#dl button").forEach(b => { b.onclick = () => revise(b.dataset.type, b.dataset.id); });
      };
      $("#df").oninput = draw;
      draw();
    });
    return html`${title("Stewardship", "Nothing drafted by AI, and no uncertain match, is used until a data steward decides. Every decision is kept, and the latest one counts.")}
      ${ME?.IS_STEWARD ? "" : html`<p class="note warn">You can read this page, but only members of <b>data_stewards</b> can record decisions.</p>`}
      <div class="grid">${tile("Awaiting review", todo.length, "")}${tile("Approved, awaiting publication", waiting.length, "", "Published by the next governance job run")}${tile("Approved descriptions", approved.length, `of ${d.columns.length}`)}</div>
      <section class="stack"><h2>To review</h2>${todo.length ? todo.map(task) : html`<p class="card muted">Nothing is waiting for review.</p>`}</section>
      <section class="stack" id="rev" hidden></section>
      <section class="card stack"><div class="row"><h2>Decision history</h2><input id="df" type="search" style="width:260px" placeholder="Filter decisions" aria-label="Filter decisions"></div><div id="dl"></div><p class="muted small">Shows up to 25 of the latest ${d.decisions.length} decisions. Filter to find others.</p></section>`;
  },

  async quality() {
    const d = await load("rules", "reconciliation", "feeds"), rec = d.reconciliation;
    const hard = d.rules.filter(r => r.SEVERITY === "ERROR");
    const line = r => html`<tr><td><b>${r.DESCRIPTION}</b><br><code class="muted">${r.RULE_ID}</code></td><td>${r.DIMENSION}</td><td>${r.SEVERITY === "ERROR" ? pill("Quarantine", "blue") : pill("Warn")}</td><td class="num">${num(r.ROWS_EVALUATED)}</td><td class="num">${num(r.ROWS_FAILED)}</td><td style="min-width:110px">${meter(r.PASS_RATE_PCT, `${num(r.ROWS_FAILED)} of ${num(r.ROWS_EVALUATED)} rows fail`)}</td><td class="num">${num(r.PASS_RATE_PCT)}%</td></tr>`;
    after(() => {
      const draw = () => {
        const t = $("#rf").value.toLowerCase(), s = $("#rs").value;
        const rows = d.rules.filter(r => `${r.RULE_ID} ${r.DESCRIPTION} ${r.DIMENSION}`.toLowerCase().includes(t) && (!s || r.SEVERITY === s));
        $("#rl").innerHTML = table(["Rule", "Dimension", "On failure", "#Checked", "#Failed", "Pass rate", ""], rows.sort((a, b) => (a.PASS_RATE_PCT ?? 101) - (b.PASS_RATE_PCT ?? 101)).map(line), "No rules match.");
      };
      $("#rf").oninput = $("#rs").oninput = draw;
      draw();
    });
    return html`${title("Data quality", "Rules are written once as code and run on every load. A serious failure quarantines the row. A warning publishes the row and counts it.", html`<span class="muted small">Run ${when(d.rules.find(r => r.RUN_TIMESTAMP)?.RUN_TIMESTAMP)}</span>`)}
      <div class="grid">${tile("Rules with failures", d.rules.filter(r => r.ROWS_FAILED > 0).length, `of ${d.rules.length}`)}${tile("Failures of quarantine rules", num(hard.reduce((a, r) => a + (r.ROWS_FAILED || 0), 0)), "rows", `${hard.length} quarantine rules`)}${tile("Dates that reconcile end to end", rec.filter(r => r.STATUS === "TIED").length, `of ${rec.length}`)}</div>
      <section class="card stack"><div class="row"><h2>Rules, worst first</h2><div class="filters"><input id="rf" type="search" placeholder="Filter rules" aria-label="Filter rules"><select id="rs" aria-label="On failure"><option value="">All rules</option><option value="ERROR">Quarantine</option><option value="WARN">Warn</option></select></div></div><div id="rl"></div></section>
      <div class="half"><section class="card"><h2>Vendor files</h2>${table(["Feed", "#Lines received", "#Vendor control", "Result"], d.feeds.map(f => html`<tr><td>${SYSTEMS[f.SOURCE_SYSTEM] || f.SOURCE_SYSTEM}<br><span class="muted small">${words(f.FEED)}</span></td><td class="num">${num(f.PHYSICAL_LINES)}</td><td class="num">${num(f.VENDOR_CONTROL_COUNT)}</td><td>${status(f.CONTROL_STATUS)}</td></tr>`))}</section>
        <section class="card"><h2>Positions, Bronze to Gold</h2>${table(["Valuation date", "#Bronze rows", "#Silver rows", "#Gold rows", "Result"], rec.map(r => html`<tr><td class="nw">${day(r.VALUATION_DATE)}</td><td class="num">${num(r.BRONZE_ROWS)}</td><td class="num">${num(r.SILVER_ROWS)}</td><td class="num">${num(r.GOLD_ROWS)}</td><td>${status(r.STATUS)}</td></tr>`))}</section></div>`;
  },

  async access() {
    const d = await load("access_by_table", "access_by_user"), max = Math.max(1, ...d.access_by_user.map(u => u.EVENTS));
    return html`${title("Access and audit", "What you can see, and who has opened confidential or restricted tables in the last 90 days.")}
      <section class="card"><h2>Your access</h2><dl><dt>Signed in as</dt><dd>${ME?.EMAIL}</dd><dt>Client identifiers</dt><dd>${ME?.IS_READER ? "You may see original values, because you are in client_data_readers" : "You see pseudonyms, because you are not in client_data_readers"}</dd><dt>Steward decisions</dt><dd>${ME?.IS_STEWARD ? "Allowed, because you are in data_stewards" : "Read only, because you are not in data_stewards"}</dd></dl></section>
      <section class="card"><h2>By user or service</h2>${table(["User or service", "#Events", "", "#Tables", "Last access"], d.access_by_user.map(u => html`<tr><td>${u.USER_EMAIL}</td><td class="num">${num(u.EVENTS)}</td><td style="min-width:90px">${meter(100 * u.EVENTS / max, plural(u.EVENTS, "event"))}</td><td class="num">${u.TABLES}</td><td>${when(u.LAST_ACCESS)}</td></tr>`))}</section>
      <section class="card"><h2>By table</h2>${table(["Table", "Classification", "#Events", "#Users", "Last access"], d.access_by_table.map(t => html`<tr><td><a href="${link(t.TABLE_FULL_NAME)}"><code>${short(t.TABLE_FULL_NAME)}</code></a></td><td>${cls(t.CLASSIFICATION)}</td><td class="num">${num(t.EVENTS)}</td><td class="num">${t.USERS}</td><td>${when(t.LAST_ACCESS)}</td></tr>`))}</section>
      <p class="muted small">From the Unity Catalog audit log, which can lag. Events count table lookups and data access requests.</p>`;
  },
};

/* ---------------------------------------------------------------- one table */
async function productPage(schema, name) {
  const [d, cols] = await Promise.all([load("products", "columns", "edges", "column_edges"), api(`columns/${schema}/${name}`)]);
  const p = d.products.find(x => x.SCHEMA_NAME === schema && x.TABLE_NAME === name);
  const about = Object.fromEntries(d.columns.map(c => [c.COLUMN_NAME, c]));
  const from = by(d.column_edges.filter(e => e.TARGET_TABLE === p.TABLE_FULL_NAME && e.SOURCE_COLUMN && !e.SOURCE_TABLE.includes(".__")), "TARGET_COLUMN");
  const describe = c => about[c.NAME]?.APPROVED_TEXT || html`<span class="muted">${about[c.NAME] ? "Awaiting steward review" : ["silver", "gold"].includes(schema) ? "No description yet" : "Descriptions cover Silver and Gold"}</span>`;
  const line = c => {
    const src = from[c.NAME] || [];
    return html`<tr><td><code>${c.NAME}</code>${c.CLASSIFICATION === "confidential" ? html`<br>${cls("confidential")}` : ""}</td><td><code>${c.TYPE.length > 40 ? c.TYPE.slice(0, 40) + "…" : c.TYPE}</code></td><td>${describe(c)}</td><td>${src.slice(0, 4).map(e => html`<code>${short(e.SOURCE_TABLE)}.${e.SOURCE_COLUMN}</code><br>`)}${src.length > 4 ? html`<span class="muted small">and ${src.length - 4} more</span>` : ""}</td></tr>`;
  };
  after(() => { const b = $("#pv"); if (b) b.onclick = () => showPreview(schema, name, b); });
  return html`<div><a href="#/catalog">← Catalog</a></div>${title(name, p.PURPOSE, html`<span>${cls(p.CLASSIFICATION)} ${certified(p)}</span>`)}
    <section class="card"><dl><dt>Description</dt><dd>${p.DESCRIPTION || "–"}</dd><dt>Location</dt><dd><code>${p.TABLE_FULL_NAME}</code></dd><dt>Domain</dt><dd>${words(p.DOMAIN)}</dd><dt>Owner</dt><dd>${p.OWNER}</dd><dt>Steward</dt><dd>${p.STEWARD}</dd><dt>Licensed source</dt><dd>${p.LICENSED_SOURCE === "none" ? "None" : SYSTEMS[p.LICENSED_SOURCE] || p.LICENSED_SOURCE}</dd></dl></section>
    <section class="card"><h2>Lineage</h2>${flow(schema === "governance" ? d.edges.filter(e => e.TARGET_TABLE === p.TABLE_FULL_NAME || e.SOURCE_TABLE === p.TABLE_FULL_NAME) : around(d.edges, [p.TABLE_FULL_NAME]), p.TABLE_FULL_NAME)}</section>
    ${schema === "gold" && p.TABLE_TYPE !== "METRIC_VIEW" ? html`<section class="card stack"><h2>Data preview</h2><p class="muted">The same eight rows, read by two identities.</p><div><button id="pv" class="primary">Show rows</button></div><div id="pvo"></div></section>` : ""}
    <section class="card"><h2>${cols.length ? plural(cols.length, "column") : "Columns"}</h2>${table(["Column", "Type", "Description", "Comes from"], cols.map(line), "You do not have permission to see this table's columns.")}</section>`;
}

async function showPreview(schema, name, button) {
  const out = $("#pvo");
  button.disabled = true;
  button.textContent = "Loading rows…";
  try {
    const r = await api(`preview/${schema}/${name}`), secret = r.columns.filter(c => c.CLASSIFICATION === "confidential").map(c => c.NAME);
    const show = [...secret, ...r.columns.map(c => c.NAME).filter(c => !secret.includes(c))].slice(0, 7);
    const cell = v => typeof v === "number" ? num(v) : Array.isArray(v) ? v.join(", ") : v ?? "–";
    const stored = ME?.IS_READER && secret.filter(c => r.user.some(x => /^CLIENT-[0-9A-F]{8}$/.test(x[c])));
    const grid = rows => table(show, rows.map(x => html`<tr>${show.map(c => html`<td class="${secret.includes(c) ? "mask" : ""}">${cell(x[c])}</td>`)}</tr>`), "This table has no rows.", "preview");
    out.innerHTML = html`<div class="half"><div><h3>As you</h3><p class="muted small">${ME?.IS_READER ? "You are in client_data_readers" : "You are not in client_data_readers"}</p>${grid(r.user)}</div>
      <div><h3>As someone outside client_data_readers</h3><p class="muted small">Read by the portal's own service account</p>${grid(r.app)}</div></div>
      <p class="small muted" style="margin-top:12px">${secret.length ? "Shaded columns identify a client. Unity Catalog masks them, not this page." : "This table has no client identifiers, so both views match."}</p>
      ${stored?.length ? html`<p class="small note warn" style="margin-top:12px">${stored.join(", ")} ${stored.length === 1 ? "is" : "are"} stored as pseudonyms in this table, so you cannot see the original value here even though you have access.</p>` : ""}`;
    button.remove();
  } catch (e) {
    out.innerHTML = html`<p class="note bad">${e.message}</p>`;
    button.disabled = false;
    button.textContent = "Try again";
  }
}

/* ---------------------------------------------------------------- steward decisions */
function task(t) {
  const off = ME?.IS_STEWARD ? "" : new Raw("disabled"), uid = "t" + String(t.id).replace(/\W/g, "_");
  const body = t.c
    ? html`<div class="row"><code><b>${t.id}</b></code><span>${t.c.AI_FLAG ? pill("AI was unsure", "warn") : ""} ${pill(t.c.SOURCE.startsWith("AI:") ? "Drafted by AI" : "Standard text", "blue")}</span></div>
      <p class="muted small">Used in ${t.c.TABLES.join(", ")}</p><label for="${uid}">Description</label><textarea id="${uid}" name="text" maxlength="1000" ${off}>${t.c.APPROVED_TEXT || t.c.PROPOSED_TEXT}</textarea>`
    : html`<div class="row"><b>${t.l.SM_ISSUER_NAME} → ${t.l.RATED_ENTITY_NAME}</b>${pill(t.l.MATCH_CONFIDENCE.toLowerCase() + " confidence", t.l.MATCH_CONFIDENCE === "HIGH" ? "good" : "warn")}</div>
      <p class="muted small">Approving applies S&amp;P rating ${t.l.SP_LT_FC_ISSUER_RATING} (${t.l.SP_RATING_BUCKET}, ${day(t.l.SP_RATING_DATE)}) to ${plural(t.l.SM_SECURITY_COUNT, "security", "securities")}. Matched by ${words(t.l.MATCH_METHOD).toLowerCase()}.</p>`;
  return html`<form class="task" data-type="${t.type}" data-id="${t.id}" data-draft="${t.c ? t.c.PROPOSED_TEXT : ""}">${body}
    <label for="${uid}r">Reason ${t.c ? "(needed to reject)" : "(required)"}</label><input id="${uid}r" name="why" maxlength="1000" ${off}>
    <div class="actions"><button class="primary" value="APPROVED" ${off}>Approve</button><button value="REJECTED" ${off}>Reject</button></div><p class="note bad" hidden></p></form>`;
}

function wire(form) {
  form.onsubmit = async ev => {
    ev.preventDefault();
    const decision = ev.submitter?.value;
    if (!decision) return;
    const text = form.elements.text?.value.trim(), err = $(".note", form), buttons = $$("button", form);
    err.hidden = true;
    buttons.forEach(b => { b.disabled = true; });
    try {
      await api("decisions", {method: "POST", headers: {"Content-Type": "application/json", "X-Portal-Request": "1"}, body: JSON.stringify({
        subject_type: form.dataset.type, subject_id: form.dataset.id, decision,
        edited_text: text && text !== form.dataset.draft ? text : null, rationale: form.elements.why.value.trim() || null})});
      toast(decision === "APPROVED" ? "Approved and recorded in your name" : "Rejected and recorded in your name");
      await route();
    } catch (e) {
      err.textContent = e.message;
      err.hidden = false;
      buttons.forEach(b => { b.disabled = false; });
    }
  };
}
