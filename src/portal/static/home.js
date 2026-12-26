/* Home and signed-out pages. Neither reads any data, so they appear at once even while the warehouse is starting. */
"use strict";

const START = [
  ["What data do we have?", "Browse every table with its owner, steward and classification.", "Catalog", "#/catalog"],
  ["Where does it come from?", "Follow data from each source system to the reports that use it.", "Unified map", "#/map"],
  ["What does this term mean?", "Look up one agreed definition for each business term.", "Glossary", "#/glossary"],
  ["Can I trust it?", "See which quality checks ran, what failed and by how much.", "Data quality", "#/quality"],
  ["Are we meeting our policies?", "Check each policy against controls that run on the data.", "Policies", "#/policies"],
  ["What needs a decision?", "Review descriptions and matches waiting for a data steward.", "Stewardship", "#/stewardship"],
  ["Who can see what?", "Check your own access and who has opened sensitive tables.", "Access and audit", "#/access"],
];
const box = (name, text) => html`<div class="node"><b>${name}</b><span>${text}</span></div>`;

PAGES.home = async () => {
  after(() => {
    const model = $("#model");
    const show = v => {
      model.dataset.view = v;
      $$("[data-state]", model).forEach(b => b.setAttribute("aria-pressed", b.dataset.state === v));
      drawWires();
    };
    $$("[data-state]", model).forEach(b => { b.onclick = () => show(b.dataset.state); });
    $("#find").onclick = () => $("#q").focus();
    show("target");
    document.fonts?.ready.then(drawWires);
  });
  return html`${title("Welcome to " + PRODUCT, "One governed place to find investment data, understand it and check that it can be trusted.")}
    <section class="model" id="model" data-view="target" aria-labelledby="model-title">
      <div class="row top"><div><h2 id="model-title">Unifying regional investment data estates</h2>
        <p>Regional platforms with no automated bridge leave every cross-region report to be stitched together by hand. ${PRODUCT} brings them into one governed platform.</p></div>
        <div class="switch" role="group" aria-label="Choose a view"><button data-state="current">1 · Current state</button><button data-state="target">2 · Target state</button></div></div>

      <div class="target" role="group" aria-label="Target state: four kinds of source flow through Bronze, Silver and Gold under one governance layer, into one governed source for reporting and AI">
        <svg id="wires" aria-hidden="true"></svg>
        <div class="srcs"><p class="cap">Upstream sources</p>${box("Middle office provider", "Positions and transactions")}${box("Market data vendors", "Prices, ratings and benchmarks")}${box("Accounting platform", "Books and records by region")}${box("Master data", "Securities, clients and accounts")}</div>
        <div class="hub"><p class="cap">Enterprise data platform</p>
          <div class="layers"><div class="bronze"><i></i><b>Bronze</b><span>Raw, with an audit trail</span></div><div class="silver"><i></i><b>Silver</b><span>Cleaned, checked and enriched</span></div><div class="gold"><i></i><b>Gold</b><span>Ready for business use</span></div></div>
          <div class="gov"><b>Unity Catalog governance</b><span>Lineage · Data quality · Access control · Shared ownership</span></div></div>
        <div class="out"><div class="orb"></div><b>One governed, AI-ready source</b><div class="uses"><span>Performance analytics</span><span>Client reporting</span><span>Regulatory reporting</span><span>ML and AI</span></div></div>
      </div>

      <div class="current" role="group" aria-label="Current state: two regional data estates, linked only by partial governance tools and manual file transfers">
        <div class="estate"><p class="cap">Region A data estate</p>${box("Regional data platform", "Its own model and definitions")}${box("Regional sources", "Accounting, market and master data")}${box("Business users", "Reporting, quants and data scientists")}</div>
        <div class="estate legacy"><p class="cap">Legacy governance tools</p>${box("Lineage tool", "Partial and updated by hand")}${box("Quality tool", "Separate from the data platforms")}${box("Metadata scanner", "Limited view of both regions")}</div>
        <div class="estate"><p class="cap">Region B data estate</p>${box("Regional data platform", "Its own model and definitions")}${box("Regional sources", "Accounting, market and master data")}${box("Business users", "Performance and client reporting")}</div>
        <p class="bridge"><b>⇄ Manual file transfers are the only bridge.</b> More than 20 manual reconciliation steps in each cycle, and no end-to-end lineage.</p>
      </div>

      <div class="gains"><div><b>Over a day → under 10 min</b><span>End-to-end processing in each cycle</span></div><div><b>15 systems → 1</b><span>Systems opened in each data cycle</span></div><div><b>2 FTE · £18k a month</b><span>Manual consolidation effort freed</span></div><div><b>Lineage: none → 100%</b><span>Captured automatically</span></div></div>
      <p class="src">Results from the 2026 MSc case study behind this product. They are not live figures from this portal.</p>
    </section>
    <section class="stack"><h2>Where would you like to start?</h2><div class="start">
      ${START.map(([q, text, page, href]) => html`<a class="card" href="${href}"><h3>${q}</h3><p class="muted">${text}</p><span class="go">${page} →</span></a>`)}
      <button class="card" id="find"><h3>Looking for something?</h3><p class="muted">Search tables, columns, terms, policies and rules by name.</p><span class="go">Search →</span></button></div></section>`;
};

/* Connect the sources to the hub, layer to layer, and the hub to the result. Hidden on narrow screens, where they stack. */
function drawWires() {
  const svg = $("#wires");
  if (!svg || !svg.getClientRects().length) return;
  const o = svg.getBoundingClientRect();
  const at = s => $$(s, svg.parentNode).map(e => { const r = e.getBoundingClientRect(); return {l: r.left - o.left, r: r.right - o.left, y: r.top - o.top + r.height / 2, t: r.top - o.top}; });
  const curve = (x1, y1, x2, y2) => `M${x1} ${y1}C${(x1 + x2) / 2} ${y1} ${(x1 + x2) / 2} ${y2} ${x2} ${y2}`;
  const [hub] = at(".hub"), bars = at(".layers i"), [orb] = at(".orb");
  const paths = [...at(".srcs .node").map((n, i) => curve(n.r + 4, n.y, hub.l - 4, bars[0].y - 24 + i * 16)),
    curve(bars[0].r + 8, bars[0].y, bars[1].l - 8, bars[1].y), curve(bars[1].r + 8, bars[1].y, bars[2].l - 8, bars[2].y),
    curve(bars[2].r + 8, bars[2].y, orb.l + 6, orb.y)];
  svg.innerHTML = html`<defs><marker id="tipm" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0 0L10 5L0 10z"/></marker></defs>${paths.map(d => html`<path class="wire" d="${d}" marker-end="url(#tipm)"/>`)}`;
}
addEventListener("resize", drawWires);

/* Databricks signs people in before the portal loads and offers apps no way to end that session. Logging out here closes
   the portal in this tab and says plainly what is left to do. */
const OUT = "portal-logged-out";
const loggedOut = () => sessionStorage.getItem(OUT) === "1";
function logOut() {
  sessionStorage.setItem(OUT, "1");
  location.replace("/");
}
function goodbye() {
  document.title = `Logged out · ${PRODUCT}`;
  document.body.className = "out";
  $("#main").innerHTML = html`<section class="card bye"><img src="/static/icon.svg" alt="" width="48" height="48"><h1>You have logged out</h1>
    <p>Thank you for using ${PRODUCT}. The portal is closed in this tab.</p>
    <button class="primary" id="back">Log in again</button>
    <p class="note small">Your Databricks sign-in may still be active in this browser. On a shared computer, sign out of Databricks as well, then close the browser.</p></section>`;
  $("#back").onclick = () => { sessionStorage.removeItem(OUT); location.replace("/"); };
  $("#main").focus();
}
