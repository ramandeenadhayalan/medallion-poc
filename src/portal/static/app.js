/* Shell: navigation, routing, search, tooltips. */
"use strict";
const NAV = {
  home: ["Home", "M3 11l9-8 9 8M5 9.5V21h5v-6h4v6h5V9.5"],
  map: ["Unified map", "M3 6l6-3 6 3 6-3v15l-6 3-6-3-6 3zM9 3v15M15 6v15"],
  catalog: ["Catalog", "M4 6c0-4 16-4 16 0v12c0 4-16 4-16 0zM4 6c0 4 16 4 16 0M4 12c0 4 16 4 16 0"],
  glossary: ["Glossary", "M12 6C9 4 5 4 2 5v14c3-1 7-1 10 1 3-2 7-2 10-1V5c-3-1-7-1-10 1zM12 6v14"],
  policies: ["Policies", "M12 2l8 3v6c0 5-3 9-8 11-5-2-8-6-8-11V5zM8 12l3 3 5-6"],
  stewardship: ["Stewardship", "M9 4h6v3H9zM9 5H5v16h14V5h-4M8 14l3 3 5-6"],
  quality: ["Data quality", "M4 20V10M10 20V4M16 20v-8M22 20H2"],
  access: ["Access and audit", "M12 12a4 4 0 100-8 4 4 0 000 8zM4 21c0-9 16-9 16 0"],
};
let turn = 0, index = null;

async function route() {
  if (loggedOut()) return goodbye();
  const [path, qs] = location.hash.slice(2).split("?"), [page, ...rest] = path.split("/").map(decodeURIComponent);
  const key = PAGES[page] ? page : "home", mine = ++turn, main = $("#main"), fresh = main.dataset.page !== key || key === "catalog";
  $("#hits").hidden = true;
  main.dataset.page = key;
  document.title = `${NAV[key][0]} · ${PRODUCT}`;
  $("#nav").innerHTML = html`${Object.entries(NAV).map(([k, [label, d]]) => html`<a href="#/${k}" ${k === key ? new Raw('aria-current="page"') : ""}><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true"><path d="${d}"/></svg>${label}</a>`)}`;
  if (fresh) main.innerHTML = '<p class="loading">Loading…</p>';
  try {
    if (key !== "home") await signedIn;     // home shows no data, so it need not wait for the warehouse
    hooks = [];
    const out = await PAGES[key](rest, new URLSearchParams(qs));
    if (mine !== turn) return;              // the user has moved on
    const run = hooks;
    main.innerHTML = out;
    run.forEach(f => f());
    if (fresh) scrollTo(0, 0);
  } catch (e) {
    if (mine !== turn) return;
    main.innerHTML = html`<div class="note bad stack"><b>This page did not load.</b><p>${e.message}</p><div><button id="again">Try again</button></div></div>`;
    $("#again").onclick = route;
  }
}

const signedIn = loggedOut() ? null : api("me").then(m => {
  ME = m;
  $("#who").innerHTML = html`<b>${m.EMAIL}</b><small>${m.IS_STEWARD ? "Data steward" : "Reader"}</small>`;
}).catch(e => {
  $("#who").innerHTML = html`<span>Not signed in</span>`;
  toast(e.message);
});

const buildIndex = () => index ??= load("products", "columns", "glossary", "policies", "controls", "rules").then(d => [
  ...d.products.map(p => ["Table", `${p.SCHEMA_NAME}.${p.TABLE_NAME}`, p.PURPOSE, link(p.TABLE_FULL_NAME)]),
  ...d.glossary.map(g => ["Term", g.TERM, g.DEFINITION, "#/glossary/" + g.TERM_ID]),
  ...d.columns.map(c => ["Column", c.COLUMN_NAME, c.APPROVED_TEXT || c.TABLES[0], "#/catalog/" + c.TABLES[0].replace(".", "/")]),
  ...d.policies.map(p => ["Policy", p.POLICY_NAME, p.STATEMENT, "#/policies"]),
  ...d.controls.map(c => ["Control", c.CONTROL_ID, c.CONTROL_NAME, "#/policies"]),
  ...d.rules.map(r => ["Rule", r.RULE_ID, r.DESCRIPTION, "#/quality"]),
]).catch(e => { index = null; throw e; });

$("#q").oninput = async e => {
  const t = e.target.value.trim().toLowerCase(), box = $("#hits");
  if (t.length < 2) { box.hidden = true; return; }
  let rows;
  try { rows = await buildIndex(); } catch (x) { return toast(x.message); }
  if (e.target.value.trim().toLowerCase() !== t) return;
  const score = ([, name, text]) => name.toLowerCase().startsWith(t) ? 0 : name.toLowerCase().includes(t) ? 1 : (text || "").toLowerCase().includes(t) ? 2 : 9;
  const hits = rows.map(r => [score(r), r]).filter(x => x[0] < 9).sort((a, b) => a[0] - b[0]).slice(0, 12);
  box.innerHTML = hits.length ? html`${hits.map(([, [kind, name, text, href]]) => html`<a href="${href}"><b>${name}</b> ${pill(kind)}<small>${(text || "").slice(0, 110)}</small></a>`)}`
    : html`<p class="muted" style="padding:8px">Nothing matches “${e.target.value}”.</p>`;
  box.hidden = false;
};

document.addEventListener("click", e => {
  if (!e.target.closest(".search") || e.target.closest("#hits a")) $("#hits").hidden = true;
  const g = e.target.closest("[data-go]");
  if (g) location.hash = g.dataset.go;
});
document.addEventListener("keydown", e => {
  if (e.key === "Escape") $("#hits").hidden = true;
  if (e.key === "Enter" && e.target.dataset?.go) location.hash = e.target.dataset.go;
});
document.addEventListener("mouseover", e => {
  const svg = e.target.closest(".flow svg"), id = e.target.closest(".node")?.dataset.n;
  if (svg) $$(".edge", svg).forEach(p => {
    const on = !!id && (p.dataset.a === id || p.dataset.b === id);
    p.classList.toggle("on", on);
    p.classList.toggle("dim", !!id && !on);
  });
  const t = e.target.closest("[data-tip]"), tip = $("#tip");
  tip.hidden = !t;
  if (t) tip.textContent = t.dataset.tip;
});
document.addEventListener("mousemove", e => {
  const tip = $("#tip");
  if (tip.hidden) return;
  tip.style.left = Math.max(8, Math.min(e.clientX + 12, innerWidth - 330)) + "px";
  tip.style.top = e.clientY + 14 + "px";
});
$("#refresh").onclick = async () => {
  await api("refresh", {method: "POST"});
  index = null;
  await route();
  toast("Data refreshed");
};
$("#logout").onclick = logOut;
addEventListener("hashchange", route);
route();
