/* Shared helpers: escaping templates, API calls, status marks and the lineage drawing.
   html`` escapes every value, so text from the catalogue can never become markup. */
"use strict";
const PRODUCT = "Data X";      // the brand block in index.html carries the full name
const $ = (s, el = document) => el.querySelector(s);
const $$ = (s, el = document) => [...el.querySelectorAll(s)];
const esc = v => String(v ?? "").replace(/[&<>"']/g, c => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"}[c]));
class Raw { constructor(s) { this.s = s; } toString() { return this.s; } }
const put = v => v instanceof Raw ? v.s : Array.isArray(v) ? v.map(put).join("") : v === false || v == null ? "" : esc(v);
const html = (s, ...v) => new Raw(s.reduce((a, x, i) => a + x + (i < v.length ? put(v[i]) : ""), ""));

const num = v => v == null ? "–" : Number(v).toLocaleString("en-GB", {maximumFractionDigits: 2});
const fmtDate = o => v => v ? new Date(v).toLocaleString("en-GB", o) : "–";
const when = fmtDate({day: "numeric", month: "short", year: "numeric", hour: "2-digit", minute: "2-digit"});
const day = fmtDate({day: "numeric", month: "short", year: "numeric"});
const plural = (n, one, many = one + "s") => `${num(n)} ${n === 1 ? one : many}`;
const by = (rows, k) => rows.reduce((m, r) => ((m[r[k]] ??= []).push(r), m), {});
const short = full => full.split(".").slice(1).join(".");
const link = full => "#/catalog/" + short(full).replace(".", "/");
const words = s => s.replaceAll("_", " ");

let ME = null;
async function api(path, opts) {
  const r = await fetch("/api/" + path, opts);
  const body = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(typeof body.detail === "string" ? body.detail : "The portal could not complete this. Reload the page and try again.");
  return body;
}
const load = (...names) => api("data/" + names.join(","));

const SYSTEMS = {northern_trust: "Northern Trust", bloomberg: "Bloomberg", fh_performance: "Performance reports", fh_data_office: "Data Office"};
const pill = (t, k = "") => html`<span class="pill ${k}">${t}</span>`;
const cls = c => pill(c, {internal: "blue", confidential: "warn", restricted: "bad"}[c]);
const MARKS = {
  PASS: ["✓ Pass", "good"], FAIL: ["✕ Fail", "bad"], ERROR: ["! Error", "bad"], APPROVED: ["✓ Approved", "good"],
  AUTO_APPROVED: ["✓ Auto-approved", "good"], REJECTED: ["✕ Rejected", "bad"], PROPOSED: ["Awaiting review", "warn"],
  MATCH: ["✓ Reconciles", "good"], BREAK: ["✕ Break", "bad"], TIED: ["✓ Ties", "good"], NO_CONTROL_RECORD: ["No vendor control", ""], DRAFT: ["Draft", "warn"],
};
const status = s => pill(...(MARKS[s] || [s ?? "Not run", ""]));
const certified = p => p.CERTIFIED ? pill("✓ Certified", "good") : "";
const meter = (pct, tip) => html`<div class="meter" data-tip="${tip}"><i style="width:${Math.max(0, Math.min(100, pct || 0))}%"></i></div>`;
/* A heading that starts with # marks a right-aligned number column. */
const table = (heads, rows, empty = "Nothing to show.", kind = "") => rows.length
  ? html`<div class="wrap ${kind}"><table><thead><tr>${heads.map(h => html`<th scope="col" class="${h[0] === "#" ? "num" : ""}">${h.replace(/^#/, "")}</th>`)}</tr></thead><tbody>${rows}</tbody></table></div>`
  : html`<p class="muted">${empty}</p>`;
const title = (t, lead, extra) => html`<div class="row top"><div><h1>${t}</h1><p class="lead">${lead}</p></div>${extra}</div>`;
const tile = (label, value, of, note, href) => {
  const body = html`<div class="label">${label}</div><div class="big">${value} <small>${of}</small></div>${note ? html`<p class="muted small">${note}</p>` : ""}`;
  return href ? html`<a class="card" href="${href}">${body}</a>` : html`<section class="card">${body}</section>`;
};

const pending = (cols, links) => [
  ...cols.filter(c => c.STEWARD_STATUS === "PROPOSED").map(c => ({type: "COLUMN_DESCRIPTION", id: c.COLUMN_NAME, c})),
  ...links.filter(l => l.STEWARD_STATUS === "PROPOSED").map(l => ({type: "ISSUER_RATING_LINK", id: l.LINK_ID, l})),
];

let hooks = [];
const after = f => hooks.push(f);           // runs once the page's HTML is in place
function toast(t) {
  const el = $("#toast");
  el.textContent = t;
  el.classList.add("on");
  clearTimeout(toast.t);
  toast.t = setTimeout(() => el.classList.remove("on"), 4000);
}

/* ---------------------------------------------------------------- lineage */
const LAYERS = ["bronze", "silver", "gold", "governance"];
const layer = t => t.split(".")[1];

function flow(edges, focus) {
  edges = edges.filter(e => LAYERS.includes(layer(e.SOURCE_TABLE)) && LAYERS.includes(layer(e.TARGET_TABLE)));
  const names = [...new Set(edges.flatMap(e => [e.SOURCE_TABLE, e.TARGET_TABLE]))].sort();
  if (!names.length) return html`<p class="muted">Unity Catalog has not recorded any lineage for this item.</p>`;
  const cols = LAYERS.map(l => names.filter(n => layer(n) === l)).filter(c => c.length);
  const W = 1080, bw = Math.min(236, (W - 60 * (cols.length - 1)) / cols.length);
  const gap = cols.length > 1 ? (W - bw * cols.length) / (cols.length - 1) : 0;
  const H = Math.max(...cols.map(c => c.length)) * 36 + 34, at = {};
  cols.forEach((c, i) => c.forEach((n, j) => { at[n] = [i * (bw + gap), 30 + (H - 34 - c.length * 36) / 2 + j * 36]; }));
  const cut = s => s.length > 34 ? s.slice(0, 33) + "…" : s;
  const path = e => {
    const [ax, ay] = at[e.SOURCE_TABLE], [bx, b] = at[e.TARGET_TABLE], x1 = ax + bw;
    const x2 = ax === bx ? x1 : bx, m = ax === bx ? x1 + 30 : (x1 + x2) / 2;   // same zone: loop out to the right
    return `M${x1} ${ay + 14}C${m} ${ay + 14} ${m} ${b + 14} ${x2} ${b + 14}`;
  };
  return html`<div class="flow wrap"><svg viewBox="0 0 ${W + 26} ${H}" role="group" aria-label="Lineage by zone">
    ${cols.map((c, i) => html`<text class="head" x="${i * (bw + gap)}" y="14">${layer(c[0])[0].toUpperCase() + layer(c[0]).slice(1)}</text>`)}
    ${edges.map(e => html`<path class="edge" data-a="${e.SOURCE_TABLE}" data-b="${e.TARGET_TABLE}" d="${path(e)}"/>`)}
    ${names.map(n => html`<g class="node ${n === focus ? "me" : ""}" data-n="${n}" data-go="${link(n)}" tabindex="0" role="link" aria-label="${short(n)}" data-tip="${short(n)}" transform="translate(${at[n].join(" ")})"><rect width="${bw}" height="28" rx="6"/><text x="10" y="18">${cut(n.split(".")[2])}</text></g>`)}
  </svg></div>`;
}

/* Everything upstream and downstream of the given tables. */
function around(edges, roots) {
  const keep = new Set(), data = edges.filter(e => layer(e.TARGET_TABLE) !== "governance" && layer(e.SOURCE_TABLE) !== "governance");
  for (const [from, to] of [["TARGET_TABLE", "SOURCE_TABLE"], ["SOURCE_TABLE", "TARGET_TABLE"]]) {
    const seen = new Set(roots), todo = [...roots];
    while (todo.length) {
      const t = todo.pop();
      for (const e of data.filter(x => x[from] === t)) {
        keep.add(e);
        if (!seen.has(e[to])) { seen.add(e[to]); todo.push(e[to]); }
      }
    }
  }
  return [...keep];
}
