# Build log: AI-assisted delivery evidence

Purpose: record what was built, how long it took with AI assistance, and what a conventional estimate would be.
This is the basis for extrapolating from a one-person PoC to a commercial build.
Add an entry per component. Keep the times honest: wall-clock time including review and fixes.

| Date | Phase | Component | Elapsed (AI-assisted) | Conventional estimate* | Notes |
|---|---|---|---|---|---|
| 2026-12-03 | 0 | Requirements review (MSc report, architecture), baseline data profiling | ~1 h | 3–5 days | Found 4 defects in the MSc build; restated SecMaster match rate (48.5% → ~88% of securities) |
| 2026-12-03 | 0 | CLI install, workspace OAuth, Asset Bundle skeleton, 5 schemas + 2 volumes | ~20 min | 2–3 days | One `bundle deploy` creates everything; repeatable in a corporate workspace |
| 2026-12-03 | 1 | Landing adapter (archive, SOF/EOF envelope, Bloomberg DL parser, report sheets, control JSON) + Bronze Auto Loader pipeline (10 tables) | ~1 h incl. 2 fix iterations | 1–2 weeks | 9 feeds; first-run header-detection issues on S&P/perf sheets found and fixed within the session. Pipeline full refresh runs in about 1 min |

| 2026-12-03 | 2 | Silver: DQ rule registry (25 rules as code), quarantine pattern, typed/conformed positions + security master + ratings, issuer cross-reference with steward gating, file reconciliation, report parser for 4 performance sheets, data dictionary, governance.dq_rules + dq_scorecard | ~1.5 h incl. 2 fix iterations | 3–4 weeks | 12 Silver/governance tables. Found 6 new data issues (date-format drift, stale reference data, FX breaks, report section inconsistency, missing definition, MSc P&L currency mix) |
| 2026-12-03 | 3 | Gold: derived FX and GBP reporting currency, position fact, client holdings, exposures (5 dimensions × account/firm), issuer concentration, fund vs benchmark, data-coverage KPIs, end-to-end reconciliation control, certified metric view (semi-additive AUM) deployed via bundle job | ~45 min incl. 1 fix iteration | 2–3 weeks | 9 Gold/governance objects. Pipeline built them first time; one fix to the metric view SQL. Found that MSc totals overstated AUM ~42× (mixed currencies and dates) |
| 2026-12-04 | 4 | Governance: catalogue as code (4 governed tags, 2 groups, 21 data-product rules), tag-driven ABAC masking of client identifiers across 3 layers, lineage and audit views over system tables, business glossary (50 terms), 5 policies with 14 automated controls, steward decision log gating issuer links, AI-drafted descriptions for 182 data elements (3-model comparison) with steward review | ~2.5 h incl. feature probing, 3 fix iterations and steward review | 6–8 weeks (plus Axon/EDC licence and server effort) | Masking verified by toggling group membership. AI drafts: 118 of 182 accepted as written (65%), 64 edited, 8 of them flagged UNCLEAR by the model. Interrupted ~1 day by an unrelated PC security incident (not counted) |

\* Conventional estimates are the author's practitioner judgement for a mid-level data engineer without AI
assistance, following the firm's usual change process. Get them validated by the engineering lead before the board pack.
