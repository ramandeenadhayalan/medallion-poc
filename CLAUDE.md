# Medallion PoC: Unifying Fragmented Data Estates

## Purpose
A single-person, AI-assisted proof of concept for an investment management firm. It shows that the
**future-state architecture** (Databricks as the single source of truth, governed by Unity Catalog) can
be built in-house and can replace the on-prem Informatica stack (Axon, IDQ, EDC). The audience is
senior management and the board. The project extends the author's MSc DAP project (BPP, May 2026),
"Unifying Fragmented Data Estates: A Medallion Architecture PoC for Investment Management".

Board evidence the PoC must produce:
1. A working Bronze → Silver → Gold pipeline on the sample data, measured rather than taken from surveys.
2. Databricks features doing what Informatica does: EDC → UC lineage/metadata; IDQ → pipeline expectations,
   quarantine and DQ monitoring; Axon → tags and metric views plus a custom **Governance Portal** app.
3. Consumers: an AI/BI dashboard, a Genie space, a sample regulatory extract, and ML (stretch goal).
4. A **build log** (`docs/build-log.md`) of hours per component with AI assistance, used to extrapolate to a commercial build.

## Environment
- Databricks **Free Edition** on AWS, serverless only. CLI profile: `medallion-poc`
  (host `https://dbc-1c7d51d6-fa5d.cloud.databricks.com`).
- SQL warehouse: `Serverless Starter Warehouse` (id `697a7fa25568b56f`, 2X-Small).
- Catalog `workspace`. There are no clusters. Free Edition limits apps and compute, so check limits before relying on a feature.
- Deploy everything as a **Databricks Asset Bundle** so a corporate workspace can reuse it by switching targets.

## Data (legal/compliance cleared, obfuscated dummy data)
The MSc baseline tables in `workspace.default` are **read-only baseline. Never modify or drop them.**
| Table | Rows | Notes |
|---|---|---|
| `bronze_positions` | 91,483 | Northern Trust positions, 39 cols with spaces in names, `Valuation Date` stored as STRING (m/d/yyyy), contains an `EOF` trailer row |
| `bronze_security_master` | 2,246 | NT asset reference. **The header was mis-parsed**: real headers sit in row 1 (`_c36` = NORTHERN TRUST SECURITY CODE, 59 cols) |
| `bronze_sp_ratings` | 27 | Bloomberg S&P issuer ratings, 151 cols, keyed by `ID_BB_COMPANY` |
| `silver_backdated_positions` | 91,483 | snake_case version of positions plus SP rating. **No security master enrichment columns are persisted** |
| `gold_regression_results` | 39,334 | OLS outputs |

Source files live in the user's workspace home `/Users/<user>/`: `S&P - Ratings file for DAP project.xlsx`,
`Security Master file for DAP analysis - NT_*ASSETREFERENCE.xlsx`, `Performance Weights - November 2025.xlsx`,
`*POSITIONS_Analysis.xlsx`, `Python Code - Original/BACKDATED_POSITIONS.csv`, plus the MSc notebooks
(`Python Code - Original/`, `Python code - Amended/`). `land_files.py` resolves the `*` patterns, which must match
exactly one file, so firm-specific file names stay out of the repo.

Join key: positions `TNT_SECURITY_CODE` = secmaster `NORTHERN TRUST SECURITY CODE`.

## New build (Phase 1 done)
- `landing.raw` volume holds byte-for-byte archives. `landing.inbound` holds clean CSV per feed plus `_control/*.json`.
- `bronze.*` (pipeline `medallion`, default schema bronze) contains `northern_trust_positions` (91,482),
  `northern_trust_security_master` (2,244), `bloomberg_sp_ratings` (27, Bloomberg DL parsed),
  `bloomberg_sp_ratings_msc_subset`, `fh_performance_weights_{asset,sector,country,region}` (positional C0..Cn report
  layouts, parse in Silver), `fh_data_office_data_dictionary` (39 terms) and `feed_control`.
- All Bronze columns are STRING except lineage columns. Every row has `SOURCE_ROW_NUMBER` (line in the delivered file).
- Known break: positions has 91,484 physical lines against a vendor control of 91,485 (see docs/data-profile.md).
- Run: `databricks bundle deploy -t poc` then `databricks bundle run medallion_ingest -t poc`.
  Rebuild Bronze from scratch: `databricks bundle run medallion -t poc --full-refresh-all` (ask first).
- SQL from a local shell: POST `/api/2.0/sql/statements` on warehouse `697a7fa25568b56f`.

## Silver (Phase 2 done)
- Code: `src/pipelines/medallion/medallion_lib/` holds `dq.py` (Rule, tag, expectations), `rules.py` (the catalogue,
  edit here), `silver.py` (typing, issuer_key, rating_bucket, publish_with_quarantine), `reports.py` (perf report
  parser) and `feeds.py`. Transformations are `silver_reference.py`, `silver_positions.py`, `silver_operations.py`
  and `governance_dq.py`.
- Pattern: `<entity>_typed` temp view (typed + `_DQ_ERRORS/_DQ_WARNINGS/_DQ_STATUS`) feeds `silver.<entity>` and
  `silver.<entity>_quarantine`. ERROR means quarantine, WARN means publish and measure.
- Tables: `silver.positions` (POSITION_KEY, DECIMAL amounts, SM_* enrichment, SP_RATING_BUCKET),
  `security_master`, `sp_ratings`, `issuer_rating_xref` (only APPLIED = HIGH confidence links are used),
  `feed_reconciliation`, `performance_weights`, `performance_top_holdings`, `performance_fund_summary`, `data_dictionary`,
  `governance.dq_rules`, `governance.dq_scorecard`.
- Per-run expectation metrics: `event_log('<pipeline id>')`, details:flow_progress.data_quality.expectations.
- Pipeline id: `6594499c-4f9f-4c3a-92cd-488d69619dd5`. Failed updates auto-retry (non-dev mode). If `bundle run`
  says an update is active, wait for it.
- Gotcha: never collect data to the driver inside a dataset function (it sees no rows during graph analysis).
  Use applyInPandas, and `cloudpickle.register_pickle_by_value(module)` for lib code used on workers.

## Gold (Phase 3 done)
- Code: `transformations/gold.py` (same pipeline) and `src/metrics/*.metric_view.sql`, published by job
  `medallion_metrics` (`databricks bundle run medallion_metrics -t poc`). Metric views are plain views, so they only
  need re-running when the definition changes.
- Reporting currency is **GBP**. Accounts have 8 base currencies, so never sum `MARKET_VALUE_BASE` across accounts.
  `gold.fx_rates` holds rates implied by the custodian's positions; `gold.fx_base_to_gbp` holds GBP per base
  currency with METHOD (IDENTITY / DIRECT / INVERSE / TRIANGULATED_USD; DKK is triangulated via USD).
- Market value is a balance. Never sum it across dates: use `IS_LATEST_DATE` or one date. Account coverage grows
  from 20 accounts (3 Feb) to 92 (24 Feb), so day-on-day AUM growth is mostly onboarding, not performance.
- Tables: `gold.fct_position` (grain POSITION_KEY, base + GBP), `client_holdings_summary`, `portfolio_exposure`
  (SCOPE ACCOUNT/FIRM × 5 dimensions), `issuer_concentration`, `fund_benchmark_weights`, `daily_data_coverage`,
  `governance.pipeline_reconciliation` (Bronze → Silver → Gold rows and MV per date, STATUS TIED/BREAK).
- Metric view `gold.positions_metrics`: query with `MEASURE()`. Money measures are semi-additive (`last`) on
  Valuation Date. Gotcha: the SQL task splits on `;` even inside `$$`, so never put a semicolon in the YAML.

## Governance (Phase 4 done)
- Source of truth: `src/governance/catalog.yml` (governed tags, groups, roles, data products, confidential columns,
  standard column descriptions, glossary, policies and controls). Change it via git, then run job
  `medallion_governance` (also the last task of `medallion_ingest`). Code: `src/governance/governance_job.py`,
  steps bootstrap → catalog → access + draft → apply.
- Governed tags: `data_classification` (public/internal/confidential/restricted), `data_domain`, `medallion_layer`,
  `licensed_source`; plain tags `data_owner`, `data_steward`; `system.certification_status=certified` on Gold.
- Masking: ABAC policy `mask_client_identifiers` on schemas bronze, silver and gold masks every column tagged
  `data_classification=confidential` with `governance.mask_client_identifier` (clear for group `client_data_readers`,
  else `CLIENT-<sha8>` pseudonym). Group changes take ~3 min to reach SQL. Policies need account-level principals,
  so the group check lives inside the function and the policy targets `account users`.
- The pipeline's run-as identity is exempt from masking (`EXCEPT`, looked up by step `access`). A refresh reads as that
  identity, and if it is masked, Silver and Gold permanently store pseudonyms (this happened on 4 Dec, fixed 21 Dec).
  Here it is the owner, who therefore always sees originals, so removing yourself from `client_data_readers` no longer
  shows masking: use the portal's side-by-side preview. Corporate: run the pipeline as a service principal.
- CLS-02 also uses column lineage: any column feeding a confidential one must be confidential too.
- Stewardship: `governance.steward_decisions` is an append-only log (SUBJECT_TYPE COLUMN_DESCRIPTION /
  ISSUER_RATING_LINK). Latest decision per subject wins. `silver.issuer_rating_xref` reads it (HIGH confidence
  auto-applies unless REJECTED; others need APPROVED). The table must exist before the pipeline runs (bootstrap creates it).
- Descriptions: the `draft` step asks `databricks-gpt-oss-120b` (ai_query) for one description per data element
  (column name) in Silver/Gold → `governance.column_proposals`. `governance.column_descriptions` joins the latest
  decision. Only APPROVED text is published as UC column comments (`apply`). Reviews are kept in
  `src/governance/review/`.
- Controls: `governance.policy_controls` (metric SQL + target) evaluated each run into `policy_compliance_history`;
  `governance.policy_compliance` is the latest result. Lineage and audit views: `lineage_table_edges`,
  `lineage_column_edges`, `confidential_data_access`.
- Gotchas: tags/comments on pipeline MVs survive refreshes. Exclude Databricks internal `__materialization_*`
  tables and `__enzyme__*` columns from any information_schema query. Spark inline VALUES cannot call uuid().

## Governance Portal (Phase 5)
- Databricks App `governance-portal` (`resources/portal.app.yml`, code `src/portal/`): FastAPI plus plain HTML/JS, no build
  step. Design follows Figures 6-8 of the MSc report. URL: `databricks apps get governance-portal`.
- Deploy: `databricks bundle deploy -t poc`, then `databricks bundle run governance_portal -t poc` (deploy alone does not
  restart it). Free Edition allows 3 apps and stops each one 24 h after it starts, so run it again before a demo.
- Branding is generic for outside testers: "Global Data Office – DataX" / "DataX Solutions" (`static/index.html`, `PRODUCT` in
  `ui.js`). The app resource stays `governance-portal`, because renaming it would create a new app and URL.
- `static/home.js` holds the Home page (default route) and the logged-out page. Home is static and must stay free of firm and
  vendor-stack names. It shows no figures. Keep the diagram short: the starting
  points below it must show without scrolling on a desktop or laptop window (from about 650 px high).
- Log out is a soft logout: Databricks Apps has no sign-out endpoint, so it closes the portal in the tab and says so.
- Two identities. Shared metadata is read by the app's service principal: read-only grants on `governance`, `gold` and two
  Silver tables, applied by the governance job step `access`. Previews and steward decisions run as the signed-in user
  (scope `sql`, header `x-forwarded-access-token`). The app has no write access.
- Decisions insert into `governance.steward_decisions` with CHANNEL `PORTAL`. Membership of `data_stewards` is tested inside
  the insert. Approved text is published by the next `medallion_governance` run.
- Metadata is cached for 5 minutes ("Refresh data" clears it). Never select file paths from `feed_reconciliation`: they
  contain a user name and vendor file names.
- Gotcha: `information_schema` only lists what the caller may read, so a view over it shows fewer rows to the app. Hence
  `governance.column_inventory`, a table rebuilt by step `catalog`. Test with the deployed app, not only locally.
- Local run: set `PORTAL_LOCAL_PROFILE=medallion-poc` and `DATABRICKS_WAREHOUSE_ID`, then `uvicorn app:app` in `src/portal`.
  It reads as you, and decisions are refused.

## Conventions
- New work goes in new schemas (`bronze`, `silver`, `gold`, `governance`, `ml`) under catalog `workspace`.
  Free Edition may not allow new catalogs.
- Column names are UPPER_SNAKE_CASE in Silver and Gold. Every Bronze row carries `_SOURCE_SYSTEM`, `_SOURCE_FILE` and `_INGESTED_AT`.
- Every table and column gets a comment. Stewards approve AI-drafted descriptions.
- Do not put data files in git. Commit code, configs and docs only.
