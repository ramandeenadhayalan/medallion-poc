# Medallion Architecture - Proof of Concept (PoC)

A proof of concept for a unified Enterprise Data Platform on Databricks, built as a Medallion
architecture governed by Unity Catalog. It is designed to replace the on-prem Informatica governance stack
(Axon, IDQ, EDC). The whole build is code in a Databricks Asset Bundle, so the same project can be deployed
to a corporate workspace by switching targets.

## Layout
```
databricks.yml                      bundle + targets (poc = personal Free Edition workspace)
resources/
  schemas.yml                       landing / bronze / silver / gold / governance schemas + landing volumes
  medallion.pipeline.yml            Lakeflow declarative pipeline (serverless)
  ingest.job.yml                    job: land files -> refresh pipeline
  portal.app.yml                    Governance Portal (Databricks App)
src/
  landing/land_files.py             landing adapter: archive, strip vendor envelope, control JSON
  pipelines/medallion/transformations/
    bronze.py                       Auto Loader -> bronze streaming tables + feed_control
  portal/                           Governance Portal: FastAPI backend, HTML/JS front end
docs/
  data-profile.md                   baseline profile of the MSc tables
  build-log.md                      AI-assisted build effort log (board evidence)
```

## Run
```powershell
databricks bundle validate --strict -t poc
databricks bundle deploy -t poc
databricks bundle run medallion_ingest -t poc
databricks bundle run governance_portal -t poc   # start the portal (Free Edition stops apps after 24 h)
```

## Data flow
`source files (simulated SFTP)` → `landing.raw` (archive) + `landing.inbound` (clean CSV + `_control` JSON)
→ `bronze.*` (Auto Loader, as delivered + lineage columns) → `silver.*` (typed, DQ rules) → `gold.*` (data products)

The MSc baseline tables in `workspace.default` stay untouched as the "before" comparison.
