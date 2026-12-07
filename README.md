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
src/
  landing/land_files.py             landing adapter: archive, strip vendor envelope, control JSON
  pipelines/medallion/transformations/
    bronze.py                       Auto Loader -> bronze streaming tables + feed_control
docs/
  data-profile.md                   baseline profile of the MSc tables
  build-log.md                      AI-assisted build effort log (board evidence)
```

## Run
```powershell
databricks bundle validate --strict -t poc
databricks bundle deploy -t poc
databricks bundle run medallion_ingest -t poc
```

## Data flow
`source files (simulated SFTP)` → `landing.raw` (archive) + `landing.inbound` (clean CSV + `_control` JSON)
→ `bronze.*` (Auto Loader, as delivered + lineage columns) → `silver.*` (typed, DQ rules) → `gold.*` (data products)

The MSc baseline tables in `workspace.default` stay untouched as the "before" comparison.
