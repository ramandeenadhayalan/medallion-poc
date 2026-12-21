"""Governance job: applies the governance catalogue (catalog.yml) to Unity Catalog.

The in-house replacement for Informatica Axon (business glossary, policies, stewardship) and the classification and
access side of EDC. Run as separate job tasks, in order:

  bootstrap  governed tags, groups, governance state tables
  catalog    data products, table and column tags, business glossary, policies
  access     client-identifier masking function and tag-driven (ABAC) masking policies, lineage and audit views
  draft      AI-drafted column descriptions (ai_query, in-platform model) as PROPOSED, never published directly
  apply      publish steward-APPROVED descriptions as UC comments, then evaluate every policy control

Usage: governance_job.py --step <name> --catalog <catalog> --catalog-file <path to catalog.yml>
"""
import argparse
import fnmatch
import re
from datetime import datetime, timezone

import yaml
from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--step", required=True, choices=["bootstrap", "catalog", "access", "draft", "apply"])
ap.add_argument("--catalog", required=True)
ap.add_argument("--catalog-file", required=True)
# gpt-oss-120b flagged uncertainty rather than inventing meanings in a side-by-side test against Llama 3.3 70B and
# Llama 4 Maverick (2026-12-04). It is a reasoning model, so it needs a larger max_tokens budget.
ap.add_argument("--model", default="databricks-gpt-oss-120b")
ap.add_argument("--portal-principal", default="", help="Service principal (client id) of the Governance Portal app")
ap.add_argument("--pipeline-id", required=True, help="Medallion pipeline, whose run-as identity is exempt from masking")
args = ap.parse_args()

spark = SparkSession.builder.getOrCreate()
w = WorkspaceClient()
CAT = args.catalog
GOV = f"{CAT}.governance"
DESCRIBED_SCHEMAS = ("silver", "gold")
TAGGED_SCHEMAS = ("bronze", "silver", "gold", "governance")
with open(args.catalog_file, encoding="utf-8") as fh:
    CFG = yaml.safe_load(fh)
NOW = datetime.now(timezone.utc)


def sql(stmt: str):
    return spark.sql(stmt)


def q(s: str) -> str:
    """SQL string literal."""
    return "'" + str(s).replace("\\", "\\\\").replace("'", "\\'") + "'"


def tables(schemas):
    """Data tables and views in the given schemas (skips pipeline internals)."""
    rows = sql(f"""SELECT table_schema, table_name, table_type, comment FROM {CAT}.information_schema.tables
                   WHERE table_schema IN ({','.join(q(s) for s in schemas)})
                     AND table_name NOT LIKE '\\_%' AND table_name NOT LIKE 'event_log%'""").collect()
    return [r.asDict() for r in rows]


def product_for(schema: str, table: str):
    for p in CFG["data_products"]:
        if p["schema"] == schema and fnmatch.fnmatch(table, p["match"]):
            return p
    return None


# ---------------------------------------------------------------- bootstrap


def bootstrap():
    existing = {t["tag_key"]: t for t in w.api_client.do("GET", "/api/2.1/tag-policies").get("tag_policies", [])}
    for key, spec in CFG["governed_tags"].items():
        body = {"tag_key": key, "description": spec["description"], "values": [{"name": v} for v in spec["values"]]}
        if key not in existing:
            w.api_client.do("POST", "/api/2.1/tag-policies", body=body)
            print(f"governed tag created: {key}")
        else:
            have = sorted(v["name"] for v in existing[key].get("values", []))
            if have != sorted(spec["values"]) or existing[key].get("description") != spec["description"]:
                w.api_client.do("PATCH", f"/api/2.1/tag-policies/{key}", query={"update_mask": "description,values"}, body=body)
                print(f"governed tag updated: {key}")

    me = w.current_user.me()
    for name, desc in CFG["groups"].items():
        found = list(w.groups.list(filter=f'displayName eq "{name}"'))
        if not found:
            g = w.groups.create(display_name=name)
            print(f"group created: {name}")
            # The PoC owner is both steward and client-data reader.
            w.api_client.do("PATCH", f"/api/2.0/preview/scim/v2/Groups/{g.id}", body={
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
                "Operations": [{"op": "add", "path": "members", "value": [{"value": me.id}]}]})

    sql(f"""CREATE TABLE IF NOT EXISTS {GOV}.steward_decisions (
              DECISION_ID STRING NOT NULL COMMENT 'Unique id of the decision.',
              SUBJECT_TYPE STRING NOT NULL COMMENT 'What was decided: COLUMN_DESCRIPTION, ISSUER_RATING_LINK, CERTIFICATION.',
              SUBJECT_ID STRING NOT NULL COMMENT 'Key of the subject (column name, or issuer key|Bloomberg company id).',
              DECISION STRING NOT NULL COMMENT 'APPROVED or REJECTED. The latest decision per subject wins.',
              EDITED_TEXT STRING COMMENT 'Steward wording that replaces the proposal, if edited.',
              RATIONALE STRING COMMENT 'Why the steward decided this.',
              DECIDED_BY STRING NOT NULL COMMENT 'User who made the decision.',
              DECIDED_AT TIMESTAMP NOT NULL COMMENT 'When the decision was made.',
              CHANNEL STRING COMMENT 'Where it was recorded: SQL, PORTAL.')
            COMMENT 'Append-only log of data steward decisions (the stewardship workflow that replaces Axon approvals).'
            TBLPROPERTIES ('quality' = 'governance', 'delta.appendOnly' = 'true')""")
    sql(f"""CREATE TABLE IF NOT EXISTS {GOV}.column_proposals (
              COLUMN_NAME STRING NOT NULL COMMENT 'Data element: a column name, described once wherever it appears.',
              PROPOSED_TEXT STRING COMMENT 'Drafted description awaiting steward review.',
              SOURCE STRING COMMENT 'Who drafted it: AI:<model>, STANDARD (technical column) or GLOSSARY.',
              AI_FLAG STRING COMMENT 'UNCLEAR when the model could not infer the meaning confidently.',
              PROPOSED_AT TIMESTAMP COMMENT 'When the draft was created.',
              APPLIED_TEXT STRING COMMENT 'Text last published to Unity Catalog comments.',
              APPLIED_AT TIMESTAMP COMMENT 'When it was published.')
            COMMENT 'Drafted column descriptions (AI or standard), one per data element. Published only after steward approval.'
            TBLPROPERTIES ('quality' = 'governance')""")


# ---------------------------------------------------------------- catalog


def set_table_tags(full: str, table_type: str, tags: dict):
    kind = {"MATERIALIZED_VIEW": "MATERIALIZED VIEW", "STREAMING_TABLE": "STREAMING TABLE", "VIEW": "VIEW",
            "METRIC_VIEW": "VIEW"}.get(table_type, "TABLE")
    sets = ", ".join(f"{q(k)} = {q(v)}" for k, v in tags.items() if v is not None)
    try:
        sql(f"ALTER {kind} {full} SET TAGS ({sets})")
    except Exception as e:  # fall back to the generic form
        if kind != "TABLE":
            sql(f"ALTER TABLE {full} SET TAGS ({sets})")
        else:
            raise e


def column_inventory():
    """Silver/Gold columns as a table. information_schema only lists what the caller may read, so a view over it would
    quietly show fewer columns to the Governance Portal than to the owner."""
    sql(f"""CREATE OR REPLACE TABLE {GOV}.column_inventory
            COMMENT 'Every Silver and Gold column, captured by the governance job so that every reader gets the same list.'
            AS SELECT c.table_schema AS SCHEMA_NAME, c.table_name AS TABLE_NAME, c.column_name AS COLUMN_NAME
               FROM {CAT}.information_schema.columns c
               JOIN {CAT}.information_schema.tables t ON t.table_schema = c.table_schema AND t.table_name = c.table_name
               WHERE c.table_schema IN ('silver', 'gold') AND t.table_type <> 'METRIC_VIEW'
                 AND left(c.table_name, 2) <> '__' AND left(c.column_name, 2) <> '__'""")


def catalog():
    column_inventory()
    roles = CFG["roles"]
    products = []
    for t in tables(TAGGED_SCHEMAS):
        s, n = t["table_schema"], t["table_name"]
        p = product_for(s, n)
        if not p:
            print(f"WARNING: no data product entry for {s}.{n}")
            continue
        full = f"{CAT}.{s}.{n}"
        tags = {"data_classification": p["classification"], "data_domain": p["domain"],
                "medallion_layer": "governance" if s == "governance" else s,
                "licensed_source": p["licensed_source"], "data_steward": roles[p["steward"]],
                "data_owner": roles["data_owner"]}
        if p.get("certified"):
            tags["system.certification_status"] = "certified"
        set_table_tags(full, t["table_type"], tags)
        products.append((full, s, n, t["table_type"], t["comment"], p["domain"], p["classification"],
                         p["licensed_source"], roles["data_owner"], roles[p["steward"]], bool(p.get("certified")),
                         p["purpose"]))

    # client identifiers: confidential wherever they appear (brings them under the ABAC masking policy)
    conf = CFG["confidential_columns"]
    cols = sql(f"""SELECT table_schema, table_name, column_name FROM {CAT}.information_schema.columns
                   WHERE table_schema IN ('bronze','silver','gold')
                     AND column_name IN ({','.join(q(c) for c in conf)})""").collect()
    for c in cols:
        sql(f"SET TAG ON COLUMN {CAT}.{c.table_schema}.{c.table_name}.`{c.column_name}` data_classification = confidential")
    print(f"tagged {len(products)} tables and {len(cols)} confidential columns")

    spark.createDataFrame(products, "TABLE_FULL_NAME STRING, SCHEMA_NAME STRING, TABLE_NAME STRING, TABLE_TYPE STRING, "
                                    "DESCRIPTION STRING, DOMAIN STRING, CLASSIFICATION STRING, LICENSED_SOURCE STRING, "
                                    "OWNER STRING, STEWARD STRING, CERTIFIED BOOLEAN, PURPOSE STRING") \
        .withColumn("REGISTERED_AT", F.current_timestamp()) \
        .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOV}.data_products")

    # business glossary: curated terms + the Data Office dictionary
    curated = [(g["term"], g["definition"], "Global Data Office (catalog.yml)", "APPROVED",
                g.get("columns", []), g.get("metric")) for g in CFG["glossary"]]
    gl = spark.createDataFrame(curated, "TERM STRING, DEFINITION STRING, SOURCE STRING, STATUS STRING, "
                                        "LINKED_COLUMNS ARRAY<STRING>, CERTIFIED_METRIC STRING")
    col_names = [r[0] for r in sql(f"SELECT DISTINCT column_name FROM {CAT}.information_schema.columns "
                                   f"WHERE table_schema IN ('silver','gold')").collect()]
    dd = (spark.read.table(f"{CAT}.silver.data_dictionary")
          .select("TERM", "DEFINITION", "TERM_KEY")
          .withColumn("SOURCE", F.lit("Data Office data dictionary"))
          .withColumn("STATUS", F.when(F.col("DEFINITION").isNull(), "DRAFT").otherwise("APPROVED"))
          .withColumn("LINKED_COLUMNS", F.when(F.array_contains(F.array(*[F.lit(c) for c in col_names]), F.col("TERM_KEY")),
                                               F.array("TERM_KEY")).otherwise(F.array().cast("array<string>")))
          .withColumn("CERTIFIED_METRIC", F.lit(None).cast("string")).drop("TERM_KEY"))
    gl.unionByName(dd).withColumn("TERM_ID", F.sha2(F.lower("TERM"), 256).substr(1, 12)) \
        .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOV}.business_glossary")

    pol = [(p["id"], p["name"], p["category"], p["statement"], roles[p["owner"]], p["regulation"]) for p in CFG["policies"]]
    spark.createDataFrame(pol, "POLICY_ID STRING, POLICY_NAME STRING, CATEGORY STRING, STATEMENT STRING, OWNER STRING, "
                               "REGULATION STRING").write.mode("overwrite").option("overwriteSchema", "true") \
        .saveAsTable(f"{GOV}.policies")
    ctl = [(p["id"], c["id"], c["name"], c["metric_sql"], c["pass_when"], c["evidence"]) for p in CFG["policies"]
           for c in p["controls"]]
    spark.createDataFrame(ctl, "POLICY_ID STRING, CONTROL_ID STRING, CONTROL_NAME STRING, METRIC_SQL STRING, "
                               "PASS_WHEN STRING, EVIDENCE STRING").write.mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(f"{GOV}.policy_controls")
    for tname, comment in [("data_products", "Registered data products with owner, steward, classification and certification."),
                           ("business_glossary", "Business glossary: curated terms plus the Data Office dictionary, linked to columns and certified metrics."),
                           ("policies", "Data policies (Axon replacement) with owner and regulatory driver."),
                           ("policy_controls", "Controls that evidence each policy, as executable metric queries.")]:
        sql(f"COMMENT ON TABLE {GOV}.{tname} IS {q(comment)}")


# ---------------------------------------------------------------- access


def access():
    sql(f"""CREATE OR REPLACE FUNCTION {GOV}.mask_client_identifier(v STRING)
            RETURNS STRING
            COMMENT 'Client identifier masking: clear text for members of client_data_readers, otherwise a consistent pseudonym (joins and counts still work).'
            RETURN CASE WHEN v IS NULL THEN NULL
                        WHEN is_member('client_data_readers') THEN v
                        ELSE concat('CLIENT-', upper(substr(sha2(v, 256), 1, 8))) END""")
    # A pipeline refresh reads as its run-as identity. If that identity is masked, Silver and Gold permanently store
    # pseudonyms, so it must be exempt. On a corporate workspace run the pipeline as a service principal: then no
    # person is exempt.
    run_as = w.pipelines.get(args.pipeline_id).run_as_user_name
    for s in ("bronze", "silver", "gold"):
        sql(f"""CREATE OR REPLACE POLICY mask_client_identifiers ON SCHEMA {CAT}.{s}
                COMMENT 'POL-CLS: client identifiers are visible only to client_data_readers.'
                COLUMN MASK {GOV}.mask_client_identifier
                TO `account users` EXCEPT `{run_as}`
                FOR TABLES
                MATCH COLUMNS has_tag_value('data_classification', 'confidential') AS c
                ON COLUMN c""")
    print("masking policies applied to bronze, silver, gold")

    sql(f"""CREATE OR REPLACE VIEW {GOV}.lineage_table_edges
            COMMENT 'Table-level lineage captured automatically by Unity Catalog (replaces EDC lineage scanners).'
            AS SELECT source_table_full_name AS SOURCE_TABLE, target_table_full_name AS TARGET_TABLE,
                      entity_type AS PRODUCED_BY, max(event_time) AS LAST_SEEN, count(*) AS EVENTS
               FROM system.access.table_lineage
               WHERE target_table_catalog = {q(CAT)} AND source_table_full_name IS NOT NULL
                 AND target_table_full_name IS NOT NULL AND source_table_full_name <> target_table_full_name
               GROUP BY ALL""")
    sql(f"""CREATE OR REPLACE VIEW {GOV}.lineage_column_edges
            COMMENT 'Column-level lineage captured automatically by Unity Catalog.'
            AS SELECT source_table_full_name AS SOURCE_TABLE, source_column_name AS SOURCE_COLUMN,
                      target_table_full_name AS TARGET_TABLE, target_column_name AS TARGET_COLUMN,
                      max(event_time) AS LAST_SEEN
               FROM system.access.column_lineage
               WHERE target_table_catalog = {q(CAT)} AND source_table_full_name IS NOT NULL
               GROUP BY ALL""")
    sql(f"""CREATE OR REPLACE VIEW {GOV}.confidential_data_access
            COMMENT 'Who accessed tables classified confidential or restricted, from the Unity Catalog audit log (last 90 days).'
            AS SELECT a.event_time AS EVENT_TIME, a.user_identity.email AS USER_EMAIL, a.action_name AS ACTION,
                      a.request_params.full_name_arg AS TABLE_FULL_NAME, p.CLASSIFICATION
               FROM system.access.audit a
               JOIN {GOV}.data_products p ON a.request_params.full_name_arg = p.TABLE_FULL_NAME
               WHERE a.service_name = 'unityCatalog' AND a.event_date >= current_date() - 90
                 AND p.CLASSIFICATION IN ('confidential', 'restricted')
                 AND a.action_name IN ('getTable', 'generateTemporaryTableCredential')""")

    # Governance Portal: read-only. It never joins client_data_readers, so it only ever sees pseudonyms, and it has no
    # write access: steward decisions are inserted as the signed-in steward.
    if args.portal_principal:
        sp = f"`{args.portal_principal}`"
        sql(f"GRANT USE CATALOG ON CATALOG {CAT} TO {sp}")
        for s in ("governance", "gold"):
            sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA {CAT}.{s} TO {sp}")
        sql(f"GRANT USE SCHEMA ON SCHEMA {CAT}.silver TO {sp}")
        for t in ("feed_reconciliation", "issuer_rating_xref"):
            sql(f"GRANT SELECT ON TABLE {CAT}.silver.{t} TO {sp}")
        print("read-only grants applied for the Governance Portal")


# ---------------------------------------------------------------- draft


PROMPT = """You are a data steward at a UK investment manager writing the business description of a column for the data catalogue.
Rules: one sentence, at most 30 words, British spelling. Describe the business meaning, units or allowed values.
Do not repeat the column name, do not start with "The column" or "This column", and do not speculate beyond the
evidence. If the evidence is insufficient, start with UNCLEAR: and say what is unknown.
Table: {table} - {table_comment}
Column: {column} ({dtype}){vendor}{glossary}{samples}
Return only the sentence."""


def draft():
    have = {r[0] for r in sql(f"SELECT COLUMN_NAME FROM {GOV}.column_proposals").collect()}
    cols = sql(f"""SELECT c.column_name, min_by(c.table_schema || '.' || c.table_name, c.table_name LIKE '%\\_quarantine') AS example_table,
                          first(c.data_type) AS dtype, first(t.comment) AS table_comment
                   FROM {CAT}.information_schema.columns c
                   JOIN {CAT}.information_schema.tables t
                     ON t.table_schema = c.table_schema AND t.table_name = c.table_name
                   WHERE c.table_schema IN ('silver', 'gold') AND t.table_type <> 'METRIC_VIEW'
                     AND left(c.table_name, 2) <> '__'
                     AND left(c.column_name, 2) <> '__'
                   GROUP BY c.column_name""").collect()
    todo = [c for c in cols if c.column_name not in have]
    print(f"{len(cols)} data elements in Silver/Gold, {len(todo)} need a draft")
    if not todo:
        return

    standard = CFG["standard_columns"]
    glossary = {}
    for g in CFG["glossary"]:
        for col in g.get("columns", []):
            glossary[col] = f"{g['term']}: {g['definition']}"
    for r in sql(f"SELECT TERM_KEY, TERM, DEFINITION FROM {CAT}.silver.data_dictionary WHERE DEFINITION IS NOT NULL").collect():
        glossary.setdefault(r.TERM_KEY, f"{r.TERM}: {r.DEFINITION}")
    confidential = set(CFG["confidential_columns"])

    # sample values per example table, never for confidential columns
    samples = {}
    for tbl in {c.example_table for c in todo}:
        try:
            rows = sql(f"SELECT * FROM {CAT}.{tbl} LIMIT 200").toPandas()
        except Exception:
            continue
        for col in rows.columns:
            if col in confidential:
                continue
            vals = list(dict.fromkeys(str(v) for v in rows[col].dropna()))[:3]
            samples.setdefault((tbl, col), vals)

    std_rows, ai_rows = [], []
    for c in todo:
        if c.column_name in standard:
            std_rows.append((c.column_name, standard[c.column_name], "STANDARD", None))
            continue
        s = samples.get((c.example_table, c.column_name), [])
        prompt = PROMPT.format(
            table=c.example_table, table_comment=(c.table_comment or "")[:300], column=c.column_name, dtype=c.dtype,
            vendor="",
            glossary=f"\nGlossary definition: {glossary[c.column_name]}" if c.column_name in glossary else "",
            samples=f"\nExample values: {', '.join(s)[:200]}" if s else "")
        ai_rows.append((c.column_name, prompt))

    out = []
    if ai_rows:
        spark.createDataFrame(ai_rows, "COLUMN_NAME STRING, PROMPT STRING").createOrReplaceTempView("_prompts")
        res = sql(f"""SELECT COLUMN_NAME,
                             ai_query('{args.model}', PROMPT,
                                      modelParameters => named_struct('temperature', 0.0, 'max_tokens', 1000),
                                      failOnError => false) AS r
                      FROM _prompts""").collect()
        for r in res:
            text = (r.r.result or "").strip().strip('"').strip() if r.r else ""
            flag = "UNCLEAR" if (not text or text.upper().startswith("UNCLEAR")) else None
            out.append((r.COLUMN_NAME, text or None, f"AI:{args.model}", flag))
    rows = std_rows + out
    df = (spark.createDataFrame(rows, "COLUMN_NAME STRING, PROPOSED_TEXT STRING, SOURCE STRING, AI_FLAG STRING")
          .withColumn("PROPOSED_AT", F.current_timestamp())
          .withColumn("APPLIED_TEXT", F.lit(None).cast("string"))
          .withColumn("APPLIED_AT", F.lit(None).cast("timestamp")))
    df.write.mode("append").saveAsTable(f"{GOV}.column_proposals")
    print(f"drafted {len(out)} AI and {len(std_rows)} standard descriptions")


# ---------------------------------------------------------------- apply + evaluate


def refresh_status_view():
    sql(f"""CREATE OR REPLACE VIEW {GOV}.column_descriptions
            COMMENT 'One row per Silver/Gold data element: proposed text, latest steward decision and publication state.'
            AS WITH d AS (
                 SELECT SUBJECT_ID, DECISION, EDITED_TEXT, RATIONALE, DECIDED_BY, DECIDED_AT,
                        row_number() OVER (PARTITION BY SUBJECT_ID ORDER BY DECIDED_AT DESC) AS rk
                 FROM {GOV}.steward_decisions WHERE SUBJECT_TYPE = 'COLUMN_DESCRIPTION'),
               e AS (
                 SELECT COLUMN_NAME, array_sort(collect_set(SCHEMA_NAME || '.' || TABLE_NAME)) AS TABLES
                 FROM {GOV}.column_inventory GROUP BY COLUMN_NAME)
             SELECT p.COLUMN_NAME, size(e.TABLES) AS TABLE_COUNT, e.TABLES, p.PROPOSED_TEXT, p.SOURCE, p.AI_FLAG,
                    coalesce(d.DECISION, 'PROPOSED') AS STEWARD_STATUS,
                    CASE WHEN d.DECISION = 'APPROVED' THEN coalesce(d.EDITED_TEXT, p.PROPOSED_TEXT) END AS APPROVED_TEXT,
                    d.RATIONALE, d.DECIDED_BY, d.DECIDED_AT, p.APPLIED_TEXT, p.APPLIED_AT
             FROM {GOV}.column_proposals p
             JOIN e ON e.COLUMN_NAME = p.COLUMN_NAME
             LEFT JOIN d ON d.SUBJECT_ID = p.COLUMN_NAME AND d.rk = 1""")


def apply():
    refresh_status_view()
    todo = sql(f"""SELECT COLUMN_NAME, APPROVED_TEXT FROM {GOV}.column_descriptions
                   WHERE STEWARD_STATUS = 'APPROVED' AND APPROVED_TEXT IS NOT NULL
                     AND (APPLIED_TEXT IS NULL OR APPLIED_TEXT <> APPROVED_TEXT)""").collect()
    for r in todo:
        targets = sql(f"""SELECT c.table_schema, c.table_name FROM {CAT}.information_schema.columns c
                          JOIN {CAT}.information_schema.tables t ON t.table_schema = c.table_schema AND t.table_name = c.table_name
                          WHERE c.table_schema IN ('silver', 'gold') AND t.table_type <> 'METRIC_VIEW'
                            AND left(c.table_name, 2) <> '__'
                            AND c.column_name = {q(r.COLUMN_NAME)}""").collect()
        for t in targets:
            sql(f"COMMENT ON COLUMN {CAT}.{t.table_schema}.{t.table_name}.`{r.COLUMN_NAME}` IS {q(r.APPROVED_TEXT)}")
        sql(f"""UPDATE {GOV}.column_proposals SET APPLIED_TEXT = {q(r.APPROVED_TEXT)}, APPLIED_AT = current_timestamp()
                WHERE COLUMN_NAME = {q(r.COLUMN_NAME)}""")
    print(f"published {len(todo)} approved descriptions")

    # evaluate policy controls
    n_policies = 0
    for s in ("bronze", "silver", "gold"):
        try:
            n_policies += sum(1 for r in sql(f"SHOW POLICIES ON SCHEMA {CAT}.{s}").collect()
                              if r[0] == "mask_client_identifiers")
        except Exception as e:
            print(f"SHOW POLICIES failed on {s}: {e}")
    results = []
    for p in CFG["policies"]:
        for c in p["controls"]:
            stmt = (c["metric_sql"].replace("{catalog}", CAT).replace("{masking_policy_count}", str(n_policies))
                    .replace("{confidential_columns}", ",".join(q(x) for x in CFG["confidential_columns"])))
            try:
                value = sql(stmt).collect()[0]["value"]
                value = float(value) if value is not None else None
                m = re.match(r"\s*(<=|>=|=|<|>)\s*([-\d.]+)", c["pass_when"])
                op, thr = m.group(1), float(m.group(2))
                ok = value is not None and {"<=": value <= thr, ">=": value >= thr, "=": value == thr,
                                            "<": value < thr, ">": value > thr}[op]
                status, err = ("PASS" if ok else "FAIL"), None
            except Exception as e:
                value, status, err = None, "ERROR", str(e)[:500]
            results.append((p["id"], c["id"], c["name"], value, c["pass_when"], status, err))
            print(f"{c['id']:8} {status:5} value={value} target {c['pass_when']}")
    (spark.createDataFrame(results, "POLICY_ID STRING, CONTROL_ID STRING, CONTROL_NAME STRING, VALUE DOUBLE, "
                                    "TARGET STRING, STATUS STRING, ERROR STRING")
     .withColumn("EVALUATED_AT", F.current_timestamp())
     .write.mode("append").option("mergeSchema", "true").saveAsTable(f"{GOV}.policy_compliance_history"))
    sql(f"""CREATE OR REPLACE VIEW {GOV}.policy_compliance
            COMMENT 'Latest result of every policy control (PASS / FAIL / ERROR), with policy and owner.'
            AS SELECT h.*, p.POLICY_NAME, p.CATEGORY, p.OWNER, p.REGULATION
               FROM {GOV}.policy_compliance_history h
               JOIN {GOV}.policies p USING (POLICY_ID)
               WHERE h.EVALUATED_AT = (SELECT max(EVALUATED_AT) FROM {GOV}.policy_compliance_history)""")


{"bootstrap": bootstrap, "catalog": catalog, "access": access, "draft": draft, "apply": apply}[args.step]()
