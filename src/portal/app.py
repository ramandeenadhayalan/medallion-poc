"""Governance Portal: the in-house replacement for Informatica Axon, reading the governance schema live."""
import logging
import re
import uuid
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

import db
from db import CAT, cached, pool, query

log = logging.getLogger("portal")
GOV = f"{CAT}.governance"
STATIC = Path(__file__).parent / "static"
app = FastAPI(title="Governance Portal", docs_url=None, redoc_url=None, openapi_url=None)

# Shared metadata, read by the app's service principal. File paths are never selected from feed_reconciliation.
SQL = {
    "products": f"SELECT * FROM {GOV}.data_products ORDER BY SCHEMA_NAME, TABLE_NAME",
    "edges": f"SELECT SOURCE_TABLE, TARGET_TABLE, PRODUCED_BY, LAST_SEEN FROM {GOV}.lineage_table_edges",
    "column_edges": f"SELECT SOURCE_TABLE, SOURCE_COLUMN, TARGET_TABLE, TARGET_COLUMN FROM {GOV}.lineage_column_edges",
    "columns": f"""SELECT COLUMN_NAME, TABLE_COUNT, TABLES, PROPOSED_TEXT, SOURCE, AI_FLAG, STEWARD_STATUS, APPROVED_TEXT,
                          RATIONALE, DECIDED_BY, DECIDED_AT, APPLIED_TEXT, APPLIED_AT
                   FROM {GOV}.column_descriptions ORDER BY COLUMN_NAME""",
    "glossary": f"SELECT * FROM {GOV}.business_glossary ORDER BY lower(TERM)",
    "policies": f"SELECT * FROM {GOV}.policies ORDER BY POLICY_ID",
    "controls": f"SELECT c.POLICY_ID, c.CONTROL_ID, c.CONTROL_NAME, c.EVIDENCE, c.PASS_WHEN, r.VALUE, r.STATUS, r.EVALUATED_AT "
                f"FROM {GOV}.policy_controls c LEFT JOIN {GOV}.policy_compliance r USING (CONTROL_ID) ORDER BY c.CONTROL_ID",
    "history": f"SELECT EVALUATED_AT, count_if(STATUS = 'PASS') AS PASSED, count(*) AS TOTAL "
               f"FROM {GOV}.policy_compliance_history GROUP BY EVALUATED_AT ORDER BY EVALUATED_AT",
    "rules": f"SELECT r.RULE_ID, r.ENTITY, r.DIMENSION, r.SEVERITY, r.COLUMN_NAME, r.DESCRIPTION, r.EXPRESSION, r.OWNER, "
             f"s.ACTION, s.ROWS_EVALUATED, s.ROWS_FAILED, s.PASS_RATE_PCT, s.RUN_TIMESTAMP "
             f"FROM {GOV}.dq_rules r LEFT JOIN {GOV}.dq_scorecard s USING (RULE_ID)",
    "reconciliation": f"SELECT * FROM {GOV}.pipeline_reconciliation ORDER BY VALUATION_DATE",
    "feeds": f"SELECT SOURCE_SYSTEM, FEED, LANDED_AT, LANDED_ROWS, PHYSICAL_LINES, VENDOR_CONTROL_COUNT, BRONZE_ROWS, "
             f"CONTROL_DIFFERENCE, CONTROL_STATUS, BRONZE_STATUS FROM {CAT}.silver.feed_reconciliation ORDER BY 1, 2",
    # The latest decision wins at once, even though the pipeline only applies it on its next run.
    "links": f"""WITH d AS (SELECT * FROM {GOV}.steward_decisions WHERE SUBJECT_TYPE = 'ISSUER_RATING_LINK'
                            QUALIFY row_number() OVER (PARTITION BY SUBJECT_ID ORDER BY DECIDED_AT DESC) = 1)
                 SELECT x.LINK_ID, x.SM_ISSUER_NAME, x.SM_SECURITY_COUNT, x.RATED_ENTITY_NAME, x.SP_LT_FC_ISSUER_RATING,
                        x.SP_RATING_BUCKET, x.SP_RATING_DATE, x.MATCH_METHOD, x.MATCH_CONFIDENCE, x.APPLIED,
                        coalesce(d.DECISION, x.STEWARD_STATUS) AS STEWARD_STATUS, d.RATIONALE, d.DECIDED_BY, d.DECIDED_AT
                 FROM {CAT}.silver.issuer_rating_xref x LEFT JOIN d ON d.SUBJECT_ID = x.LINK_ID ORDER BY x.LINK_ID""",
    "decisions": f"SELECT SUBJECT_TYPE, SUBJECT_ID, DECISION, EDITED_TEXT, RATIONALE, DECIDED_BY, DECIDED_AT, CHANNEL "
                 f"FROM {GOV}.steward_decisions ORDER BY DECIDED_AT DESC LIMIT 200",
    "access_by_table": f"SELECT TABLE_FULL_NAME, CLASSIFICATION, count(*) AS EVENTS, count(DISTINCT USER_EMAIL) AS USERS, "
                       f"max(EVENT_TIME) AS LAST_ACCESS FROM {GOV}.confidential_data_access GROUP BY ALL ORDER BY EVENTS DESC",
    "access_by_user": f"SELECT USER_EMAIL, count(*) AS EVENTS, count(DISTINCT TABLE_FULL_NAME) AS TABLES, "
                      f"max(EVENT_TIME) AS LAST_ACCESS FROM {GOV}.confidential_data_access GROUP BY ALL ORDER BY EVENTS DESC",
}


def fetch(*names):
    futures = {n: pool.submit(cached, n, SQL[n]) for n in names}
    return {n: f.result() for n, f in futures.items()}


def user_token(request: Request):
    token = request.headers.get("x-forwarded-access-token")
    if not token and not db.LOCAL:
        raise HTTPException(401, "Your sign-in was not passed to the portal. Reload the page and accept the permission prompt.")
    return token


@app.exception_handler(Exception)
async def on_error(request: Request, exc: Exception):
    log.exception("%s failed", request.url.path)
    return JSONResponse({"detail": "The portal could not load this data. Try again, or check the app logs."}, 500)


@app.middleware("http")
async def headers(request: Request, call_next):
    r = await call_next(request)
    r.headers["Content-Security-Policy"] = ("default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
                                            "frame-ancestors 'none'; base-uri 'none'")
    r.headers["X-Content-Type-Options"] = "nosniff"
    r.headers["Cache-Control"] = "no-store" if request.url.path.startswith("/api/") else "no-cache"
    return r


@app.get("/api/me")
def me(request: Request):
    r = query("SELECT current_user() AS EMAIL, is_member('data_stewards') AS IS_STEWARD, "
              "is_member('client_data_readers') AS IS_READER", token=user_token(request))[0]
    return {**r, "IS_STEWARD": r["IS_STEWARD"] and not db.LOCAL}


@app.get("/api/data/{names}")
def data(names: str):
    wanted = names.split(",")
    if any(n not in SQL for n in wanted):
        raise HTTPException(404, "Unknown data set.")
    return fetch(*wanted)


def product(schema: str, table: str):
    """Only registered data products can be opened, so names are checked before they reach any SQL."""
    for p in fetch("products")["products"]:
        if p["SCHEMA_NAME"] == schema and p["TABLE_NAME"] == table:
            return p
    raise HTTPException(404, "This table is not a registered data product.")


COLUMNS = f"""SELECT c.column_name AS NAME, c.full_data_type AS TYPE, max(g.tag_value) AS CLASSIFICATION
              FROM {CAT}.information_schema.columns c
              LEFT JOIN {CAT}.information_schema.column_tags g
                ON g.schema_name = c.table_schema AND g.table_name = c.table_name AND g.column_name = c.column_name
               AND g.tag_name = 'data_classification'
              WHERE c.table_schema = :s AND c.table_name = :t AND left(c.column_name, 2) <> '__'
              GROUP BY c.column_name, c.full_data_type, c.ordinal_position ORDER BY c.ordinal_position"""


@app.get("/api/columns/{schema}/{table}")
def columns(schema: str, table: str, request: Request):
    product(schema, table)
    return query(COLUMNS, {"s": schema, "t": table}, token=user_token(request))


@app.get("/api/preview/{schema}/{table}")
def preview(schema: str, table: str, request: Request):
    """The same rows twice: as the signed-in user, and as the app, which is not in client_data_readers."""
    token = user_token(request)
    p = product(schema, table)
    if schema != "gold" or p["TABLE_TYPE"] == "METRIC_VIEW":
        raise HTTPException(400, "Previews are available for Gold tables only.")
    cols = query(COLUMNS, {"s": schema, "t": table}, token=token)
    # Sort by columns that look the same to both identities, so the two samples line up row by row.
    order = [f"`{c['NAME']}`" for c in cols if c["CLASSIFICATION"] != "confidential"
             and not re.match(r"(?i)array|map|struct", c["TYPE"])]
    stmt = f"SELECT * FROM {CAT}.{schema}.{table} ORDER BY {', '.join(order)} LIMIT 8"
    mine, theirs = pool.submit(query, stmt, None, token), pool.submit(query, stmt)
    return {"columns": cols, "user": mine.result(), "app": theirs.result()}


class Decision(BaseModel):
    subject_type: str = Field(pattern="^(COLUMN_DESCRIPTION|ISSUER_RATING_LINK)$")
    subject_id: str = Field(min_length=1, max_length=300)
    decision: str = Field(pattern="^(APPROVED|REJECTED)$")
    edited_text: str | None = Field(default=None, max_length=1000)
    rationale: str | None = Field(default=None, max_length=1000)


@app.post("/api/decisions")
def decide(d: Decision, request: Request):
    # A custom header cannot be sent by another site's form, which blocks cross-site request forgery.
    if request.headers.get("x-portal-request") != "1":
        raise HTTPException(403, "Decisions can only be made from the portal.")
    token = request.headers.get("x-forwarded-access-token")
    if not token:
        raise HTTPException(401, "Decisions need a signed-in user.")
    edited, rationale = (d.edited_text or "").strip() or None, (d.rationale or "").strip() or None
    if d.subject_type == "COLUMN_DESCRIPTION":
        subject = next((c for c in fetch("columns")["columns"] if c["COLUMN_NAME"] == d.subject_id), None)
        if subject and d.decision == "APPROVED":
            text = edited or subject["PROPOSED_TEXT"] or ""
            if not text or text.upper().startswith("UNCLEAR"):
                raise HTTPException(422, "The draft is unclear. Write the description before you approve it.")
    else:
        subject = next((x for x in fetch("links")["links"] if x["LINK_ID"] == d.subject_id), None)
        edited = None
        if not rationale:
            raise HTTPException(422, "Give a reason for a decision on an issuer link.")
    if not subject:
        raise HTTPException(404, "This item no longer exists.")
    if d.decision == "REJECTED":
        edited = None
        if not rationale:
            raise HTTPException(422, "Give a reason for rejecting.")
    # The membership test is part of the insert, and the author is current_user(), so neither can be spoofed by the page.
    r = query(f"""INSERT INTO {GOV}.steward_decisions
                    (DECISION_ID, SUBJECT_TYPE, SUBJECT_ID, DECISION, EDITED_TEXT, RATIONALE, DECIDED_BY, DECIDED_AT, CHANNEL)
                  SELECT :id, :type, :subject, :decision, nullif(:edited, ''), nullif(:rationale, ''),
                         current_user(), current_timestamp(), 'PORTAL'
                  WHERE is_member('data_stewards')""",
              {"id": str(uuid.uuid4()), "type": d.subject_type, "subject": d.subject_id, "decision": d.decision,
               "edited": edited or "", "rationale": rationale or ""}, token=token)
    if not r or not r[0].get("num_inserted_rows"):
        raise HTTPException(403, "Only members of data_stewards can record decisions.")
    db.invalidate("columns", "links", "decisions")
    return {"ok": True}


@app.post("/api/refresh")
def refresh():
    db.invalidate()
    return {"ok": True}


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


app.mount("/static", StaticFiles(directory=STATIC), name="static")
