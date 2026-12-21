"""Data access for the portal.

Two identities, on purpose:
  app   the app's service principal, read-only. Shared governance metadata, cached for a few minutes.
  user  the signed-in user (token forwarded by Databricks Apps). Data previews and steward decisions, never cached,
        so Unity Catalog masking, grants and audit apply to the real person.
"""
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config

CAT = os.getenv("PORTAL_CATALOG", "workspace")
WAREHOUSE = os.getenv("DATABRICKS_WAREHOUSE_ID", "")
# Local development only: read with the CLI profile, no forwarded user, so decisions are refused.
LOCAL = bool(os.getenv("PORTAL_LOCAL_PROFILE"))
CACHE_SECONDS = 300

_app = WorkspaceClient(profile=os.environ["PORTAL_LOCAL_PROFILE"]) if LOCAL else WorkspaceClient()
_cache: dict = {}
_locks: dict = {}
_guard = threading.Lock()
pool = ThreadPoolExecutor(max_workers=8)


class QueryError(Exception):
    pass


def _client(token):
    if token is None:
        return _app
    return WorkspaceClient(config=Config(host=_app.config.host, token=token, auth_type="pat"))


def _convert(value, type_name):
    if value is None:
        return None
    if type_name in ("INT", "LONG", "SHORT", "BYTE"):
        return int(value)
    if type_name in ("DOUBLE", "FLOAT", "DECIMAL"):
        return float(value)
    if type_name == "BOOLEAN":
        return value == "true"
    if type_name in ("ARRAY", "STRUCT", "MAP"):
        return json.loads(value)
    return value


def query(statement: str, params: dict | None = None, token: str | None = None) -> list[dict]:
    """Run one statement. `params` are bound as named markers (:name), never formatted into the SQL."""
    api = _client(token).api_client
    r = api.do("POST", "/api/2.0/sql/statements", body={
        "warehouse_id": WAREHOUSE, "statement": statement, "wait_timeout": "30s", "on_wait_timeout": "CONTINUE",
        "parameters": [{"name": k, "value": v, "type": "STRING"} for k, v in (params or {}).items()]})
    deadline = time.time() + 120
    while r["status"]["state"] in ("PENDING", "RUNNING"):
        if time.time() > deadline:
            raise QueryError("The query took longer than two minutes.")
        time.sleep(1)
        r = api.do("GET", f"/api/2.0/sql/statements/{r['statement_id']}")
    if r["status"]["state"] != "SUCCEEDED":
        raise QueryError(r["status"].get("error", {}).get("message", r["status"]["state"]))
    cols = r["manifest"]["schema"].get("columns", [])
    chunk, rows = r.get("result", {}), []
    while True:
        rows += chunk.get("data_array") or []
        link = chunk.get("next_chunk_internal_link")
        if not link:
            break
        chunk = api.do("GET", link)
    return [{c["name"]: _convert(v, c["type_name"]) for c, v in zip(cols, row)} for row in rows]


def cached(key: str, statement: str) -> list[dict]:
    """Shared metadata as the app identity. One query per key at a time."""
    with _guard:
        lock = _locks.setdefault(key, threading.Lock())
    with lock:
        hit = _cache.get(key)
        if hit and time.time() - hit[0] < CACHE_SECONDS:
            return hit[1]
        rows = query(statement)
        _cache[key] = (time.time(), rows)
        return rows


def invalidate(*keys):
    for k in keys or list(_cache):
        _cache.pop(k, None)
