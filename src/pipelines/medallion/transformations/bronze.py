"""Bronze zone: raw, append-only copy of every inbound feed.

- Auto Loader incrementally ingests the clean CSVs written by the landing adapter.
- Every value is kept as delivered (STRING). Typing, cleansing and business rules happen in Silver.
- Column names are only made SQL-safe (UPPER_SNAKE_CASE). The original vendor header is stored in each column comment.
- Every row carries lineage metadata: source system, source file, file timestamp and ingestion timestamp.
- Malformed values land in _RESCUED_DATA instead of being lost.
"""
import re

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from medallion_lib.feeds import FEEDS, bronze_table

CATALOG = spark.conf.get("medallion.catalog")
INBOUND = f"/Volumes/{CATALOG}/landing/inbound"


def snake(name: str) -> str:
    return re.sub(r"[^0-9A-Za-z]+", "_", name).strip("_").upper() or "UNNAMED"


def safe_columns(df):
    seen, out = {}, []
    for c in df.columns:
        if c == "_rescued_data":
            continue
        s = snake(c)
        seen[s] = seen.get(s, 0) + 1
        alias = s if seen[s] == 1 else f"{s}_{seen[s]}"
        out.append(F.col(f"`{c}`").alias(alias, metadata={"comment": f"Vendor field: {c}"}))
    return out


def lineage_columns(source_system: str):
    return [
        F.col("_rescued_data").alias("_RESCUED_DATA"),
        F.lit(source_system).alias("_SOURCE_SYSTEM"),
        F.col("_metadata.file_path").alias("_SOURCE_FILE"),
        F.col("_metadata.file_modification_time").alias("_FILE_MODIFIED_AT"),
        F.current_timestamp().alias("_INGESTED_AT"),
    ]


def define_bronze(source_system: str, feed: str, comment: str):
    @dp.table(
        name=bronze_table(source_system, feed),
        comment=comment,
        table_properties={"quality": "bronze", "source_system": source_system},
    )
    def _bronze():
        df = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.inferColumnTypes", "false")  # keep everything as delivered text
            .option("header", "true")
            .option("multiLine", "true")
            .option("escape", '"')
            .load(f"{INBOUND}/{source_system}/{feed}/")
        )
        return df.select(*safe_columns(df), *lineage_columns(source_system))


for (src, feed), comment in FEEDS.items():
    define_bronze(src, feed, comment)


@dp.table(
    name="feed_control",
    comment="One row per landed file: vendor header/trailer records, control counts, actual row counts, checksum. "
            "Used by Silver for file-level reconciliation (the replacement for manual control checks).",
    table_properties={"quality": "bronze"},
)
def feed_control():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{INBOUND}/_control/")
        .select("*", F.col("_metadata.file_path").alias("_CONTROL_FILE"), F.current_timestamp().alias("_INGESTED_AT"))
    )
