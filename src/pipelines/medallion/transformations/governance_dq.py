"""Governance outputs for data quality: the rule catalogue and the per-rule scorecard (the IDQ scorecard equivalent)."""
from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from medallion_lib import rules

CATALOG = spark.conf.get("medallion.catalog")
GOV = f"{CATALOG}.governance"

# entity -> pipeline view holding every evaluated row (valid + quarantined)
EVALUATED = {"positions": "positions_typed", "security_master": "security_master_typed", "sp_ratings": "sp_ratings_typed"}

RULE_SCHEMA = ("RULE_ID STRING, ENTITY STRING, COLUMN_NAME STRING, DIMENSION STRING, SEVERITY STRING, "
               "EXPRESSION STRING, DESCRIPTION STRING, OWNER STRING")


@dp.materialized_view(
    name=f"{GOV}.dq_rules",
    comment="Data quality rule catalogue. Defined as code in medallion_lib/rules.py, version-controlled in git, "
            "published here on every run.",
    table_properties={"quality": "governance"},
)
def dq_rules():
    rows = [(r.rule_id, r.entity, r.column, r.dimension, r.severity, r.expression, r.description, r.owner)
            for r in rules.ALL]
    return spark.createDataFrame(rows, RULE_SCHEMA)


@dp.materialized_view(
    name=f"{GOV}.dq_scorecard",
    comment="Per-rule pass rates for the latest pipeline run: rows evaluated, failed, pass %, and the action taken "
            "(quarantine vs warn).",
    table_properties={"quality": "governance"},
)
def dq_scorecard():
    totals, fails = [], []
    for entity, view in EVALUATED.items():
        df = spark.read.table(view)
        totals.append(df.agg(F.count("*").alias("ROWS_EVALUATED")).withColumn("ENTITY", F.lit(entity)))
        fails.append(df.select(F.explode(F.concat("_DQ_ERRORS", "_DQ_WARNINGS")).alias("RULE_ID"))
                       .groupBy("RULE_ID").agg(F.count("*").alias("ROWS_FAILED")))
    total = reduce(DataFrame.unionByName, totals)
    failed = reduce(DataFrame.unionByName, fails)
    return (
        spark.read.table(f"{GOV}.dq_rules")
        .join(total, "ENTITY")
        .join(failed, "RULE_ID", "left")
        .withColumn("ROWS_FAILED", F.coalesce("ROWS_FAILED", F.lit(0)))
        .withColumn("PASS_RATE_PCT", F.round(100 * (1 - F.col("ROWS_FAILED") / F.col("ROWS_EVALUATED")), 2))
        .withColumn("ACTION", F.when(F.col("SEVERITY") == "ERROR", "QUARANTINE").otherwise("WARN"))
        .withColumn("RUN_TIMESTAMP", F.current_timestamp())
        .select("ENTITY", "RULE_ID", "DIMENSION", "SEVERITY", "ACTION", "COLUMN_NAME", "DESCRIPTION",
                "ROWS_EVALUATED", "ROWS_FAILED", "PASS_RATE_PCT", "OWNER", "RUN_TIMESTAMP")
    )
