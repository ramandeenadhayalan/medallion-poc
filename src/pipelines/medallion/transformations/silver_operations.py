"""Silver operational data: feed reconciliation, performance weights reports, data dictionary."""
from functools import reduce

import pandas as pd
from pyspark import cloudpickle, pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from medallion_lib import reports
from medallion_lib.feeds import FEEDS, bronze_table

# Ship the parser to Spark workers by value (the pipeline source folder is not on the workers' sys.path).
cloudpickle.register_pickle_by_value(reports)

CATALOG = spark.conf.get("medallion.catalog")
SILVER = f"{CATALOG}.silver"

# ---------------------------------------------------------------- file-level reconciliation


@dp.materialized_view(
    name=f"{SILVER}.feed_reconciliation",
    comment="One row per landed vendor file: vendor control total vs physical lines, landed rows vs Bronze rows. "
            "Automates the manual file control checks.",
    table_properties={"quality": "silver"},
)
@dp.expect("vendor_control_total_matches", "CONTROL_STATUS <> 'BREAK'")
@dp.expect("bronze_complete", "BRONZE_STATUS = 'OK'")
def feed_reconciliation():
    norm = lambda c: F.regexp_replace(c, "^dbfs:", "")
    bronze_counts = reduce(DataFrame.unionByName, [
        spark.read.table(bronze_table(s, f)).groupBy(norm(F.col("_SOURCE_FILE")).alias("_F")).agg(
            F.count("*").alias("BRONZE_ROWS"))
        for (s, f) in FEEDS
    ])
    ctl = spark.read.table("feed_control")
    return (
        ctl.select(
            F.col("source_system").alias("SOURCE_SYSTEM"), F.col("feed").alias("FEED"),
            F.col("source_file").alias("SOURCE_FILE"), F.col("source_sheet").alias("SOURCE_SHEET"),
            F.col("source_sha256").alias("SOURCE_SHA256"), F.col("landed_file").alias("LANDED_FILE"),
            F.to_timestamp("landed_at").alias("LANDED_AT"), F.col("header_mode").alias("HEADER_MODE"),
            F.col("file_header_record").alias("FILE_HEADER_RECORD"),
            F.col("trailer_record").alias("TRAILER_RECORD"),
            F.col("data_rows").cast("long").alias("LANDED_ROWS"),
            F.col("physical_lines").cast("long").alias("PHYSICAL_LINES"),
            F.col("trailer_control_count").cast("long").alias("VENDOR_CONTROL_COUNT"),
        )
        .join(bronze_counts, norm(F.col("LANDED_FILE")) == F.col("_F"), "left").drop("_F")
        .withColumn("BRONZE_ROWS", F.coalesce("BRONZE_ROWS", F.lit(0)))
        .withColumn("CONTROL_DIFFERENCE", F.col("PHYSICAL_LINES") - F.col("VENDOR_CONTROL_COUNT"))
        .withColumn("CONTROL_STATUS", F.when(F.col("VENDOR_CONTROL_COUNT").isNull(), "NO_CONTROL_RECORD")
                    .when(F.col("CONTROL_DIFFERENCE") == 0, "MATCH").otherwise("BREAK"))
        .withColumn("BRONZE_STATUS", F.when(F.col("BRONZE_ROWS") == F.col("LANDED_ROWS"), "OK").otherwise("MISMATCH"))
    )


# ---------------------------------------------------------------- performance weights reports
# Formatted report sheets are parsed per report with applyInPandas, so parsing runs at execution time on the
# workers (a driver-side collect would see no data during pipeline graph analysis).


def _cells(feed: str) -> DataFrame:
    df = spark.read.table(bronze_table("fh_performance", feed))
    ccols = sorted([c for c in df.columns if c.startswith("C") and c[1:].isdigit()], key=lambda c: int(c[1:]))
    return df.select(F.lit(feed).alias("FEED"), F.col("SOURCE_ROW_NUMBER").cast("int").alias("R"),
                     F.array(*[F.col(c) for c in ccols]).alias("CELLS"))


def _rows(pdf: pd.DataFrame):
    pdf = pdf.sort_values("R")
    return [(int(r), list(c)) for r, c in zip(pdf["R"], pdf["CELLS"])]


WEIGHT_SCHEMA = ("REPORT STRING, FUND_NAME STRING, CURRENCY STRING, AS_OF_DATE DATE, PERIOD STRING, "
                 "BUCKET_NAME STRING, PRODUCT_WEIGHT_PCT DOUBLE, BENCHMARK_WEIGHT_PCT DOUBLE, "
                 "RELATIVE_WEIGHT_PCT DOUBLE, IS_TOTAL BOOLEAN, SOURCE_NOTE STRING, SOURCE_ROW_NUMBER INT")


def _parse_weights(pdf: pd.DataFrame) -> pd.DataFrame:
    report = pdf["FEED"].iloc[0].replace("weights_", "")
    return pd.DataFrame(reports.weight_rows(_rows(pdf), report), columns=reports.WEIGHT_COLUMNS)


@dp.materialized_view(
    name=f"{SILVER}.performance_weights",
    comment="Fund vs benchmark end weights by region, sector and country, parsed from formatted report sheets.",
    table_properties={"quality": "silver"},
)
@dp.expect("total_fund_is_100pct", "NOT IS_TOTAL OR abs(PRODUCT_WEIGHT_PCT - 100) < 0.01")
@dp.expect("relative_equals_product_minus_benchmark",
           "abs(RELATIVE_WEIGHT_PCT - (PRODUCT_WEIGHT_PCT - BENCHMARK_WEIGHT_PCT)) < 0.0001")
def performance_weights():
    cells = reduce(DataFrame.unionByName, [_cells(f"weights_{r}") for r in ("region", "sector", "country")])
    return cells.groupBy("FEED").applyInPandas(_parse_weights, WEIGHT_SCHEMA)


HOLDING_SCHEMA = ("FUND_NAME STRING, AS_OF_DATE DATE, SECTION STRING, SECTION_RANK INT, SECURITY_NAME STRING, "
                  "ISIN STRING, SEDOL STRING, COUNTRY_OF_LISTING STRING, PRODUCT_WEIGHT_PCT DOUBLE, "
                  "BENCHMARK_WEIGHT_PCT DOUBLE, RELATIVE_WEIGHT_PCT DOUBLE, SOURCE_ROW_NUMBER INT")


def _parse_holdings(pdf: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame(reports.holding_rows(_rows(pdf)), columns=reports.HOLDING_COLUMNS)


@dp.materialized_view(
    name=f"{SILVER}.performance_top_holdings",
    comment="Top 20 holdings, overweights and underweights vs benchmark from the asset-level weights report.",
    table_properties={"quality": "silver"},
)
@dp.expect("isin_format", "ISIN IS NULL OR ISIN RLIKE '^[A-Z]{2}[A-Z0-9]{9}[0-9]$'")
@dp.expect("isin_present", "ISIN IS NOT NULL")
@dp.expect("relative_equals_product_minus_benchmark",
           "abs(RELATIVE_WEIGHT_PCT - (PRODUCT_WEIGHT_PCT - BENCHMARK_WEIGHT_PCT)) < 0.0001")
@dp.expect("overweight_section_is_overweight", "SECTION NOT LIKE '%Overweight%' OR RELATIVE_WEIGHT_PCT > 0")
@dp.expect("underweight_section_is_underweight", "SECTION NOT LIKE '%Underweight%' OR RELATIVE_WEIGHT_PCT < 0")
def performance_top_holdings():
    return _cells("weights_asset").groupBy("FEED").applyInPandas(_parse_holdings, HOLDING_SCHEMA)


def _parse_summary(pdf: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame(reports.summary_rows(_rows(pdf)), columns=reports.SUMMARY_COLUMNS)


@dp.materialized_view(
    name=f"{SILVER}.performance_fund_summary",
    comment="Fund-level statistics from the asset-level weights report (stock counts, top-20 concentration).",
    table_properties={"quality": "silver"},
)
def performance_fund_summary():
    return _cells("weights_asset").groupBy("FEED").applyInPandas(
        _parse_summary, "FUND_NAME STRING, AS_OF_DATE DATE, METRIC STRING, VALUE DOUBLE")


# ---------------------------------------------------------------- data dictionary


@dp.materialized_view(
    name=f"{SILVER}.data_dictionary",
    comment="Data Office positions data dictionary (term, definition). Seed for the governance business glossary.",
    table_properties={"quality": "silver"},
)
@dp.expect("term_present", "TERM IS NOT NULL")
@dp.expect("definition_present", "DEFINITION IS NOT NULL")
def data_dictionary():
    return spark.read.table("fh_data_office_data_dictionary").select(
        F.expr("try_cast(UNNAMED AS INT)").alias("TERM_ID"),  # vendor header '#'
        F.trim("DATA_TERM").alias("TERM"),
        F.trim("DEFINITIONS").alias("DEFINITION"),
        F.upper(F.regexp_replace(F.trim("DATA_TERM"), "[^A-Za-z0-9]+", "_")).alias("TERM_KEY"),
        F.expr("try_cast(SOURCE_ROW_NUMBER AS INT)").alias("SOURCE_ROW_NUMBER"),
        "_SOURCE_FILE", "_INGESTED_AT",
    )
