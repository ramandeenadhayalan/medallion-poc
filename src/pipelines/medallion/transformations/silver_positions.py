"""Silver positions: typed, keyed, enriched with security master + S&P ratings, DQ-tagged, quarantined."""
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

from medallion_lib import dq, rules
from medallion_lib.silver import AMOUNT, RATE, publish_with_quarantine, typed

CATALOG = spark.conf.get("medallion.catalog")
SILVER = f"{CATALOG}.silver"
MDY = "date:M/d/yyyy"

SPEC = [
    ("VALUATION_DATE", "VALUATION_DATE", MDY),
    ("CLIENT_ACCOUNT_CODE", "CLIENT_ACCOUNT_CODE", "trim"),
    ("CLIENT_SECURITY_CODE", "CLIENT_SECURITY_CODE", "trim"),
    ("NT_ACCOUNT_CODE", "TNT_ACCOUNT_CODE", "trim"),
    ("NT_SECURITY_CODE", "TNT_SECURITY_CODE", "trim"),
    ("SEDOL", "SEDOL", "upper"), ("ISIN", "ISIN", "upper"), ("CUSIP", "CUSIP", "upper"),
    ("TICKER", "TICKER_CODE", "trim"),
    ("ASSET_CLASS_CODE", "MR_ASSET_SUPER_CODE", "INT"), ("ASSET_CLASS", "MR_ASSET_SUPER_NAME", "trim"),
    ("ASSET_SUBCLASS_CODE", "MR_ASSET_SUB_CODE", "trim"), ("ASSET_SUBCLASS", "MR_ASSET_SUB_NAME", "trim"),
    ("ISSUE_TYPE_CODE", "AIP_ISSUE_TYPE_CODE", "trim"),
    ("ASSET_CURRENCY", "ASSET_CURRENCY_CODE", "upper"), ("ASSET_COUNTRY", "ASSET_COUNTRY_CODE", "upper"),
    ("MARKET_PRICE_DATE", "MARKET_PRICE_DATE", MDY), ("MARKET_PRICE", "MARKET_PRICE", RATE),
    ("PAYDOWN_FACTOR", "PAYDOWN_FACTOR", RATE), ("PRICE_FACTOR", "PRICE_FACTOR", RATE),
    ("COUPON_RATE", "COUPON_RATE", RATE), ("MATURITY_DATE", "MATURITY_DATE", MDY),
    ("SETTLED_FACE", "SOB_ORIGINAL_FACE_SETTLED_POSITION", AMOUNT),
    ("UNITS_HELD", "SOB_SOFT_UNIT_HOLDING_ORIGINAL_FACE", AMOUNT),
    ("UNSETTLED_UNITS", "SOB_SOFT_SECURITY_UNSETTLED_UNITS_ORIGINAL_FACE", AMOUNT),
    ("LOCAL_BOOK_COST", "LOCAL_BOOK_COST", AMOUNT), ("LOCAL_MARKET_VALUE", "LOCAL_MARKET_VALUE", AMOUNT),
    ("LOCAL_ACCRUED_INCOME", "LOCAL_ACCRUED_INTEREST_DIVIDEND_INCOME", AMOUNT),
    ("BASE_CURRENCY", "PORTFOLIO_BASE_CURRENCY_CODE", "upper"), ("FX_RATE_TO_BASE", "EXCH_RATE_TO_BASE", RATE),
    ("BASE_BOOK_COST", "BASE_BOOK_COST", AMOUNT), ("BASE_MARKET_VALUE", "BASE_MARKET_VALUE", AMOUNT),
    ("BASE_ACCRUED_INCOME", "BASE_ACCRUED_INTEREST_DIVIDEND_INCOME", AMOUNT),
    ("ASSET_DESCRIPTION", "ASSET_DESCRIPTION", "trim"),
    ("PORTFOLIO_ALLOCATION_REF", "PORTFOLIO_ALLOCATION_REF", "trim"),
    ("NT_TRANSACTION_REF", "NT_TRANSACTION_REF", "trim"),
    ("PRICE_MARKER", "PRICE_MARKER", "trim"), ("CLEAN_PRICE", "CLEAN_PRICE", RATE),
    ("CONTRACT_ID", "CONTRACT_ID", "trim"),
    ("SOURCE_ROW_NUMBER", "SOURCE_ROW_NUMBER", "INT"),
]

CASH_CLASSES = ["Cash and Cash Equivalents", "Adjustments To Cash"]


@dp.temporary_view(name="positions_typed")
@dp.expect_all(dq.expectations(rules.POSITIONS))
def positions_typed():
    raw = spark.read.table("northern_trust_positions").withColumn("_VALUATION_DATE_RAW", F.col("VALUATION_DATE"))
    df = typed(raw, SPEC, keep=["_VALUATION_DATE_RAW", "_SOURCE_SYSTEM", "_SOURCE_FILE", "_INGESTED_AT"])

    key_parts = ["VALUATION_DATE", "CLIENT_ACCOUNT_CODE", "NT_ACCOUNT_CODE", "NT_SECURITY_CODE",
                 "PORTFOLIO_ALLOCATION_REF", "NT_TRANSACTION_REF", "CONTRACT_ID", "ASSET_SUBCLASS_CODE"]
    df = (df
          .withColumn("POSITION_KEY", F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit(""))
                                                                for c in key_parts]), 256))
          .withColumn("_KEY_COUNT", F.count("*").over(Window.partitionBy("POSITION_KEY")))
          .withColumn("IS_CASH", F.col("ASSET_CLASS").isin(CASH_CLASSES))
          # Base vs base. (The MSc pipeline used LOCAL_MARKET_VALUE - BASE_BOOK_COST, which mixes currencies.)
          .withColumn("UNREALISED_PNL_BASE", F.col("BASE_MARKET_VALUE") - F.col("BASE_BOOK_COST")))

    sm = spark.read.table(f"{SILVER}.security_master").select(
        "NT_SECURITY_CODE",
        F.col("ISSUER_NAME").alias("SM_ISSUER_NAME"),
        F.col("COUNTRY_OF_EXPOSURE").alias("SM_COUNTRY_OF_EXPOSURE"),
        F.col("COUNTRY_OF_INCORP").alias("SM_COUNTRY_OF_INCORP"),
        F.col("COUNTRY_OF_REG").alias("SM_COUNTRY_OF_REG"),
        F.col("INTEREST_TYPE").alias("SM_INTEREST_TYPE"),
        F.col("ASSET_STATUS").alias("SM_ASSET_STATUS"),
        F.col("BUSINESS_DATE").alias("SM_BUSINESS_DATE"),
        "ISSUER_KEY",
        F.lit(True).alias("_SM_HIT"),
    )
    xref = (spark.read.table(f"{SILVER}.issuer_rating_xref").filter("APPLIED")
            .select("ISSUER_KEY", F.col("SP_LT_FC_ISSUER_RATING").alias("SP_RATING"),
                    F.col("SP_RATING_BUCKET").alias("_BUCKET"), F.col("MATCH_METHOD").alias("SP_RATING_MATCH_METHOD"),
                    F.col("RATED_ENTITY_NAME").alias("SP_RATED_ENTITY")))
    df = (df.join(sm, "NT_SECURITY_CODE", "left")
            .withColumn("SECMASTER_MATCHED", F.coalesce(F.col("_SM_HIT"), F.lit(False))).drop("_SM_HIT")
            .join(xref, "ISSUER_KEY", "left").drop("ISSUER_KEY")
            .withColumn("SP_RATING_BUCKET", F.coalesce("_BUCKET", F.lit("NR"))).drop("_BUCKET")
            .withColumn("IS_CROSS_DOMICILE",
                        F.col("SM_COUNTRY_OF_EXPOSURE").isNotNull() & F.col("ASSET_COUNTRY").isNotNull()
                        & (F.col("SM_COUNTRY_OF_EXPOSURE") != F.col("ASSET_COUNTRY"))))
    return dq.tag(df, rules.POSITIONS)


publish_with_quarantine(
    dp, spark, "positions_typed", f"{SILVER}.positions",
    "Conformed Northern Trust positions: typed (DECIMAL amounts, DATE fields), unique POSITION_KEY, enriched with "
    "security master (issuer, country of exposure) and steward-applied S&P ratings. Rows failing ERROR rules "
    "are in positions_quarantine.",
    drop=["_CAST_FAILURES", "_KEY_COUNT", "_VALUATION_DATE_RAW"],
)
