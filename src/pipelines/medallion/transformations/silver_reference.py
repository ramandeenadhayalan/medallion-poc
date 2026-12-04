"""Silver reference data: security master, S&P issuer ratings, and the proposed issuer cross-reference."""
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

from medallion_lib import dq, rules
from medallion_lib.silver import AMOUNT, RATE, issuer_key, publish_with_quarantine, rating_bucket, typed

CATALOG = spark.conf.get("medallion.catalog")
SILVER = f"{CATALOG}.silver"
YMD = "date:yyyyMMdd"

# ---------------------------------------------------------------- security master
SM_SPEC = [
    ("NT_SECURITY_CODE", "NORTHERN_TRUST_SECURITY_CODE", "trim"),
    ("NT_SECURITY_LONGNAME", "NORTHERN_TRUST_SECURITY_LONGNAME", "trim"),
    ("ISIN", "ISIN", "upper"), ("SEDOL", "SEDOL", "upper"), ("CUSIP", "CUSIP", "upper"),
    ("TICKER", "TICKER", "trim"), ("BB_YELLOW_KEY", "BB_YELLOW_KEY", "trim"),
    ("ASSET_CLASS_CODE", "ASSET_SUPER_CATEGORY_CODE", "INT"), ("ASSET_CLASS", "ASSET_SUPER_CATEGORY_NAME", "trim"),
    ("ASSET_SUBCLASS_CODE", "ASSET_SUB_CATEGORY_CODE", "trim"), ("ASSET_SUBCLASS", "ASSET_SUB_CATEGORY_NAME", "trim"),
    ("ISSUE_TYPE_CODE", "AIP_ISSUE_TYPE_MNEMONIC", "trim"), ("ISSUE_TYPE", "AIP_ISSUE_TYPE_DESCRIPTION", "trim"),
    ("ASSET_STATUS", "ASSET_STATUS", "upper"), ("ISSUER_NAME", "ISSUER_NAME", "trim"),
    ("COUNTRY_OF_EXPOSURE", "COUNTRY_OF_EXPOSURE", "upper"), ("COUNTRY_OF_INCORP", "COUNTRY_OF_INCORP", "upper"),
    ("COUNTRY_OF_REG", "COUNTRY_OF_REG", "upper"), ("COUNTRY_OF_QUOTE", "COUNTRY_OF_QUOTE", "upper"),
    ("QUOTATION_CURRENCY", "QUOTATION_CURRENCY", "upper"),
    ("EXCHANGE_CODE", "EXCHANGE_CODE", "trim"), ("EXCHANGE_NAME", "EXCHANGE_NAME", "trim"),
    ("INTEREST_TYPE", "INTEREST_TYPE", "upper"), ("DAY_COUNT", "DAY_COUNT", "trim"),
    ("INTEREST_PAYMENT_FREQUENCY", "INTEREST_PAYMENT_FREQUENCY", "INT"),
    ("COUPON_RATE", "COUPON_RATE", RATE),
    ("ISSUE_DATE", "ISSUE_DATE", YMD), ("MATURITY_DATE", "MATURITY_DATE", YMD),
    ("FIRST_COUPON_DATE", "FIRST_COUPON_DATE", YMD),
    ("AMOUNT_ISSUED", "AMOUNT_ISSUED", AMOUNT), ("AMOUNT_ISSUED_CCY", "AMOUNT_ISSUED_CCY", "upper"),
    ("PRICE", "PRICE", RATE), ("PRICE_TYPE", "PRICE_TYPE", "trim"), ("PRICE_DATE", "PRICE_DATE", YMD),
    ("BUSINESS_DATE", "BUSINESS_DATE", YMD), ("RECORD_ACTION", "ACTION", "upper"),
    ("SOURCE_ROW_NUMBER", "SOURCE_ROW_NUMBER", "INT"),
]


@dp.temporary_view(name="security_master_typed")
@dp.expect_all(dq.expectations(rules.SECURITY_MASTER))
def security_master_typed():
    df = typed(spark.read.table("northern_trust_security_master"), SM_SPEC,
               keep=["_SOURCE_SYSTEM", "_SOURCE_FILE", "_INGESTED_AT"])
    df = (df.withColumn("_KEY_COUNT", F.count("*").over(Window.partitionBy("NT_SECURITY_CODE")))
            .withColumn("ISSUER_KEY", issuer_key(F.col("ISSUER_NAME"))))
    return dq.tag(df, rules.SECURITY_MASTER)


publish_with_quarantine(
    dp, spark, "security_master_typed", f"{SILVER}.security_master",
    "Conformed security master (Northern Trust asset reference): typed, keyed on NT_SECURITY_CODE, DQ-validated.",
    drop=["_CAST_FAILURES", "_KEY_COUNT"],
)

# ---------------------------------------------------------------- S&P ratings (Bloomberg DL)


def _clean_rating(c):
    r = F.trim(F.regexp_replace(c, r"\s*\*.*$", ""))
    return F.when(r.isin("N.A.", "N.A", ""), None).otherwise(r)


@dp.temporary_view(name="sp_ratings_typed")
@dp.expect_all(dq.expectations(rules.SP_RATINGS))
def sp_ratings_typed():
    ctl = (spark.read.table("feed_control")
           .filter("source_system = 'bloomberg' AND feed = 'sp_ratings'")
           .select(F.regexp_replace("landed_file", "^dbfs:", "").alias("_F"),
                   F.to_date(F.regexp_extract("source_sheet", r"^(\d{8})", 1), "yyyyMMdd").alias("EXTRACT_DATE")))
    raw = spark.read.table("bloomberg_sp_ratings")
    df = raw.select(
        F.expr("try_cast(ID_BB_COMPANY AS BIGINT)").alias("BBG_COMPANY_ID"),
        F.trim("LONG_COMP_NAME").alias("ISSUER_NAME"),
        F.expr("try_cast(BBG_RETURN_CODE AS INT)").alias("BBG_RETURN_CODE"),
        _clean_rating(F.col("RTG_SP_LT_FC_ISSUER_CREDIT")).alias("SP_LT_FC_ISSUER_RATING"),
        F.col("RTG_SP_LT_FC_ISSUER_CREDIT").contains("*").alias("SP_CREDITWATCH"),
        F.expr("try_to_date(RTG_SP_LT_FC_ISS_CRED_RTG_DT, 'yyyyMMdd')").alias("SP_RATING_DATE"),
        _clean_rating(F.col("RTG_SP_LT_FC_OUTLOOK")).alias("SP_OUTLOOK"),
        _clean_rating(F.col("RTG_SP_LT_LC_DEBT")).alias("SP_LT_LC_DEBT_RATING"),
        F.expr("try_cast(SOURCE_ROW_NUMBER AS INT)").alias("SOURCE_ROW_NUMBER"),
        "_SOURCE_FILE", "_INGESTED_AT",
    )
    df = (df.join(ctl, F.regexp_replace("_SOURCE_FILE", "^dbfs:", "") == F.col("_F"), "left").drop("_F")
            .withColumn("SP_RATING_BUCKET", rating_bucket(F.col("SP_LT_FC_ISSUER_RATING")))
            .withColumn("ISSUER_KEY", issuer_key(F.col("ISSUER_NAME")))
            .withColumn("IS_BRANCH_ENTITY", F.col("ISSUER_NAME").contains("/")))
    return dq.tag(df, rules.SP_RATINGS)


publish_with_quarantine(
    dp, spark, "sp_ratings_typed", f"{SILVER}.sp_ratings",
    "S&P long-term foreign-currency issuer credit ratings from the Bloomberg getdata reply, with IG/SIG/NR bucket.",
)

# ---------------------------------------------------------------- issuer cross-reference (proposed)


@dp.materialized_view(
    name=f"{SILVER}.issuer_rating_xref",
    comment="Machine-proposed links between security master issuers and rated Bloomberg entities. "
            "HIGH confidence (normalised exact name) is applied automatically. MEDIUM (rated entity is a branch, "
            "e.g. 'X/Cayman Islands') waits for data steward approval before any rating is applied.",
    table_properties={"quality": "silver"},
)
def issuer_rating_xref():
    sm = (spark.read.table(f"{SILVER}.security_master")
          .filter("ISSUER_NAME IS NOT NULL")
          .groupBy("ISSUER_KEY").agg(F.min("ISSUER_NAME").alias("SM_ISSUER_NAME"),
                                     F.count("*").alias("SM_SECURITY_COUNT")))
    rt = spark.read.table(f"{SILVER}.sp_ratings").select(
        "ISSUER_KEY", "BBG_COMPANY_ID", F.col("ISSUER_NAME").alias("RATED_ENTITY_NAME"), "IS_BRANCH_ENTITY",
        "SP_LT_FC_ISSUER_RATING", "SP_RATING_BUCKET", "SP_RATING_DATE")
    m = (sm.join(rt, "ISSUER_KEY")
         .withColumn("MATCH_METHOD", F.when(F.col("IS_BRANCH_ENTITY"), "BRANCH_TO_PARENT").otherwise("NORMALISED_NAME"))
         .withColumn("MATCH_CONFIDENCE", F.when(F.col("IS_BRANCH_ENTITY"), "MEDIUM").otherwise("HIGH"))
         .withColumn("_rk", F.row_number().over(
             Window.partitionBy("ISSUER_KEY").orderBy(F.col("IS_BRANCH_ENTITY"), F.col("BBG_COMPANY_ID")))))
    # Steward decisions (governance.steward_decisions, latest per link) gate what is applied:
    # HIGH confidence is applied unless REJECTED; anything else only once APPROVED.
    decisions = (spark.read.table(f"{CATALOG}.governance.steward_decisions")
                 .filter("SUBJECT_TYPE = 'ISSUER_RATING_LINK'")
                 .withColumn("_dk", F.row_number().over(Window.partitionBy("SUBJECT_ID").orderBy(F.desc("DECIDED_AT"))))
                 .filter("_dk = 1")
                 .select(F.col("SUBJECT_ID").alias("LINK_ID"), F.col("DECISION").alias("_DECISION"),
                         F.col("DECIDED_BY").alias("STEWARD_DECIDED_BY"), F.col("DECIDED_AT").alias("STEWARD_DECIDED_AT")))
    return (m.filter("_rk = 1").drop("_rk", "IS_BRANCH_ENTITY")
             .withColumn("LINK_ID", F.concat_ws("|", "ISSUER_KEY", "BBG_COMPANY_ID"))
             .join(decisions, "LINK_ID", "left")
             .withColumn("STEWARD_STATUS", F.coalesce(F.col("_DECISION"),
                                                      F.when(F.col("MATCH_CONFIDENCE") == "HIGH", "AUTO_APPROVED")
                                                      .otherwise("PROPOSED")))
             .withColumn("APPLIED", F.when(F.col("MATCH_CONFIDENCE") == "HIGH", F.col("STEWARD_STATUS") != "REJECTED")
                         .otherwise(F.col("STEWARD_STATUS") == "APPROVED"))
             .drop("_DECISION"))
