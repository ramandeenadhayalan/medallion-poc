"""Gold zone: business-ready data products for Performance Analytics, Client Reporting and the board.

Two correctness rules apply to everything here:
  1. Accounts have 8 different base currencies, so firm-level totals use a single reporting currency (GBP).
     Rates are derived from the custodian's own FX rates on the positions (no external FX feed in this PoC).
  2. Market value is a point-in-time balance and must never be summed across valuation dates.
     Use IS_LATEST_DATE or filter one date. The metric view enforces this with a semi-additive measure.
"""
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

CATALOG = spark.conf.get("medallion.catalog")
SILVER, GOLD, GOV = f"{CATALOG}.silver", f"{CATALOG}.gold", f"{CATALOG}.governance"
REPORTING_CCY = "GBP"
PROPS = {"quality": "gold"}

# ---------------------------------------------------------------- FX reference (derived)


@dp.materialized_view(
    name=f"{GOLD}.fx_rates",
    comment="FX rates implied by the custodian's positions: units of FROM_CCY per 1 TO_CCY (asset ccy per portfolio "
            "base ccy) per valuation date. Median of all observations, with spread as a quality signal.",
    table_properties=PROPS,
)
@dp.expect("consistent_rate_across_positions", "SPREAD_PCT <= 0.5")
def fx_rates():
    return (
        spark.read.table(f"{SILVER}.positions")
        .filter("FX_RATE_TO_BASE > 0 AND ASSET_CURRENCY IS NOT NULL AND BASE_CURRENCY IS NOT NULL")
        .groupBy("VALUATION_DATE", F.col("ASSET_CURRENCY").alias("FROM_CCY"), F.col("BASE_CURRENCY").alias("TO_CCY"))
        .agg(F.expr("percentile_approx(CAST(FX_RATE_TO_BASE AS DOUBLE), 0.5)").alias("RATE"),
             F.min("FX_RATE_TO_BASE").cast("double").alias("MIN_RATE"),
             F.max("FX_RATE_TO_BASE").cast("double").alias("MAX_RATE"),
             F.count("*").alias("OBSERVATIONS"))
        .withColumn("SPREAD_PCT", F.round(100 * (F.col("MAX_RATE") - F.col("MIN_RATE")) / F.col("RATE"), 4))
    )


@dp.materialized_view(
    name=f"{GOLD}.fx_base_to_gbp",
    comment="GBP per 1 unit of each portfolio base currency per valuation date. METHOD records how it was derived "
            "(IDENTITY, DIRECT, INVERSE, or TRIANGULATED via USD).",
    table_properties=PROPS,
)
@dp.expect("gbp_rate_available", "GBP_PER_BASE IS NOT NULL")
def fx_base_to_gbp():
    fx = spark.read.table(f"{GOLD}.fx_rates").select("VALUATION_DATE", "FROM_CCY", "TO_CCY", "RATE")
    bases = spark.read.table(f"{SILVER}.positions").select("VALUATION_DATE", "BASE_CURRENCY").distinct()

    # direct: asset GBP held in base B -> RATE = GBP per B
    direct = fx.filter(F.col("FROM_CCY") == REPORTING_CCY).select(
        "VALUATION_DATE", F.col("TO_CCY").alias("BASE_CURRENCY"), F.col("RATE").alias("_DIRECT"))
    # inverse: asset B held in a GBP-based portfolio -> RATE = B per GBP
    inverse = fx.filter(F.col("TO_CCY") == REPORTING_CCY).select(
        "VALUATION_DATE", F.col("FROM_CCY").alias("BASE_CURRENCY"), (1 / F.col("RATE")).alias("_INVERSE"))
    # triangulated via USD: USD per B (asset USD in base B) x GBP per USD
    usd_per_base = fx.filter(F.col("FROM_CCY") == "USD").select(
        "VALUATION_DATE", F.col("TO_CCY").alias("BASE_CURRENCY"), F.col("RATE").alias("_USD_PER_B"))
    gbp_per_usd = (
        fx.filter("(FROM_CCY = 'GBP' AND TO_CCY = 'USD') OR (FROM_CCY = 'USD' AND TO_CCY = 'GBP')")
        .select("VALUATION_DATE", F.when(F.col("FROM_CCY") == "GBP", F.col("RATE")).otherwise(1 / F.col("RATE"))
                .alias("_GBP_PER_USD"))
        .groupBy("VALUATION_DATE").agg(F.avg("_GBP_PER_USD").alias("_GBP_PER_USD"))
    )
    return (
        bases.join(direct, ["VALUATION_DATE", "BASE_CURRENCY"], "left")
        .join(inverse, ["VALUATION_DATE", "BASE_CURRENCY"], "left")
        .join(usd_per_base, ["VALUATION_DATE", "BASE_CURRENCY"], "left")
        .join(gbp_per_usd, "VALUATION_DATE", "left")
        .withColumn("GBP_PER_BASE", F.when(F.col("BASE_CURRENCY") == REPORTING_CCY, F.lit(1.0))
                    .otherwise(F.coalesce("_DIRECT", "_INVERSE", F.col("_USD_PER_B") * F.col("_GBP_PER_USD"))))
        .withColumn("METHOD", F.when(F.col("BASE_CURRENCY") == REPORTING_CCY, "IDENTITY")
                    .when(F.col("_DIRECT").isNotNull(), "DIRECT")
                    .when(F.col("_INVERSE").isNotNull(), "INVERSE")
                    .when(F.col("_USD_PER_B").isNotNull() & F.col("_GBP_PER_USD").isNotNull(), "TRIANGULATED_USD"))
        .select("VALUATION_DATE", "BASE_CURRENCY", "GBP_PER_BASE", "METHOD")
    )


# ---------------------------------------------------------------- position fact


def _gbp(col):
    return (F.col(col) * F.col("GBP_PER_BASE")).cast("DECIMAL(28,2)")


@dp.materialized_view(
    name=f"{GOLD}.fct_position",
    comment="Position-level fact (one row per POSITION_KEY per valuation date) in local, portfolio base and GBP "
            "reporting currency, with security, issuer, exposure-country and credit-rating attributes. "
            "Market value is a balance: do not sum across valuation dates (use IS_LATEST_DATE).",
    table_properties=PROPS,
    cluster_by=["VALUATION_DATE", "CLIENT_ACCOUNT_CODE"],
)
@dp.expect("gbp_value_available", "MARKET_VALUE_GBP IS NOT NULL")
def fct_position():
    p = spark.read.table(f"{SILVER}.positions")
    fx = spark.read.table(f"{GOLD}.fx_base_to_gbp").select(
        "VALUATION_DATE", "BASE_CURRENCY", "GBP_PER_BASE", F.col("METHOD").alias("GBP_FX_METHOD"))
    latest = p.agg(F.max("VALUATION_DATE").alias("_MAXD"))
    return (
        p.join(fx, ["VALUATION_DATE", "BASE_CURRENCY"], "left").crossJoin(latest)
        .select(
            "POSITION_KEY", "VALUATION_DATE", (F.col("VALUATION_DATE") == F.col("_MAXD")).alias("IS_LATEST_DATE"),
            "CLIENT_ACCOUNT_CODE", "NT_ACCOUNT_CODE", "BASE_CURRENCY",
            "NT_SECURITY_CODE", "ISIN", "SEDOL", "ASSET_DESCRIPTION",
            "ASSET_CLASS", "ASSET_SUBCLASS", "IS_CASH", "ASSET_CURRENCY",
            F.col("ASSET_COUNTRY").alias("LISTING_COUNTRY"),
            F.coalesce("SM_COUNTRY_OF_EXPOSURE", "ASSET_COUNTRY").alias("EXPOSURE_COUNTRY"),
            "IS_CROSS_DOMICILE",
            F.coalesce("SM_ISSUER_NAME", F.when(F.col("IS_CASH"), F.lit("(cash)"))).alias("ISSUER_NAME"),
            "SP_RATING", "SP_RATING_BUCKET", "COUPON_RATE", "MATURITY_DATE", "UNITS_HELD", "MARKET_PRICE",
            "LOCAL_MARKET_VALUE", "LOCAL_BOOK_COST",
            F.col("BASE_MARKET_VALUE").alias("MARKET_VALUE_BASE"),
            F.col("BASE_BOOK_COST").alias("BOOK_COST_BASE"),
            F.col("UNREALISED_PNL_BASE"),
            F.col("BASE_ACCRUED_INCOME").alias("ACCRUED_INCOME_BASE"),
            _gbp("BASE_MARKET_VALUE").alias("MARKET_VALUE_GBP"),
            _gbp("BASE_BOOK_COST").alias("BOOK_COST_GBP"),
            _gbp("UNREALISED_PNL_BASE").alias("UNREALISED_PNL_GBP"),
            _gbp("BASE_ACCRUED_INCOME").alias("ACCRUED_INCOME_GBP"),
            "GBP_PER_BASE", "GBP_FX_METHOD",
            "SECMASTER_MATCHED", F.col("_DQ_STATUS").alias("DQ_STATUS"), F.col("_DQ_WARNINGS").alias("DQ_WARNINGS"),
            "SOURCE_ROW_NUMBER", "_SOURCE_FILE",
        )
    )


# ---------------------------------------------------------------- client reporting


@dp.materialized_view(
    name=f"{GOLD}.client_holdings_summary",
    comment="Client Reporting: holdings by client account, valuation date and asset class, in the account's base "
            "currency and GBP, with weight of account.",
    table_properties=PROPS,
)
@dp.expect("weights_sum_to_100", "abs(ACCOUNT_WEIGHT_TOTAL_PCT - 100) < 0.01 OR ACCOUNT_MARKET_VALUE_BASE = 0")
def client_holdings_summary():
    f = spark.read.table(f"{GOLD}.fct_position")
    acct = Window.partitionBy("VALUATION_DATE", "CLIENT_ACCOUNT_CODE")
    g = (f.groupBy("VALUATION_DATE", "IS_LATEST_DATE", "CLIENT_ACCOUNT_CODE", "BASE_CURRENCY", "ASSET_CLASS")
         .agg(F.count("*").alias("POSITION_COUNT"),
              F.sum("MARKET_VALUE_BASE").alias("MARKET_VALUE_BASE"),
              F.sum("BOOK_COST_BASE").alias("BOOK_COST_BASE"),
              F.sum("UNREALISED_PNL_BASE").alias("UNREALISED_PNL_BASE"),
              F.sum("ACCRUED_INCOME_BASE").alias("ACCRUED_INCOME_BASE"),
              F.sum("MARKET_VALUE_GBP").alias("MARKET_VALUE_GBP")))
    return (g.withColumn("ACCOUNT_MARKET_VALUE_BASE", F.sum("MARKET_VALUE_BASE").over(acct))
             .withColumn("WEIGHT_PCT", F.round(100 * F.col("MARKET_VALUE_BASE") / F.col("ACCOUNT_MARKET_VALUE_BASE"), 4))
             .withColumn("ACCOUNT_WEIGHT_TOTAL_PCT", F.sum("WEIGHT_PCT").over(acct)))


# ---------------------------------------------------------------- performance analytics: exposures

EXPOSURE_DIMENSIONS = ["ASSET_CLASS", "ASSET_CURRENCY", "LISTING_COUNTRY", "EXPOSURE_COUNTRY", "SP_RATING_BUCKET"]


@dp.materialized_view(
    name=f"{GOLD}.portfolio_exposure",
    comment="Performance Analytics: exposure by dimension (asset class, currency, listing country, country of "
            "exposure, rating bucket) per valuation date. SCOPE = ACCOUNT (base ccy and GBP) or FIRM (GBP only).",
    table_properties=PROPS,
)
def portfolio_exposure():
    f = spark.read.table(f"{GOLD}.fct_position")
    parts = []
    for d in EXPOSURE_DIMENSIONS:
        b = F.coalesce(F.col(d).cast("string"), F.lit("(unknown)")).alias("BUCKET")
        acc = (f.groupBy("VALUATION_DATE", "IS_LATEST_DATE", "CLIENT_ACCOUNT_CODE", "BASE_CURRENCY", b)
               .agg(F.sum("MARKET_VALUE_BASE").alias("MARKET_VALUE_BASE"),
                    F.sum("MARKET_VALUE_GBP").alias("MARKET_VALUE_GBP"), F.count("*").alias("POSITION_COUNT"))
               .withColumn("SCOPE", F.lit("ACCOUNT")).withColumn("DIMENSION", F.lit(d)))
        firm = (f.groupBy("VALUATION_DATE", "IS_LATEST_DATE", b)
                .agg(F.sum("MARKET_VALUE_GBP").alias("MARKET_VALUE_GBP"), F.count("*").alias("POSITION_COUNT"))
                .withColumn("CLIENT_ACCOUNT_CODE", F.lit("ALL")).withColumn("BASE_CURRENCY", F.lit(None).cast("string"))
                .withColumn("MARKET_VALUE_BASE", F.lit(None).cast("decimal(38,6)"))
                .withColumn("SCOPE", F.lit("FIRM")).withColumn("DIMENSION", F.lit(d)))
        parts += [acc, firm.select(*acc.columns)]
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    w = Window.partitionBy("SCOPE", "VALUATION_DATE", "CLIENT_ACCOUNT_CODE", "DIMENSION")
    return out.withColumn("WEIGHT_PCT", F.round(100 * F.col("MARKET_VALUE_GBP") / F.sum("MARKET_VALUE_GBP").over(w), 4))


@dp.materialized_view(
    name=f"{GOLD}.issuer_concentration",
    comment="Issuer concentration across all accounts per valuation date (non-cash, GBP), with S&P rating, "
            "number of accounts holding it and rank. Issuer comes from the security master, which was unavailable "
            "before unification.",
    table_properties=PROPS,
)
def issuer_concentration():
    f = spark.read.table(f"{GOLD}.fct_position").filter("NOT IS_CASH")
    g = (f.groupBy("VALUATION_DATE", "IS_LATEST_DATE",
                   F.coalesce("ISSUER_NAME", F.lit("(no security master record)")).alias("ISSUER_NAME"))
         .agg(F.sum("MARKET_VALUE_GBP").alias("MARKET_VALUE_GBP"),
              F.countDistinct("CLIENT_ACCOUNT_CODE").alias("ACCOUNTS_HOLDING"),
              F.countDistinct("NT_SECURITY_CODE").alias("SECURITIES"),
              F.max("SP_RATING").alias("SP_RATING"),
              F.max("SP_RATING_BUCKET").alias("SP_RATING_BUCKET"),
              F.max(F.col("IS_CROSS_DOMICILE").cast("int")).cast("boolean").alias("ANY_CROSS_DOMICILE")))
    d = Window.partitionBy("VALUATION_DATE")
    return (g.withColumn("WEIGHT_PCT", F.round(100 * F.col("MARKET_VALUE_GBP") / F.sum("MARKET_VALUE_GBP").over(d), 4))
             .withColumn("RANK", F.dense_rank().over(d.orderBy(F.desc("MARKET_VALUE_GBP")))))


@dp.materialized_view(
    name=f"{GOLD}.fund_benchmark_weights",
    comment="Fund vs benchmark end weights (region, sector, country) with active weight, from the performance reports.",
    table_properties=PROPS,
)
def fund_benchmark_weights():
    return (spark.read.table(f"{SILVER}.performance_weights").filter("NOT IS_TOTAL")
            .select("FUND_NAME", "AS_OF_DATE", "PERIOD", "CURRENCY", F.col("REPORT").alias("DIMENSION"),
                    F.col("BUCKET_NAME").alias("BUCKET"), "PRODUCT_WEIGHT_PCT", "BENCHMARK_WEIGHT_PCT",
                    F.col("RELATIVE_WEIGHT_PCT").alias("ACTIVE_WEIGHT_PCT")))


# ---------------------------------------------------------------- data trust


@dp.materialized_view(
    name=f"{GOLD}.daily_data_coverage",
    comment="Data trust KPIs per valuation date: accounts and positions delivered, reference-data coverage, ratings "
            "coverage, DQ warning rate and GBP conversion coverage.",
    table_properties=PROPS,
)
def daily_data_coverage():
    f = spark.read.table(f"{GOLD}.fct_position")
    nc = F.col("IS_CASH") == F.lit(False)
    pct = lambda num, den: F.round(100 * num / den, 2)
    return (f.groupBy("VALUATION_DATE", "IS_LATEST_DATE")
            .agg(F.countDistinct("CLIENT_ACCOUNT_CODE").alias("ACCOUNTS"),
                 F.count("*").alias("POSITIONS"),
                 F.sum(nc.cast("int")).alias("SECURITY_POSITIONS"),
                 F.sum((nc & F.col("SECMASTER_MATCHED")).cast("int")).alias("_SM"),
                 F.sum((nc & (F.col("SP_RATING_BUCKET") != "NR")).cast("int")).alias("_RATED"),
                 F.sum((F.size("DQ_WARNINGS") > 0).cast("int")).alias("POSITIONS_WITH_DQ_WARNINGS"),
                 F.sum(F.col("MARKET_VALUE_GBP").isNotNull().cast("int")).alias("_GBP"),
                 F.sum("MARKET_VALUE_GBP").alias("MARKET_VALUE_GBP"))
            .withColumn("SECMASTER_COVERAGE_PCT", pct(F.col("_SM"), F.col("SECURITY_POSITIONS")))
            .withColumn("RATING_COVERAGE_PCT", pct(F.col("_RATED"), F.col("SECURITY_POSITIONS")))
            .withColumn("DQ_WARNING_RATE_PCT", pct(F.col("POSITIONS_WITH_DQ_WARNINGS"), F.col("POSITIONS")))
            .withColumn("GBP_CONVERSION_COVERAGE_PCT", pct(F.col("_GBP"), F.col("POSITIONS")))
            .drop("_SM", "_RATED", "_GBP"))


# ---------------------------------------------------------------- end-to-end reconciliation


@dp.materialized_view(
    name=f"{GOV}.pipeline_reconciliation",
    comment="End-to-end control: positions row counts and base market value tie out vendor -> Bronze -> Silver -> "
            "Gold per valuation date. Any non-zero difference is a break.",
    table_properties={"quality": "governance"},
)
@dp.expect("silver_ties_to_bronze", "SILVER_ROWS + QUARANTINED_ROWS = BRONZE_ROWS")
@dp.expect("gold_ties_to_silver", "GOLD_ROWS = SILVER_ROWS AND GOLD_MV_BASE = SILVER_MV_BASE")
def pipeline_reconciliation():
    bronze = (spark.read.table("northern_trust_positions")
              .groupBy(F.expr("try_to_date(VALUATION_DATE, 'M/d/yyyy')").alias("VALUATION_DATE"))
              .agg(F.count("*").alias("BRONZE_ROWS")))
    silver = spark.read.table(f"{SILVER}.positions").groupBy("VALUATION_DATE").agg(
        F.count("*").alias("SILVER_ROWS"), F.sum("BASE_MARKET_VALUE").alias("SILVER_MV_BASE"))
    quar = spark.read.table(f"{SILVER}.positions_quarantine").groupBy("VALUATION_DATE").agg(
        F.count("*").alias("QUARANTINED_ROWS"))
    gold = spark.read.table(f"{GOLD}.fct_position").groupBy("VALUATION_DATE").agg(
        F.count("*").alias("GOLD_ROWS"), F.sum("MARKET_VALUE_BASE").alias("GOLD_MV_BASE"))
    return (bronze.join(silver, "VALUATION_DATE", "full").join(quar, "VALUATION_DATE", "left")
            .join(gold, "VALUATION_DATE", "full")
            .fillna(0, ["BRONZE_ROWS", "SILVER_ROWS", "QUARANTINED_ROWS", "GOLD_ROWS"])
            .withColumn("STATUS", F.when((F.col("SILVER_ROWS") + F.col("QUARANTINED_ROWS") == F.col("BRONZE_ROWS"))
                                         & (F.col("GOLD_ROWS") == F.col("SILVER_ROWS"))
                                         & (F.col("GOLD_MV_BASE") == F.col("SILVER_MV_BASE")), "TIED").otherwise("BREAK")))
