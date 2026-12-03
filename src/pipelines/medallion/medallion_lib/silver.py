"""Shared Silver helpers: typing with cast-failure capture, issuer name keys, S&P rating buckets,
and the publish-with-quarantine pattern."""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

AMOUNT = "DECIMAL(28,6)"   # monetary amounts and quantities
RATE = "DECIMAL(28,12)"    # prices, FX rates, factors, coupons, weights


def typed(df: DataFrame, spec: list[tuple[str, str, str]], keep: list[str] | None = None) -> DataFrame:
    """spec: (target_column, raw_column, type) where type is a SQL type, 'date:<pattern>', 'trim' or 'upper'.
    Records any raw value that failed to convert in _CAST_FAILURES (array of target column names)."""
    cols, failures = [], []
    for out, raw, kind in spec:
        src = F.col(raw)
        if kind.startswith("date:"):
            val = F.expr(f"try_to_date(`{raw}`, '{kind[5:]}')")
        elif kind == "trim":
            val = F.nullif(F.trim(src), F.lit(""))
        elif kind == "upper":
            val = F.nullif(F.upper(F.trim(src)), F.lit(""))
        else:
            val = F.expr(f"try_cast(`{raw}` AS {kind})")
        cols.append(val.alias(out))
        if kind not in ("trim", "upper"):
            failures.append(F.when(src.isNotNull() & val.isNull(), F.lit(out)))
    keep_cols = [F.col(c) for c in (keep or [])]
    fails = F.filter(F.array(*failures), lambda x: x.isNotNull()) if failures else F.array().cast("array<string>")
    return df.select(*cols, *keep_cols, fails.alias("_CAST_FAILURES"))


def issuer_key(c: Column) -> Column:
    """Normalised issuer name for cross-vendor matching: drop branch suffix ('/Cayman Islands'), harmonise common
    legal/abbreviation variants, strip punctuation and spaces."""
    s = F.upper(F.regexp_replace(c, "/.*$", ""))
    for long, short in [("INTERNATIONAL", "INTL"), ("BANK", "BK"), ("CORPORATION", "CORP"), ("COMPANY", "CO"),
                        ("LIMITED", "LTD"), ("HOLDINGS", "HLDGS"), ("INCORPORATED", "INC"), ("GROUP", "GRP")]:
        s = F.regexp_replace(s, rf"\b{long}\b", short)
    return F.regexp_replace(s, "[^A-Z0-9]", "")


IG = ["AAA", "AA+", "AA", "AA-", "A+", "A", "A-", "BBB+", "BBB", "BBB-"]
SIG = ["BB+", "BB", "BB-", "B+", "B", "B-", "CCC+", "CCC", "CCC-", "CC", "C"]
DEFAULTED = ["SD", "D"]


def rating_bucket(rating: Column) -> Column:
    return (
        F.when(rating.isNull() | (rating == "NR"), "NR")
        .when(rating.isin(IG), "IG")
        .when(rating.isin(SIG), "SIG")
        .when(rating.isin(DEFAULTED), "DEFAULT")
        .otherwise("UNKNOWN")
    )


def publish_with_quarantine(dp, spark, typed_view: str, target: str, comment: str, drop: list[str] | None = None):
    """Defines <target> (rows passing every ERROR rule) and <target>_quarantine (the rest, with failed rule ids)."""
    drop = drop or []

    @dp.materialized_view(name=target, comment=comment, table_properties={"quality": "silver"})
    def _valid():
        return spark.read.table(typed_view).filter("_DQ_STATUS <> 'QUARANTINED'").drop(*drop)

    @dp.materialized_view(
        name=f"{target}_quarantine",
        comment=f"Quarantine for {target.split('.')[-1]}: rows that failed at least one ERROR rule "
                f"(see _DQ_ERRORS). Stewards remediate at source. Never silently dropped.",
        table_properties={"quality": "quarantine"},
    )
    def _quarantine():
        return spark.read.table(typed_view).filter("_DQ_STATUS = 'QUARANTINED'")
