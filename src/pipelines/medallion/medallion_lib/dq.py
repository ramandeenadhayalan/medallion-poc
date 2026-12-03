"""Data quality rule registry: the code-first replacement for Informatica IDQ rule specs.

Each rule is declared once and used four ways:
  1. pipeline expectations, so pass/fail metrics land in the pipeline event log on every run;
  2. row-level tagging: every Silver row carries the rules it failed (_DQ_ERRORS / _DQ_WARNINGS);
  3. the quarantine split: rows failing any ERROR rule go to <entity>_quarantine instead of Silver;
  4. governance.dq_rules (the rule catalogue) and governance.dq_scorecard (pass rates per rule per run).

Severity:
  ERROR - the row is not fit for use and is quarantined (it stays visible for stewards to remediate);
  WARN  - the row is published, but the issue is measured and reported.
"""
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Rule:
    rule_id: str
    entity: str
    column: str
    dimension: str  # Completeness | Validity | Uniqueness | Consistency | Timeliness | Accuracy | Integrity
    severity: str  # ERROR | WARN
    expression: str  # SQL boolean, TRUE = pass. NULL counts as fail.
    description: str
    owner: str = "Data Office"


def _failed(rules: list[Rule]) -> Column:
    checks = [F.when(~F.coalesce(F.expr(r.expression), F.lit(False)), F.lit(r.rule_id)) for r in rules]
    if not checks:
        return F.array().cast("array<string>")
    return F.filter(F.array(*checks), lambda x: x.isNotNull())


def tag(df: DataFrame, rules: list[Rule]) -> DataFrame:
    """Adds _DQ_ERRORS / _DQ_WARNINGS (arrays of failed rule ids) and _DQ_STATUS."""
    errors = [r for r in rules if r.severity == "ERROR"]
    warns = [r for r in rules if r.severity == "WARN"]
    return (
        df.withColumn("_DQ_ERRORS", _failed(errors))
        .withColumn("_DQ_WARNINGS", _failed(warns))
        .withColumn(
            "_DQ_STATUS",
            F.when(F.size("_DQ_ERRORS") > 0, "QUARANTINED")
            .when(F.size("_DQ_WARNINGS") > 0, "PASSED_WITH_WARNINGS")
            .otherwise("PASSED"),
        )
    )


def expectations(rules: list[Rule]) -> dict[str, str]:
    """Warn-only expectations for event-log metrics. The quarantine split is done by tag()/filter, so rows are
    never silently dropped."""
    return {r.rule_id: f"coalesce({r.expression}, false)" for r in rules}
