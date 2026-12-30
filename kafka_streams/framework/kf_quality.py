"""
Data quality for the framework: the valid-record condition and the discard
reason for the shared DLQ (deserialization_failed or failed expectations).
"""

from pyspark.sql import functions as F


def valid_condition(entity: dict):
    """Valid-record condition: successful deserialization + all expectations."""
    valid = F.col("payload").isNotNull()
    for predicate in (entity.get("expectations") or {}).values():
        valid = valid & F.expr(f"({predicate})")
    return valid


def dlq_reason(entity: dict):
    """reason column of the DLQ: deserialization_failed or the names of the failed expectations."""
    reason = F.when(F.col("payload").isNull(), F.lit("deserialization_failed"))
    expectations = entity.get("expectations") or {}
    if expectations:
        failed_names = F.concat_ws(
            ",",
            *[
                F.when(~F.expr(f"({predicate})"), F.lit(name))
                for name, predicate in expectations.items()
            ],
        )
        reason = reason.when(F.col("payload").isNotNull(), failed_names)
    return reason.otherwise(F.lit("unknown"))
