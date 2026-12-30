"""
Calidad de datos del framework: condición de registro válido y razón (reason) de
descarte hacia la DLQ compartida (deserialization_failed o expectativas fallidas).
"""

from pyspark.sql import functions as F


def valid_condition(entity: dict):
    """Condición de registro válido: deserialización exitosa + todas las expectativas."""
    valid = F.col("payload").isNotNull()
    for predicate in (entity.get("expectations") or {}).values():
        valid = valid & F.expr(f"({predicate})")
    return valid


def dlq_reason(entity: dict):
    """Columna reason de la DLQ: deserialization_failed o nombres de expectativas fallidas."""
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
