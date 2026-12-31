"""Technical validity for the framework's bronze / DLQ split.
The DLQ stores ONLY records that could not be deserialized (poison pills);
business quality rules belong to the SILVER layer (see ../../README.md, repository root)."""

from pyspark.sql import functions as F


def valid_condition():
    """Technically valid record: its payload deserialized to actual content
    (kf_source normalizes from_avro PERMISSIVE's all-NULL-fields struct — the
    corrupt-message signal, since PERMISSIVE never emits SQL NULL — to a NULL
    payload, so a poison pill is simply a record with payload IS NULL).
    Business quality rules are NOT evaluated here — silver's responsibility."""
    return F.col("payload").isNotNull()


def dlq_reason():
    """reason of every DLQ row: the record failed to deserialize."""
    return F.lit("deserialization_failed")
