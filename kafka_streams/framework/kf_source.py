"""Streaming Kafka source: topic read and Avro deserialization against the
Schema Registry (PERMISSIVE mode). See ../../README.md (repository root) for the full
framework documentation."""

from pyspark.sql import functions as F
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.avro.functions import from_avro

import kf_runtime
from kf_connection import kafka_options, schema_registry_options


def read_topic(conn: dict, entity: dict) -> DataFrame:
    """Reads the entity's topic as a stream: connection defaults + entity overrides."""
    options = dict(kafka_options(conn))
    options.update(conn["kafka"].get("defaults", {}) or {})
    options.update(entity.get("options", {}) or {})
    reader = kf_runtime.spark.readStream.format("kafka")
    for key, value in options.items():
        reader = reader.option(key, str(value))
    return reader.option("subscribe", entity["topic"]).load()


def enriched_source(conn: dict, entity: dict) -> DataFrame:
    """Enriched source: deserialized payload (Avro/Schema Registry) + the raw
    message bytes as BINARY (lossless wire format: the exact Avro bytes as
    consumed, directly usable for replay/reprocessing — no base64 layer)
    + Kafka metadata. Corrupt messages are normalized to a NULL payload:
    from_avro PERMISSIVE never emits SQL NULL — it emits a struct with EVERY
    field NULL — so the empty record is collapsed to SQL NULL right here (the
    single normalization point: downstream, payload IS NULL == poison pill)."""
    source = (
        read_topic(conn, entity)
        .select(
            from_avro(
                data=F.col("value"),
                subject=entity.get("schema_subject", f'{entity["topic"]}-value'),
                schemaRegistryAddress=conn["schema_registry"]["url"],
                options=schema_registry_options(conn),
            ).alias("payload"),
            F.col("key").cast("string").alias("key_string"),
            # The raw Kafka value, exactly as consumed (BINARY): the wire-format
            # Avro bytes — zero transformation, zero CPU, directly replayable.
            F.col("value").alias("value_binary"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
    )
    # PERMISSIVE normalization: a record that failed to deserialize comes out
    # as a struct with every field NULL (never SQL NULL); collapse it to SQL
    # NULL so that 'payload IS NULL' is the single poison-pill signal. A valid
    # record always keeps its struct (to_json is never '{}' for it: a record
    # with every field NULL is treated as empty = failed deserialization).
    return source.withColumn(
        "payload",
        F.when(F.to_json(F.col("payload")) != F.lit("{}"), F.col("payload")),
    )
