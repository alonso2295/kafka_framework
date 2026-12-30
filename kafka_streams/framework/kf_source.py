"""Streaming Kafka source: topic read and Avro deserialization against the
Schema Registry (PERMISSIVE mode). See README.md for the full framework documentation."""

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
    """Enriched source: deserialized payload (Avro/Schema Registry) + the binary message
    as base64 (lossless: the original Avro bytes can be recovered for replay/reprocessing)
    + Kafka metadata. Corrupt messages are left with a NULL payload (PERMISSIVE mode)."""
    return (
        read_topic(conn, entity)
        .select(
            from_avro(
                data=F.col("value"),
                subject=entity.get("schema_subject", f'{entity["topic"]}-value'),
                schemaRegistryAddress=conn["schema_registry"]["url"],
                options=schema_registry_options(conn),
            ).alias("payload"),
            F.col("key").cast("string").alias("key_string"),
            F.base64(F.col("value")).alias("value_binary"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
    )
