"""
Fuente de lectura Kafka del framework: topic como streaming + payload Avro
deserializado contra el Schema Registry (modo PERMISSIVE: los mensajes corruptos
quedan con payload NULL y se enrutan a la DLQ en vez de abortar el flujo).
"""

from pyspark.sql import functions as F
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.avro.functions import from_avro

import kf_runtime
from kf_connection import kafka_options, schema_registry_options


def read_topic(conn: dict, entity: dict) -> DataFrame:
    """Lee el topic de la entidad como streaming: defaults de conexión + overrides de entidad."""
    options = dict(kafka_options(conn))
    options.update(conn["kafka"].get("defaults", {}) or {})
    options.update(entity.get("options", {}) or {})
    reader = kf_runtime.spark.readStream.format("kafka")
    for key, value in options.items():
        reader = reader.option(key, str(value))
    return reader.option("subscribe", entity["topic"]).load()


def enriched_source(conn: dict, entity: dict) -> DataFrame:
    """Fuente enriquecida: payload deserializado (Avro/Schema Registry) + binario en string
    + metadata de Kafka. Los mensajes corruptos quedan con payload NULL (modo PERMISSIVE)."""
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
            F.col("value").cast("string").alias("value_binary"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
    )
