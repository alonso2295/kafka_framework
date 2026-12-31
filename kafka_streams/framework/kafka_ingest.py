"""Entrypoint of the metadata-driven Kafka -> Lakehouse ingestion framework:
orchestration and dynamic dataset registration only; all logic lives in the
kf_* modules. See ../../README.md (repository root) for the full framework documentation."""

import logging
import os

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.dataframe import DataFrame

import kf_runtime
from kf_config import collect_valid_entities, load_yaml, pipeline_param, resolve_dlq
from kf_quality import dlq_reason, valid_condition
from kf_source import enriched_source

# ----------------------------------------------------------------------------
# Pipeline runtime: spark and dbutils are injected ONLY into this source file;
# the kf_* modules access the sessions through kf_runtime.
# ----------------------------------------------------------------------------
kf_runtime.init(spark, dbutils)

# ----------------------------------------------------------------------------
# Pipeline parameters and domain constants
# ----------------------------------------------------------------------------
CONNECTION_FILE = pipeline_param("framework.connection_file")
ENTITIES_DIR = pipeline_param("framework.entities_dir")
DOMAIN = os.path.basename(ENTITIES_DIR.rstrip("/"))
ENTITIES_GLOB = f"{ENTITIES_DIR}/*.yaml"

_LOGGER = logging.getLogger(f"kafka_ingest_framework.{DOMAIN}")

# The DOMAIN's DLQ (technical failures only): ONE streaming table per domain
# (isolation of commit traffic, purge/replay and governance at scale), OWNED
# by this pipeline — created empty right here; each entity's dlq_<entity>
# append flow writes its poison pills into it. No manual per-environment
# prerequisite: the table is born on the pipeline's first update.
# Schema: domain_name, topic_name, key_string, value_binary (BINARY — the
# original Avro bytes, lossless wire format, for triage and replay), partition,
# offset, kafka_timestamp, reason (always deserialization_failed), _ingested_at.


# ----------------------------------------------------------------------------
# Dynamic dataset registration per entity
# ----------------------------------------------------------------------------
def register_entity(conn: dict, entity: dict, tables: dict) -> None:
    """Registers the entity's raw staging table (the SINGLE Kafka reader), its
    bronze streaming table (derived from raw: every deserializable record,
    WITHOUT value_binary — the wire bytes live only in raw) and its flow to
    the domain's DLQ (poison pills only — records whose payload
    could not be deserialized; also derived from raw). 'tables' carries the
    EFFECTIVE names composed and collision-checked by validate_entity:
    registration and validation share the exact same names."""
    entity_name = entity["entity"]
    topic = entity["topic"]
    bronze_table = tables["bronze"]
    raw_table = tables["raw"]

    # RAW: every message from the topic — deserialized payload, raw message
    # bytes (BINARY), Kafka metadata — materialized ONCE. The topic is consumed
    # here and only here.
    @dp.table(
        name=raw_table,
        comment=(
            f"Raw staging for entity {entity_name}: every message from topic {topic} "
            "(deserialized payload, raw message bytes as BINARY, Kafka metadata, "
            "_ingested_at). Internal to the framework: consumers read the bronze table."
        ),
    )
    def raw_entity() -> DataFrame:
        return enriched_source(conn, entity).select(
            F.col("*"), F.current_timestamp().alias("_ingested_at")
        )

    # BRONZE: every deserializable record, derived from raw (no second Kafka
    # reader). value_binary is EXCLUDED: the wire bytes already live in raw
    # (the single source of fidelity — replay/triage read raw) and payload IS
    # their deserialized content. Kafka metadata stays for traceability: the
    # original bytes of a valid record are always recoverable by joining raw
    # on topic/partition/offset. Business quality rules are NOT evaluated
    # here — silver's job.
    @dp.table(
        name=bronze_table,
        comment=(
            f"Bronze for entity {entity_name}: successfully deserialized records "
            f"from topic {topic} (deserialized payload + Kafka metadata, NO "
            f"value_binary — the wire bytes live only in {raw_table}), "
            f"filtered from {raw_table}."
        ),
    )
    def bronze_entity() -> DataFrame:
        return (
            spark.readStream.table(raw_table)
            .filter(valid_condition())
            # Bronze's EXPLICIT contract: payload + Kafka metadata. value_binary
            # is deliberately NOT selected — the wire bytes live only in raw.
            # New raw columns do NOT drift into bronze: they are added here on
            # purpose (one line) when the bronze contract should grow.
            .select(
                "payload",
                "key_string",
                "topic",
                "partition",
                "offset",
                "kafka_timestamp",
                "_ingested_at",  # arrival time, kept from raw
            )
        )

    # DLQ: poison pills only (records that failed deserialization — kf_source
    # normalizes PERMISSIVE's all-NULL-fields struct to a NULL payload, so a
    # poison pill is a record with payload IS NULL), also derived from raw —
    # technical failures, NOT business rules (silver's job). value_binary
    # carries the original wire-format bytes: each DLQ row keeps the message
    # for triage and replay.
    @dp.append_flow(
        target=_DLQ_TABLE,
        name=f"dlq_{entity_name}",
        comment=(
            f"Records from topic {topic} that failed deserialization (poison "
            "pills), inserted into the domain's DLQ with their original "
            "bytes (BINARY)."
        ),
    )
    def dlq_entity() -> DataFrame:
        return (
            spark.readStream.table(raw_table)
            .filter(~valid_condition())
            .select(
                F.lit(DOMAIN).alias("domain_name"),
                F.lit(topic).alias("topic_name"),
                F.col("key_string"),
                # value_binary (BINARY) IS the original message: a poison
                # pill has no deserialized content (from_avro PERMISSIVE emits
                # an all-NULL-fields struct, never SQL NULL — kf_source
                # normalizes it to a NULL payload), so there is no payload to
                # store — replay recovers the record from the raw bytes.
                F.col("value_binary"),
                F.col("partition"),
                F.col("offset"),
                F.col("kafka_timestamp"),
                dlq_reason().alias("reason"),
                F.col("_ingested_at"),
            )
        )


# ----------------------------------------------------------------------------
# Graph generation from the metadata
# ----------------------------------------------------------------------------
_connection = load_yaml(CONNECTION_FILE)

# Effective 3-part name of the domain's DLQ, from the lakehouse block
# (e.g. bronze_dev.sch_stream_app_bank.kafka_dlq_payments).
_DLQ_TABLE = resolve_dlq(_connection, DOMAIN)

_VALID_ENTITIES = collect_valid_entities(_connection, ENTITIES_GLOB, _LOGGER)
if not _VALID_ENTITIES:
    raise RuntimeError(
        f"Framework: domain '{DOMAIN}' has no valid entities in {ENTITIES_DIR}. "
        "Check the warnings in the pipeline log."
    )

# The domain's DLQ: empty streaming table owned by this pipeline (3-part
# name from the lakehouse block: e.g. bronze_dev.sch_stream_app_bank.
# kafka_dlq_payments). The dlq_<entity> flows registered above append into
# it; table and flows are created idempotently on every update.
dp.create_streaming_table(
    name=_DLQ_TABLE,
    schema=(
        "domain_name STRING, topic_name STRING, key_string STRING, "
        "value_binary BINARY, partition INT, offset BIGINT, "
        "kafka_timestamp TIMESTAMP, reason STRING, _ingested_at TIMESTAMP"
    ),
    comment=(
        f"DLQ of the '{DOMAIN}' domain (created by this pipeline): records "
        "from the domain's topics that failed deserialization (poison "
        "pills), stored with the original message bytes as BINARY "
        "(value_binary) for triage and replay. reason is always "
        "deserialization_failed: business quality rules belong to the silver layer."
    ),
)

# Phase 2: register the valid entities (dataset definitions stay outside any
# try/except; validation happens in pure functions). Each entry carries the
# entity metadata plus its effective table names.
for _entity, _tables in _VALID_ENTITIES:
    register_entity(_connection, _entity, _tables)
