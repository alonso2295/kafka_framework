"""Entrypoint of the metadata-driven Kafka -> Lakehouse ingestion framework:
orchestration and dynamic dataset registration only; all logic lives in the
kf_* modules. See README.md for the full framework documentation."""

import logging
import os

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.dataframe import DataFrame

import kf_runtime
from kf_config import apply_env, collect_valid_entities, load_yaml, pipeline_param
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

# Optional environment (dev | uat | prod): suffixed to the catalog of each
# bronze_table / raw_table override from the SHARED entity YAMLs when the name
# is qualified (bronze.s.t -> bronze_<env>.s.t). The per-environment connection
# YAML already carries final values (raw_schema, dlq_table, secret_catalog).
# Injected from the pipeline configuration or from the bundle target
# (framework.environment: ${bundle.target}); absent or empty = no suffix.
ENV_SUFFIX = spark.conf.get("framework.environment", "")

_LOGGER = logging.getLogger(f"kafka_ingest_framework.{DOMAIN}")

# Local Delta sink to the environment's SHARED DLQ: a Delta table created
# manually per environment (bronze_dev / bronze_uat / bronze_prod
# .sch_stream_app_banca.kafka_dlq, per framework.dlq_table — a FINAL value in
# the per-environment connection YAML). The pipelines do NOT own the table:
# they only insert with append_flow.
# Schema: domain_name, topic_name, key_string, value_binary (base64), payload
# (VARIANT — the original message for triage and replay), partition, offset,
# kafka_timestamp, reason (always deserialization_failed), _ingested_at.
_DLQ_SINK_NAME = "kafka_dlq_sink"


# ----------------------------------------------------------------------------
# Dynamic dataset registration per entity
# ----------------------------------------------------------------------------
def register_entity(conn: dict, entity: dict) -> None:
    """Registers the entity's raw staging table (the SINGLE Kafka reader), its
    bronze streaming table (derived from raw: every deserializable record)
    and its flow to the shared DLQ (poison pills only — records whose payload
    could not be deserialized; also derived from raw)."""
    entity_name = entity["entity"]
    topic = entity["topic"]
    bronze_table = apply_env(entity.get("bronze_table", f"bronze_{entity_name}"), ENV_SUFFIX)
    # Default: raw schema (already env-suffixed) + entity name. An explicit
    # raw_table override in the YAML is a TEMPLATE like bronze_table: apply_env
    # suffixes its catalog exactly once (never both — no double suffix).
    raw_table = (
        apply_env(entity["raw_table"], ENV_SUFFIX)
        if "raw_table" in entity
        else f"{_RAW_SCHEMA}.{entity_name}"
    )

    # RAW: every message from the topic — deserialized payload, base64 bytes,
    # Kafka metadata — materialized ONCE. The topic is consumed here and only here.
    @dp.table(
        name=raw_table,
        comment=(
            f"Raw staging for entity {entity_name}: every message from topic {topic} "
            "(deserialized payload, binary message as base64, Kafka metadata, "
            "_ingested_at). Internal to the framework: consumers read the bronze table."
        ),
    )
    def raw_entity() -> DataFrame:
        return enriched_source(conn, entity).select(
            F.col("*"), F.current_timestamp().alias("_ingested_at")
        )

    # BRONZE: every deserializable record, derived from raw (no second Kafka
    # reader). Business quality rules are NOT evaluated here — silver's job.
    @dp.table(
        name=bronze_table,
        comment=(
            f"Bronze for entity {entity_name}: successfully deserialized records "
            f"from topic {topic} (deserialized payload, binary message as "
            f"base64, Kafka metadata), filtered from {raw_table}."
        ),
    )
    def bronze_entity() -> DataFrame:
        return (
            spark.readStream.table(raw_table)
            .filter(valid_condition())
            .select(F.col("*"))  # keeps raw's _ingested_at (arrival time)
        )

    # DLQ: poison pills only (records whose payload could not be deserialized),
    # also derived from raw — technical failures, NOT business rules (silver's
    # job). payload goes in as VARIANT so each DLQ row carries the original
    # message for triage and replay.
    @dp.append_flow(
        target=_DLQ_SINK_NAME,
        name=f"dlq_{entity_name}",
        comment=(
            f"Records from topic {topic} that failed deserialization (poison "
            "pills), inserted into the environment's shared DLQ together "
            "with their payload."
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
                F.col("value_binary"),
                # to_json + cast: STRUCT->VARIANT direct cast is not supported
                # in the pipeline runtime; the STRING->VARIANT cast parses the JSON.
                F.to_json(F.col("payload")).cast("variant").alias("payload"),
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

# Target table of the environment's SHARED DLQ: configured in the
# PER-ENVIRONMENT kafka_connection_<env>.yaml (framework.dlq_table) as the
# FINAL table name — exactly like raw_schema and secret_catalog: NO
# environment suffix is applied. The table is created manually per
# environment; the pipelines only insert (Delta sink).
_DEFAULT_DLQ_CATALOG = f"bronze_{ENV_SUFFIX}" if ENV_SUFFIX else "bronze"
_DLQ_TARGET = (_connection.get("framework") or {}).get(
    "dlq_table", f"{_DEFAULT_DLQ_CATALOG}.sch_stream_app_banca.kafka_dlq"
)

# Raw staging schema — SEPARATE schema from the bronze consumption layer, so
# governance/grants and lifecycle stay decoupled. The connection YAML is PER
# ENVIRONMENT, so framework.raw_schema holds the FINAL schema name
# (bronze_dev.sch_stream_app_banca_raw in dev) — exactly like secret_catalog:
# NO environment suffix is applied here. Suffixing only applies to the shared
# entity YAMLs (bronze_table / raw_table overrides). Default: the shared
# convention, suffixed for convenience when the key is omitted.
_DEFAULT_RAW_CATALOG = f"bronze_{ENV_SUFFIX}" if ENV_SUFFIX else "bronze"
_RAW_SCHEMA = (_connection.get("framework") or {}).get(
    "raw_schema", f"{_DEFAULT_RAW_CATALOG}.sch_stream_app_banca_raw"
)

_VALID_ENTITIES = collect_valid_entities(_connection, ENTITIES_GLOB, _LOGGER)
if not _VALID_ENTITIES:
    raise RuntimeError(
        f"Framework: domain '{DOMAIN}' has no valid entities in {ENTITIES_DIR}. "
        "Check the warnings in the pipeline log."
    )

# Delta sink to the environment's shared DLQ (manually created table; each
# pipeline declares its own local sink and inserts with append_flow).
dp.create_sink(
    name=_DLQ_SINK_NAME,
    format="delta",
    options={"tableName": _DLQ_TARGET},
)

# Phase 2: register the valid entities (dataset definitions stay outside any
# try/except; validation happens in pure functions).
for _entity in _VALID_ENTITIES:
    register_entity(_connection, _entity)
