"""
Entrypoint of the metadata-driven ingestion framework: Kafka (Aiven, Avro +
Schema Registry) -> Lakehouse. This file is the main library of each domain
pipeline and ONLY ORCHESTRATES; the logic lives in cohesive modules (same
folder):

  kf_config.py      Pipeline parameters, YAML loading, environment suffix and
                    fault-tolerant entity validation.
  kf_connection.py  Adapter for the external Kafka ecosystem: UC secrets /
                    classic scopes / literals, Kafka options (SASL_SSL + PLAIN)
                    and Schema Registry options, registry REST client.
  kf_source.py      Topic read (streaming) and enriched source with Avro
                    deserialization (from_avro, PERMISSIVE mode).
  kf_quality.py     Valid-record condition and DLQ reason.
  kf_runtime.py     Registry of the pipeline sessions (spark / dbutils),
                    injected by SDP only into the main source file.

The framework contains no paths or parameters of any specific project: any
domain ETL pipeline reuses it as-is and is configured through pipeline
parameters (Settings -> Configuration):

  framework.connection_file  -> path to kafka_connection_<environment>.yaml
                                (Kafka connection, Schema Registry and framework.dlq_table)
  framework.entities_dir     -> folder with the domain's entity YAMLs
                                (its name defines the domain)
  framework.environment      -> optional environment suffix (dev | uat | prod), injected
                                by the bundle (${bundle.target}) or the pipeline
                                configuration; it is suffixed to the catalog of each
                                bronze_table and the DLQ when the name is qualified:
                                bronze.sch.t -> bronze_dev.sch.t. Empty = no suffix.

With that, the pipeline automatically generates:
  - One bronze streaming table per entity (bronze_table from the YAML, qualified
    catalog.schema.table names supported): deserialized payload + value_binary + Kafka metadata.
  - The shared DLQ (framework.dlq_table + environment suffix): a Delta table created
    manually per environment; the pipelines only insert via a Delta sink, with domain_name
    for per-domain triage.

Recipe for a new domain (new ETL pipeline):
  1. Create data_flows/bronze/dominios/<domain>/ with one YAML per entity (entity,
     topic, schema_subject, bronze_table; options and expectations optional).
  2. Add the framework/ libraries to the pipeline (kafka_ingest.py plus the
     kf_*.py modules, all from the same folder so they can import each other).
  3. Configure framework.connection_file, framework.entities_dir and (optional)
     framework.environment, and launch.

Fault tolerance: an entity with a malformed YAML, invalid fields or a subject
missing from the Schema Registry is skipped with a warning; the other entities
(and the DLQ) keep working. The only global requirement is a valid connection YAML.
"""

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
# bronze_table and the DLQ when the name is qualified (bronze.s.t -> bronze_<env>.s.t).
# Injected from the pipeline configuration or from the bundle target
# (framework.environment: ${bundle.target}); absent or empty = no suffix.
ENV_SUFFIX = spark.conf.get("framework.environment", "")

_LOGGER = logging.getLogger(f"kafka_ingest_framework.{DOMAIN}")

# Local Delta sink to the environment's SHARED DLQ: a Delta table created
# manually (bronze_dev / bronze_uat / bronze_prod.sch_stream_app_banca.kafka_dlq,
# per framework.dlq_table + framework.environment). The pipelines do NOT own
# the table: they only insert with append_flow.
# Schema: domain_name, topic_name, key_string, value_binary (base64), partition,
# offset, kafka_timestamp, reason, _ingested_at.
_DLQ_SINK_NAME = "kafka_dlq_sink"


# ----------------------------------------------------------------------------
# Dynamic dataset registration per entity
# ----------------------------------------------------------------------------
def register_entity(conn: dict, entity: dict) -> None:
    """Registers the entity's bronze streaming table and its flow to the shared DLQ."""
    entity_name = entity["entity"]
    topic = entity["topic"]
    bronze_table = apply_env(entity.get("bronze_table", f"bronze_{entity_name}"), ENV_SUFFIX)

    @dp.table(
        name=bronze_table,
        comment=(
            f"Bronze for entity {entity_name}: Avro message deserialized (payload) "
            f"and binary message as string (value_binary) from topic {topic}."
        ),
    )
    def bronze_entity() -> DataFrame:
        return (
            enriched_source(conn, entity)
            .filter(valid_condition(entity))
            .select(F.col("*"), F.current_timestamp().alias("_ingested_at"))
        )

    @dp.append_flow(
        target=_DLQ_SINK_NAME,
        name=f"dlq_{entity_name}",
        comment=(
            f"Discarded records from topic {topic} (deserialization or expectations), "
            f"inserted into the environment's shared DLQ."
        ),
    )
    def dlq_entity() -> DataFrame:
        return (
            enriched_source(conn, entity)
            .filter(~valid_condition(entity))
            .select(
                F.lit(DOMAIN).alias("domain_name"),
                F.lit(topic).alias("topic_name"),
                F.col("key_string"),
                F.col("value_binary"),
                F.col("partition"),
                F.col("offset"),
                F.col("kafka_timestamp"),
                dlq_reason(entity).alias("reason"),
                F.current_timestamp().alias("_ingested_at"),
            )
        )


# ----------------------------------------------------------------------------
# Graph generation from the metadata
# ----------------------------------------------------------------------------
_connection = load_yaml(CONNECTION_FILE)

# Target table of the SHARED DLQ: configured in kafka_connection.yaml
# (framework.dlq_table), qualified catalog.schema.table name; the environment
# suffix (framework.environment) is applied to the catalog. The table is
# created manually per environment; the pipelines only insert (Delta sink).
_DLQ_TEMPLATE = (_connection.get("framework") or {}).get(
    "dlq_table", "bronze.sch_stream_app_banca.kafka_dlq"
)
_DLQ_TARGET = apply_env(_DLQ_TEMPLATE, ENV_SUFFIX)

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
