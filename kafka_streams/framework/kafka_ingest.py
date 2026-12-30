"""
Entrypoint del framework de ingesta metadata-driven: Kafka (Aiven, Avro + Schema
Registry) -> Lakehouse. Este archivo es la librería principal de cada pipeline de
dominio y SOLO ORQUESTA; la lógica vive en módulos cohesivos (misma carpeta):

  kf_config.py      Parámetros del pipeline, carga de YAML, sufijo de ambiente y
                    validación de entidades (tolerante a fallos).
  kf_connection.py  Adaptador del ecosistema Kafka externo: secretos UC / scopes /
                    literales, opciones Kafka (SASL_SSL + PLAIN) y del Schema
                    Registry, cliente REST del registry.
  kf_source.py      Lectura del topic (streaming) y fuente enriquecida con
                    deserialización Avro (from_avro, modo PERMISSIVE).
  kf_quality.py     Condición de registro válido y reason de la DLQ.
  kf_runtime.py     Registro de las sesiones del pipeline (spark / dbutils),
                    inyectadas por SDP solo en el archivo fuente principal.

El framework no contiene rutas ni parámetros de un proyecto concreto: cualquier
pipeline ETL de dominio lo reutiliza tal cual y se configura con parámetros del
pipeline (Settings -> Configuration):

  framework.connection_file  -> ruta del kafka_connection_<ambiente>.yaml
                                (conexión Kafka, Schema Registry y framework.dlq_table)
  framework.entities_dir     -> carpeta con los YAML de entidades del dominio
                               (su nombre define el dominio)
  framework.environment     -> sufijo de ambiente opcional (dev | uat | prod), inyectado
                               por el bundle (${bundle.target}) o la configuración del
                               pipeline; se sufija al catálogo de cada bronze_table y de
                               la DLQ cuando el nombre está calificado:
                               bronze.sch.t -> bronze_dev.sch.t. Vacío = sin sufijo.

Con eso, el pipeline genera automáticamente:
  - Una streaming table bronze por entidad (bronze_table del YAML, admite nombre
    calificado catalog.schema.tabla): payload deserializado + value_binary + metadata Kafka.
  - La DLQ compartida (framework.dlq_table + sufijo de ambiente): tabla Delta creada
    manualmente por ambiente; los pipelines solo insertan vía sink Delta, con domain_name
    para el triage por dominio.

Receta para un nuevo dominio (pipeline ETL nuevo):
  1. Crear data_flows/bronze/dominios/<dominio>/ con un YAML por entidad (entity,
     topic, schema_subject, bronze_table; options y expectations opcionales).
  2. Añadir las 5 librerías del framework/ al pipeline (kafka_ingest.py y los
     4 módulos kf_*.py, todos de la misma carpeta para que se importen entre sí).
  3. Configurar framework.connection_file, framework.entities_dir y (opcional)
     framework.environment, y lanzar.

Tolerancia a fallos: una entidad con YAML malformado, campos inválidos o subject
inexistente en el Schema Registry se omite con advertencia; las demás entidades (y la DLQ)
siguen funcionando. El único requisito global es que el YAML de conexión sea válido.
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
# Runtime del pipeline: spark y dbutils se inyectan SOLO en este archivo
# fuente; los módulos kf_* acceden a las sesiones a través de kf_runtime.
# ----------------------------------------------------------------------------
kf_runtime.init(spark, dbutils)

# ----------------------------------------------------------------------------
# Parámetros del pipeline y constantes del dominio
# ----------------------------------------------------------------------------
CONNECTION_FILE = pipeline_param("framework.connection_file")
ENTITIES_DIR = pipeline_param("framework.entities_dir")
DOMAIN = os.path.basename(ENTITIES_DIR.rstrip("/"))
ENTITIES_GLOB = f"{ENTITIES_DIR}/*.yaml"

# Ambiente opcional (dev | uat | prod): se sufija al catálogo de cada bronze_table y de
# la DLQ cuando el nombre está calificado (bronze.s.t -> bronze_<env>.s.t). Se inyecta
# desde la configuración del pipeline o desde el target del bundle
# (framework.environment: ${bundle.target}); ausente o vacío = sin sufijo.
ENV_SUFFIX = spark.conf.get("framework.environment", "")

_LOGGER = logging.getLogger(f"kafka_ingest_framework.{DOMAIN}")

# Sink Delta local hacia la DLQ COMPARTIDA del ambiente: tabla Delta creada
# manualmente (bronze_dev / bronze_uat / bronze_prod.sch_stream_app_banca.kafka_dlq,
# según framework.dlq_table + framework.environment). Los pipelines NO son dueños
# de la tabla: solo insertan con append_flow.
# Schema: domain_name, topic_name, key_string, value_binary (base64), partition,
# offset, kafka_timestamp, reason, _ingested_at.
_DLQ_SINK_NAME = "kafka_dlq_sink"


# ----------------------------------------------------------------------------
# Registro dinámico de datasets por entidad
# ----------------------------------------------------------------------------
def register_entity(conn: dict, entity: dict) -> None:
    """Registra la streaming table bronze de la entidad y su flujo hacia la DLQ compartida."""
    entity_name = entity["entity"]
    topic = entity["topic"]
    bronze_table = apply_env(entity.get("bronze_table", f"bronze_{entity_name}"), ENV_SUFFIX)

    @dp.table(
        name=bronze_table,
        comment=(
            f"Bronze de la entidad {entity_name}: mensaje Avro deserializado (payload) "
            f"y mensaje binario en string (value_binary) del topic {topic}."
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
            f"Registros descartados del topic {topic} (deserialización o expectativas), "
            f"insertados en la DLQ compartida del ambiente."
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
# Generación del grafo a partir de la metadata
# ----------------------------------------------------------------------------
_connection = load_yaml(CONNECTION_FILE)

# Tabla destino de la DLQ COMPARTIDA: configurable en kafka_connection.yaml
# (framework.dlq_table), nombre calificado catalog.schema.tabla; el sufijo de
# ambiente (framework.environment) se aplica al catálogo. La tabla se crea
# manualmente por ambiente; los pipelines solo insertan (sink Delta).
_DLQ_TEMPLATE = (_connection.get("framework") or {}).get(
    "dlq_table", "bronze.sch_stream_app_banca.kafka_dlq"
)
_DLQ_TARGET = apply_env(_DLQ_TEMPLATE, ENV_SUFFIX)

_VALID_ENTITIES = collect_valid_entities(_connection, ENTITIES_GLOB, _LOGGER)
if not _VALID_ENTITIES:
    raise RuntimeError(
        f"Framework: el dominio '{DOMAIN}' no tiene entidades válidas en {ENTITIES_DIR}. "
        "Revise las advertencias del log del pipeline."
    )

# Sink Delta hacia la DLQ compartida del ambiente (tabla creada manualmente;
# cada pipeline declara su propio sink local e inserta con append_flow).
dp.create_sink(
    name=_DLQ_SINK_NAME,
    format="delta",
    options={"tableName": _DLQ_TARGET},
)

# Fase 2: registro de las entidades válidas (las definiciones de datasets quedan
# fuera de todo try/except; la validación ocurre en funciones puras).
for _entity in _VALID_ENTITIES:
    register_entity(_connection, _entity)
