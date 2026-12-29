"""
Núcleo reutilizable de ingesta metadata-driven: Kafka (Aiven, Avro + Schema Registry) -> Lakehouse.

Este módulo es el único código del framework y NO contiene rutas ni parámetros de un
proyecto concreto: cualquier pipeline ETL de dominio lo reutiliza tal cual (referenciado
por ruta o copiado) y se configura con dos parámetros del pipeline (Settings -> Configuration):

  framework.connection_file  -> ruta del kafka_connection.yaml compartido
                                (conexión Kafka, Schema Registry y framework.dlq_table)
  framework.entities_dir     -> carpeta con los YAML de entidades del dominio
                               (su nombre define el dominio, p.ej. .../KAFKA_STREAMS/dominios/pagos)
  framework.environment     -> sufijo de ambiente opcional (dev | uat | prod), inyectado
                               por el bundle (${bundle.target}) o la configuración del
                               pipeline; se sufija al catálogo de cada bronze_table y de
                               la DLQ cuando el nombre está calificado:
                               bronze.sch.t -> bronze_dev.sch.t. Vacío = sin sufijo.

Con eso, el pipeline genera automáticamente:
  - Una streaming table bronze por entidad (bronze_table del YAML, admite nombre
    calificado catalog.schema.tabla): payload deserializado + value_binary + metadata Kafka.
  - La DLQ del dominio (framework.dlq_table; admite el marcador {domain}): registros
    descartados por fallas de deserialización (Avro) o expectativas fallidas, identificados
    por topic_name.

Receta para un nuevo dominio (pipeline ETL nuevo), en KAFKA_STREAMS:
  1. Crear KAFKA_STREAMS/<dominio>/ con un YAML por entidad (entity, topic,
     schema_subject, bronze_table; options y expectations opcionales).
  2. Crear el pipeline con framework/kafka_ingest.py como librería (por ruta).
  3. Configurar framework.connection_file (KAFKA_STREAMS/config/kafka_connection.yaml)
     y framework.entities_dir (KAFKA_STREAMS/<dominio>), y lanzar.

Tolerancia a fallos: una entidad con YAML malformado, campos inválidos o subject
inexistente en el Schema Registry se omite con advertencia; las demás entidades (y la DLQ)
siguen funcionando. El único requisito global es que kafka_connection.yaml sea válido.
"""

import glob
import logging
import os
import re

import requests
import yaml
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.avro.functions import from_avro

# ----------------------------------------------------------------------------
# Configuración del pipeline: hace el núcleo reutilizable entre proyectos
# ----------------------------------------------------------------------------
def _pipeline_param(key: str) -> str:
    """Lee un parámetro de la configuración del pipeline (Settings -> Configuration).
    Sin estos parámetros el framework no sabe dónde están la conexión ni las entidades."""
    try:
        return spark.conf.get(key)
    except Exception:
        raise RuntimeError(
            f"Falta el parámetro '{key}' en la configuración del pipeline "
            "(Settings -> Configuration). El núcleo es reutilizable: cada pipeline de "
            "dominio debe definir framework.connection_file (ruta del kafka_connection.yaml "
            "del proyecto) y framework.entities_dir (carpeta con los YAML del dominio)."
        ) from None


CONNECTION_FILE = _pipeline_param("framework.connection_file")
ENTITIES_DIR = _pipeline_param("framework.entities_dir")
DOMAIN = os.path.basename(ENTITIES_DIR.rstrip("/"))
ENTITIES_GLOB = f"{ENTITIES_DIR}/*.yaml"

# Ambiente opcional (dev | uat | prod): se sufija al catálogo de cada bronze_table y de
# la DLQ cuando el nombre está calificado (bronze.s.t -> bronze_<env>.s.t). Se inyecta
# desde la configuración del pipeline o desde el target del bundle
# (framework.environment: ${bundle.target}); ausente o vacío = sin sufijo.
ENV_SUFFIX = spark.conf.get("framework.environment", "")

_LOGGER = logging.getLogger(f"kafka_ingest_framework.{DOMAIN}")

# Tablas bronze ya registradas (detecta duplicados entre entidades)
_REGISTERED_TABLES: set = set()

DLQ_TABLE = "bronze_dlq"
DLQ_SCHEMA = """
  topic_name STRING,
  key_string STRING,
  value_binary STRING,
  partition INT,
  `offset` BIGINT,
  kafka_timestamp TIMESTAMP,
  reason STRING,
  _ingested_at TIMESTAMP
"""


# ----------------------------------------------------------------------------
# Utilidades de configuración
# ----------------------------------------------------------------------------
def _load_yaml(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def _secret_value(cfg: dict, literal_key: str, secret_key_name: str) -> str:
    """Lee un valor sensible con esta prioridad:
    1) Secreto de UNITY CATALOG si el bloque tiene secret_catalog + secret_schema y
       la clave indicada: dbutils.secrets.get(catalog=..., schema=..., key=...).
       Los secretos UC viven en catalog.schema.secret y el sufijo del catálogo
       (bronze_dev / bronze_uat / bronze_prod) define el ambiente.
    2) Scope clásico de Databricks Secrets si tiene secret_scope.
    3) Si no, el valor literal del YAML."""
    key = cfg.get(secret_key_name)
    uc_catalog, uc_schema = cfg.get("secret_catalog"), cfg.get("secret_schema")
    if key and uc_catalog and uc_schema:
        return dbutils.secrets.get(catalog=uc_catalog, schema=uc_schema, key=key)
    scope = cfg.get("secret_scope")
    if scope and key:
        return dbutils.secrets.get(scope=scope, key=key)
    return cfg.get(literal_key, "")


def _resolve_username(cfg: dict) -> str:
    """Usuario desde Databricks Secrets (username_secret_key) o literal del YAML."""
    return _secret_value(cfg, "username", "username_secret_key")


def _resolve_password(cfg: dict) -> str:
    """Contraseña desde Databricks Secrets o literal del YAML. Compatibilidad:
    acepta el estilo nuevo (password_secret_key) y el antiguo (secret_key)."""
    return _secret_value(cfg, "password", "password_secret_key") or _secret_value(cfg, "password", "secret_key")


def _truststore(kafka: dict) -> str:
    """Certificado CA: leído desde un archivo en un UC Volume (truststore_pem_file)
    si está configurado; si no, usa el PEM literal del YAML (truststore_pem)."""
    path = kafka.get("truststore_pem_file")
    if path:
        with open(path, "r") as f:
            return f.read()
    return kafka["truststore_pem"]


def _apply_env(table: str) -> str:
    """Aplica el sufijo de ambiente al catálogo de un nombre calificado de tabla:
    bronze.sch_stream_app_banca.tabla -> bronze_dev.sch_stream_app_banca.tabla.
    Los nombres no calificados (tabla o schema.tabla) se devuelven sin cambios:
    se resuelven contra el catálogo/schema del pipeline."""
    parts = table.split(".")
    if ENV_SUFFIX and len(parts) == 3:
        parts[0] = f"{parts[0]}_{ENV_SUFFIX}"
    return ".".join(parts)


# ----------------------------------------------------------------------------
# Constructores de fuentes
# ----------------------------------------------------------------------------
def _kafka_options(conn: dict) -> dict:
    """Opciones de autenticación Kafka (SASL_SSL + PLAIN con clases shaded de Databricks)."""
    kafka = conn["kafka"]
    return {
        "kafka.bootstrap.servers": kafka["bootstrap_servers"],
        "kafka.security.protocol": kafka["security_protocol"],
        "kafka.sasl.mechanism": kafka["sasl_mechanism"],
        "kafka.sasl.jaas.config": (
            "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
            f'username="{_resolve_username(kafka)}" password="{_resolve_password(kafka)}";'
        ),
        # CA del proyecto Aiven como truststore PEM (desde UC Volume o literal)
        "kafka.ssl.truststore.type": "PEM",
        "kafka.ssl.truststore.certificates": _truststore(kafka),
    }


def _schema_registry_options(conn: dict) -> dict:
    """Opciones de deserialización Avro contra el Schema Registry (Karapace/Aiven)."""
    sr = conn["schema_registry"]
    return {
        "confluent.schema.registry.basic.auth.credentials.source": "USER_INFO",
        "confluent.schema.registry.basic.auth.user.info": (
            f'{_resolve_username(sr)}:{_resolve_password(sr)}'
        ),
        "mode": sr.get("deserialization_mode", "PERMISSIVE"),
        "avroSchemaEvolutionMode": sr.get("schema_evolution_mode", "none"),
    }


def _read_topic(conn: dict, entity: dict) -> DataFrame:
    """Lee el topic de la entidad como streaming: defaults de conexión + overrides de entidad."""
    options = dict(_kafka_options(conn))
    options.update(conn["kafka"].get("defaults", {}) or {})
    options.update(entity.get("options", {}) or {})
    reader = spark.readStream.format("kafka")
    for key, value in options.items():
        reader = reader.option(key, str(value))
    return reader.option("subscribe", entity["topic"]).load()


def _enriched_source(conn: dict, entity: dict) -> DataFrame:
    """Fuente enriquecida: payload deserializado (Avro/Schema Registry) + binario en string
    + metadata de Kafka. Los mensajes corruptos quedan con payload NULL (modo PERMISSIVE)."""
    return (
        _read_topic(conn, entity)
        .select(
            from_avro(
                data=F.col("value"),
                subject=entity.get("schema_subject", f'{entity["topic"]}-value'),
                schemaRegistryAddress=conn["schema_registry"]["url"],
                options=_schema_registry_options(conn),
            ).alias("payload"),
            F.col("key").cast("string").alias("key_string"),
            F.col("value").cast("string").alias("value_binary"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
    )


def _valid_condition(entity: dict):
    """Condición de registro válido: deserialización exitosa + todas las expectativas."""
    valid = F.col("payload").isNotNull()
    for predicate in (entity.get("expectations") or {}).values():
        valid = valid & F.expr(f"({predicate})")
    return valid


def _dlq_reason(entity: dict):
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


# ----------------------------------------------------------------------------
# Validación de configuración por entidad
# ----------------------------------------------------------------------------
def _validate_entity(entity: dict, source_file: str) -> None:
    """Valida la configuración de una entidad y lanza ValueError si es inválida,
    de modo que el framework pueda omitirla sin afectar a las demás entidades."""
    if not isinstance(entity, dict) or not entity:
        raise ValueError("el YAML está vacío o no contiene un mapeo de parámetros")
    for field in ("entity", "topic"):
        value = entity.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"campo obligatorio ausente o vacío: '{field}'")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", entity["entity"]):
        raise ValueError(f"'entity' no es un identificador válido: '{entity['entity']}'")
    table = entity.get("bronze_table", f"bronze_{entity['entity']}")
    parts = table.split(".")
    if not (1 <= len(parts) <= 3) or not all(
        re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", part) for part in parts
    ):
        raise ValueError(
            f"bronze_table no es un nombre de tabla válido (use tabla o catalog.schema.tabla): '{table}'"
        )
    if table in _REGISTERED_TABLES:
        raise ValueError(f"bronze_table duplicado: '{table}' (ya registrado por otra entidad)")
    if "expectations" in entity and not isinstance(entity["expectations"], dict):
        raise ValueError("'expectations' debe ser un mapeo nombre -> expresión SQL")
    for name, predicate in (entity.get("expectations") or {}).items():
        try:
            F.expr(f"({predicate})")
        except Exception as error:
            raise ValueError(
                f"expectación '{name}' con expresión SQL inválida ({predicate}): {error}"
            ) from error
    _REGISTERED_TABLES.add(table)


# ----------------------------------------------------------------------------
# Registro dinámico de datasets por entidad
# ----------------------------------------------------------------------------
def register_entity(conn: dict, entity: dict, dlq_target: str = DLQ_TABLE) -> None:
    """Registra la streaming table bronze de la entidad y su flujo hacia la DLQ del dominio."""
    entity_name = entity["entity"]
    topic = entity["topic"]
    bronze_table = _apply_env(entity.get("bronze_table", f"bronze_{entity_name}"))

    @dp.table(
        name=bronze_table,
        comment=(
            f"Bronze de la entidad {entity_name}: mensaje Avro deserializado (payload) "
            f"y mensaje binario en string (value_binary) del topic {topic}."
        ),
    )
    def bronze_entity() -> DataFrame:
        return (
            _enriched_source(conn, entity)
            .filter(_valid_condition(entity))
            .select(F.col("*"), F.current_timestamp().alias("_ingested_at"))
        )

    @dp.append_flow(
        target=dlq_target,
        name=f"dlq_{entity_name}",
        comment=(
            f"Registros descartados del topic {topic} (deserialización o expectativas), "
            f"identificados con topic_name."
        ),
    )
    def dlq_entity() -> DataFrame:
        return (
            _enriched_source(conn, entity)
            .filter(~_valid_condition(entity))
            .select(
                F.lit(topic).alias("topic_name"),
                F.col("key_string"),
                F.col("value_binary"),
                F.col("partition"),
                F.col("offset"),
                F.col("kafka_timestamp"),
                _dlq_reason(entity).alias("reason"),
                F.current_timestamp().alias("_ingested_at"),
            )
        )


def _fetch_registry_subjects(conn: dict) -> list:
    """Consulta la lista de subjects del Schema Registry (para prevalidar entidades)."""
    sr = conn["schema_registry"]
    response = requests.get(
        f'{sr["url"].rstrip("/")}/subjects',
        auth=(_resolve_username(sr), _resolve_password(sr)),
        timeout=15,
    )
    response.raise_for_status()
    return response.json()


def _collect_valid_entities(conn: dict) -> list:
    """Fase 1 del registro tolerante a fallos: carga y valida el YAML de cada entidad.
    Una entidad inválida (YAML malformado, campos ausentes, subject inexistente en el
    Schema Registry, expectativas con SQL inválido, tabla duplicada) se omite con una
    advertencia, sin afectar a las demás. Las validaciones usan try/except dentro de
    esta función: nunca envuelven definiciones de datasets."""
    valid_entities = []
    skipped_entities = []
    try:
        subjects = _fetch_registry_subjects(conn)
    except Exception as error:
        _LOGGER.warning(
            "No se pudo consultar el Schema Registry para prevalidar subjects (%s); "
            "se continúa sin prevalidación de subjects.",
            error,
        )
        subjects = None
    for path in sorted(glob.glob(ENTITIES_GLOB)):
        try:
            entity = _load_yaml(path)
            _validate_entity(entity, path)
            subject = entity.get("schema_subject", f'{entity["topic"]}-value')
            if subjects is not None and subject not in subjects:
                raise ValueError(
                    f"el subject '{subject}' no existe en el Schema Registry "
                    "(registra el schema del topic o corrige schema_subject)"
                )
            valid_entities.append(entity)
        except Exception as error:
            skipped_entities.append(path)
            _LOGGER.warning(
                "Entidad omitida por error de configuración (%s): %s",
                path,
                error,
            )
    if skipped_entities:
        _LOGGER.warning(
            "Framework: %d de %d entidad(es) omitidas por configuración inválida: %s. "
            "Las entidades válidas continúan con su ingesta.",
            len(skipped_entities),
            len(valid_entities) + len(skipped_entities),
            ", ".join(skipped_entities),
        )
    return valid_entities


# ----------------------------------------------------------------------------
# Generación del grafo a partir de la metadata
# ----------------------------------------------------------------------------
_connection = _load_yaml(CONNECTION_FILE)

# Tabla destino de la DLQ del dominio: plantilla configurable en kafka_connection.yaml
# (framework.dlq_table); admite nombre calificado catalog.schema.tabla y el marcador
# {domain}. Cada pipeline (dominio) necesita su propia DLQ, porque una streaming
# table pertenece a un solo pipeline.
_DLQ_TEMPLATE = (_connection.get("framework") or {}).get(
    "dlq_table", f"bronze_dlq_{{domain}}"
)
_DLQ_TARGET = _apply_env(_DLQ_TEMPLATE.replace("{domain}", DOMAIN))

_VALID_ENTITIES = _collect_valid_entities(_connection)
if not _VALID_ENTITIES:
    raise RuntimeError(
        f"Framework: el dominio '{DOMAIN}' no tiene entidades válidas en {ENTITIES_DIR}. "
        "Revise las advertencias del log del pipeline."
    )

# DLQ del dominio: una tabla para todas las entidades del dominio, con topic_name
# para identificar el tópico de origen de cada registro descartado.
dp.create_streaming_table(
    name=_DLQ_TARGET,
    comment=(
        f"DLQ del dominio {DOMAIN} (framework de ingesta Kafka): registros descartados "
        "(fallas de deserialización Avro o expectativas de calidad), identificados "
        "por topic_name."
    ),
    schema=DLQ_SCHEMA,
)

# Fase 2: registro de las entidades válidas (las definiciones de datasets quedan
# fuera de todo try/except; la validación ocurre en funciones puras).
for _entity in _VALID_ENTITIES:
    register_entity(_connection, _entity, _DLQ_TARGET)
