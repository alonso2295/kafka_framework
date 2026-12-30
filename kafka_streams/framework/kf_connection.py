"""
Adaptador del ecosistema Kafka externo (Aiven + Schema Registry Karapace).

Único módulo que sabe hablar con el mundo exterior al framework:
  - Resolución de credenciales: secretos de Unity Catalog (catalog.schema.secret,
    donde el sufijo del catálogo define el ambiente), scopes clásicos de Databricks
    Secrets, o literales del YAML de conexión (compatibilidad).
  - Opciones de conexión Kafka (SASL_SSL + PLAIN, CA PEM) y de deserialización
    Avro contra el Schema Registry.
  - Cliente REST del Schema Registry (prevalidación de subjects de entidades).

Si cambia algo de Aiven, Karapace o la política de secretos, se toca este archivo.
"""

import requests

import kf_runtime


# ----------------------------------------------------------------------------
# Resolución de credenciales (secretos UC, scope clásico o literal del YAML)
# ----------------------------------------------------------------------------
def secret_value(cfg: dict, literal_key: str, secret_key_name: str) -> str:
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
        return kf_runtime.dbutils.secrets.get(catalog=uc_catalog, schema=uc_schema, key=key)
    scope = cfg.get("secret_scope")
    if scope and key:
        return kf_runtime.dbutils.secrets.get(scope=scope, key=key)
    return cfg.get(literal_key, "")


def resolve_username(cfg: dict) -> str:
    """Usuario desde Databricks Secrets (username_secret_key) o literal del YAML."""
    return secret_value(cfg, "username", "username_secret_key")


def resolve_password(cfg: dict) -> str:
    """Contraseña desde Databricks Secrets o literal del YAML. Compatibilidad:
    acepta el estilo nuevo (password_secret_key) y el antiguo (secret_key)."""
    return secret_value(cfg, "password", "password_secret_key") or secret_value(
        cfg, "password", "secret_key"
    )


def truststore(kafka: dict) -> str:
    """Certificado CA: leído desde un archivo en un UC Volume (truststore_pem_file)
    si está configurado; si no, usa el PEM literal del YAML (truststore_pem)."""
    path = kafka.get("truststore_pem_file")
    if path:
        with open(path, "r") as f:
            return f.read()
    return kafka["truststore_pem"]


# ----------------------------------------------------------------------------
# Opciones de conexión
# ----------------------------------------------------------------------------
def kafka_options(conn: dict) -> dict:
    """Opciones de autenticación Kafka (SASL_SSL + PLAIN con clases shaded de Databricks)."""
    kafka = conn["kafka"]
    return {
        "kafka.bootstrap.servers": kafka["bootstrap_servers"],
        "kafka.security.protocol": kafka["security_protocol"],
        "kafka.sasl.mechanism": kafka["sasl_mechanism"],
        "kafka.sasl.jaas.config": (
            "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
            f'username="{resolve_username(kafka)}" password="{resolve_password(kafka)}";'
        ),
        # CA del proyecto Aiven como truststore PEM (desde UC Volume o literal)
        "kafka.ssl.truststore.type": "PEM",
        "kafka.ssl.truststore.certificates": truststore(kafka),
    }


def schema_registry_options(conn: dict) -> dict:
    """Opciones de deserialización Avro contra el Schema Registry (Karapace/Aiven)."""
    sr = conn["schema_registry"]
    return {
        "confluent.schema.registry.basic.auth.credentials.source": "USER_INFO",
        "confluent.schema.registry.basic.auth.user.info": (
            f'{resolve_username(sr)}:{resolve_password(sr)}'
        ),
        "mode": sr.get("deserialization_mode", "PERMISSIVE"),
        "avroSchemaEvolutionMode": sr.get("schema_evolution_mode", "none"),
    }


# ----------------------------------------------------------------------------
# Cliente REST del Schema Registry
# ----------------------------------------------------------------------------
def fetch_registry_subjects(conn: dict) -> list:
    """Consulta la lista de subjects del Schema Registry (para prevalidar entidades)."""
    sr = conn["schema_registry"]
    response = requests.get(
        f'{sr["url"].rstrip("/")}/subjects',
        auth=(resolve_username(sr), resolve_password(sr)),
        timeout=15,
    )
    response.raise_for_status()
    return response.json()
