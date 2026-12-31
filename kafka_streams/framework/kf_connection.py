"""Adapter for the external Kafka ecosystem (Aiven + Karapace): credentials,
Kafka/Schema Registry options and the registry REST client.
See ../../README.md (repository root) for the full framework documentation."""

import logging

import requests

import kf_runtime

_LOGGER = logging.getLogger("kf_connection")


# ----------------------------------------------------------------------------
# Credential resolution (UC secrets, classic scope or YAML literal)
# ----------------------------------------------------------------------------
def secret_value(cfg: dict, literal_key: str, secret_key_name: str) -> str:
    """Reads a sensitive value with this priority:
    1) UNITY CATALOG secret if the block has secret_catalog + secret_schema and
       the given key: dbutils.secrets.get(catalog=..., schema=..., key=...).
       UC secrets live in catalog.schema.secret and the catalog suffix
       (bronze_dev / bronze_uat / bronze_prod) defines the environment.
    2) Classic Databricks Secrets scope if it has secret_scope.
    3) Otherwise, a NON-EMPTY literal from the YAML (logged as a WARNING:
       plaintext credentials in Git-tracked files are an anti-pattern).

    FAIL-FAST: a partial secret configuration (secret_catalog without the key,
    a typo in the key name, a key without scope...) or the absence of any
    resolvable source raises RuntimeError immediately. It NEVER falls back
    silently to an empty credential or to an unconfigured literal."""
    key = cfg.get(secret_key_name)
    uc_catalog, uc_schema = cfg.get("secret_catalog"), cfg.get("secret_schema")
    scope = cfg.get("secret_scope")

    def _missing(pairs) -> str:
        return ", ".join(name for name, value in pairs if not value)

    # Unity Catalog secrets: all-or-nothing (no silent literal fallback).
    if uc_catalog or uc_schema:
        if not (uc_catalog and uc_schema and key):
            raise RuntimeError(
                "Incomplete UC secret configuration (missing: "
                f"{_missing((('secret_catalog', uc_catalog), ('secret_schema', uc_schema), (secret_key_name, key)))}). "
                "Fix the connection YAML: partial secret blocks fail fast."
            )
        try:
            return kf_runtime.dbutils.secrets.get(catalog=uc_catalog, schema=uc_schema, key=key)
        except Exception as error:
            raise RuntimeError(
                f"Could not read the UC secret {uc_catalog}.{uc_schema}.{key}: {error}"
            ) from error

    # Classic scope: all-or-nothing as well.
    if scope or key:
        if not (scope and key):
            raise RuntimeError(
                "Incomplete secret-scope configuration (missing: "
                f"{_missing((('secret_scope', scope), (secret_key_name, key)))}). "
                "Fix the connection YAML: partial secret blocks fail fast."
            )
        try:
            return kf_runtime.dbutils.secrets.get(scope=scope, key=key)
        except Exception as error:
            raise RuntimeError(f"Could not read the secret {scope}/{key}: {error}") from error

    literal = cfg.get(literal_key, "")
    if literal:
        _LOGGER.warning(
            "Using the plaintext literal '%s' from the connection YAML: move it to "
            "a Unity Catalog secret (Git-tracked files must not carry credentials).",
            literal_key,
        )
        return literal
    raise RuntimeError(
        f"No credential source for '{literal_key}': the connection YAML defines "
        f"neither a UC secret block (secret_catalog/secret_schema/{secret_key_name}), "
        f"nor a classic scope (secret_scope), nor a non-empty '{literal_key}' literal."
    )


def resolve_username(cfg: dict) -> str:
    """Username from Databricks Secrets (username_secret_key) or a literal from the YAML."""
    return secret_value(cfg, "username", "username_secret_key")


def resolve_password(cfg: dict) -> str:
    """Password from Databricks Secrets or a literal from the YAML. Compatibility:
    accepts the new style (password_secret_key) and the old one (secret_key).
    Fail-fast: without a resolvable source it raises RuntimeError, never ''."""
    # New style has priority; the legacy 'secret_key' is only used when present.
    secret_key_name = "password_secret_key" if cfg.get("password_secret_key") else "secret_key"
    return secret_value(cfg, "password", secret_key_name)


def truststore(kafka: dict) -> str:
    """CA certificate: read from a file in a UC Volume (truststore_pem_file)
    if configured; otherwise uses the literal PEM from the YAML (truststore_pem)."""
    path = kafka.get("truststore_pem_file")
    if path:
        with open(path, "r") as f:
            return f.read()
    return kafka["truststore_pem"]


# ----------------------------------------------------------------------------
# Connection options
# ----------------------------------------------------------------------------
# Login module per SASL mechanism. Databricks shades Kafka under 'kafkashaded'
# (mandatory prefix on serverless compute); PLAIN and SCRAM share the same
# username/password JAAS options, only the login class changes.
_LOGIN_MODULES = {
    "PLAIN": "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule",
    "SCRAM-SHA-256": "kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule",
    "SCRAM-SHA-512": "kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule",
}


def _login_module(mechanism: str) -> str:
    """JAAS login class for the SASL mechanism; fails fast on unsupported ones
    (a wrong class surfaces only later, as a cryptic Kafka SASL handshake error)."""
    try:
        return _LOGIN_MODULES[mechanism.upper()]
    except (KeyError, AttributeError):
        raise RuntimeError(
            f"Unsupported SASL mechanism '{mechanism}' in the connection YAML: "
            f"supported mechanisms are {', '.join(sorted(_LOGIN_MODULES))}."
        ) from None


def kafka_options(conn: dict) -> dict:
    """Kafka authentication options (SASL_SSL, PLAIN or SCRAM, Databricks shaded classes)."""
    kafka = conn["kafka"]
    return {
        "kafka.bootstrap.servers": kafka["bootstrap_servers"],
        "kafka.security.protocol": kafka["security_protocol"],
        "kafka.sasl.mechanism": kafka["sasl_mechanism"],
        "kafka.sasl.jaas.config": (
            f"{_login_module(kafka['sasl_mechanism'])} required "
            f'username="{resolve_username(kafka)}" password="{resolve_password(kafka)}";'
        ),
        # Project's Aiven CA as a PEM truststore (from a UC Volume or a literal)
        "kafka.ssl.truststore.type": "PEM",
        "kafka.ssl.truststore.certificates": truststore(kafka),
    }


def schema_registry_options(conn: dict) -> dict:
    """Avro deserialization options against the Schema Registry (Karapace/Aiven)."""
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
# Schema Registry REST client
# ----------------------------------------------------------------------------
def fetch_registry_subjects(conn: dict) -> list:
    """Queries the list of subjects from the Schema Registry (to pre-validate entities)."""
    sr = conn["schema_registry"]
    response = requests.get(
        f'{sr["url"].rstrip("/")}/subjects',
        auth=(resolve_username(sr), resolve_password(sr)),
        timeout=15,
    )
    response.raise_for_status()
    return response.json()
