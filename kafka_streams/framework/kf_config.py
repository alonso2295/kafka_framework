"""Configuration and metadata validation for the framework: pipeline parameters,
YAML loading, environment suffix and fault-tolerant entity validation.
See README.md for the full framework documentation."""

import glob
import re

import yaml

import kf_runtime
from kf_connection import fetch_registry_subjects


# ----------------------------------------------------------------------------
# Pipeline parameters and YAML loading
# ----------------------------------------------------------------------------
def pipeline_param(key: str) -> str:
    """Reads a pipeline parameter (Settings -> Configuration).
    Without these parameters the framework does not know where the connection or the entities are."""
    try:
        return kf_runtime.spark.conf.get(key)
    except Exception:
        raise RuntimeError(
            f"Parameter '{key}' missing from the pipeline configuration "
            "(Settings -> Configuration). The core is reusable: each domain pipeline "
            "must define framework.connection_file (path to the project's "
            "kafka_connection.yaml) and framework.entities_dir (folder with the "
            "domain's YAMLs)."
        ) from None


def load_yaml(path: str) -> dict:
    """Loads a YAML and returns a mapping (empty if the file is empty)."""
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


# ----------------------------------------------------------------------------
# Environment resolution
# ----------------------------------------------------------------------------
def apply_env(table: str, env_suffix: str) -> str:
    """Applies the environment suffix to the catalog of a qualified table name:
    bronze.sch_stream_app_banca.table -> bronze_dev.sch_stream_app_banca.table.
    Unqualified names (table or schema.table) are returned unchanged:
    they resolve against the pipeline's catalog/schema."""
    parts = table.split(".")
    if env_suffix and len(parts) == 3:
        parts[0] = f"{parts[0]}_{env_suffix}"
    return ".".join(parts)


# ----------------------------------------------------------------------------
# Entity validation
# ----------------------------------------------------------------------------
def _validate_table_name(table: str, field: str, registered_tables: set) -> None:
    """Validates a table name (1-3 dot-separated identifiers) and registers it, so
    two entities of the same domain cannot target the same table."""
    parts = table.split(".")
    if not (1 <= len(parts) <= 3) or not all(
        re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", part) for part in parts
    ):
        raise ValueError(
            f"{field} is not a valid table name (use table or catalog.schema.table): '{table}'"
        )
    if table in registered_tables:
        raise ValueError(f"duplicate {field}: '{table}' (already registered by another entity)")
    registered_tables.add(table)


def validate_entity(entity: dict, source_file: str, registered_tables: set) -> None:
    """Validates an entity's configuration and raises ValueError if invalid,
    so the framework can skip it without affecting the other entities."""
    if not isinstance(entity, dict) or not entity:
        raise ValueError("the YAML is empty or does not contain a parameter mapping")
    for field in ("entity", "topic"):
        value = entity.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"required field missing or empty: '{field}'")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", entity["entity"]):
        raise ValueError(f"'entity' is not a valid identifier: '{entity['entity']}'")
    _validate_table_name(
        entity.get("bronze_table", f"bronze_{entity['entity']}"), "bronze_table", registered_tables
    )
    # Optional raw_table override (default: framework.raw_schema + entity name,
    # built in kafka_ingest.py).
    if "raw_table" in entity:
        _validate_table_name(entity["raw_table"], "raw_table", registered_tables)


def collect_valid_entities(conn: dict, entities_glob: str, logger) -> list:
    """Phase 1 of fault-tolerant registration: loads and validates each entity's YAML.
    An invalid entity (malformed YAML, missing fields, subject missing from the
    Schema Registry, duplicate table) is skipped with a warning, without
    affecting the rest. Validations use try/except inside this function: they
    never wrap dataset definitions."""
    valid_entities = []
    skipped_entities = []
    registered_tables = set()
    try:
        subjects = fetch_registry_subjects(conn)
    except Exception as error:
        logger.warning(
            "Could not query the Schema Registry to pre-validate subjects (%s); "
            "continuing without subject pre-validation.",
            error,
        )
        subjects = None
    for path in sorted(glob.glob(entities_glob)):
        try:
            entity = load_yaml(path)
            validate_entity(entity, path, registered_tables)
            if "expectations" in entity:
                # Legacy key: business rules are no longer applied at bronze
                # (the DLQ only stores deserialization failures). Warn loudly
                # instead of silently ignoring the author's intent.
                logger.warning(
                    "Entity %s: 'expectations' is not applied at bronze anymore — "
                    "the DLQ only stores deserialization failures and business "
                    "quality rules belong to the silver layer. Ignoring the key.",
                    entity.get("entity", path),
                )
            subject = entity.get("schema_subject", f'{entity["topic"]}-value')
            if subjects is not None and subject not in subjects:
                raise ValueError(
                    f"the subject '{subject}' does not exist in the Schema Registry "
                    "(register the topic's schema or fix schema_subject)"
                )
            valid_entities.append(entity)
        except Exception as error:
            skipped_entities.append(path)
            logger.warning(
                "Entity skipped due to a configuration error (%s): %s",
                path,
                error,
            )
    if skipped_entities:
        logger.warning(
            "Framework: %d of %d entity/entities skipped due to invalid configuration: %s. "
            "The valid entities continue with their ingestion.",
            len(skipped_entities),
            len(valid_entities) + len(skipped_entities),
            ", ".join(skipped_entities),
        )
    return valid_entities
