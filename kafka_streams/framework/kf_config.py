"""
Configuration and metadata validation for the framework.

Everything that is a parameter, YAML or validation rule — without registering datasets:
  - Pipeline parameters (framework.connection_file, framework.entities_dir).
  - YAML loading (connection and entities).
  - Environment suffix for qualified tables (bronze.s.t -> bronze_<env>.s.t).
  - Fault-tolerant entity validation (invalid ones are skipped; the rest continue).
"""

import glob
import re

import yaml
from pyspark.sql import functions as F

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
    table = entity.get("bronze_table", f"bronze_{entity['entity']}")
    parts = table.split(".")
    if not (1 <= len(parts) <= 3) or not all(
        re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", part) for part in parts
    ):
        raise ValueError(
            f"bronze_table is not a valid table name (use table or catalog.schema.table): '{table}'"
        )
    if table in registered_tables:
        raise ValueError(f"duplicate bronze_table: '{table}' (already registered by another entity)")
    if "expectations" in entity and not isinstance(entity["expectations"], dict):
        raise ValueError("'expectations' must be a name -> SQL expression mapping")
    for name, predicate in (entity.get("expectations") or {}).items():
        try:
            F.expr(f"({predicate})")
        except Exception as error:
            raise ValueError(
                f"expectation '{name}' has an invalid SQL expression ({predicate}): {error}"
            ) from error
    registered_tables.add(table)


def collect_valid_entities(conn: dict, entities_glob: str, logger) -> list:
    """Phase 1 of fault-tolerant registration: loads and validates each entity's YAML.
    An invalid entity (malformed YAML, missing fields, subject missing from the
    Schema Registry, expectations with invalid SQL, duplicate table) is skipped
    with a warning, without affecting the rest. Validations use try/except inside
    this function: they never wrap dataset definitions."""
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
