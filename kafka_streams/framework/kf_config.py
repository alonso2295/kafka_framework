"""Configuration and metadata validation for the framework: pipeline parameters,
YAML loading, lakehouse table resolution and fault-tolerant entity validation.
See ../../README.md (repository root) for the full framework documentation."""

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
# Lakehouse resolution (the single environment resolution point)
# ----------------------------------------------------------------------------
# Logical catalog that entities reference by default (lakehouse.catalogs.<name>).
DEFAULT_CATALOG = "bronze"
# Lowercase identifiers only: Unity Catalog is case-insensitive, so mixed case
# in catalog/schema/table names only hides collisions (bronze.sch.Pagos is the
# same table as bronze.sch.pagos).
_IDENTIFIER = re.compile(r"[a-z_][a-z0-9_]*")


def lakehouse_catalog(conn: dict, logical: str) -> dict:
    """Returns the catalog block that the connection YAML's lakehouse section
    defines for a LOGICAL catalog name ('bronze'): its physical name in this
    environment plus the schema defaults. This logical -> physical mapping IS
    the environment resolution: entity YAMLs stay environment-agnostic."""
    catalogs = (conn.get("lakehouse") or {}).get("catalogs") or {}
    if logical not in catalogs:
        raise ValueError(
            f"catalog '{logical}' is not defined in the connection YAML's "
            f"lakehouse.catalogs (defined: {', '.join(sorted(catalogs)) or 'none'})"
        )
    return catalogs[logical]


def _identifier(value, field: str) -> str:
    """Validates a lowercase identifier (catalog/schema/table) and returns it."""
    if not isinstance(value, str) or not _IDENTIFIER.fullmatch(value):
        raise ValueError(
            f"'{field}' must be a lowercase identifier (letters, digits and _; "
            f"Unity Catalog is case-insensitive): {value!r}"
        )
    return value


def resolve_tables(conn: dict, entity: dict) -> dict:
    """Composes an entity's EFFECTIVE table names — the single place where
    names are built (validation and registration share this same result):
      raw    = <physical>.<raw_schema>.<table>   (staging; the SINGLE Kafka reader)
      bronze = <physical>.<schema>.<table>       (deserialized records)
    Defaults come from the catalog block of the connection YAML's lakehouse
    section; the entity can override any of them with catalog / schema /
    raw_schema / table (table defaults to the entity name)."""
    catalog_name = entity.get("catalog", DEFAULT_CATALOG)
    cat = lakehouse_catalog(conn, catalog_name)
    prefix = f"lakehouse.catalogs.{catalog_name}"
    physical = _identifier(cat.get("physical"), f"{prefix}.physical")
    schema = _identifier(entity.get("schema", cat.get("schema")), "schema")
    raw_schema = _identifier(entity.get("raw_schema", cat.get("raw_schema")), "raw_schema")
    table = _identifier(entity.get("table", entity["entity"]), "table")
    return {
        "raw": f"{physical}.{raw_schema}.{table}",
        "bronze": f"{physical}.{schema}.{table}",
    }


def resolve_dlq(conn: dict, domain: str) -> str:
    """Effective name of the DOMAIN's DLQ: the default catalog's physical name
    + schema + dlq_table prefix + '_<domain>' (e.g. 'kafka_dlq_payments').
    ONE DLQ PER DOMAIN: it is a streaming table owned by that domain's
    pipeline (created empty; each entity's dlq_<entity> flow appends its
    poison pills), so commit traffic, purge/replay and governance stay
    isolated between domains."""
    cat = lakehouse_catalog(conn, DEFAULT_CATALOG)
    prefix = f"lakehouse.catalogs.{DEFAULT_CATALOG}"
    physical = _identifier(cat.get("physical"), f"{prefix}.physical")
    schema = _identifier(cat.get("schema"), f"{prefix}.schema")
    dlq_table = _identifier(cat.get("dlq_table"), f"{prefix}.dlq_table")
    return f"{physical}.{schema}.{dlq_table}_{_identifier(domain, 'domain')}"


# ----------------------------------------------------------------------------
# Entity validation
# ----------------------------------------------------------------------------
def validate_entity(
    entity: dict, source_file: str, conn: dict, registered_tables: set, registered_entities: set
) -> dict:
    """Validates an entity's configuration and returns its effective table
    names (resolve_tables). Raises ValueError if invalid, so the framework
    can skip the entity without affecting the other entities. Registration
    is ATOMIC: names are added to the sets only after every check passes, so
    a rejected entity never leaves partial state behind.

    Collision safety: uniqueness is enforced on the EFFECTIVE composed
    tables (raw and bronze, both derived from the same lakehouse block), so
    two entities cannot target the same table through any combination of
    defaults and overrides — and on the entity name itself (it keys the raw
    table and the DLQ flow). Unity Catalog is case-insensitive, so only
    lowercase identifiers are accepted."""
    if not isinstance(entity, dict) or not entity:
        raise ValueError("the YAML is empty or does not contain a parameter mapping")
    for field in ("entity", "topic"):
        value = entity.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"required field missing or empty: '{field}'")
    _identifier(entity["entity"], "entity")
    if entity["entity"] in registered_entities:
        raise ValueError(
            f"duplicate entity '{entity['entity']}' (another YAML of this domain "
            "defines the same entity: it would register the raw table and the "
            "DLQ flow twice)"
        )
    for legacy in ("bronze_table", "raw_table"):
        if legacy in entity:
            raise ValueError(
                f"the key '{legacy}' is no longer supported: table placement is "
                "composed from the connection YAML's lakehouse block plus the "
                "optional catalog/schema/raw_schema/table overrides. Remove it — "
                "ignoring it would land the entity's data somewhere else."
            )
    tables = resolve_tables(conn, entity)
    for layer in ("raw", "bronze"):
        if tables[layer] in registered_tables:
            raise ValueError(
                f"duplicate {layer} table '{tables[layer]}' (already registered by "
                "another entity of this domain)"
            )
    # Atomic registration: reached only when every check above passed.
    registered_entities.add(entity["entity"])
    registered_tables.update(tables.values())
    return tables


def collect_valid_entities(conn: dict, entities_glob: str, logger) -> list:
    """Phase 1 of fault-tolerant registration: loads and validates each entity's
    YAML and returns (entity, effective_tables) pairs for the valid ones. An
    invalid entity (malformed YAML, missing fields, unknown catalog, duplicate
    entity or effective table, legacy bronze_table/raw_table keys, subject
    missing from the Schema Registry) is skipped with a warning, without
    affecting the rest. Validations use try/except inside this function: they
    never wrap dataset definitions."""
    valid_entities = []
    skipped_entities = []
    # Effective raw + bronze table names (collision detection) and entity
    # names (they key the raw table and the DLQ flow in the graph).
    registered_tables = set()
    registered_entities = set()
    try:
        subjects = fetch_registry_subjects(conn)
    except RuntimeError as error:
        # Connection-CONFIGURATION errors (e.g. the fail-fast of
        # kf_connection.secret_value) are FATAL: continuing would only fail
        # later, far from the root cause. Network/registry errors below stay
        # tolerated (subjects=None, no subject pre-validation).
        raise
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
            tables = validate_entity(entity, path, conn, registered_tables, registered_entities)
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
            valid_entities.append((entity, tables))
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
