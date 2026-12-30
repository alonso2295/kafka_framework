"""
Configuración y validación de la metadata del framework.

Todo lo que es parámetro, YAML o regla de validación — sin registrar datasets:
  - Parámetros del pipeline (framework.connection_file, framework.entities_dir).
  - Carga de YAML (conexión y entidades).
  - Sufijo de ambiente para tablas calificadas (bronze.s.t -> bronze_<env>.s.t).
  - Validación de entidades tolerante a fallos (la inválida se omite; el resto sigue).
"""

import glob
import re

import yaml
from pyspark.sql import functions as F

import kf_runtime
from kf_connection import fetch_registry_subjects


# ----------------------------------------------------------------------------
# Parámetros del pipeline y carga de YAML
# ----------------------------------------------------------------------------
def pipeline_param(key: str) -> str:
    """Lee un parámetro de la configuración del pipeline (Settings -> Configuration).
    Sin estos parámetros el framework no sabe dónde están la conexión ni las entidades."""
    try:
        return kf_runtime.spark.conf.get(key)
    except Exception:
        raise RuntimeError(
            f"Falta el parámetro '{key}' en la configuración del pipeline "
            "(Settings -> Configuration). El núcleo es reutilizable: cada pipeline de "
            "dominio debe definir framework.connection_file (ruta del kafka_connection.yaml "
            "del proyecto) y framework.entities_dir (carpeta con los YAML del dominio)."
        ) from None


def load_yaml(path: str) -> dict:
    """Carga un YAML y devuelve un mapeo (vacío si el archivo está vacío)."""
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


# ----------------------------------------------------------------------------
# Resolución de ambiente
# ----------------------------------------------------------------------------
def apply_env(table: str, env_suffix: str) -> str:
    """Aplica el sufijo de ambiente al catálogo de un nombre calificado de tabla:
    bronze.sch_stream_app_banca.tabla -> bronze_dev.sch_stream_app_banca.tabla.
    Los nombres no calificados (tabla o schema.tabla) se devuelven sin cambios:
    se resuelven contra el catálogo/schema del pipeline."""
    parts = table.split(".")
    if env_suffix and len(parts) == 3:
        parts[0] = f"{parts[0]}_{env_suffix}"
    return ".".join(parts)


# ----------------------------------------------------------------------------
# Validación de entidades
# ----------------------------------------------------------------------------
def validate_entity(entity: dict, source_file: str, registered_tables: set) -> None:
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
    if table in registered_tables:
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
    registered_tables.add(table)


def collect_valid_entities(conn: dict, entities_glob: str, logger) -> list:
    """Fase 1 del registro tolerante a fallos: carga y valida el YAML de cada entidad.
    Una entidad inválida (YAML malformado, campos ausentes, subject inexistente en el
    Schema Registry, expectativas con SQL inválido, tabla duplicada) se omite con una
    advertencia, sin afectar a las demás. Las validaciones usan try/except dentro de
    esta función: nunca envuelven definiciones de datasets."""
    valid_entities = []
    skipped_entities = []
    registered_tables = set()
    try:
        subjects = fetch_registry_subjects(conn)
    except Exception as error:
        logger.warning(
            "No se pudo consultar el Schema Registry para prevalidar subjects (%s); "
            "se continúa sin prevalidación de subjects.",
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
                    f"el subject '{subject}' no existe en el Schema Registry "
                    "(registra el schema del topic o corrige schema_subject)"
                )
            valid_entities.append(entity)
        except Exception as error:
            skipped_entities.append(path)
            logger.warning(
                "Entidad omitida por error de configuración (%s): %s",
                path,
                error,
            )
    if skipped_entities:
        logger.warning(
            "Framework: %d de %d entidad(es) omitidas por configuración inválida: %s. "
            "Las entidades válidas continúan con su ingesta.",
            len(skipped_entities),
            len(valid_entities) + len(skipped_entities),
            ", ".join(skipped_entities),
        )
    return valid_entities
