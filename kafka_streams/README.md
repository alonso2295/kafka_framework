# kafka_streams — Kafka → Lakehouse Ingestion Framework

Metadata-driven ingestion framework built on **Lakeflow Spark Declarative Pipelines (SDP)**.
It ingests Avro messages from a Kafka cluster (Aiven) through the **Schema Registry**
(Karapace) with **SASL_SSL / PLAIN** authentication, and publishes governed bronze
tables to Unity Catalog. One generic core, zero per-project code: an entire domain
pipeline is pure **YAML metadata**.

The project is a **Declarative Automation Bundle (DAB)** with `dev` / `uat` / `prod`
targets and two domain pipelines (`pagos`, `clientes`) that share the same core,
the same connection files and the same shared DLQ.

---

## How it works

Every domain pipeline loads the same entrypoint (`framework/kafka_ingest.py`) as its
source library, plus the `kf_*.py` modules. The entrypoint **only orchestrates**:
it reads two pieces of metadata and registers the datasets dynamically at pipeline start.

```
  Kafka cluster (Aiven, SASL_SSL/PLAIN)          Schema Registry (Karapace)
        │  topic banco.<entity>                        │ Avro schema per subject
        └──────────────────┬───────────────────────────┘
                           ▼
        kafka_ingest.py  (entrypoint, library of every domain pipeline)
                           │  for each valid entity YAML it registers:
                           │
           ┌───────────────┴────────────────────────────┐
           ▼                                            ▼
  valid rows ──► bronze_<env>.sch_stream_app_banca.<entity>   (streaming table)
  invalid rows ─► bronze_<env>.sch_stream_app_banca.kafka_dlq  (shared Delta sink)
                 (failed deserialization or failed expectations, with a reason)
```

Two metadata inputs (both configured via pipeline parameters, `Settings -> Configuration`):

| Parameter | Meaning |
| --- | --- |
| `framework.connection_file` | Path to `config/kafka_connection_<env>.yaml`: brokers, Schema Registry, credentials, DLQ target. |
| `framework.entities_dir` | Folder with the domain's entity YAMLs. **Its name defines the domain.** |
| `framework.environment` | Optional suffix: `dev \| uat \| prod`. Suffixed to the catalog of every qualified table name (`bronze.s.t -> bronze_dev.s.t`). Empty = no suffix. |

**Fault tolerance:** an entity with a malformed YAML, invalid fields or a subject missing
from the Schema Registry is **skipped with a warning**; the other entities (and the DLQ)
keep ingesting. The only global requirement is a valid connection YAML.

**Shared DLQ:** one Delta table per environment, created manually. Every pipeline appends
to it through its own local Delta sink, tagging each row with `domain_name` for triage.

---

## Repository structure

```
kafka_streams/
├── databricks.yml                          # DAB definition: variables + dev/uat/prod targets
├── README.md
├── config/                                 # ONE connection file PER environment
│   ├── kafka_connection_dev.yaml
│   ├── kafka_connection_uat.yaml
│   └── kafka_connection_prod.yaml
├── framework/                              # generic, project-agnostic core
│   ├── kafka_ingest.py                     # entrypoint: orchestrates and registers datasets
│   ├── kf_config.py                        # parameters, YAML loading, env suffix, validation
│   ├── kf_connection.py                    # external-world adapter: secrets + Kafka/SR options
│   ├── kf_source.py                        # streaming topic read + Avro deserialization
│   ├── kf_quality.py                       # valid-record condition + DLQ reason
│   └── kf_runtime.py                       # spark/dbutils session registry
├── resources/                              # DAB resources: ONE pipeline per domain
│   ├── ldp_kafka_pagos.pipelines.yml
│   └── ldp_kafka_clientes.pipelines.yml
└── data_flows/
    └── bronze/
        └── dominios/                       # ONE folder PER domain, entity YAMLs inside
            ├── pagos/
            │   ├── pagos.yaml
            │   └── transacciones_tarjeta.yaml
            └── clientes/
                ├── asegurados.yaml
                └── beneficiarios.yaml      # PENDING: topic not created yet (skipped with warning)
```

---

## The framework core — what each file does

### `framework/kafka_ingest.py` — entrypoint / orchestration
The main library of every domain pipeline. Reads the pipeline parameters, loads the
connection YAML, validates the entities and registers, per entity: the **bronze
streaming table** (deserialized `payload` + `value_binary` + Kafka metadata) and the
**append flow to the shared DLQ**. All dataset definitions are generated from metadata —
this file never contains entity-specific logic.

### `framework/kf_config.py` — configuration & validation
- `pipeline_param(key)`: reads a pipeline parameter (fails fast with an actionable message if missing).
- `load_yaml(path)`: loads connection/entity YAMLs.
- `apply_env(table, env_suffix)`: applies the environment suffix to the catalog of a
  **qualified** table name; unqualified names pass through unchanged.
- `validate_entity(...)` / `collect_valid_entities(...)`: fault-tolerant validation of
  every entity YAML (required fields, valid identifiers, valid table names, no duplicate
  tables, parseable expectation SQL) plus pre-validation of `schema_subject` against the
  Schema Registry. Invalid entities are skipped; the rest continue.

### `framework/kf_connection.py` — external-world adapter
The only module that talks to the outside world:
- **Credentials** with priority: Unity Catalog secrets (`catalog.schema.secret`, catalog
  suffix defines the environment) → classic Databricks secret scopes → YAML literals (compatibility).
- **Kafka options** (SASL_SSL + PLAIN with Databricks shaded classes, CA truststore as PEM
  read from a UC Volume).
- **Schema Registry options** (Avro deserialization, PERMISSIVE mode) and a small REST
  client that lists registry subjects for pre-validation.

If anything changes in Aiven, Karapace or the secrets policy, this is the only file to touch.

### `framework/kf_source.py` — streaming source
Reads each entity's topic as a stream (connection defaults + per-entity overrides) and
produces the enriched source: `payload` (Avro-deserialized via `from_avro` against the
registry, PERMISSIVE mode), `key_string`, `value_binary` (base64), `topic`, `partition`,
`offset`, `kafka_timestamp`. Corrupt messages keep a NULL `payload` and flow to the DLQ
instead of aborting the pipeline.

### `framework/kf_quality.py` — data quality
Builds the valid-record condition (`payload` is not null + every expectation holds) and the
DLQ `reason` column: `deserialization_failed` or the comma-separated names of the failed
expectations.

### `framework/kf_runtime.py` — session registry
SDP injects the `spark` and `dbutils` globals **only into the main source file** of a
pipeline; imported modules do not receive them. The entrypoint calls
`kf_runtime.init(spark, dbutils)` first, and every module accesses the sessions through
`kf_runtime.spark` / `kf_runtime.dbutils` at call time (never at import time).

---

## Entity YAML — ingest a topic by writing metadata only

Each YAML inside `data_flows/bronze/dominios/<domain>/` describes one Kafka topic:

| Field | Required | Meaning |
| --- | --- | --- |
| `entity` | ✔ | Entity name (valid identifier); used for the DLQ flow name and defaults. |
| `topic` | ✔ | Kafka topic to subscribe to. |
| `schema_subject` | ✔* | Avro subject in the Schema Registry. Defaults to `<topic>-value`. |
| `bronze_table` | ✔ | Target table; `table` or `catalog.schema.table` (env suffix applies to the catalog). Defaults to `bronze_<entity>`. |
| `options` | — | Kafka reader overrides for this entity (e.g. `maxOffsetsPerTrigger`). |
| `expectations` | — | Quality rules: `name -> SQL expression` over the `payload` column. Failed rows go to the DLQ with the expectation names as `reason`. |

\* Validated against the registry at pipeline start: a missing subject skips the entity
with a warning (see `beneficiarios.yaml` for a live example of this pending state).

Current entities: `pagos` and `transacciones_tarjeta` (domain `pagos`), `asegurados`
(domain `clientes` — note its subject was registered WITHOUT the `-value` suffix), and
`beneficiarios` (domain `clientes`, pending topic creation).

---

## Connection YAML — one file per environment

`config/kafka_connection_<env>.yaml`, selected per pipeline via
`framework.connection_file: ${workspace.file_path}/config/kafka_connection_${bundle.target}.yaml`.

- **kafka**: `bootstrap_servers`, `security_protocol` (`SASL_SSL`), `sasl_mechanism`
  (`PLAIN`), UC secrets location (`secret_catalog` / `secret_schema` +
  `username_secret_key` / `password_secret_key`), `truststore_pem_file` (Aiven CA inside
  a UC Volume) and reader `defaults` (`startingOffsets: earliest`, `failOnDataLoss`,
  `maxOffsetsPerTrigger`) that each entity can override.
- **schema_registry**: Karapace URL + its own UC secrets, `deserialization_mode:
  PERMISSIVE` and `schema_evolution_mode`.
- **framework**: `dlq_table` (shared DLQ target, catalog gets the env suffix).

No credentials live in the YAMLs — they are UC secrets with the same key names in every
environment (`kafka_username`, `kafka_password`, `schema_registry_username`,
`schema_registry_password`), resolved at runtime from the environment's catalog.

---

## Example — ingest a new topic into the `pagos` domain

1. Create `data_flows/bronze/dominios/pagos/prestamos.yaml`:

```yaml
# =============================================================================
# Entity: prestamos (pagos domain — LDP_Kafka_pagos pipeline)
# To ingest a new entity: copy this file into the domain's folder,
# adjust the parameters and relaunch the pipeline. The framework generates:
#   - bronze.sch_stream_app_banca.prestamos (deserialized payload + value_binary + Kafka metadata)
#   - dlq_prestamos flow to the environment's shared DLQ (bronze_<env>.sch_stream_app_banca.kafka_dlq)
# =============================================================================

entity: prestamos
topic: banco.prestamos
schema_subject: banco.prestamos-value
bronze_table: bronze.sch_stream_app_banca.prestamos

# Optional: overrides the kafka_connection.yaml defaults
options:
  maxOffsetsPerTrigger: "20000"

# Optional: quality expectations (SQL expressions over the payload column).
# Rows that DO NOT comply go to the DLQ with the name of the failed expectation.
expectations:
  prestamo_id_presente: "payload.prestamo_id IS NOT NULL"
  monto_valido: "payload.monto >= 0"
```

2. Restart the domain pipeline (no code changes, no library changes).

The framework will automatically:
- register the bronze streaming table `bronze_dev.sch_stream_app_banca.prestamos`
  (in dev; `bronze_uat` / `bronze_prod` in the other targets),
- backfill the topic from `startingOffsets: earliest`,
- route rows that fail deserialization or the expectations to the shared DLQ with a reason.

If the topic or its subject do not exist yet, the entity is skipped with a warning and
picked up on a later restart once they exist — nothing else to do.

### Adding a whole new domain
1. Create `data_flows/bronze/dominios/<domain>/` with one YAML per entity.
2. Copy a resource file in `resources/` (e.g. `ldp_kafka_<domain>.pipelines.yml`) listing
   the 6 framework libraries and the three `framework.*` parameters.
3. Deploy the bundle (or create the standalone pipeline with the same libraries and
   configuration) and launch it.

---

## Environments, security & prerequisites

- **Catalogs per environment**: `bronze_dev` / `bronze_uat` / `bronze_prod` (created
  manually). The `kafka_environment` variable in `databricks.yml` maps each DAB target to
  its suffix; qualified table names are rewritten by `apply_env`.
- **Secrets**: 4 UC secrets per environment catalog, in schema `sch_stream_app_banca`.
- **Truststore**: the Aiven CA PEM lives in a UC Volume per environment
  (`/Volumes/bronze_<env>/sch_stream_app_banca/kafka_config/aiven_ca.pem`).
- **Shared DLQ**: `bronze_<env>.sch_stream_app_banca.kafka_dlq`, a Delta table created
  manually per environment (`domain_name`, `topic_name`, `key_string`, `value_binary`,
  `partition`, `offset`, `kafka_timestamp`, `reason`, `_ingested_at`).
- **Before deploying uat/prod** (see the REQUIREMENT note in their connection files):
  create the `bronze_uat` / `bronze_prod` catalog, schema `sch_stream_app_banca`, volume
  `kafka_config` with `aiven_ca.pem`, and the 4 UC secrets.

## Deploying & running

```bash
databricks bundle validate --target dev     # or uat / prod
databricks bundle deploy  --target dev
```

In the workspace UI: **Deployments** panel → deploy with the rocket 🚀, run a pipeline
by hovering it and clicking **Run**. The dev pipelines (`LDP_Kafka_pagos`,
`LDP_Kafka_clientes`) are triggered updates (not continuous); each update reads the
entity YAMLs fresh, so adding an entity only needs a restart.

## Documentation

- [Declarative Automation Bundles in the workspace](https://docs.databricks.com/aws/en/dev-tools/bundles/workspace-bundles)
- [Declarative Automation Bundles configuration reference](https://docs.databricks.com/aws/en/dev-tools/bundles/reference)
- [Lakeflow Spark Declarative Pipelines](https://docs.databricks.com/aws/en/pipelines)
