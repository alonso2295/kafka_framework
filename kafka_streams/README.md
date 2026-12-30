# kafka_streams — Kafka → Lakehouse Ingestion Framework

Metadata-driven ingestion framework built on **Lakeflow Spark Declarative Pipelines (SDP)**.
It ingests Avro messages from a Kafka cluster (Aiven) through the **Schema Registry**
(Karapace) with **SASL_SSL / PLAIN** authentication, and publishes governed bronze
tables to Unity Catalog. One generic core, zero per-project code: an entire domain
pipeline is pure **YAML metadata**.

The project is a **Declarative Automation Bundle (DAB)** with `dev` / `uat` / `prod`
targets and two domain pipelines (`payments`, `customers`) that share the same core,
the same connection files and the same shared DLQ.

How-to guides: [ingest a new topic](docs/adding_topics_and_pipelines.md) ·
[create a new pipeline](docs/adding_topics_and_pipelines.md#guide-2--create-a-new-pipeline-new-domain).

---

## How it works

Every domain pipeline loads the same entrypoint (`framework/kafka_ingest.py`) as its
source library, plus the `kf_*.py` modules. The entrypoint **only orchestrates**:
it reads two pieces of metadata and registers the datasets dynamically at pipeline start.

```
  Kafka cluster (Aiven, SASL_SSL/PLAIN)          Schema Registry (Karapace)
        │  topic <domain>.<entity>                     │ Avro schema per subject
        └──────────────────┬───────────────────────────┘
                           ▼
        kafka_ingest.py  (entrypoint, library of every domain pipeline)
                           │  for each valid entity YAML it registers:
                           ▼
  bronze_<env>.sch_stream_app_banca_raw.<entity>     (raw streaming table: EVERY
       │                                            message; the SINGLE Kafka
       │                                            reader of the topic)
       ├─ deserialized ─► bronze_<env>.sch_stream_app_banca.<entity>  (streaming table)
       └─ poison pills ─► bronze_<env>.sch_stream_app_banca.kafka_dlq (shared Delta sink:
                           deserialization_failed + payload VARIANT)
```

Two metadata inputs (both configured via pipeline parameters, `Settings -> Configuration`):

| Parameter | Meaning |
| --- | --- |
| `framework.connection_file` | Path to `config/kafka_connection_<env>.yaml`: brokers, Schema Registry, credentials, DLQ target. |
| `framework.entities_dir` | Folder with the domain's entity YAMLs. **Its name defines the domain.** |
| `framework.environment` | Optional suffix: `dev \| uat \| prod`. Suffixed to the catalog of qualified table names in the **shared** entity YAMLs (`bronze.s.t -> bronze_dev.s.t`). Empty = no suffix. The per-environment connection file already carries final values (raw_schema, dlq_table, secret_catalog). |

**Fault tolerance:** an entity with a malformed YAML, invalid fields or a subject missing
from the Schema Registry is **skipped with a warning**; the other entities (and the DLQ)
keep ingesting. The only global requirement is a valid connection YAML.

**Shared DLQ (technical failures only):** one Delta table per environment, created
manually. Every pipeline appends to it through its own local Delta sink, tagging each
row with `domain_name` for triage. It stores ONLY records that could not be
deserialized (poison pills: `reason = deserialization_failed`), with the original
message as base64 bytes and `payload` (VARIANT) for replay. Business quality rules
are NOT evaluated at bronze — they belong to the silver layer.

---

## Repository structure

```
kafka_streams/
├── databricks.yml                          # DAB definition: variables + dev/uat/prod targets
├── README.md
├── docs/
│   └── adding_topics_and_pipelines.md      # how-to guides: new topic, new pipeline
├── config/                                 # ONE connection file PER environment
│   ├── kafka_connection_dev.yaml
│   ├── kafka_connection_uat.yaml
│   └── kafka_connection_prod.yaml
├── framework/                              # generic, project-agnostic core
│   ├── kafka_ingest.py                     # entrypoint: orchestrates and registers datasets
│   ├── kf_config.py                        # parameters, YAML loading, env suffix, validation
│   ├── kf_connection.py                    # external-world adapter: secrets + Kafka/SR options
│   ├── kf_source.py                        # streaming topic read + Avro deserialization
│   ├── kf_quality.py                       # technical validity: bronze/DLQ split
│   └── kf_runtime.py                       # spark/dbutils session registry
├── resources/                              # DAB resources: ONE pipeline per domain
│   ├── ldp_kafka_payments.pipelines.yml
│   └── ldp_kafka_customers.pipelines.yml
└── data_flows/
    ├── bronze/
    │   ├── domains/                        # ONE folder PER domain, entity YAMLs inside
    │   │   ├── payments/
    │   │   │   ├── payment.yaml
    │   │   │   └── transaction.yaml
    │   │   └── customers/
    │   │       └── customer.yaml
    │   └── generators/                     # dev helpers: dummy-data producers for testing
    │       └── dummy_data_customers.ipynb
    └── silver/                             # placeholder for the silver layer (not implemented yet)
        └── domains/
```

---

## The framework core — what each file does

### `framework/kafka_ingest.py` — entrypoint / orchestration
The main library of every domain pipeline. Reads the pipeline parameters, loads the
connection YAML, validates the entities and registers, per entity, three datasets: the
**raw staging streaming table** (`bronze_<env>.sch_stream_app_banca_raw.<entity>` — the
SINGLE Kafka reader, holding every message), the **bronze streaming table** (every
deserialized record, derived from raw — no second Kafka read) and the **append flow to
the shared DLQ** (poison pills only — failed deserialization, with `payload` as
VARIANT). All dataset definitions are generated from metadata — this file never
contains entity-specific logic.

### `framework/kf_config.py` — configuration & validation
- `pipeline_param(key)`: reads a pipeline parameter (fails fast with an actionable message if missing).
- `load_yaml(path)`: loads connection/entity YAMLs.
- `apply_env(table, env_suffix)`: applies the environment suffix to the catalog of a
  **qualified** table name; unqualified names pass through unchanged. Suffixing
  applies only to the **shared** entity YAMLs — values in the per-environment
  connection YAML (like `raw_schema` or `secret_catalog`) are final.
- `validate_entity(...)` / `collect_valid_entities(...)`: fault-tolerant validation of
  every entity YAML (required fields, valid identifiers, valid bronze/raw table names,
  no duplicate tables) plus pre-validation of `schema_subject` against the Schema
  Registry. A legacy `expectations` key is ignored with a warning (business rules are
  silver's responsibility). Invalid entities are skipped; the rest continue.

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

### `framework/kf_quality.py` — technical validity
Minimal bronze/DLQ split: a record is technically valid when its `payload` deserialized
(`from_avro` PERMISSIVE leaves NULL for poison pills). The DLQ `reason` is always
`deserialization_failed` — business quality rules are NOT evaluated here; they belong
to the silver layer.

### `framework/kf_runtime.py` — session registry
SDP injects the `spark` and `dbutils` globals **only into the main source file** of a
pipeline; imported modules do not receive them. The entrypoint calls
`kf_runtime.init(spark, dbutils)` first, and every module accesses the sessions through
`kf_runtime.spark` / `kf_runtime.dbutils` at call time (never at import time).

---

## Entity YAML — ingest a topic by writing metadata only

Each YAML inside `data_flows/bronze/domains/<domain>/` describes one Kafka topic:

| Field | Required | Meaning |
| --- | --- | --- |
| `entity` | ✔ | Entity name (valid identifier); used for the DLQ flow name and defaults. |
| `topic` | ✔ | Kafka topic to subscribe to. |
| `schema_subject` | ✔* | Avro subject in the Schema Registry. Defaults to `<topic>-value`. |
| `bronze_table` | ✔ | Target bronze table; `table` or `catalog.schema.table` (env suffix applies to the catalog). Defaults to `bronze_<entity>`. |
| `raw_table` | — | Raw staging table override; defaults to `framework.raw_schema` + entity name (`bronze_<env>.sch_stream_app_banca_raw.<entity>`). |
| `options` | — | Kafka reader overrides for this entity (e.g. `maxOffsetsPerTrigger`). |
| `expectations` | — | **Ignored (legacy).** Business quality rules are no longer applied at bronze; a warning is logged. They will live in the silver layer. |

\* Validated against the registry at pipeline start: a missing subject skips the entity
with a warning, and the entity activates on a later restart once the subject
is registered.

Current entities: `payment` and `transaction` (domain `payments`) and `customer`
(domain `customers`); all subjects follow the `<topic>-value` convention.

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
- **framework**: `raw_schema` and `dlq_table` — FINAL per-environment values (raw staging schema and shared DLQ target), like `secret_catalog`.

No credentials live in the YAMLs — they are UC secrets with the same key names in every
environment (`kafka_username`, `kafka_password`, `schema_registry_username`,
`schema_registry_password`), resolved at runtime from the environment's catalog.

---

## Quick reference — adding topics & pipelines

**Ingest a new topic into an existing domain** (e.g. `refund` in `payments`): copy an
entity YAML into the domain's folder, adjust `entity`, `topic`, `schema_subject` and
`bronze_table`, and restart the pipeline — the framework picks it up on the next update,
no code or library changes. Full guide:
[docs/adding_topics_and_pipelines.md](docs/adding_topics_and_pipelines.md).

**Create a new pipeline (new domain)** (e.g. `loans`): create
`data_flows/bronze/domains/loans/` with one entity YAML per topic, copy
`resources/ldp_kafka_payments.pipelines.yml` as `resources/ldp_kafka_loans.pipelines.yml`,
and validate + deploy the bundle. Full guide:
[docs/adding_topics_and_pipelines.md](docs/adding_topics_and_pipelines.md#guide-2--create-a-new-pipeline-new-domain).

---

## Environments, security & prerequisites

- **Catalogs per environment**: `bronze_dev` / `bronze_uat` / `bronze_prod` (created
  manually). The `kafka_environment` variable in `databricks.yml` maps each DAB target to
  its suffix; qualified table names are rewritten by `apply_env`.
- **Secrets**: 4 UC secrets per environment catalog, in schema `sch_stream_app_banca`.
- **Truststore**: the Aiven CA PEM lives in a UC Volume per environment
  (`/Volumes/bronze_<env>/sch_stream_app_banca/kafka_config/aiven_ca.pem`).
- **Raw staging schema**: `bronze_<env>.sch_stream_app_banca_raw`, created manually per
  environment (`dev` already exists). Holds the framework's `raw_<entity>` tables — the
  single Kafka reader per entity. Internal to the framework: consumers read the bronze
  tables; grant the raw schema only to data engineering.
- **Shared DLQ (technical failures only)**: `bronze_<env>.sch_stream_app_banca.kafka_dlq`,
  a Delta table created manually per environment (`domain_name`, `topic_name`,
  `key_string`, `value_binary`, `payload` VARIANT, `partition`, `offset`,
  `kafka_timestamp`, `reason` (always `deserialization_failed`), `_ingested_at`).
  Business quality rules live in the silver layer (future).
- **Before deploying uat/prod** (see the REQUIREMENT note in their connection files):
  create the `bronze_uat` / `bronze_prod` catalog, schemas `sch_stream_app_banca` and
  `sch_stream_app_banca_raw`, volume `kafka_config` with `aiven_ca.pem`, and the 4 UC
  secrets.

## Deploying & running

```bash
databricks bundle validate --target dev     # or uat / prod
databricks bundle deploy  --target dev
```

In the workspace UI: **Deployments** panel → deploy with the rocket 🚀, run a pipeline
by hovering it and clicking **Run**. The domain pipelines (`LDP_Kafka_payments`,
`LDP_Kafka_customers` — prefixed `[dev jamd221195]` in the dev target) are triggered
updates (not continuous); each update reads the entity YAMLs fresh, so adding an entity
only needs a restart.

## Documentation

- [Declarative Automation Bundles in the workspace](https://docs.databricks.com/aws/en/dev-tools/bundles/workspace-bundles)
- [Declarative Automation Bundles configuration reference](https://docs.databricks.com/aws/en/dev-tools/bundles/reference)
- [Lakeflow Spark Declarative Pipelines](https://docs.databricks.com/aws/en/pipelines)
