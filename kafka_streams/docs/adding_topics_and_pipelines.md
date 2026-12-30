# How-to guides — ingest a new topic & create a new pipeline

The two everyday tasks on the kafka_streams framework. Both are pure metadata /
configuration work: the framework core is never modified.

| Task | Effort | Where
| --- | --- | --- |
| [Ingest a new topic into an existing domain](#guide-1--ingest-a-new-topic-into-an-existing-domain) | one YAML file + pipeline restart | `data_flows/bronze/domains/<domain>/` |
| [Create a new pipeline (new domain)](#guide-2--create-a-new-pipeline-new-domain) | one folder of YAMLs + one DAB resource + deploy | `data_flows/bronze/domains/` + `resources/` |

---

## Guide 1 — Ingest a new topic into an existing domain

Example: a new `refund` topic for the `payments` domain (`LDP_Kafka_payments` pipeline).

### Prerequisites

1. **The Kafka topic exists** (e.g. created from the Aiven console).
2. **The Avro schema is registered in the Schema Registry** under subject `<topic>-value`
   (the convention). If the subject has a different name, set `schema_subject`
   explicitly. The framework pre-validates subjects at pipeline start (`GET /subjects`):
   a missing subject **skips the entity with a warning**, and the entity activates
   automatically on a later restart once the subject is registered.
3. **The bronze table is not used by another entity** — duplicate `bronze_table`
   values are rejected at pipeline start.

### Step 1 — Create the entity YAML

Create `data_flows/bronze/domains/payments/refund.yaml`:

```yaml
# =============================================================================
# Entity: refund (payments domain — LDP_Kafka_payments pipeline)
# To ingest a new entity: copy this file into the domain's folder,
# adjust the parameters and relaunch the pipeline. The framework generates:
#   - bronze.sch_stream_app_banca.refund (deserialized payload + value_binary + Kafka metadata)
#   - an append flow routing failed rows to the environment's shared DLQ
#     (bronze_<env>.sch_stream_app_banca.kafka_dlq)
# =============================================================================

entity: refund
topic: payments.refund
schema_subject: payments.refund-value    # optional: defaults to "<topic>-value"
bronze_table: bronze.sch_stream_app_banca.refund

# Optional: overrides the kafka_connection_<env>.yaml reader defaults
options:
  maxOffsetsPerTrigger: "20000"

# Optional: quality expectations (SQL expressions over the payload column).
# Rows that DO NOT comply go to the DLQ with the name of the failed expectation.
expectations:
  refund_id_present: "payload.refund_id IS NOT NULL"
  amount_valid: "payload.amount >= 0"
```

Full field reference: the *Entity YAML* section in the [central README](../README.md).

### Step 2 — Make the file reachable by the pipeline

- **dev**: the target syncs the repo folder in place, so a file created in the
  workspace repo (or arriving with a git pull + sync) is immediately readable.
  Nothing to deploy.
- **uat / prod**: files are copied into the bundle's root at deploy time, so run
  `databricks bundle deploy --target uat` (or `prod`) so the new YAML is included.

### Step 3 — Restart the domain pipeline

Every triggered update reads the entity YAMLs **fresh at start**: no library or code
change is needed. Pipelines page → hover `LDP_Kafka_payments` → **Run** (the dev
pipelines are named `[dev jamd221195] LDP_Kafka_payments`).

### Step 4 — Verify

- The bronze streaming table `bronze_dev.sch_stream_app_banca.refund` exists
  (`bronze_uat` / `bronze_prod` in the other targets), with the deserialized `payload`
  struct, `value_binary` and the Kafka metadata columns.
- The topic is backfilled from `startingOffsets: earliest` (unless the entity
  overrides it).
- Rows that fail deserialization or the expectations land in the shared DLQ
  (`bronze_<env>.sch_stream_app_banca.kafka_dlq`) with a `reason`.

### Troubleshooting

| Symptom | Cause / fix |
| --- | --- |
| `Skipping entity ...` warning at pipeline start | Malformed YAML, invalid identifier, duplicate `bronze_table`, or subject not in the registry — read the warning message. A missing subject alone is not an error: the entity activates on a later restart. |
| Entity rejected when `expectations:` holds only comments | YAML parses the section as `None` and validation rejects the entity. Use `expectations: {}` or remove the key entirely. |
| `RuntimeError: domain '<domain>' has no valid entities` | No entity YAML passed validation — fix at least one entity and restart. |

---

## Guide 2 — Create a new pipeline (new domain)

Example: a new `loans` domain. A domain pipeline is **one folder of entity YAMLs +
one DAB resource**; it reuses the shared core, the connection files and the shared DLQ.

### Step 1 — Entities

Create `data_flows/bronze/domains/loans/` with one entity YAML per topic, exactly
as in [guide 1](#guide-1--ingest-a-new-topic-into-an-existing-domain). The folder
basename defines the domain — it is recorded in the DLQ's `domain_name` column.

### Step 2 — Pipeline resource

Copy `resources/ldp_kafka_payments.pipelines.yml` as
`resources/ldp_kafka_loans.pipelines.yml` and adjust the three domain-specific values:

```yaml
resources:
  pipelines:
    ldp_kafka_loans:
      name: LDP_Kafka_loans
      catalog: ${var.pipeline_catalog}
      target: ${var.pipeline_schema}
      serverless: true
      continuous: false
      libraries:
        - file:
            path: ${workspace.file_path}/framework/kafka_ingest.py
        - file:
            path: ${workspace.file_path}/framework/kf_config.py
        - file:
            path: ${workspace.file_path}/framework/kf_connection.py
        - file:
            path: ${workspace.file_path}/framework/kf_source.py
        - file:
            path: ${workspace.file_path}/framework/kf_quality.py
        - file:
            path: ${workspace.file_path}/framework/kf_runtime.py
      configuration:
        framework.connection_file: ${workspace.file_path}/config/kafka_connection_${bundle.target}.yaml
        framework.entities_dir: ${workspace.file_path}/data_flows/bronze/domains/loans
        framework.environment: ${var.kafka_environment}
```

Only three things change per domain: the resource key, `name`, and
`framework.entities_dir`. The six framework libraries (`kafka_ingest.py` is the
entrypoint) and the remaining parameters are identical for every domain, and every
environment picks its connection file automatically through `${bundle.target}`.

### Step 3 — uat / prod prerequisites (only if you will deploy those targets)

Per environment, before the first deploy: the `bronze_<env>` catalog, the
`sch_stream_app_banca` schema, the `kafka_config` volume with `aiven_ca.pem`, the four
UC secrets and the shared DLQ table. Details in the *Environments, security &
prerequisites* section of the [central README](../README.md) and in the REQUIREMENT
note at the top of each `config/kafka_connection_<env>.yaml`. `dev` is already set up.

### Step 4 — Validate, deploy, launch

```bash
databricks bundle validate --target dev
databricks bundle deploy  --target dev
```

(The **Deployments** panel in the workspace UI works too.) Then run `LDP_Kafka_loans`
exactly as in guide 1, step 3.

### Alternative — standalone pipeline (not recommended)

A pipeline created from the UI with the same six libraries by absolute path
(`/Workspace/Users/<user>/kafka_framework/kafka_streams/framework/*.py`) and the same
three `framework.*` parameters works too, but it lives outside source control —
prefer the DAB resource.
