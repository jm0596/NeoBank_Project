# NeoBank Project

**NeoBank Project** is a Databricks-based banking data engineering and analytics solution. It ingests core banking data from **Azure SQL Database** and CSV files stored in a **Databricks Unity Catalog Volume**, builds auditable Bronze and Silver layers, creates Gold analytics tables, and exposes executive KPIs in an AI/BI dashboard.

## Overview

The project implements a metadata-driven, end-to-end pipeline:

1. **Ingestion:** read active tables from Azure SQL Database or the Databricks-native CSV source.
2. **Bronze:** persist raw source data as Delta tables with ingestion timestamps.
3. **Silver:** standardize ingestion using `FULL`, `APPEND`, or `MERGE` strategies, driven by per-table parameters and watermarks.
4. **Gold:** build five analytical outputs for customer, branch, risk, transaction-channel, and daily KPI analysis.
5. **Observability:** record each table/run status in `banking.metadata.pipeline_runs` and send an HTML execution summary by email.
6. **Consumption:** serve four executive counters from `banking.gold.customer_360`.

The current Jobs are configured for manual orchestration; no recurring schedule is defined.

## Architecture

```text
Azure SQL Database (JDBC)      ┐
                               ├─ Source discovery ─ Bronze Delta ─ Silver Delta ─ Gold Delta ─ AI/BI dashboard
UC Volume CSV (Auto Loader)   ┘
                         │                 │              │
                         │                 └ parameters    └ run audit / watermark
                         └ per-table ingestion and transformation notebooks
```

The pipeline is not a single monolithic notebook. Metadata controls table discovery, load order, source details, primary keys, load types, and watermark columns. A master job fans each source out into per-table processing jobs and then executes Gold transformations and notification.

### Source platforms

- **Relational source:** Azure SQL Database. Databricks connects directly with the Microsoft SQL Server JDBC driver over port `1433` using credentials stored in Databricks Secrets. Configure Azure SQL firewall/network rules to permit the Databricks compute network.
- **CSV source:** Databricks-native storage in the Unity Catalog Volume `banking.source.volume`. Files land in the two registered volume folders and are read directly by Auto Loader; there is no external Azure Blob Storage connector or extraction system.

## Repository structure

| Path | Purpose |
| --- | --- |
| `01_Setup_Metadata/01_Setup_Metadata` | Creates the `banking` catalog, `metadata` and `source` schemas, metadata Delta tables, source volume, and registers six source tables. **Drops the four metadata tables on initialization**, so treat it as a setup/reset notebook. |
| `01_Setup_Metadata/02_Check_Metadata` | Validation queries for source registry, parameters, watermarks, and pipeline run audit history. |
| `02_Source_to_Silver/00_Setup_Secret_Scope` | Creates/populates the `banking-scope` secret scope and connection/Gmail secrets. **Contains hard-coded example credentials that must be replaced.** |
| `02_Source_to_Silver/01_Read_Tables_List` | Filters active tables by `source_system`, orders them by `load_order`, and passes their metadata to subsequent tasks. |
| `02_Source_to_Silver/02_Read_table_Parameters` | Reads a table's load type, primary key, and watermark column, then passes them to ingestion and transformation. |
| `02_Source_to_Silver/03_Source_to_Bronze` | Reads Azure SQL Database through JDBC or Unity Catalog Volume CSV through Auto Loader and appends to Bronze. Updates run audit on failure. |
| `02_Source_to_Silver/04_Bronze_to_Silver` | Applies `FULL`, `APPEND`, or `MERGE` logic, updates watermarks, and writes final run status, record count, and error message. |
| `03_Silver_to_Gold/01_Silver_to_Gold_Driver` | Creates the Gold schema, writes run audit, and dynamically invokes `gold_transformations/<table_name>`. |
| `03_Silver_to_Gold/gold_transformations/` | Five Gold transformation notebooks; each returns its output row count to the driver. |
| `04_Email_Notification/01_Send_Email` | Aggregates a run's audit rows, determines overall status, and sends an HTML summary through Gmail SMTP. |
| `05_Dashboard/` | Reserved dashboard folder; the dashboard itself is `NeoBank_Dashboard.lvdash.json`. |
| `NeoBank_Dashboard.lvdash.json` | AI/BI dashboard with executive counters. |

## Prerequisites

- A Databricks workspace with a compatible compute cluster and Unity Catalog.
- Permission to create the `banking` catalog and its schemas, tables, and volume.
- Network access from the Databricks cluster to Azure SQL Database on port `1433`; permit access from the workspace/serverless network in the Azure SQL firewall rules.
- Azure SQL Database credentials with read access to the configured source tables.
- Write access to `banking.source.volume` and two Auto Loader-readable CSV landing directories under `/Volumes/banking/source/volume/`:
  - `credit_bureau_reports/`
  - `payment_gateway_logs/`
- A Gmail app password if email notifications are required.
- Jobs permissions to run the four configured Lakeflow Jobs.

## Configuration

### Metadata

The setup notebook creates and populates:

| Table | Role |
| --- | --- |
| `banking.metadata.tables` | Source registry: logical name, source system/schema/table or volume path, target schemas, active flag, and load order. |
| `banking.metadata.table_parameters` | Per-table `load_type`, `primary_key`, and `watermark_column`. |
| `banking.metadata.table_watermarks` | Last successful watermark value and timestamp for incremental loads. `FULL` loads do not require a watermark. |
| `banking.metadata.pipeline_runs` | Audit by `run_id`, `table_id`, and layer with timestamps, status, record count, and error details. |

### Source registry

| ID | Source | Table / path | Load type | Key | Watermark |
| --- | --- | --- | --- | --- | --- |
| 1 | Azure SQL | `banking.customers` | `MERGE` | `customer_id` | `updated_at` |
| 2 | Azure SQL | `banking.accounts` | `MERGE` | `account_id` | `updated_at` |
| 3 | Azure SQL | `banking.transactions` | `APPEND` | `txn_id` | `txn_timestamp` |
| 4 | Azure SQL | `banking.branches` | `FULL` | `branch_code` | — |
| 5 | UC Volume CSV | `/Volumes/banking/source/volume/credit_bureau_reports/` | `MERGE` | `customer_id` | `bureau_pull_date` |
| 6 | UC Volume CSV | `/Volumes/banking/source/volume/payment_gateway_logs/` | `APPEND` | `txn_id` | `processed_timestamp` |

> The configured Azure SQL `source_schema` is `banking`; change this only if your actual source database schema differs. Names are validated by reading the registered source table through JDBC.

### Secrets

Two Databricks secret scope entries are expected:

- `banking-scope/sqlserver-connection-json`: JSON with `host`, `port`, `database`, `user`, `password`, and JDBC `driver`.
- `banking-scope/gmail_api_key`: Gmail app password used for SMTP authentication.

The setup notebook stores these values through the Databricks Secrets API and retrieves them with `dbutils.secrets`. **Do not commit credentials.** Replace the current hard-coded example values in `00_Setup_Secret_Scope`, run it once in a secured workspace, and rotate any credential that was exposed. This README intentionally contains no credential values.

## Setup and running

### First-time setup

1. Create the required tables in Azure SQL Database and land the CSV files in the two Databricks Unity Catalog Volume folders.
2. Securely edit `00_Setup_Secret_Scope` and execute it to create/verify the secrets.
3. Execute `01_Setup_Metadata` to create the catalog, metadata tables, source volume, and source registry. Because it drops metadata tables first, avoid running it casually against an established environment.
4. Validate `02_Check_Metadata`: all six tables should be active, parameters should match the table above, and initial watermarks should be present for incremental tables.

### Preferred execution: master job

Run **NeoBank Master Job**. Its task graph is:

```text
Source_to_Silver-SQLSERVER ┐
                           ├─ Silver_to_Gold ─ Send_Email
Source_to_Silver-blob      ┘
```

Both ingestion branches run concurrently after the master run starts. The Gold job waits for both to finish, and email notification waits for Gold. The master passes its own `run_id` through every child job so all audit rows share a common run identifier.

The outer `NeoBank_Source_to_Silver` job discovers tables for the selected `source_system` and runs `NeoBank_Source_to_Silver_Inner` once per table. Each inner job performs **parameters → Bronze → Silver** in order. The Gold job similarly loops over discovered table metadata and invokes the matching transformation notebook by name.

### Manual notebook execution

For debugging only, pass the expected widgets explicitly. The table-level notebooks require `table_metadata`, `table_parameters`, and `run_id`; `01_Read_Tables_List` requires `source_system`; `01_Silver_to_Gold_Driver` requires `run_id` and `table_metadata`; email notification requires `run_id`. Manual execution is easier with the Jobs because they propagate metadata and task values automatically.

## Data layers and processing semantics

### Bronze

- Target schema: `banking.bronze`.
- Azure SQL rows are read directly with JDBC and appended to Delta.
- Unity Catalog Volume CSV files are ingested directly with Auto Loader using header inference, a schema location, a Delta checkpoint, and `availableNow` triggering.
- Every batch receives `insert_timestamp`; Bronze is append-oriented rather than a deduplicated current-state layer.
- Bronze writes do **not** advance watermarks; Silver performs that update after successful processing.
- If source reading or Bronze writing fails, the existing pipeline-run audit row is marked `FAILED` with an error message.

### Silver

- Target schema: `banking.silver`.
- Adds `insert_timestamp` and `update_timestamp` audit columns.
- `FULL`: overwrites the target with the current Bronze read.
- `APPEND`: appends filtered new Bronze records.
- `MERGE`: inserts new primary keys and updates matching primary keys using Delta `MERGE`.
- For `APPEND` and `MERGE`, both source extraction and Bronze processing use the stored watermark. After Silver succeeds, the maximum observed watermark advances to the table's watermark registry.
- Run audit is updated in a `finally` block, capturing success or failure, records read, end time, and error text.

### Gold outputs

| Output | Description / grain |
| --- | --- |
| `banking.gold.customer_360` | One row per customer, enriched with branch name, account totals, balance, transaction totals, latest credit report attributes, and a value segment. Segments: `HIGH_VALUE` at balance ≥ 500,000; `MEDIUM_VALUE` at ≥ 100,000; otherwise `LOW_VALUE`. |
| `banking.gold.branch_performance` | Branch-level customers, accounts, deposits, transactions, and transaction amount, aggregated across customer-to-branch relationships. |
| `banking.gold.daily_bank_kpi` | Daily transaction metrics combined with customer, account/balance, and credit aggregates. The customer/account/credit metrics are snapshot-like values repeated on each transaction date. |
| `banking.gold.risk_customer_summary` | Credit-risk aggregation by `risk_grade`, including report count, active external loans, and overdue amount. It aggregates the credit-report source rather than deduplicating to the latest report per customer. |
| `banking.gold.transaction_channel_summary` | Daily gateway/device combinations with transaction counts, successful/failed counts, and average processing time. |

Each transformation recreates its Gold table and then exits with a row count, which the Gold driver writes into the audit table.

## Orchestration and audit

Configured Jobs:

- **NeoBank Master Job:** source fan-out, Gold dependency, and email notification.
- **NeoBank_Source_to_Silver:** table discovery and per-table fan-out for a source system.
- **NeoBank_Source_to_Silver_Inner:** parameters, Bronze ingestion, and Silver transformation for one table.
- **NeoBank_Silver_to_Gold:** Gold fan-out using the same table-discovery notebook.

Monitor `banking.metadata.pipeline_runs` by `run_id`. Status values observed in code include `INPROGRESS`, `SUCCESS`, and `FAILED`. Email reports include table ID/name, layer, start/end time, status, records, and error details. The email is marked `FAILED` if any audited row for the run is not successful; it does not establish whether a scheduled trigger or parent task failed outside the audited tables.

## Dashboard

`NeoBank_Dashboard` contains an **Executive Dashboard** with four counters:

- Total distinct customers from `customer_360`.
- Total deposits as the sum of customer balances.
- Total transactions as the sum of per-customer transaction counts.
- High-risk customers filtered by `risk_grade = 'high'`.

The four counters should represent different analytical dimensions; do not add them together. Gold transformations recreate the dashboard's source table on each run. Refresh the dashboard after a successful Gold execution.

## Security and operational notes

- Keep Azure SQL Database and Gmail credentials in Databricks Secrets, not notebooks, source control, or audit email.
- Grant only the required catalog/schema/table and volume permissions to the Jobs' run-as identity.
- The initialization notebook drops metadata tables; use a targeted maintenance change for an existing deployment.
- Bronze retains append history; Silver full/merge logic is where current state is maintained.
- Watermarks assume source timestamps are reliable and ordered. Late-arriving rows with timestamps older than the stored watermark can be skipped by incremental logic.
- Azure SQL Database connectivity requires database firewall, private-network, or workspace-network configuration; JDBC failures should be diagnosed from the run audit and task logs. CSV ingestion needs only Unity Catalog Volume access, not Azure Storage credentials.
- The `05_Dashboard/New Notebook...` file is empty and does not form part of the pipeline.

## Support

For pipeline questions, inspect `banking.metadata.pipeline_runs` and the relevant Job task output. For dashboard questions, validate that the Gold transformations completed successfully before refreshing the dashboard.

---

# Detailed implementation guide

## 1. Logical asset map

### Catalog and schemas

| Unity Catalog object | Used for |
| --- | --- |
| `banking` | Root catalog for this project. |
| `banking.metadata` | Table registry, parameters, watermarks, and run audit. |
| `banking.source` | Hosts `source.volume`, the project-local CSV landing and Auto Loader state area. |
| `banking.bronze` | Raw ingestion Delta tables. |
| `banking.silver` | Processed/current-source Delta tables used by Gold transformations. |
| `banking.gold` | Five curated analytics tables and dashboard inputs. |
| `/Volumes/banking/source/volume` | CSV landing area. Subfolders `_schema` and `_checkpoints` hold Auto Loader state. |

The catalog is not a live replica of the Azure database. Only the four relational tables registered above are extracted.

### Notebook responsibilities and outputs

| Notebook | Inputs | Primary output |
| --- | --- | --- |
| `01_Setup_Metadata` | Workspace setup execution | Catalog/schemas, metadata tables, source volume, table registrations. |
| `02_Check_Metadata` | Existing metadata tables | Queryable validation of registry, parameters, watermarks, and runs. |
| `00_Setup_Secret_Scope` | Values supplied in its first cell | Databricks Secrets scope and two secret entries. |
| `01_Read_Tables_List` | `source_system` | Task value `tables_metadata`, containing active registry rows ordered by `load_order`. |
| `02_Read_table_Parameters` | `table_metadata` | Task value `table_parameters`, a dictionary with `load_type`, `primary_key`, and `watermark_column`. |
| `03_Source_to_Bronze` | `table_metadata`, `table_parameters`, `run_id` | `banking.bronze.<table_name>` and Bronze-phase audit rows. |
| `04_Bronze_to_Silver` | Same widget set as Bronze | `banking.silver.<table_name>`, advanced watermark, and final Silver audit. |
| `01_Silver_to_Gold_Driver` | `run_id`, `table_metadata` | `banking.gold` schema, Gold audit, and one dynamically invoked transformation. |
| `01_Send_Email` | `run_id` | Overall status, HTML audit summary, and SMTP notification. |

### Metadata data model

`banking.metadata.tables` stores one row per logical table and includes:

- Identity: `table_id`, `table_name`.
- Source location: `source_system`, `source_schema`, `source_table`, `source_path`.
- Layer mapping: `target_layer`, `bronze_schema`, `silver_schema`, `gold_schema`.
- Control: `active_flag`, `load_order`, `created_at`.

`table_parameters` is a key/value table keyed by `table_id` and `parameter_name`. Its three configured names are `load_type`, `primary_key`, and `watermark_column`. Adding another parameter row alone does not change ingestion behavior; the reading and transformation notebooks must also consume it.

`table_watermarks` has one current row per `table_id`, stores the watermark as a string, and records `last_updated_at` and `last_run_id`. `pipeline_runs` supports multiple rows for the same run and `run_id`/`table_id`/`layer` identify a processing step.

## 2. Source and network configuration

### Azure SQL Database

The connection secret is a JSON object. Required fields are:

- `host`: Azure SQL server FQDN, such as `your-server.database.windows.net`.
- `port`: normally `1433`.
- `database`: database containing the source tables.
- `user` and `password`: database login with read permission.
- `driver`: `com.microsoft.sqlserver.jdbc.SQLServerDriver`.

The ingestion code constructs a JDBC URL as `jdbc:sqlserver://<host>:<port>;database=<database>`. It does **not** parse individual connection-string options. TLS is not explicitly configured, so use workspace/JDBC configuration and Azure network requirements appropriate for your security policy.

Checklist:

1. Create or verify the four source tables and required watermark columns.
2. Confirm the database login can `SELECT` every registered table.
3. Add the Databricks workspace's public egress IP or network identifier to Azure SQL server firewall/network access rules; private endpoints require matching workspace network configuration.
4. Test from Databricks compute, because local connectivity from a laptop does not prove cluster connectivity.
5. Store the complete JSON connection value in `banking-scope/sqlserver-connection-json`.

### Databricks Unity Catalog Volume

The CSV sources are Databricks-native; no Azure Storage account, storage key, or Lakeflow Connect ingestion pipeline is used.

| Source | Landing path | Metadata registration |
| --- | --- | --- |
| Credit bureau reports | `/Volumes/banking/source/volume/credit_bureau_reports/` | `source_system='blob'` and `source_path` ending with `/`. |
| Payment gateway logs | `/Volumes/banking/source/volume/payment_gateway_logs/` | Same pattern. |

File expectations:

- CSV files with a header row; Auto Loader infers schema at `_schema/<table_name>`.
- Files remain in the landing folders unless a separate retention process removes them.
- Checkpoints are stored in `_checkpoints/<table_name>`. Do not delete or reuse checkpoints for unrelated files.
- Upload permissions on the volume are required to add files; pipeline compute needs read access plus checkpoint/schema write access.

> The label `source_system='blob'` is historical metadata terminology. In this deployment it means the Databricks UC Volume CSV path, not Azure Blob Storage.

### Secrets and credentials

| Secret | Required for | Handling |
| --- | --- | --- |
| `banking-scope/sqlserver-connection-json` | Azure SQL ingestion | Store only the JSON value; never print it or commit it. |
| `banking-scope/gmail_api_key` | Email over SMTP | Gmail app password, not the account password. |

The setup notebook currently includes hard-coded credential examples. Before production use:

1. Replace those values in a secure editing session.
2. Run the setup only after restricting access to authorized users.
3. Rotate the SQL and Gmail credentials already exposed in notebook outputs/history.
4. Do not commit the edited notebook or output text.
5. Prefer a scope backed by your organization's secret-management policy; the existing code creates a Databricks-backed scope.

## 3. Processing flow in detail

### Normal execution sequence

For every active table discovered for the selected source, the inner Job executes three sequential notebooks:

```text
01_Read_Tables_List (discovery, once per outer job)
        │ for each table_metadata
        ▼
02_Read_table_Parameters ─► 03_Source_to_Bronze ─► 04_Bronze_to_Silver
        │                          │                    │
        └ parameters               └ Bronze append       └ Silver load, watermark, audit
```

For relational and CSV sources, the notebook inputs and output naming conventions are identical. Only source reading and Bronze write mode differ.

### Bronze behavior

1. Resolve table ID/name, source details, target Bronze name, and load parameters from widgets.
2. Start or update a pipeline-run audit entry as `INPROGRESS`. The Bronze code labels this phase `Silver` even though it precedes Silver processing.
3. Read the last watermark when load type is `APPEND` or `MERGE`.
4. Extract:
   - **Azure SQL:** JDBC read; incremental sources use `WHERE <watermark_column> > '<last_watermark>'`; full loads read the entire source table.
   - **UC Volume:** streaming `cloudFiles` read with CSV format, header detection, schema location, and checkpoint directory.
5. Add `insert_timestamp` to every extracted batch.
6. Write to `banking.bronze.<table_name>`.
   - Azure SQL uses a batch DataFrame append.
   - CSV uses a streaming Delta append with `availableNow=True`, which processes currently available data and stops rather than running continuously.
7. On extraction or write failure, mark the audit row `FAILED`, store the error message, and raise the exception.

Bronze is deliberately append-oriented. It is not a current-state table and can contain repeated versions of relational records. The watermark is not advanced during Bronze processing.

### Silver behavior

1. Read Bronze and retrieve the last watermark for incremental loads.
2. Filter Bronze to rows strictly newer than that watermark when the value exists.
3. Add both `insert_timestamp` and `update_timestamp`.
4. Create `banking.silver` if absent.
5. Apply the registered load type:
   - `FULL`: overwrite Silver with the Bronze DataFrame and allow schema overwrite.
   - `APPEND`: append the Bronze DataFrame.
   - `MERGE`: match source to target on `primary_key`; update all columns for matches and insert all columns for new keys.
6. For incremental loads, calculate the maximum watermark from the processed Bronze DataFrame and merge it into `table_watermarks` only when non-null.
7. In a `finally` block, update the existing run audit with end time, status, records read, and error details; then re-raise any processing exception.

Watermark and state table by source:

| Table | Silver target | Watermark effect |
| --- | --- | --- |
| customers | `banking.silver.customers` | Update on `updated_at`; upsert by `customer_id`. |
| accounts | `banking.silver.accounts` | Update on `updated_at`; upsert by `account_id`. |
| transactions | `banking.silver.transactions` | Append only new `txn_timestamp` values; source key is metadata but no deduplication occurs in Silver. |
| branches | `banking.silver.branches` | No watermark; overwrite target. |
| credit_bureau_reports | `banking.silver.credit_bureau_reports` | Update on `bureau_pull_date`; upsert by `customer_id`. Multiple reports per customer can exist because `bureau_pull_date` is the watermark, not uniqueness. |
| payment_gateway_logs | `banking.silver.payment_gateway_logs` | Append only new `processed_timestamp` values; `txn_id` alone does not deduplicate. |

### Gold behavior

The Gold driver requires a `run_id` and a single `table_metadata` dictionary. It:

1. Creates `banking.gold` if absent.
2. Creates or updates an audit entry for the run/table as `Gold` and `INPROGRESS`.
3. Builds `gold_transformations/<table_name>` from `table_metadata.table_name`.
4. Runs that notebook through `dbutils.notebook.run` without a timeout.
5. Interprets the child notebook's return value as the output row count.
6. Updates the audit to `SUCCESS` or `FAILED`, records the count/error, and raises after failure.

**Important:** table discovery controls which Gold jobs execute. The entry used must contain the name of an existing transformation notebook. The five valid child notebook names are `customer_360`, `branch_performance`, `daily_bank_kpi`, `risk_customer_summary`, and `transaction_channel_summary`. Review the Gold Job's `source_system` parameter and metadata mapping before running; a registered Silver table name without a matching child notebook will not produce a Gold output.

## 4. Gold analytics models

### `customer_360`

One row per Silver customer with:

- `customer_id`, `customer_name`, `branch_name`.
- Account aggregates from Silver accounts: `total_accounts`, `total_balance`.
- Transaction aggregates joined through accounts: `total_transactions`, `total_transaction_amount`.
- Latest credit report per customer by `bureau_pull_date`: `credit_score`, `risk_grade`, `external_active_loans`, `external_overdue_amount`.
- `customer_segment` derived only from `total_balance`: at least 500,000 is `HIGH_VALUE`; at least 100,000 is `MEDIUM_VALUE`; otherwise `LOW_VALUE`.

Account and transaction aggregates use left joins and `COALESCE`, so customers without accounts or transactions remain present. Missing credit values remain null rather than being imputed.

### `branch_performance`

Branch grain with customers, accounts, deposits, transactions, and transaction amount. Customer-branch assignment comes from Silver customers; accounts and transactions are aggregated per customer before joining to branches. Customers with no branch or missing relationship data can appear under null branch dimensions or be omitted depending on join coverage.

### `daily_bank_kpi`

Daily transaction date grain. Daily transaction counts/amounts come from Silver transactions. Customer, account/balance, and credit metrics are computed once across their full current Silver sources and cross joined onto every date. They are therefore current warehouse snapshots repeated for each date, **not historical as-of-day values**.

### `risk_customer_summary`

One row per `risk_grade` across all Silver credit-bureau report rows, with `COUNT(customer_id)`, sum of active external loans, and sum of external overdue amount. It does **not** use the latest-report-per-customer logic used by `customer_360`; a customer with multiple reports contributes to multiple risk grades.

### `transaction_channel_summary`

Daily `gateway_name`/`device_type` grain. Inner joins Silver transactions to payment-gateway logs on `txn_id` and calculates total, successful, failed, and average processing time. Rows without a matching gateway-log entry are excluded. Success/failure classification relies on the source's gateway-status text.

Every transformation runs `CREATE OR REPLACE TABLE`, so its Gold output is rebuilt from Silver on each execution. Gold tables are not independently incrementally maintained.

## 5. Orchestration behavior

### Job inventory

| Job | Concurrency | Responsibility |
| --- | --- | --- |
| `NeoBank Master Job` | 1 | Starts relational and CSV ingestion branches, then Gold and email. |
| `NeoBank_Source_to_Silver` | 4 | Discovers active tables for one `source_system`; fans out one inner Job per table. |
| `NeoBank_Source_to_Silver_Inner` | 4 | Runs parameters → Bronze → Silver for one table. |
| `NeoBank_Silver_to_Gold` | 4 | Discovers table metadata and runs the Gold driver once per input. |

The master passes its `{{job.run_id}}` to both ingestion branches and Gold. Child Jobs use task values to pass table metadata and parameters. This makes one run identifiable across the audit and email summary.

### Dependency and failure semantics

- The two master ingestion branches do not depend on each other.
- `Silver_to_Gold` depends on both ingestion branches and uses `ALL_DONE`, so it can proceed even if an ingestion task fails.
- Within the outer ingestion Job, `Ingest_Data_from_Source_to_Silver` depends on table discovery and uses `ALL_SUCCESS`.
- Inside the inner Job, parameters → Bronze and Bronze → Silver are sequential and `ALL_SUCCESS` dependent.
- Email depends on Gold and uses `ALL_DONE`; its logic then marks failure if any audited table row is not `SUCCESS`.
- A parent Job's overall termination status should also be checked. `ALL_DONE` plus email content is not a complete substitute for reviewing task-level failures.

### Master graph

```text
Source_to_Silver-SQLSERVER ─┐
                            ├─ Silver_to_Gold ─ Send_Email
Source_to_Silver-blob      ─┘
```

There is no schedule or file-arrival trigger in the current configuration. Run the master Job when a new load is intended.

## 6. Setup and operational runbooks

### Greenfield deployment

1. **Prepare secrets.** Securely replace example values, create the scope, and verify both secrets retrieve successfully.
2. **Prepare sources.** Confirm Azure SQL tables/watermarks and upload representative CSVs to both volume folders.
3. **Initialize metadata.** Run `01_Setup_Metadata` only in a disposable/new environment or after backing up metadata. It drops `tables`, `table_parameters`, `table_watermarks`, and `pipeline_runs` before recreating them.
4. **Validate registry.** Run `02_Check_Metadata`. Expect six active tables, 16 parameter rows (three for each of the five incremental tables and one for branches), and watermarks for IDs 1, 2, 3, 5, and 6.
5. **Verify mappings.** Confirm Bronze/Silver schema names are `bronze` and `silver`, and Gold inputs map to transformation names as described above.
6. **Test connectivity.** Test one small table manually or through its inner Job before a full master run.
7. **Run master Job.** Monitor task output and wait for completion.
8. **Verify outputs.** Inspect run audit, row counts, Gold tables, and dashboard counters. Check email delivery if notification is enabled.

### Routine incremental run

1. Load or modify source data; ensure new/updated relational rows have timestamps strictly greater than the previous watermark.
2. Land new CSV files in the appropriate volume folder.
3. Start `NeoBank Master Job`.
4. Inspect `pipeline_runs` for the returned run ID; confirm every required table/layer has a final `SUCCESS` status.
5. Refresh and inspect the dashboard only after Gold completes.
6. Archive or manage landed CSV files according to retention policy; do not modify checkpoints.

### Re-running or recovering a table

1. Read the failed row's `error_message` and task logs.
2. Fix only the underlying issue (credentials, network, schema, file format, or notebook error).
3. If Bronze extraction succeeded but Silver failed, examine Bronze and the Silver audit before retrying. Because Bronze appends, a blind retry may add another raw copy; Silver incremental filtering reduces its impact for watermarked loads.
4. For an initial-load or watermark problem, do not manually edit production watermarks without reviewing affected data and late-arriving rows.
5. For full-refresh recovery, understand that the current FULL implementation reads all Bronze history into Silver (see limitations below). A clean controlled rebuild may be safer than repeated blind retries.
6. Re-run the affected inner Job, then the Gold transformations, and validate audit/dashboard.

### Adding a source

1. Add registry metadata with a unique table ID, source coordinates, active flag, and load order.
2. Add parameters for load type, primary key, and watermark where applicable.
3. Add an initial watermark row or let Silver create one after processing.
4. Create matching Azure SQL table or UC Volume path.
5. Test the complete parameters → Bronze → Silver path.
6. If a Gold output is required, add a child notebook under `gold_transformations` with the exact `table_name`, return its output row count through `dbutils.notebook.exit`, and wire the Gold discovery input.
7. Update validations, dashboard datasets, and this README as part of the change.

### Manual debugging inputs

Widget values are dictionary-like strings. In normal Job execution they are populated automatically. When testing manually, supply consistent values and the same `run_id`; an audit row for that table/run is required for the update path to work. Do not use empty defaults for production.

## 7. Dashboard and consumption

The dashboard is defined in `NeoBank_Dashboard.lvdash.json` and queries only `banking.gold.customer_360`:

| Counter | Dashboard query behavior |
| --- | --- |
| Total Customers | `COUNT(DISTINCT customer_id)` on customer 360. |
| Total Deposits | Sum of per-customer `total_balance`; potentially currency-dependent and not defined as core vs. available balance. |
| Total Transaction | Sum of per-customer `total_transactions`; because customer 360 already aggregates transactions, this metric sums aggregated customer totals. |
| High Risk Customers | Count of customer-360 rows with `risk_grade = 'high'`. |

The metrics are independent KPIs. They must not be added together. Validate source capitalization and units before interpreting amounts. A global-filter page exists but is not wired to the four counter datasets, so it does not currently filter them.

`05_Dashboard/New Notebook...` is empty and is not a dashboard implementation or executable pipeline component.

## 8. Monitoring, troubleshooting, and limitations

### Monitoring

| Signal | Where to look | Interpretation |
| --- | --- | --- |
| Table/run status | `banking.metadata.pipeline_runs` | `INPROGRESS` should eventually gain an end time and final status. Compare timestamps with Job history. |
| Ingestion delay | `table_watermarks` and source maximum values | A stale or static watermark can indicate no new data or extraction problems. |
| Gold freshness | Gold table metadata/audit | Audit success does not prove business correctness; inspect actual row counts and values. |
| SMTP | Job task output | Validate overall status, recipient delivery, and app-password validity. |
| CSV ingestion | Volume files and checkpoints | Confirm file arrival and check task errors; `_schema`/`_checkpoints` are state, not backup copies. |

### Common failures

| Symptom | Likely cause | Response |
| --- | --- | --- |
| `FAILED_JDBC.CONNECTION` | Network/firewall, credential, database, or driver issue | Inspect the audit error, verify host/login, test from Databricks compute, and check Azure SQL access rules. |
| Fewer/no Azure SQL rows | Watermark already beyond source rows, or source updated_at not changing | Inspect the table watermark against source max; avoid broad watermark resets until late-arrival impact is understood. |
| CSV files ignored | Wrong directory, schema/checkpoint conflict, or read permission | Verify registered path, file header/schema, volume permissions, and checkpoint ownership. |
| Duplicate Silver records | Inappropriate load type/key or source duplication | Review registry semantics; APPEND does not enforce the primary key. |
| FULL Silver explosion | Entire append-only Bronze history is read | Review current implementation limitation before another full retry. |
| Gold notebook not found | Discovery metadata name lacks a matching child notebook | Correct the Gold mapping/transformation name. |
| Dashboard counters wrong | Stale Gold, gateway status capitalization, or metric aggregation | Refresh Gold first, inspect source values and query definitions. |
| Email absent | Gold run/dependency not reached, SMTP credential, or task failure | Check task list and output, then validate credentials and recipient. |

### Known implementation limitations

- **FULL loads and Bronze history:** `branches` has a FULL Silver overwrite, but Bronze is append-only and SQL extraction reads the entire source each run. Silver FULL therefore receives the accumulated Bronze history rather than a deduplicated latest-source snapshot. A production full-load design needs source-level extraction or Bronze snapshot/versioning, followed by deterministic deduplication before overwrite.
- **Late-arriving data:** strict `>` watermark comparisons can skip late rows whose timestamp is older than the registered high-water mark. Reconciliation/backfill logic is not implemented.
- **MERGE source filtering:** only the watermark controls change extraction. Updates to an older record after the watermark or record versions outside the selected window are not fetched.
- **APPEND deduplication:** `txn_id` is stored as metadata but is not used to enforce uniqueness during transaction or gateway-log processing.
- **Gold rebuilds:** every Gold table is recreated on each run; there is no incremental Gold processing or data-quality validation before replacement.
- **Risk views differ:** `customer_360` uses latest report per customer; `risk_customer_summary` uses every report. Interpret their metrics differently.
- **Daily KPI snapshots:** full-source customer/account/credit aggregates are repeated across dates, not daily historical measures.
- **Audit label:** Bronze ingestion writes `layer='Silver'` while it is still in the Source-to-Bronze phase; use table/layer/time and notebook output to interpret the flow accurately.
- **Scheduling:** manual Jobs only; no trigger, SLA, retry policy, or independent data-quality checks are configured.
- **Security:** credential examples currently exist in source/output. Rotate and remove them before production.

### Production hardening checklist

- [ ] Replace and rotate all hard-coded credentials; enable least-privilege access.
- [ ] Separate destructive setup from additive metadata maintenance.
- [ ] Add table/column contract and data-quality expectations before Silver and Gold writes.
- [ ] Add reconciliation checks for row counts, null keys, late data, and source max watermark.
- [ ] Replace or fix FULL Bronze-to-Silver logic to prevent historical duplication.
- [ ] Add a schedule/trigger and alerting suitable for the business SLA.
- [ ] Add controlled backfill and watermark-reset procedures.
- [ ] Standardize gateway/risk status values and currency/date formatting.
- [ ] Persist dashboard consumption lineage and a refresh validation routine.
- [ ] Document and test recovery from Bronze, Silver, Gold, and checkpoint failures.

## 9. Quick reference

- Preferred execution: `NeoBank Master Job`.
- Audit table: `banking.metadata.pipeline_runs`, grouped by `run_id`.
- Raw layer: `banking.bronze`; processed source layer: `banking.silver`; analytics layer: `banking.gold`.
- CSV landing: `/Volumes/banking/source/volume/{credit_bureau_reports,payment_gateway_logs}/`.
- Dashboard file: `NeoBank_Dashboard.lvdash.json`.
- Notification: `04_Email_Notification/01_Send_Email`.