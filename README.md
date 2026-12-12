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