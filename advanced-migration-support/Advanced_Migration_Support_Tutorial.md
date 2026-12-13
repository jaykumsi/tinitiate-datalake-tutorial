# Enterprise Data Lake Migration, Governance and Production Support

## 0. Course purpose

This course begins where the foundation tutorial ends. Bronze already contains the DMS history of the **AmeriMed** SQL Server database (`patients`, `doctors`, `medications`, `encounters`, `prescriptions`), `silver_db` holds the Lab 7 Iceberg tables and is registered with Lake Formation, and students understand the medallion pattern. The goal here is to operate the platform like a migration support engineer: run Spark on EMR, apply incremental changes, prove correctness, enforce access, diagnose failures and communicate an evidence-backed resolution.

### Target flow

```text
SQL Server Docker (amerimed) → DMS → Bronze history
                              │
                              ▼
                    EMR Serverless Spark
                    validate → deduplicate
                    quarantine → Iceberg MERGE
                              │
                              ▼
                     Silver Iceberg tables
                              │
             ┌────────────────┼────────────────┐
             ▼                ▼                ▼
       Gold consumers   Reconciliation    Metadata API
       Athena / EMR     control tables    Glue/LF/EMR status
```

## Lab 1: Establish the operational contract

Define every migration as configuration rather than writing a new Spark job per table. Review `config/migration_manifest.json`.

The contract contains, for each of the five AmeriMed tables, the source and target table, primary key, CDC ordering column, partition strategy, quality rules and a `columns` map. Each `columns` entry is a Spark SQL expression over the Bronze columns, so renaming (`encounterreference` → `encounter_reference`), casting, trimming and UTC conversion are configuration too. `emr/bronze_to_silver.py` has no table-specific code. A production change to a table begins with a reviewed manifest change.

The table order is the load order: patients, doctors and medications before the encounters and prescriptions that reference them.

**Checkpoint:** every configured table exists in the Glue Catalog, every Bronze column used in an expression exists in the source schema, every primary key is one of the table's `columns`, the `columns` produce the same schema as the foundation Lab 7 Silver table, and no two targets collide.

> **Teaching point:** configuration is metadata. Validate it before starting expensive distributed compute.

## Lab 2: Create an EMR Serverless Spark application

Create a dedicated runtime role named `tini-dl-emr-runtime-role`. It needs Glue Catalog read access, `lakeformation:GetDataAccess`, CloudWatch Logs, read access to Bronze, and controlled read/write access to the registered Silver location.

```bash
export EMR_APP_NAME=tini-dl-migration
export EMR_RELEASE=emr-7.14.0

aws emr-serverless create-application \
  --name $EMR_APP_NAME --type SPARK --release-label $EMR_RELEASE \
  --runtime-configuration '[{"classification":"spark-defaults","properties":{"spark.emr-serverless.lakeformation.enabled":"true","spark.dynamicAllocation.enabled":"true","spark.dynamicAllocation.maxExecutors":"20","spark.dynamicAllocation.maxExecutorsRatio":"0.8"}}]'

export EMR_APP_ID=$(aws emr-serverless list-applications \
  --query "applications[?name=='${EMR_APP_NAME}'].id | [0]" --output text)
```

Lake Formation-enabled Spark uses separate user and system execution profiles. Resource limits must leave capacity for both profiles.

**Checkpoint:** `aws emr-serverless get-application --application-id $EMR_APP_ID` reports `CREATED` or `STARTED`.

## Lab 3: Run incremental Bronze-to-Silver processing

The EMR job replaces the foundation's rebuild-everything Glue job with an incremental `MERGE INTO` for the five AmeriMed tables in `silver_db`. It reads only DMS events newer than the watermark, keeps the newest event per key, quarantines rows that break a manifest rule and applies inserts, updates and deletes in one Iceberg commit per table. (The `encounter_types` file feed has no CDC and stays with the foundation Glue job.)

Two other AmeriMed implementations exist for comparison:

- `domains/healthcare-amerimed/bronze_to_silver_iceberg.py`: the same logic as a Glue 5.0 job writing to a separate `silver_healthcare_db`.
- `domains/healthcare-amerimed/s3-to-iceberg/`: the foundation's Bonus lab, with explicit Athena DDL and `MERGE` from CSV files.

Upload `emr/bronze_to_silver.py` and the manifest to the lake's `scripts/advanced/` prefix. Submit the job using the dedicated runtime role.

```bash
aws s3 cp emr/bronze_to_silver.py s3://$LAKE_BUCKET/scripts/advanced/
aws s3 cp config/migration_manifest.json s3://$LAKE_BUCKET/scripts/advanced/

aws emr-serverless start-job-run \
  --application-id $EMR_APP_ID \
  --execution-role-arn $EMR_RUNTIME_ROLE_ARN \
  --job-driver '{"sparkSubmit":{"entryPoint":"s3://'"$LAKE_BUCKET"'/scripts/advanced/bronze_to_silver.py","entryPointArguments":["--manifest","s3://'"$LAKE_BUCKET"'/scripts/advanced/migration_manifest.json","--run-id","manual-001","--lake-bucket","'"$LAKE_BUCKET"'","--since-timestamp","2026-01-01T00:00:00Z"],"sparkSubmitParameters":"--conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog --conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"}}'
```

The job must distinguish inserts, updates and deletes, reject bad records, and commit Silver atomically. The `--since-timestamp` value is the last successfully committed watermark; persist the new maximum timestamp only after reconciliation passes. Rerunning the same window is safe because the Iceberg merge is idempotent.

**Checkpoint:** the EMR job succeeds and prints insert/update, delete and rejected counts for each of the five tables. After the foundation Lab 10 changes, `silver_db` holds patients 5, doctors 6, medications 5, encounters 13 and prescriptions 5; encounter 4 is `Closed` with charge 175; known encounter charges total 1965; and `"silver_db"."encounters$snapshots"` shows a new snapshot from this run.

## Lab 4: Reconcile source and target

Run `validation/reconcile.py`. For each table capture:

- Bronze event count and latest commit timestamp.
- Expected current keys after CDC collapse.
- Actual Silver keys and row count.
- Insert, update, delete and quarantine counts.
- Null-key, duplicate-key and aggregate checks.
- Schema fingerprint, run ID and job ID.

Write the result to `migration_control.reconciliation_results`. A migration is not complete merely because Spark returned `SUCCESS`.

```bash
python validation/reconcile.py --athena-output s3://$ATHENA_BUCKET/results/
```

The script checks, for each table, unique and non-null keys and a Silver row count equal to the Bronze latest state; every foreign key (encounter → patient and doctor, prescription → encounter and medication); the encounter and prescription rules; and that Silver's known encounter charges equal Bronze's.

**Checkpoint:** all mandatory checks show `PASS`. Then demonstrate that changing one Silver amount produces `FAIL`: in Athena run `UPDATE silver_db.encounters SET charge = charge + 1 WHERE encounter_id = 1`, rerun the script (`encounter_charges_match_bronze` fails), then undo it with `charge - 1` and confirm `PASS`.

## Lab 5: Validate Lake Formation FGAC

Use four roles:

| Role | Expected access |
|---|---|
| `migration-engineer-role` | Bronze read; Silver read/write |
| `south-analyst-role` | Gold `fact_encounters` rows where `patient_region = 'South'`; no PII |
| `pii-auditor-role` | Approved patient PII (`patient_name`, `patient_number`) with an audit trail |
| `consumer-application-role` | Named Gold tables and columns only |

Test database/table permissions, LF-Tag grants, excluded columns and data-cell filters. Validate positive and negative cases in both Athena and an LF-enabled EMR job.

**Checkpoint:** every allowed query succeeds and every denied query fails for the expected Lake Formation reason.

> **Teaching point:** a console grant is configuration, not proof. Authorization is complete only after assuming the real consumer role and testing the real engine.

## Lab 6: Run the metadata and authorization API

The service in `metadata-api/app.py` uses Boto3 to inspect Glue, Lake Formation and EMR Serverless.

```bash
cd metadata-api
python -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
uvicorn app:app --host 127.0.0.1 --port 8000
```

Try:

```bash
curl http://127.0.0.1:8000/catalog/databases
curl http://127.0.0.1:8000/catalog/silver_db/tables
curl http://127.0.0.1:8000/jobs/$EMR_APP_ID/<job-run-id>
```

The API is diagnostic; it never bypasses Lake Formation or grants permissions.

## Lab 7: Spark troubleshooting workshop

Use the scenarios in `incidents/scenarios.md`. Introduce one fault at a time, capture the failed job ID and logs, form a hypothesis, test it, apply the smallest fix and rerun the validation.

Required scenarios include missing Lake Formation permissions, schema drift, duplicate keys, executor memory pressure, shuffle skew, small files, a bad catalog identifier, Iceberg commit conflict and EMR runtime-role failure.

**Checkpoint:** complete `incidents/rca-template.md` for at least three incidents.

## Lab 8: Tune with evidence

Capture a baseline before changing configuration. Compare Spark plans and CloudWatch metrics for:

- Adaptive Query Execution.
- Shuffle partition count.
- Broadcast versus shuffle joins.
- Dynamic allocation.
- Executor memory and cores.
- Iceberg partition pruning and file compaction.

**Checkpoint:** the report shows before/after runtime, input bytes, shuffle bytes, executor count and cost implication.

## Lab 9: End-to-end consumer validation

Run a validation matrix that covers producer, migration engine, platform administrator, analyst and application roles. Include expected denials. Compare Gold totals with reconciliation results and record the release decision.

## Lab 10: Production triage simulation

Triage three simultaneous issues:

1. A critical migration job fails after a schema change.
2. A regional analyst receives `AccessDeniedException`.
3. A consumer reports that monthly encounter charges are too high (for example, a report joined encounters to prescriptions and repeated each charge).

For each issue assign severity, owner, next update time and evidence. Separate mitigation from permanent correction. Close only after a targeted technical test and end-to-end consumer validation.

## Lab 11: Cleanup

Stop and delete the EMR Serverless application, delete course-only roles and grants, remove advanced scripts and diagnostic output, and retain only intentionally shared Iceberg tables.

```bash
aws emr-serverless stop-application --application-id $EMR_APP_ID
aws emr-serverless delete-application --application-id $EMR_APP_ID
aws s3 rm s3://$LAKE_BUCKET/scripts/advanced/ --recursive
```

## Interview evidence produced

By completing this flow, you can explain a concrete incident using: context, symptom, evidence, Spark or authorization root cause, code/configuration fix, validation, prevention and stakeholder communication.

