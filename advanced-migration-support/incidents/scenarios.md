# Spark and governance incident scenarios

Run one scenario at a time. Record the known-good baseline before introducing a fault. Restore the exact changed resource after completing the RCA.

| ID | Fault to introduce | How to introduce it (console) | Expected symptom | Evidence to collect |
|---|---|---|---|---|
| INC-01 | Revoke `SELECT` on `bronze_db.encounters` from the EMR runtime role | **Lake Formation → Data lake permissions**: filter on `tini-dl-emr-runtime-role`, select the `bronze_db` All tables grant, **Revoke**; grant Select back on every table except `encounters` | Spark fails when the catalog table is evaluated | EMR job run **State details**, the LF grants list, driver stderr |
| INC-02 | Remove `lakeformation:GetDataAccess` from the runtime role | **IAM → Policies** → `tini-dl-emr-runtime-policy` → **Edit**, delete the `LakeFormationCredentials` statement, **Save changes** | Credential vending fails | **IAM → Roles** → the role → **Simulate** (policy simulator) for `lakeformation:GetDataAccess`; the service exception in stderr |
| INC-03 | Rename `serviceunits` in a copy of the Bronze encounters table and point the manifest at the copy | **Athena**: `CREATE TABLE bronze_db.encounters_drift AS SELECT …` listing every column from the table's **Schema** tab, but with `serviceunits AS units`. In a copy of the manifest set the encounters `source` to `bronze_db.encounters_drift` (keep the expression on `serviceunits`), upload it to `scripts/advanced/` as `manifest_drift.json` and pass that in `--manifest` | Analysis exception from the manifest expression, or a failed quality rule | **Glue → Tables** → schema and **Versions**; the Spark logical plan in the Spark UI |
| INC-04 | Insert two events for encounter 4 with the same `dms_commit_ts` | **Lake Formation**: grant yourself **Insert** on `bronze_db.encounters`. **Athena**: `INSERT INTO bronze_db.encounters SELECT …` encounter 4's newest row again, with the column list from the **Schema** tab and `'Open' AS status` in place of `status`, so two events share one `dms_commit_ts` | Nondeterministic latest-state choice | Duplicate query (`GROUP BY encounterid, dms_commit_ts HAVING count(*) > 1`) and the window ordering in the plan |
| INC-05 | Set shuffle partitions to `1` for the encounters merge | **Clone job run**, add `--conf spark.sql.shuffle.partitions=1` to **Spark properties** | Long stage and oversized task | Spark UI **Stages**: duration and shuffle metrics |
| INC-06 | Join prescriptions to a copy in which most rows reference encounter 1 | **Athena**: `CREATE TABLE bronze_db.prescriptions_skew AS` a `UNION ALL` of many copies of the encounter 1 rows; point a manifest copy's `prescriptions` source at it | One straggler task | Spark UI task distribution and the AQE plan |
| INC-07 | Use a nonexistent Glue catalog identifier | In a manifest copy, change a `target` to `silver_db_missing.encounters`; upload and pass it in `--manifest` | Table-not-found failure | The submitted arguments (job run **Configuration**) and **Glue → Databases** |
| INC-08 | Submit with a role whose trust policy excludes EMR Serverless | **IAM → Roles** → `tini-dl-emr-runtime-role` → **Trust relationships → Edit**: change `emr-serverless.amazonaws.com` to `glue.amazonaws.com`; clone the job run | Job cannot start | Job run **State details**, **CloudTrail → Event history** (`AssumeRole` errors) and the trust policy |
| INC-09 | Start two conflicting Iceberg writes | **Clone job run** twice within a few seconds, both with the same window | One optimistic commit fails | Iceberg commit exception in stderr; `"silver_db"."encounters$snapshots"` in Athena |
| INC-10 | Write hundreds of tiny files | **Clone job run** with `--conf spark.sql.shuffle.partitions=400` and `--conf spark.sql.adaptive.enabled=false`, and run it three or four times with `--since-timestamp` `2000-01-01T00:00:00Z`, so every run rewrites all rows into many small files | Query planning and scan overhead increase | `"silver_db"."encounters$files"` (count and `file_size_in_bytes`), Athena **Query stats** |

After every scenario, put the changed resource back exactly as it was (re-grant, restore the policy or trust, drop the copy tables, re-upload the original manifest; after INC-04, delete the duplicate Bronze file in S3 or rebuild Bronze) and confirm with Lab 4 reconciliation.

## Rules

1. Do not change more than one variable per scenario.
2. Capture job IDs, timestamps, roles and exact error text.
3. State a falsifiable hypothesis before changing configuration.
4. Apply the smallest reversible fix.
5. Run both the targeted check and end-to-end reconciliation.
6. Document a preventive control, alert or automated test.

