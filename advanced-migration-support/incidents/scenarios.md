# Spark and governance incident scenarios

Run one scenario at a time. Record the known-good baseline before introducing a fault. Restore the exact changed resource after completing the RCA.

| ID | Fault to introduce | Expected symptom | Evidence to collect |
|---|---|---|---|
| INC-01 | Revoke `SELECT` on `bronze_db.encounters` from the EMR runtime role | Spark fails when the catalog table is evaluated | EMR job state details, LF grants, CloudWatch exception |
| INC-02 | Remove `lakeformation:GetDataAccess` from the runtime role | Credential vending fails | IAM policy simulator result and service exception |
| INC-03 | Rename `serviceunits` in a copy of the Bronze encounters table and point the manifest at the copy | Analysis exception from the manifest expression, or a failed quality rule | Glue schema versions and Spark logical plan |
| INC-04 | Insert two events for encounter 4 with the same `dms_commit_ts` | Nondeterministic latest-state choice | Duplicate query and window ordering plan |
| INC-05 | Set shuffle partitions to `1` for the encounters merge | Long stage and oversized task | Spark stage duration and shuffle metrics |
| INC-06 | Join prescriptions to a copy in which most rows reference encounter 1 | One straggler task | Spark UI task distribution and AQE plan |
| INC-07 | Use a nonexistent Glue catalog identifier | Table-not-found failure | Submitted parameters and catalog lookup |
| INC-08 | Submit with a role whose trust policy excludes EMR Serverless | Job cannot start | CloudTrail/EMR state details and trust policy |
| INC-09 | Start two conflicting Iceberg writes | One optimistic commit fails | Iceberg commit exception and snapshot history |
| INC-10 | Write hundreds of tiny files | Query planning and scan overhead increases | Iceberg `$files`, file sizes and Athena runtime |

## Rules

1. Do not change more than one variable per scenario.
2. Capture job IDs, timestamps, roles and exact error text.
3. State a falsifiable hypothesis before changing configuration.
4. Apply the smallest reversible fix.
5. Run both the targeted check and end-to-end reconciliation.
6. Document a preventive control, alert or automated test.

