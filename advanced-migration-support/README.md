# Advanced Data Lake Migration Support

An interview-focused, instructor-led extension to the foundation data lake lab.

Start with the repository's foundation tutorial and complete Bronze ingestion before using this course. The advanced flow reuses `bronze_db` and `silver_db`, the registered S3 lake locations, and the AmeriMed SQL Server/DMS data (patients, doctors, medications, encounters and prescriptions).

## What this course demonstrates

- EMR Serverless Spark jobs using a dedicated runtime role.
- Incremental CDC application into Silver Iceberg tables.
- Lake Formation resource, tag, column, row and cell-level controls.
- Source-to-target reconciliation and operational audit records.
- A Python/Boto3 metadata and authorization inspection API.
- Spark failure diagnosis, fault injection, root-cause analysis and recovery.
- Consumer-role validation from Athena and EMR.

Open `index.html` for the course page. The detailed lab manual is in `Advanced_Migration_Support_Tutorial.md`.

The runnable AmeriMed healthcare implementation is in `domains/healthcare-amerimed/`.

## Safety and cost

Use a sandbox AWS account. EMR Serverless, DMS, Glue, EC2 and CloudWatch can incur charges. The cleanup lab is mandatory.

