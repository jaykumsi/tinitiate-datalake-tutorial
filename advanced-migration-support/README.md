# Advanced Data Lake Migration Support

An interview-focused, instructor-led extension to the foundation data lake lab.

Start with the repository's foundation tutorial and complete Bronze ingestion before using this course. The advanced flow reuses `bronze_db` and `silver_db`, the registered S3 lake locations, and the AmeriMed SQL Server/DMS data (patients, doctors, medications, encounters and prescriptions).

## How the labs are done

Every lab is done in the AWS Management Console (S3, IAM, Lake Formation, Athena, CloudTrail and EMR Studio for EMR Serverless), like the foundation course. The only optional code lab is the metadata API, run in AWS CloudShell. CLI equivalents are in the manual's appendix.

## What this course demonstrates

- EMR Serverless Spark jobs using a dedicated runtime role.
- Incremental CDC application into Silver Iceberg tables.
- Lake Formation resource, tag, column, row and cell-level controls.
- Source-to-target reconciliation and operational audit records.
- Metadata and authorization inspection in the consoles, plus an optional Python/Boto3 API.
- Spark failure diagnosis, fault injection, root-cause analysis and recovery.
- Consumer-role validation in Athena, using the console's Switch role.

Open `index.html` for the course page. The detailed lab manual is in `Advanced_Migration_Support_Tutorial.md`.

The runnable AmeriMed healthcare implementation is in `domains/healthcare-amerimed/`.

## Safety and cost

Use a sandbox AWS account. EMR Serverless, DMS, Glue, EC2 and CloudWatch can incur charges. The cleanup lab is mandatory.

