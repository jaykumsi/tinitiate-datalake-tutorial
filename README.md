# SQL Server Docker to an AWS Governed Data Lake

An instructor-led Tinitiate AI Academy lab that follows data from SQL Server 2022 in Docker through AWS DMS into S3 Bronze, then through Glue into Silver and Gold, with Athena and Lake Formation governance. Every lab is done in the AWS Management Console.

## Courses

| Course | Page | Manual |
|---|---|---|
| **Foundation:** build the governed data lake (Labs 1–11 and the Bonus lab) | [index.html](index.html) | [DataLake_Formation_Tutorial.md](DataLake_Formation_Tutorial.md) |
| **Advanced:** migration support with EMR Serverless, Iceberg MERGE, reconciliation, fine-grained access tests, troubleshooting and production triage | [advanced-migration-support/index.html](advanced-migration-support/index.html) | [Advanced_Migration_Support_Tutorial.md](advanced-migration-support/Advanced_Migration_Support_Tutorial.md) |

Take the foundation course first. The [advanced course](advanced-migration-support/README.md) reuses its AmeriMed Bronze and Silver tables, roles and Lake Formation setup, so run the foundation cleanup (Lab 11) only after finishing both.

## Files

- [lab-files/](lab-files/): files students download (IAM policies, SQL Server scripts, Glue jobs, the encounter types CSV).
- [MEMORY.md](MEMORY.md) and [SKILLS.md](SKILLS.md): read these before making changes.

The labs change account-wide Lake Formation defaults and create billable EC2, DMS and EMR Serverless resources. Use a sandbox AWS account and complete each course's cleanup lab.
