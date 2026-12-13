# SQL Server Docker to an AWS Governed Data Lake

An instructor-led Tinitiate AI Academy lab that follows data from SQL Server 2022 in Docker through AWS DMS into S3 Bronze, then through Glue into Silver and Gold, with Athena and Lake Formation governance. Every lab is done in the AWS Management Console.

## Courses

| Course | Page | Manual |
|---|---|---|
| **Foundation:** build the governed data lake (Labs 1–11 and the Bonus lab) | [index.html](index.html) | [DataLake_Formation_Tutorial.md](DataLake_Formation_Tutorial.md) |
| **Advanced:** migration support with EMR Serverless, Iceberg MERGE, reconciliation, fine-grained access tests, troubleshooting and production triage | [advanced-migration-support/index.html](advanced-migration-support/index.html) | [Advanced_Migration_Support_Tutorial.md](advanced-migration-support/Advanced_Migration_Support_Tutorial.md) |
| **Postgres: Gold.** Bronze and Silver stay in the S3 lake; a Glue job in your VPC publishes Gold to Amazon RDS for PostgreSQL. Covers networking, Secrets Manager, stage-then-publish and Postgres column and row security | [postgres-gold/index.html](postgres-gold/index.html) | [Lake_to_Postgres_Gold_Tutorial.md](postgres-gold/Lake_to_Postgres_Gold_Tutorial.md) |
| **Postgres: Silver + Gold.** Bronze stays in the S3 lake; Silver moves to RDS for PostgreSQL with keys, foreign keys and a quarantine, and Gold is built there with SQL | [postgres-silver-gold/index.html](postgres-silver-gold/index.html) | [Lake_to_Postgres_Silver_Gold_Tutorial.md](postgres-silver-gold/Lake_to_Postgres_Silver_Gold_Tutorial.md) |

Take the foundation course first. The [advanced course](advanced-migration-support/README.md) reuses its AmeriMed Bronze and Silver tables, roles and Lake Formation setup, so run the foundation cleanup (Lab 11) only after finishing both. The Postgres courses need the foundation through Lab 7 (Gold) or Lab 5 (Silver + Gold), and its Lab 3 host for `psql`; they share their network and database setup (Labs 1–4), so you can take one after the other on the same RDS instance.

## Files

- [lab-files/](lab-files/): files students download (IAM policies, SQL Server scripts, Glue jobs, the encounter types CSV). Each Postgres course has its own `lab-files/` folder (Postgres SQL, its Glue job, the secret and its IAM policy).
- [MEMORY.md](MEMORY.md) and [SKILLS.md](SKILLS.md): read these before making changes.

The labs change account-wide Lake Formation defaults and create billable EC2, DMS, EMR Serverless, RDS and VPC endpoint resources. Use a sandbox AWS account and complete each course's cleanup lab.
