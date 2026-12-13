# Data lake to PostgreSQL: Gold in Amazon RDS

Keep Bronze and Silver in the S3 data lake, and serve Gold from Amazon RDS for PostgreSQL. A Glue job reads the Silver Iceberg tables, builds the same star schema as the foundation's Lab 8, and publishes it to Postgres in one transaction. Reports and BI tools then read ordinary Postgres tables.

> **Companion course:** [Data lake to PostgreSQL: Silver and Gold in Amazon RDS](../postgres-silver-gold/Lake_to_Postgres_Silver_Gold_Tutorial.md) keeps only Bronze in the lake and moves Silver to Postgres too. Labs 1–4 and 7 are the same in both courses; Labs 5, 6 and 8 differ.

## 0. About this course

### What you will build

| Layer | Where it lives | Built by |
|---|---|---|
| Bronze | S3 `bronze/`, catalog `bronze_db` | the foundation course (DMS and a crawler) |
| Silver | S3 `silver/`, Iceberg tables in `silver_db` | the foundation course (Lab 7) |
| **Gold** | **RDS for PostgreSQL**, database `amerimed`, schema `gold` | **this course**: the Glue job `dl-silver-to-pg-gold` |

```mermaid
flowchart LR
  SQL[(SQL Server<br/>amerimed)] -- DMS --> B[Bronze<br/>S3 Parquet]
  B -- dl-bronze-to-silver --> S[Silver<br/>S3 Iceberg]
  S -- "dl-silver-to-pg-gold<br/>(Glue, in your VPC)" --> ST[(Postgres<br/>stage.*)]
  ST -- "CALL gold.publish()<br/>one transaction" --> G[(Postgres<br/>gold.*)]
  G --> BI[Reports and BI<br/>bi_reader, bi_south]
```

Why put Gold in Postgres? The lake is the cheapest place to keep every version of every row, and Spark is good at rebuilding Silver from history. Gold is small, read often and queried by tools that expect a database: dashboards with many short queries, applications that look up one patient, and BI tools that only speak JDBC/ODBC. Postgres answers those in milliseconds, enforces keys and gives you roles, column privileges and row-level security that every BI tool understands.

### Learning objectives

By the end you can:

1. Create a private RDS for PostgreSQL instance and reach it only from the resources that need it.
2. Run a Glue job inside your VPC, with the VPC endpoints it needs to reach S3, the Data Catalog and Lake Formation.
3. Keep database passwords in AWS Secrets Manager, and give the job read access to exactly one secret.
4. Load Postgres from Spark without ever showing readers a half-loaded table (load `stage`, then publish in one transaction).
5. Grant BI users tables, columns and rows in Postgres, the same three levels Lake Formation gave you in the lake.
6. Rerun the pipeline after source changes and prove Gold in Postgres matches the lake.

### Prerequisites

- The [foundation course](../DataLake_Formation_Tutorial.md) through **Lab 7** (Silver Iceberg tables in `silver_db`). Lab 8 (Gold in S3) is optional; if you did it, Lab 6 compares the two Golds.
- The foundation's Lab 3 host `tini-dl-sqlserver` still running: you use its browser terminal to run `psql` in Docker.
- The foundation's names: the lake bucket `<LAKE_BUCKET>`, the role `tini-dl-glue-role`, the region (the examples use `us-east-1`).

### Names you will use

| Thing | Name |
|---|---|
| RDS instance | `tini-dl-pg` (PostgreSQL 17, `db.t4g.micro`) |
| Database / schemas | `amerimed` / `gold`, `stage` |
| Postgres logins | `postgres` (master), `glue_writer` (the job), `bi_reader` and `bi_south` (Lab 7) |
| Security groups | `tini-dl-glue-sg` (Glue and the endpoints), `tini-dl-pg-sg` (the database) |
| Secret | `tini-dl-pg-glue-writer` |
| Glue connection / job | `tini-dl-pg` / `dl-silver-to-pg-gold` |
| Placeholders | `<PG_ENDPOINT>` (Lab 2), `<GLUE_WRITER_PASSWORD>`, `<ACCOUNT_ID>`, `<REGION>` |

### Course files

| File | Used in |
|---|---|
| [01_setup.sql](lab-files/postgres/01_setup.sql) | Lab 3: the `glue_writer` login and the schemas |
| [02_gold_tables.sql](lab-files/postgres/02_gold_tables.sql) | Lab 3: Gold tables, staging tables, `gold.publish()` |
| [secret.json](lab-files/postgres/secret.json) | Lab 4: the secret's key/value pairs |
| [tini-dl-glue-pg-secret-policy.json](lab-files/iam/tini-dl-glue-pg-secret-policy.json) | Lab 4: let the Glue role read the secret |
| [silver_to_pg_gold.py](lab-files/glue/silver_to_pg_gold.py) | Lab 5: the Glue job |
| [04_verify.sql](lab-files/postgres/04_verify.sql) | Labs 6 and 8: the checks |
| [03_governance.sql](lab-files/postgres/03_governance.sql) | Lab 7: BI logins, column and row security |

### Cost note

`db.t4g.micro` with 20 GiB costs about $0.02 an hour (it may be free-tier eligible). The six interface VPC endpoints cost about $0.01 an hour each, plus data. The Glue runs are a few minutes each. Expect well under $5 for the course **if you finish Lab 9 (cleanup)**. RDS and the endpoints bill until you delete them, even when idle.

---

## Lab 1: Network: security groups and VPC endpoints

The database will have **no public address**. Only two things may reach it: the Glue job and the Lab 3 host where you run `psql`. A Glue job that uses a connection runs **inside your VPC** and gets only private addresses, so it also needs **VPC endpoints** to reach S3 and the AWS APIs it calls.

```text
Glue job (tini-dl-glue-sg) ──5432──▶ RDS tini-dl-pg (tini-dl-pg-sg)
tini-dl-sqlserver host     ──5432──▶ RDS tini-dl-pg
Glue job ──▶ S3 gateway endpoint (free) and interface endpoints for Glue, Lake Formation, STS, Secrets Manager, CloudWatch
```

### 1.1 Two security groups

**Find the subnet first.** In **EC2 → Instances**, select `tini-dl-sqlserver` and open the **Networking** tab. Note its **VPC ID** (the default VPC), its **Subnet ID** and **Availability Zone** (for example `us-east-1a`). The Glue connection, the endpoints and the database all go in that VPC, and the Glue connection and endpoints in that subnet.

**The Glue security group.** In **EC2 → Security Groups**, choose **Create security group**:

| Setting | Value |
|---|---|
| Name / Description | `tini-dl-glue-sg` / `Glue jobs and VPC endpoints` |
| VPC | the default VPC |
| Inbound rules | none for now |
| Outbound rules | keep the default (all traffic) |

Choose **Create security group**. Then, on the new group, choose **Edit inbound rules → Add rule**: **Type All TCP**, **Source Custom**, and as the source the group itself, `tini-dl-glue-sg` ①. Choose **Save rules** ②.

![EC2 security group tini-dl-glue-sg, Edit inbound rules: All TCP from the group itself](../images/screenshot/postgres/lab1-01-glue-sg-self-reference.svg)
*Figure 1.1: the self-referencing rule on `tini-dl-glue-sg`. Illustration.*

> **Why a rule that points at itself?** Glue's Spark driver and workers talk to each other over many TCP ports. Glue refuses to start a job in a VPC unless its security group lets members of the group reach each other. The same group goes on the VPC endpoints, so the rule also lets the job reach them on port 443.

**The database security group.** Create a second group, `tini-dl-pg-sg` (description `RDS PostgreSQL for the lake`, default VPC), with two inbound rules:

| Type | Port | Source | Why |
|---|---|---|---|
| PostgreSQL | 5432 | `tini-dl-glue-sg` | the Glue job |
| PostgreSQL | 5432 | `tini-dl-sqlserver-sg` | `psql` on the Lab 3 host |

![EC2 security group tini-dl-pg-sg inbound rules: PostgreSQL 5432 from tini-dl-glue-sg and from tini-dl-sqlserver-sg](../images/screenshot/postgres/lab1-02-pg-sg-inbound.svg)
*Figure 1.2: `tini-dl-pg-sg`: ① from the Glue group, ② from the Lab 3 host's group. No rule from the internet. Illustration.*

### 1.2 VPC endpoints

Open the **VPC** console → **Endpoints** → **Create endpoint**.

**S3 (gateway, free).** Name `tini-dl-s3`, **Type: AWS services**, search `s3` and pick `com.amazonaws.<REGION>.s3` with **Type Gateway**. **VPC**: the default VPC. **Route tables**: tick the default VPC's main route table. **Create endpoint**. If the VPC already has an S3 gateway endpoint, skip this one.

**Interface endpoints.** Create one for each service below. For each: **Type AWS services**, the service name, **VPC** the default VPC, **Subnets**: tick only the Availability Zone from 1.1 and choose its subnet, **Security groups**: only `tini-dl-glue-sg`, and keep **Enable DNS name** (private DNS) ticked.

| Name | Service | The job uses it to … |
|---|---|---|
| `tini-dl-glue` | `com.amazonaws.<REGION>.glue` | read table definitions from the Data Catalog |
| `tini-dl-lakeformation` | `com.amazonaws.<REGION>.lakeformation` | get credentials for the Silver locations |
| `tini-dl-sts` | `com.amazonaws.<REGION>.sts` | use its role's temporary credentials |
| `tini-dl-secretsmanager` | `com.amazonaws.<REGION>.secretsmanager` | read the Postgres login |
| `tini-dl-logs` | `com.amazonaws.<REGION>.logs` | write its logs |
| `tini-dl-monitoring` | `com.amazonaws.<REGION>.monitoring` | send its metrics |

![VPC Endpoints list: tini-dl-s3 Gateway and six Interface endpoints, all Available](../images/screenshot/postgres/lab1-03-vpc-endpoints.svg)
*Figure 1.3: VPC → Endpoints when all seven are ① Available. Illustration.*

Wait until every endpoint's **Status** is *Available* (a few minutes).

> **Teaching points**
> - A Glue job without a connection runs in AWS's network and reaches S3 and the APIs over the internet. With a connection it runs in **your** VPC, with private addresses only. Without endpoints (or a NAT gateway) it waits on S3 or Glue until the run times out.
> - Private DNS makes the whole VPC resolve, for example, `secretsmanager.us-east-1.amazonaws.com` to the endpoint. The endpoints admit only members of `tini-dl-glue-sg`, so if other workloads in this VPC call these services, add their security groups to the endpoints.
> - A NAT gateway in a private subnet is the other common design: one gateway covers every AWS service and the internet. Endpoints keep the traffic on the AWS network and let you see exactly which services the job uses.

✅ **Checkpoint:** two security groups; seven endpoints *Available*.

---

## Lab 2: Create the RDS for PostgreSQL instance

Open the **Aurora and RDS** console → **Databases** → **Create database**.

| Setting | Value |
|---|---|
| Creation method | **Standard create** (also called *Full configuration*) |
| Engine | **PostgreSQL**, the newest **PostgreSQL 17** version offered |
| Template | **Free tier** (or **Sandbox** / **Dev/Test** with **Single-AZ**) |
| DB instance identifier | `tini-dl-pg` |
| Master username | `postgres` |
| Credentials management | **Managed in AWS Secrets Manager** (RDS creates and stores the password) |
| Instance class | Burstable, `db.t4g.micro` |
| Storage | gp3, 20 GiB; untick **Enable storage autoscaling** |

![RDS Create database: Standard create, PostgreSQL 17, Free tier template, identifier tini-dl-pg, master user postgres, credentials managed in Secrets Manager](../images/screenshot/postgres/lab2-01-rds-engine-template.svg)
*Figure 2.1: Create database: ① engine, ② template, ③ the identifier and master user, ④ credentials in Secrets Manager. Illustration.*

**Connectivity:**

| Setting | Value |
|---|---|
| Compute resource | **Don't connect to an EC2 compute resource** (you made the rules yourself in Lab 1) |
| Virtual private cloud | the default VPC |
| DB subnet group | `default` |
| **Public access** | **No** |
| VPC security group | **Choose existing**: `tini-dl-pg-sg` only (remove `default`) |
| Availability Zone | the zone from Lab 1.1 |
| Database authentication | Password authentication |

![RDS Create database, Connectivity: default VPC, Public access No, the existing security group tini-dl-pg-sg, the Availability Zone](../images/screenshot/postgres/lab2-02-rds-connectivity.svg)
*Figure 2.2: Connectivity: ① no public access, ② only `tini-dl-pg-sg`. Illustration.*

Expand **Additional configuration**:

- **Initial database name:** `amerimed`. Without it RDS creates only the `postgres` database.
- **Backup retention period:** 1 day.
- **Enable deletion protection:** unticked, so Lab 9 can delete it.

Choose **Create database**. Creating takes about 10 minutes. When **Status** is *Available*, open `tini-dl-pg`; on the **Connectivity & security** tab copy the **Endpoint** ①, for example `tini-dl-pg.abc123xyz.us-east-1.rds.amazonaws.com`. That is `<PG_ENDPOINT>` from now on. Check that **Publicly accessible** says *No* ② and the security group is `tini-dl-pg-sg` ③.

![RDS database tini-dl-pg, Connectivity & security tab: the endpoint with its copy button, port 5432, Publicly accessible No, security group tini-dl-pg-sg](../images/screenshot/postgres/lab2-03-rds-endpoint.svg)
*Figure 2.3: the instance's Connectivity & security tab. Illustration.*

> **Teaching points**
> - *Single-AZ* and `db.t4g.micro` are for class. Production Gold usually runs **Multi-AZ** (a standby in a second zone with automatic failover) and a larger class, and often a read replica for BI.
> - RDS PostgreSQL 15 and later sets `rds.force_ssl = 1`: every connection is encrypted. `psql` and the JDBC driver both use TLS without extra settings.

✅ **Checkpoint:** `tini-dl-pg` is *Available*, not publicly accessible, and you have `<PG_ENDPOINT>`.

---

## Lab 3: Connect with psql and create the Gold schema

You run `psql` from the official `postgres` Docker image on the foundation's Lab 3 host, which already has Docker and is allowed through `tini-dl-pg-sg`.

**Get the master password.** In RDS open `tini-dl-pg` → **Configuration** tab → **Master credentials ARN** → **Manage in Secrets Manager**. In the secret (named `rds!db-…`) choose **Retrieve secret value** and copy **password**.

**Open the terminal.** In **EC2 → Instances**, select `tini-dl-sqlserver` → **Connect** → **EC2 Instance Connect** → **Connect** (foundation Lab 3.1). Then:

```bash
mkdir -p ~/pg && cd ~/pg
export PGHOST=<PG_ENDPOINT>
alias pg='docker run --rm -it -v "$PWD":/work -w /work -e PGHOST -e PGSSLMODE=require postgres:17 psql -d amerimed'
```

The alias runs `psql` in a throwaway container. `-v "$PWD":/work` lets it read the SQL files in `~/pg`. The first run downloads the image (about 150 MB).

**Create the files.** Create `01_setup.sql` and `02_gold_tables.sql` in `~/pg` with `cat > file`, paste, Enter, **Ctrl+D**, exactly as in the foundation's Lab 3. In `01_setup.sql`, replace `<GLUE_WRITER_PASSWORD>` with a password of your own (letters and digits are easiest). Keep it for Lab 4.

**Download:** [01_setup.sql](lab-files/postgres/01_setup.sql), or copy it from the box below.

```sql
-- 01_setup.sql: run once in psql as the master user (postgres), connected to the amerimed database.
-- Replace <GLUE_WRITER_PASSWORD> first. Use the same value in the Secrets Manager secret (Lab 4.1).

-- The login the Glue job uses. It may load and publish Gold, nothing else.
CREATE ROLE glue_writer LOGIN PASSWORD '<GLUE_WRITER_PASSWORD>';

-- Only roles that are granted CONNECT may open the database.
REVOKE ALL ON DATABASE amerimed FROM PUBLIC;
GRANT CONNECT ON DATABASE amerimed TO glue_writer;

CREATE SCHEMA gold;    -- what reports and BI tools read
CREATE SCHEMA stage;   -- where the Glue job loads each run before publishing it to gold

GRANT USAGE ON SCHEMA gold, stage TO glue_writer;

SELECT current_database(), current_user, version();
```

**Download:** [02_gold_tables.sql](lab-files/postgres/02_gold_tables.sql), or copy it from the box below.

```sql
-- 02_gold_tables.sql: the Gold star schema, its staging copies and the publish procedure.
-- Run once in psql as the master user (postgres), connected to amerimed, after 01_setup.sql.

-- ---------- dimensions: one row per patient, doctor, medication ----------
CREATE TABLE gold.dim_patient (
    patient_id      integer PRIMARY KEY,
    patient_name    text    NOT NULL,
    patient_number  text,
    region          text
);

CREATE TABLE gold.dim_doctor (
    doctor_id       integer PRIMARY KEY,
    doctor_name     text    NOT NULL,
    license_number  text,
    specialty       text
);

CREATE TABLE gold.dim_medication (
    medication_id   integer PRIMARY KEY,
    medication_name text,
    medication_code text,
    unit_cost       numeric(12,2)
);

-- ---------- facts ----------
-- One row per prescription.
CREATE TABLE gold.fact_prescriptions (
    prescription_id integer PRIMARY KEY,
    encounter_id    integer NOT NULL,
    medication_id   integer NOT NULL,
    encounter_month text,
    quantity        integer,
    unit_cost       numeric(12,2),
    medication_cost numeric(12,2)
);

-- One row per encounter: the primary key makes a repeated charge impossible.
CREATE TABLE gold.fact_encounters (
    encounter_id        integer PRIMARY KEY,
    patient_id          integer NOT NULL,
    doctor_id           integer NOT NULL,
    encounter_reference text,
    encounter_date      date,
    encounter_month     text,
    encounter_type      text,
    encounter_type_name text,
    status              text,
    charge              numeric(12,2),
    service_units       integer,
    patient_region      text,
    doctor_specialty    text,
    prescription_count  bigint,
    medication_cost     numeric(12,2),
    has_prescription    boolean
);
CREATE INDEX ON gold.fact_encounters (encounter_month);
CREATE INDEX ON gold.fact_encounters (patient_region);

-- For dashboards: month x region x encounter type.
CREATE TABLE gold.agg_monthly_encounters (
    encounter_month       text,
    patient_region        text,
    encounter_type_name   text,
    encounters            bigint,
    known_charges         numeric(14,2),
    unknown_charges       bigint,
    medication_cost       numeric(14,2),
    encounters_without_rx bigint
);

-- ---------- staging: same columns, no keys; the Glue job truncates and reloads these ----------
CREATE TABLE stage.dim_patient            (LIKE gold.dim_patient);
CREATE TABLE stage.dim_doctor             (LIKE gold.dim_doctor);
CREATE TABLE stage.dim_medication         (LIKE gold.dim_medication);
CREATE TABLE stage.fact_prescriptions     (LIKE gold.fact_prescriptions);
CREATE TABLE stage.fact_encounters        (LIKE gold.fact_encounters);
CREATE TABLE stage.agg_monthly_encounters (LIKE gold.agg_monthly_encounters);

-- One row per publish, so you can see when Gold last changed.
CREATE TABLE gold.load_log (
    published_at   timestamptz NOT NULL DEFAULT now(),
    published_by   text        NOT NULL DEFAULT session_user,
    rows_published bigint
);

-- ---------- publish: replace all of Gold in ONE transaction ----------
-- Readers see the old Gold or the new Gold, never a half-loaded one.
-- If any insert fails (for example a duplicate key), nothing changes.
-- SECURITY DEFINER: the procedure runs with its owner's rights, so glue_writer
-- can change Gold only through this procedure, never directly.
CREATE PROCEDURE gold.publish()
LANGUAGE plpgsql
SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    TRUNCATE gold.dim_patient, gold.dim_doctor, gold.dim_medication,
             gold.fact_prescriptions, gold.fact_encounters, gold.agg_monthly_encounters;
    INSERT INTO gold.dim_patient            SELECT * FROM stage.dim_patient;
    INSERT INTO gold.dim_doctor             SELECT * FROM stage.dim_doctor;
    INSERT INTO gold.dim_medication         SELECT * FROM stage.dim_medication;
    INSERT INTO gold.fact_prescriptions     SELECT * FROM stage.fact_prescriptions;
    INSERT INTO gold.fact_encounters        SELECT * FROM stage.fact_encounters;
    INSERT INTO gold.agg_monthly_encounters SELECT * FROM stage.agg_monthly_encounters;
    INSERT INTO gold.load_log (rows_published)
    SELECT (SELECT count(*) FROM gold.fact_encounters);
END $$;

-- ---------- what the Glue job may do ----------
-- Load the staging tables (Spark truncates them, then inserts).
GRANT SELECT, INSERT, TRUNCATE ON ALL TABLES IN SCHEMA stage TO glue_writer;
-- Publish them. No privilege on the gold tables themselves.
REVOKE EXECUTE ON PROCEDURE gold.publish() FROM PUBLIC;
GRANT EXECUTE ON PROCEDURE gold.publish() TO glue_writer;

\dt gold.*
\dt stage.*
```

**Run them.** Connect as the master user and paste the password from Secrets Manager when asked:

```bash
pg -U postgres
```

```text
amerimed=> \i 01_setup.sql
amerimed=> \i 02_gold_tables.sql
amerimed=> \q
```

`\i` runs a file. `01_setup.sql` ends by printing the database, your user and the PostgreSQL version; `02_gold_tables.sql` ends by listing seven tables in `gold` (six plus `load_log`) and six in `stage`.

![Instance Connect terminal: the pg alias, psql connected to amerimed as postgres, \i 01_setup.sql printing CREATE ROLE and CREATE SCHEMA, and \i 02_gold_tables.sql listing the gold tables](../images/screenshot/postgres/lab3-01-terminal-psql-setup.svg)
*Figure 3.1: `psql` in Docker on the Lab 3 host: ① connect, ② run the setup file, ③ the Gold tables. Illustration.*

> **Teaching points**
> - Iceberg in the lake doesn't enforce primary keys; Postgres does. If a bug ever produced two rows for encounter 1, `gold.publish()` would fail on the key and leave the old Gold in place. That is the opposite of a silent double count.
> - `stage` and `gold` have the same columns (`LIKE`). Spark only ever writes to `stage`. `glue_writer` has no privilege on the `gold` tables at all: it can change them only by calling `gold.publish()`, which runs as its owner (`SECURITY DEFINER`).

✅ **Checkpoint:** `\dt gold.*` lists `agg_monthly_encounters`, `dim_doctor`, `dim_medication`, `dim_patient`, `fact_encounters`, `fact_prescriptions` and `load_log`.

---

## Lab 4: The secret, the role and the Glue connection

### 4.1 Store the job's login in Secrets Manager

Open **Secrets Manager** → **Store a new secret**:

1. **Secret type: Other type of secret.** Under **Key/value pairs** choose **Plaintext** and paste the JSON below, with your endpoint and the `glue_writer` password from Lab 3.

   **Download:** [secret.json](lab-files/postgres/secret.json), or copy it from the box below.

   ```json
   {
     "username": "glue_writer",
     "password": "<GLUE_WRITER_PASSWORD>",
     "engine": "postgres",
     "host": "<PG_ENDPOINT>",
     "port": 5432,
     "dbname": "amerimed"
   }
   ```

2. **Encryption key:** `aws/secretsmanager`. Choose **Next**.
3. **Secret name:** `tini-dl-pg-glue-writer`. Choose **Next**, leave rotation off, **Next**, **Store**.

![Secrets Manager: secret tini-dl-pg-glue-writer, Retrieve secret value showing the keys username, password, engine, host, port and dbname](../images/screenshot/postgres/lab4-01-secret-key-values.svg)
*Figure 4.1: the stored secret ①, its key/value pairs ②. Illustration.*

The Glue connection uses `username` and `password`; the job also reads `host`, `port` and `dbname`, so the job code holds no address and no password.

### 4.2 Let the Glue role read that secret

In **IAM → Roles**, open `tini-dl-glue-role` → **Add permissions → Create inline policy** → **JSON**. Paste the policy, replacing `<REGION>` and `<ACCOUNT_ID>`, then name it `tini-dl-glue-pg-secret` and choose **Create policy**.

**Download:** [tini-dl-glue-pg-secret-policy.json](lab-files/iam/tini-dl-glue-pg-secret-policy.json), or copy it from the box below.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadThePostgresLogin",
      "Effect": "Allow",
      "Action": ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"],
      "Resource": "arn:aws:secretsmanager:<REGION>:<ACCOUNT_ID>:secret:tini-dl-pg-glue-writer-*"
    }
  ]
}
```

> Secrets Manager adds six random characters to every secret's ARN (`tini-dl-pg-glue-writer-AbC123`), hence the `-*`. The role can read this one secret and not the RDS master secret. Its managed policy `AWSGlueServiceRole` already allows the network interfaces a job needs in a VPC.

### 4.3 Create the Glue connection

In **AWS Glue → Data connections** choose **Create connection**:

1. **Data source: JDBC**. Choose **Next**.
2. **JDBC URL:** `jdbc:postgresql://<PG_ENDPOINT>:5432/amerimed`
3. **Credential type: AWS Secrets Manager**, secret `tini-dl-pg-glue-writer`.
4. **Network options:** **VPC** the default VPC, **Subnet** the subnet from Lab 1.1, **Security groups** `tini-dl-glue-sg`.
5. Choose **Next**, name it `tini-dl-pg`, **Next**, **Create connection**.

Then select `tini-dl-pg` → **Actions → Test connection**, choose the role `tini-dl-glue-role` and **Confirm**. The test takes a minute or two and must end with *successfully connected*.

![Glue Create connection: JDBC URL to tini-dl-pg on port 5432, AWS Secrets Manager secret tini-dl-pg-glue-writer, the default VPC, the subnet and tini-dl-glue-sg; Test connection succeeded](../images/screenshot/postgres/lab4-02-glue-connection.svg)
*Figure 4.2: the connection: ① the JDBC URL, ② the secret, ③ the network, ④ the test result. Illustration.*

> If the test times out, check in this order: the self-referencing rule on `tini-dl-glue-sg` (Lab 1.1), the 5432 rule from `tini-dl-glue-sg` on `tini-dl-pg-sg`, the subnet (the same zone as the endpoints), then the inline policy. *password authentication failed* means the secret's password differs from the one in `01_setup.sql`.

✅ **Checkpoint:** the connection test succeeds.

---

## Lab 5: Silver → Gold in Postgres with a Glue job

The job builds Gold exactly as the foundation's Lab 8 does: the same three dimensions, the two facts and the dashboard table, with prescriptions summed **per encounter first** so no charge is repeated. Only the last step changes. Instead of Parquet files in `gold/`, it loads the `stage` tables over JDBC and then calls `gold.publish()`.

```text
silver_db (Iceberg) ──read via catalog──▶ Spark builds Gold ──JDBC──▶ stage.* ──CALL gold.publish()──▶ gold.*
```

The job's script:

**Download:** [silver_to_pg_gold.py](lab-files/glue/silver_to_pg_gold.py), or copy it from the box below.

```python
import json
import sys

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "PG_SECRET"])
glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)

# ---------- where Gold goes: the secret holds the login and the address ----------
secret = json.loads(boto3.client("secretsmanager").get_secret_value(SecretId=args["PG_SECRET"])["SecretString"])
PG = {
    "url": f"jdbc:postgresql://{secret['host']}:{secret.get('port', 5432)}/{secret['dbname']}",
    "user": secret["username"],
    "password": secret["password"],
    "driver": "org.postgresql.Driver",
}


def read(table):
    """Read Silver through the Data Catalog, so Lake Formation permissions apply."""
    return glue.create_dynamic_frame.from_catalog(database="silver_db", table_name=table).toDF()


def load_stage(df, table):
    """Empty stage.<table> and load it. 'truncate' keeps the table's definition and grants."""
    (df.write.format("jdbc").options(**PG)
       .option("dbtable", f"stage.{table}")
       .option("truncate", "true")
       .mode("overwrite")
       .save())
    print(f"stage.{table}: {df.count()} rows")


def run_sql(statement):
    """Run one SQL statement in Postgres from the Spark driver, in its own transaction."""
    jvm = spark.sparkContext._jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", PG["user"])
    props.setProperty("password", PG["password"])
    conn = jvm.org.postgresql.Driver().connect(PG["url"], props)
    try:
        conn.setAutoCommit(False)
        conn.createStatement().execute(statement)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    print(f"ran: {statement}")


patients, doctors, medications, encounters, prescriptions, encounter_types = (
    read(t) for t in ["patients", "doctors", "medications", "encounters",
                      "prescriptions", "encounter_types"])

# ---------- dimensions ----------
dim_patient = patients.select("patient_id", "patient_name", "patient_number", "region")
dim_doctor = doctors.select("doctor_id", "doctor_name", "license_number", "specialty")
dim_medication = medications.select("medication_id", "medication_name", "medication_code", "unit_cost")

# ---------- fact_prescriptions: one row per prescription ----------
fact_prescriptions = (prescriptions
    .join(medications.select("medication_id", "unit_cost"), "medication_id", "left")
    .join(encounters.select("encounter_id", "encounter_month"), "encounter_id", "left")
    .withColumn("medication_cost", (F.col("quantity") * F.col("unit_cost")).cast("decimal(12,2)"))
    .select("prescription_id", "encounter_id", "medication_id", "encounter_month",
            "quantity", "unit_cost", "medication_cost"))

# ---------- fact_encounters: one row per encounter ----------
# Sum prescriptions per encounter FIRST, so joining never repeats a charge.
rx_per_encounter = (fact_prescriptions.groupBy("encounter_id")
                    .agg(F.count("*").alias("prescription_count"),
                         F.sum("medication_cost").cast("decimal(12,2)").alias("medication_cost")))

fact_encounters = (encounters
    .join(patients.select("patient_id", F.col("region").alias("patient_region")), "patient_id", "left")
    .join(doctors.select("doctor_id", F.col("specialty").alias("doctor_specialty")), "doctor_id", "left")
    .join(encounter_types.select("encounter_type", F.col("description").alias("encounter_type_name")),
          "encounter_type", "left")
    .join(rx_per_encounter, "encounter_id", "left")
    .withColumn("patient_region", F.coalesce("patient_region", F.lit("Unknown")))
    .withColumn("prescription_count", F.coalesce("prescription_count", F.lit(0)))
    .withColumn("medication_cost", F.coalesce("medication_cost", F.lit(0).cast("decimal(12,2)")))
    .withColumn("has_prescription", F.col("prescription_count") > 0)
    .select("encounter_id", "patient_id", "doctor_id", "encounter_reference", "encounter_date",
            "encounter_month", "encounter_type", "encounter_type_name", "status", "charge",
            "service_units", "patient_region", "doctor_specialty", "prescription_count",
            "medication_cost", "has_prescription"))

# ---------- agg_monthly_encounters: for dashboards ----------
agg = (fact_encounters
       .groupBy("encounter_month", "patient_region", "encounter_type_name")
       .agg(F.count("*").alias("encounters"),
            F.sum("charge").cast("decimal(14,2)").alias("known_charges"),
            F.sum(F.when(F.col("charge").isNull(), 1).otherwise(0)).cast("long").alias("unknown_charges"),
            F.sum("medication_cost").cast("decimal(14,2)").alias("medication_cost"),
            F.sum(F.when(~F.col("has_prescription"), 1).otherwise(0)).cast("long")
             .alias("encounters_without_rx")))

# ---------- load stage.*, then publish all of Gold in one transaction ----------
for df, table in [(dim_patient, "dim_patient"), (dim_doctor, "dim_doctor"),
                  (dim_medication, "dim_medication"), (fact_prescriptions, "fact_prescriptions"),
                  (fact_encounters, "fact_encounters"), (agg, "agg_monthly_encounters")]:
    load_stage(df, table)

run_sql("CALL gold.publish()")

job.commit()
```

Create the job like the foundation's Lab 4B.2 (**ETL jobs → Script editor → Spark → Start fresh**), paste the script, and set the **Job details**:

| Setting | Value |
|---|---|
| Name | `dl-silver-to-pg-gold` |
| IAM Role | `tini-dl-glue-role` |
| Glue version / Language | Glue 5.0 / Python 3 |
| Worker type / workers | G 1X / `2` |
| Job bookmark | **Disable** |
| Advanced properties → **Connections** | `tini-dl-pg` ① |
| Advanced properties → **Job parameters** | `--PG_SECRET` = `tini-dl-pg-glue-writer` ② |

![Glue job details for dl-silver-to-pg-gold: the role, Glue 5.0, the connection tini-dl-pg and the job parameter --PG_SECRET](../images/screenshot/postgres/gold-lab5-01-job-details.svg)
*Figure 5.1: Job details: ① the connection puts the job in your VPC, ② the secret's name. Illustration.*

Choose **Save**, then **Run**. On the **Runs** tab, wait for *Succeeded* (2–4 minutes; a job in a VPC takes a little longer to start). Open **Output logs**: the six `stage.*` row counts, then `ran: CALL gold.publish()`.

![Glue Runs tab: dl-silver-to-pg-gold Succeeded; Output logs list stage.dim_patient 5 rows through stage.agg_monthly_encounters and ran: CALL gold.publish()](../images/screenshot/postgres/gold-lab5-02-run-output.svg)
*Figure 5.2: ① the run, ② the staged row counts, ③ the publish. Illustration.*

> **Teaching points**
> - **Why stage, then publish?** Spark writes over JDBC in many small batches, and on several connections at once. Writing straight into `gold` would show a dashboard an empty or half-full table for the length of the load. Writing to `stage` and swapping in one transaction gives Postgres what Iceberg's snapshot gives Silver: readers see the old version or the new one, never a mix.
> - `TRUNCATE` inside `gold.publish()` holds a lock until the transaction commits, so a report that starts mid-publish waits a second, then reads the new Gold. `DELETE` would let it read the old rows instead, at the cost of dead rows to vacuum.
> - `.option("truncate", "true")` with `mode("overwrite")` empties `stage.*` but keeps the tables. Without it Spark **drops and recreates** them with its own column types and no grants.
> - The job reads Silver through the Data Catalog, so Lake Formation still decides what it may read. Postgres decides what it may write.

✅ **Checkpoint:** the run *Succeeded* and printed `ran: CALL gold.publish()`.

---

## Lab 6: Query Gold in Postgres

Connect as the master user on the Lab 3 host (`cd ~/pg`, `export PGHOST=<PG_ENDPOINT>` and the alias again if it is a new terminal) and run the checks.

**Download:** [04_verify.sql](lab-files/postgres/04_verify.sql), or copy it from the box below.

```sql
-- 04_verify.sql: the Gold checks (Labs 6 and 8). Run in psql as postgres, connected to amerimed.
-- Expected values are in the comments: before the foundation's Lab 10 changes / after them.

-- Row counts                                    -- before: 5 5 5 5 12 | after: 5 6 5 5 13
SELECT 'dim_patient' AS table_name, count(*) FROM gold.dim_patient
UNION ALL SELECT 'dim_doctor', count(*) FROM gold.dim_doctor
UNION ALL SELECT 'dim_medication', count(*) FROM gold.dim_medication
UNION ALL SELECT 'fact_prescriptions', count(*) FROM gold.fact_prescriptions
UNION ALL SELECT 'fact_encounters', count(*) FROM gold.fact_encounters;

-- Encounters and charges by patient region
SELECT patient_region, count(*) AS encounters, sum(charge) AS known_charges,
       count(*) - count(charge) AS unknown_charges
FROM gold.fact_encounters GROUP BY patient_region ORDER BY patient_region;
-- before: North 5 770 0 / South 3 400 1 / West 4 530 0                (total 1700)
-- after:  East 1 90 0 / North 3 420 0 / South 5 925 0 / West 4 530 0  (total 1965)

-- Encounters without prescriptions                                     -- before: 8 rows
SELECT encounter_id, encounter_type_name, status
FROM gold.fact_encounters WHERE NOT has_prescription ORDER BY encounter_id;

-- Medication cost                                                      -- before: 145.00 | after: 102.50
SELECT sum(medication_cost) AS medication_cost FROM gold.fact_prescriptions;

-- The dashboard table agrees with the fact table
SELECT sum(encounters) AS encounters, sum(known_charges) AS charges
FROM gold.agg_monthly_encounters;                                       -- before: 12 1700 | after: 13 1965

-- When was Gold last published, and by whom?
SELECT * FROM gold.load_log ORDER BY published_at DESC LIMIT 5;
```

```bash
pg -U postgres -f 04_verify.sql
```

If you already ran the foundation's Lab 10, expect the *after* values now; otherwise the *before* values. `load_log` shows one publish by `glue_writer`.

![psql output of 04_verify.sql: the row counts, the region totals North 5 770, South 3 400 with 1 unknown, West 4 530, and the load_log row published by glue_writer](../images/screenshot/postgres/gold-lab6-01-psql-verify.svg)
*Figure 6.1: ① the row counts, ② the region totals, ③ the publish log. Illustration.*

**The repeated-charge trap, in Postgres.** Gold's key keeps one row per encounter; joining facts at the wrong grain still double counts:

```sql
SELECT sum(e.charge) AS wrong_total
FROM gold.fact_encounters e
LEFT JOIN gold.fact_prescriptions p USING (encounter_id);  -- 1800 (2065 after Lab 10): encounter 1 counted twice

SELECT sum(charge) AS right_total FROM gold.fact_encounters;  -- 1700 (1965 after Lab 10)
```

**Compare with the lake's Gold (if you did foundation Lab 8).** In Athena:

```sql
SELECT patient_region, count(*), sum(charge) FROM gold_db.fact_encounters
GROUP BY patient_region ORDER BY patient_region;
```

The numbers must match Postgres row for row: both are built from the same Silver snapshot by the same logic. If they differ, one of the two jobs ran on an older Silver.

**See the index work.** Postgres uses the index on `patient_region` once the table is large; on 12 rows it may still choose a scan. Ask it anyway:

```sql
EXPLAIN SELECT count(*) FROM gold.fact_encounters WHERE patient_region = 'South';
```

> **Teaching point:** Athena reads Gold by scanning Parquet in S3: a second or two per query and billed by data scanned. Postgres keeps Gold in memory and indexes, so a dashboard's hundred small queries cost milliseconds each and nothing extra. That is the reason to serve Gold from a database.

✅ **Checkpoint:** the region totals match the comments, and `load_log` has a row.

---

## Lab 7: Who may read Gold: tables, columns and rows

In the lake, Lake Formation granted tables, excluded PII columns and filtered rows (foundation Labs 6 and 9). Postgres has the same three levels, as `GRANT` on tables, `GRANT` on columns and row-level security.

| Level | Lake Formation (foundation) | PostgreSQL (this lab) |
|---|---|---|
| Table | grant `SELECT` on a table | `GRANT SELECT ON gold.fact_encounters` |
| Column | grant with excluded columns | `GRANT SELECT (patient_id, region) ON gold.dim_patient` |
| Row | data filter `patient_region = 'South'` | `CREATE POLICY … USING (patient_region = 'South')` |

Create `03_governance.sql` in `~/pg`, replace the two passwords, and run it as `postgres`.

**Download:** [03_governance.sql](lab-files/postgres/03_governance.sql), or copy it from the box below.

```sql
-- 03_governance.sql (Lab 7): who may read Gold, and which columns and rows.
-- Run in psql as the master user (postgres), connected to amerimed.
-- Replace <BI_READER_PASSWORD> and <BI_SOUTH_PASSWORD> first.

CREATE ROLE bi_reader LOGIN PASSWORD '<BI_READER_PASSWORD>';   -- the clinic's reporting tool
CREATE ROLE bi_south  LOGIN PASSWORD '<BI_SOUTH_PASSWORD>';    -- the South region's analyst
GRANT CONNECT ON DATABASE amerimed TO bi_reader, bi_south;
GRANT USAGE ON SCHEMA gold TO bi_reader, bi_south;             -- no USAGE on stage

-- Table level: the Gold tables, except the patient dimension ...
GRANT SELECT ON gold.dim_doctor, gold.dim_medication, gold.fact_prescriptions,
                gold.fact_encounters, gold.agg_monthly_encounters, gold.load_log
    TO bi_reader, bi_south;

-- ... column level: the patient dimension without its PII (patient_name, patient_number).
GRANT SELECT (patient_id, region) ON gold.dim_patient TO bi_reader, bi_south;

-- Row level: bi_south sees only encounters of South patients.
ALTER TABLE gold.fact_encounters ENABLE ROW LEVEL SECURITY;
CREATE POLICY all_regions ON gold.fact_encounters FOR SELECT TO bi_reader USING (true);
CREATE POLICY south_only  ON gold.fact_encounters FOR SELECT TO bi_south  USING (patient_region = 'South');
-- The owner (postgres, and so gold.publish) is not subject to these policies.

\dp gold.*
```

```bash
pg -U postgres -f 03_governance.sql
```

**Test as the users, not as the administrator.** Connect as `bi_south`:

```bash
pg -U bi_south
```

```sql
SELECT patient_region, count(*), sum(charge) FROM gold.fact_encounters GROUP BY 1;
-- South 3 400   (South 5 925 after Lab 10): only South rows
SELECT patient_id, region FROM gold.dim_patient;            -- works: allowed columns
SELECT patient_name FROM gold.dim_patient;                  -- ERROR: permission denied for table dim_patient
SELECT * FROM stage.fact_encounters;                        -- ERROR: permission denied for schema stage
```

Then connect as `bi_reader`: the first query returns every region.

![psql as bi_south: the region query returns only South, the allowed columns of dim_patient work, and patient_name and the stage schema are denied](../images/screenshot/postgres/lab7-01-psql-row-column-security.svg)
*Figure 7.1: as `bi_south`: ① only South rows, ② allowed columns, ③ PII denied, ④ no access to `stage`. Illustration.*

Rerun the Glue job: it still succeeds. `gold.publish()` runs as the tables' owner, and the owner is not subject to row-level security.

> **Teaching points**
> - `SELECT *` on `dim_patient` fails for `bi_south` rather than quietly dropping the PII columns. Lake Formation behaves the same way in Athena. BI tools must list the columns they may read.
> - Postgres grants live in the database, not in IAM or Lake Formation. Lake Formation governs the lake up to Silver; once Gold leaves the lake, the database's own grants govern it. Keep both in your access reviews.
> - For many regions, put the region in a mapping table (`login → region`) and write one policy, `USING (patient_region IN (SELECT region FROM gold.user_regions WHERE login = current_user))`. That is the Postgres equivalent of Lab 9's LF-Tags: one rule, many users.

✅ **Checkpoint:** `bi_south` sees only South encounters and cannot read `patient_name` or `stage`.

---

## Lab 8: Changes end to end

Source changes now flow SQL Server → DMS → Bronze → Silver (the lake) → Gold (Postgres).

### 8.1 Add the Postgres job to the workflow

If you built the foundation's `dl-medallion` workflow (Lab 10.2), add the new job after Silver:

1. **AWS Glue → Workflows (orchestration)** → `dl-medallion`.
2. In the graph choose the trigger `dl-after-silver` (it starts `dl-silver-to-gold` when `dl-bronze-to-silver` succeeds), then **Add node** → **Jobs** tab → tick `dl-silver-to-pg-gold` → **Add**.

A trigger can start several jobs: both Golds now refresh after every Silver run, in parallel.

![Glue workflow dl-medallion: the trigger dl-after-silver starts both dl-silver-to-gold and dl-silver-to-pg-gold](../images/screenshot/postgres/gold-lab8-01-workflow.svg)
*Figure 8.1: `dl-after-silver` ① now starts both Gold jobs ②. Illustration.*

No workflow? Run the jobs by hand in order: `dl-bronze-to-silver`, then `dl-silver-to-pg-gold`.

### 8.2 Change the source and run

If you haven't run the foundation's Lab 10.1 yet, run its `changes.sql` now (patient 3 moves South, encounter 4 is closed at 175, encounter 13 is added, and so on). Wait a minute for DMS to write the CDC files, then **Actions → Run workflow** on `dl-medallion`.

If you already ran Lab 10.1 earlier, Gold in Postgres already shows the changes; run the workflow anyway to see the publish happen again.

### 8.3 Verify

```bash
pg -U postgres -f 04_verify.sql
```

Compare with the *after* values: East 1 90 / North 3 420 / South 5 925 / West 4 530, total 1965, medication cost 102.50, and a new row in `load_log`. As `bi_south`, the South query now returns `South 5 925`: nobody changed the policy; patient 3 moved to the South.

**Watch a publish without a half state (optional).** In a second Instance Connect tab, connect as `bi_reader` and run `SELECT count(*), sum(charge) FROM gold.fact_encounters;` again and again while the job runs. Every answer is either the old total or the new one.

> **Teaching point:** this course still rebuilds Gold completely on every run, which is right for small Gold tables. For large facts, load only the changed keys into `stage` and publish with `INSERT … ON CONFLICT (encounter_id) DO UPDATE` plus a `DELETE` for removed keys, still in one transaction.

✅ **Checkpoint:** the totals match the *after* values and `load_log` has a second row.

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| Test connection or job times out | missing self-referencing rule, or `tini-dl-pg-sg` lacks the 5432 rule from `tini-dl-glue-sg` | Lab 1.1 |
| Job hangs, then fails reading S3 or the catalog | no S3 gateway endpoint, or an interface endpoint missing or not *Available* | Lab 1.2 |
| `AccessDeniedException … secretsmanager:GetSecretValue` | inline policy missing, or its ARN has the wrong region or account | Lab 4.2 |
| `password authentication failed for user "glue_writer"` | the secret's password differs from `01_setup.sql` | `ALTER ROLE glue_writer PASSWORD '…';` as `postgres`, or edit the secret |
| `permission denied for schema stage` / `for table …` | `02_gold_tables.sql` grants not run | rerun the grants at its end |
| `duplicate key value violates unique constraint` in `gold.publish` | Silver has two rows for one key | `SELECT encounter_id, count(*) FROM silver_db.encounters GROUP BY 1 HAVING count(*) > 1` in Athena; Gold keeps the previous version until it is fixed |
| `psql: could not translate host name` | `PGHOST` not set in a new terminal | `export PGHOST=<PG_ENDPOINT>` |
| `psql` connection timeout from the Lab 3 host | `tini-dl-pg-sg` lacks the rule from `tini-dl-sqlserver-sg` | Lab 1.1 |
| `Insufficient Lake Formation permission(s)` reading Silver | the Glue role's Silver grants from foundation Lab 2.4 were removed | grant them again |

---

## Lab 9: Cleanup

> **Doing the companion course next?** It reuses this course's network, database instance, secret and connection (Labs 1–4). Skip steps 4–9 below and delete only this course's job and schemas (steps 1–3).

Delete the billing resources first.

1. **Glue → Workflows:** in `dl-medallion`, remove the `dl-silver-to-pg-gold` node (if you added it). → **ETL jobs:** delete `dl-silver-to-pg-gold`.
2. **psql** (as `postgres`), only if you keep the instance for the companion course:

   ```sql
   DROP SCHEMA gold, stage CASCADE;
   DROP ROLE bi_reader, bi_south;
   ```

3. **Glue → Data connections:** delete `tini-dl-pg` (unless you continue with the companion course).
4. **RDS → Databases:** select `tini-dl-pg` → **Actions → Delete**. Untick **Create final snapshot**, untick **Retain automated backups**, tick the acknowledgement, type `delete me`, **Delete**. RDS also deletes its master secret `rds!db-…`.

   ![RDS Delete tini-dl-pg: Create final snapshot unticked, Retain automated backups unticked, the acknowledgement ticked and delete me typed](../images/screenshot/postgres/lab9-01-rds-delete.svg)
   *Figure 9.1: delete the instance: ① no final snapshot, ② no retained backups, ③ confirm. Illustration.*

5. **VPC → Endpoints:** select the six interface endpoints and `tini-dl-s3` → **Actions → Delete VPC endpoints**.
6. **Secrets Manager:** `tini-dl-pg-glue-writer` → **Actions → Delete secret**, waiting period 7 days (the minimum).
7. **EC2 → Security Groups:** after the database and endpoints are gone, delete `tini-dl-pg-sg`, then `tini-dl-glue-sg`. (Delete the 5432 rule that references `tini-dl-glue-sg` first if the console refuses.)
8. **IAM → Roles → `tini-dl-glue-role`:** remove the inline policy `tini-dl-glue-pg-secret`.
9. **The foundation lake:** keep it, or run the foundation's [Lab 11 cleanup](../DataLake_Formation_Tutorial.md#lab-11-cleanup), which also terminates the Lab 3 host.

✅ **Checkpoint:** RDS → Databases is empty and VPC → Endpoints lists none of the `tini-dl-*` endpoints.

---

## Knowledge check

1. The job's connection puts it in your VPC. Name two things that break if the VPC has no S3 gateway endpoint and no NAT gateway.
2. Why does the job write to `stage` and call `gold.publish()` instead of writing straight into `gold`?
3. `glue_writer` has no privilege on `gold.fact_encounters`. How does the job still replace it?
4. A BI tool runs `SELECT * FROM gold.dim_patient` as `bi_reader` and fails. Is that a bug? What should the tool do?
5. What would you change to make `fact_encounters` incremental instead of rebuilt every run?
6. Gold in Postgres and Gold in S3 disagree after a run. What is the first thing you check?
