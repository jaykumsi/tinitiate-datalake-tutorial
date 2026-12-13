# Data lake to PostgreSQL: Silver and Gold in Amazon RDS

Keep only Bronze in the S3 data lake, the raw history of every change exactly as DMS and the file feed delivered it. Move Silver and Gold into Amazon RDS for PostgreSQL. A Glue job cleans Bronze into Postgres Silver tables, which enforce keys, foreign keys and rules. A SQL procedure then builds the Gold star schema inside the database, and both are published in one transaction.

> **Companion course:** [Data lake to PostgreSQL: Gold in Amazon RDS](../postgres-gold/Lake_to_Postgres_Gold_Tutorial.md) keeps Silver in the lake as Iceberg and moves only Gold. Labs 1–4 and 7 are the same in both courses; Labs 5, 6 and 8 differ.

## 0. About this course

### What you will build

| Layer | Where it lives | Built by |
|---|---|---|
| Bronze | S3 `bronze/`, catalog `bronze_db` | the foundation course (DMS, the file feed and a crawler) |
| **Silver** | **RDS for PostgreSQL**, database `amerimed`, schema `silver` | **this course**: the Glue job `dl-bronze-to-pg-silver` |
| **Gold** | **RDS for PostgreSQL**, schema `gold` | **this course**: the SQL procedure `gold.refresh()` |

```mermaid
flowchart LR
  SQL[(SQL Server<br/>amerimed)] -- DMS --> B[Bronze<br/>S3 Parquet]
  F[encounter_types.csv] -- file feed --> B
  B -- "dl-bronze-to-pg-silver<br/>(Glue, in your VPC)" --> ST[(Postgres<br/>stage.*)]
  ST -- "CALL silver.publish()" --> S[(Postgres<br/>silver.*)]
  S -- "CALL gold.refresh()<br/>SQL, same transaction" --> G[(Postgres<br/>gold.*)]
  G --> BI[Reports and BI<br/>bi_reader, bi_south]
```

Why this split? Bronze is append-only history: S3 keeps it cheaply and forever, and Spark is the right tool to sort millions of change rows into current state. Silver and Gold are current state, small enough for a database. Once Silver is in Postgres, Gold is plain SQL in the same database: no second Spark job, no copying, keys and foreign keys checked on every load, and one transaction that publishes both.

The trade-off: Silver is no longer an open table in the lake. Athena, EMR and other Spark jobs can't read it from S3, and time travel is gone (Postgres keeps only the current version). Choose this design when the database is the only consumer of Silver. Choose the [companion course's](../postgres-gold/Lake_to_Postgres_Gold_Tutorial.md) design when other lake tools need Silver too.

### Learning objectives

By the end you can:

1. Create a private RDS for PostgreSQL instance and reach it only from the resources that need it.
2. Run a Glue job inside your VPC, with the VPC endpoints it needs to reach S3, the Data Catalog and Lake Formation.
3. Keep database passwords in AWS Secrets Manager, and give the job read access to exactly one secret.
4. Turn Bronze change history into current-state Silver tables in Postgres, with keys, foreign keys, checks and a quarantine.
5. Build Gold from Silver with SQL inside the database, and publish Silver and Gold together in one transaction.
6. Grant BI users tables, columns and rows in Postgres, the same three levels Lake Formation gave you in the lake.

### Prerequisites

- The [foundation course](../DataLake_Formation_Tutorial.md) through **Lab 5** (Bronze tables in `bronze_db`, including `encounter_types` from Lab 4B). Silver and Gold in the lake (foundation Labs 7 and 8) are **not** needed; if you did them, Lab 6 compares.
- The foundation's Lab 3 host `tini-dl-sqlserver` still running: you use its browser terminal to run `psql` in Docker.
- The foundation's names: the lake bucket `<LAKE_BUCKET>`, the role `tini-dl-glue-role`, the region (the examples use `us-east-1`).

### Names you will use

| Thing | Name |
|---|---|
| RDS instance | `tini-dl-pg` (PostgreSQL 17, `db.t4g.micro`) |
| Database / schemas | `amerimed` / `stage`, `silver`, `gold` |
| Postgres logins | `postgres` (master), `glue_writer` (the job), `bi_reader` and `bi_south` (Lab 7) |
| Security groups | `tini-dl-glue-sg` (Glue and the endpoints), `tini-dl-pg-sg` (the database) |
| Secret | `tini-dl-pg-glue-writer` |
| Glue connection / job | `tini-dl-pg` / `dl-bronze-to-pg-silver` |
| Placeholders | `<PG_ENDPOINT>` (Lab 2), `<GLUE_WRITER_PASSWORD>`, `<ACCOUNT_ID>`, `<REGION>` |

### Course files

| File | Used in |
|---|---|
| [01_setup.sql](lab-files/postgres/01_setup.sql) | Lab 3: the `glue_writer` login and the schemas |
| [02_silver_tables.sql](lab-files/postgres/02_silver_tables.sql) | Lab 3: Silver tables, staging tables, quarantine, `silver.publish()` |
| [03_gold_tables.sql](lab-files/postgres/03_gold_tables.sql) | Lab 3: Gold tables and `gold.refresh()` |
| [secret.json](lab-files/postgres/secret.json) | Lab 4: the secret's key/value pairs |
| [tini-dl-glue-pg-secret-policy.json](lab-files/iam/tini-dl-glue-pg-secret-policy.json) | Lab 4: let the Glue role read the secret |
| [bronze_to_pg_silver.py](lab-files/glue/bronze_to_pg_silver.py) | Lab 5: the Glue job |
| [05_verify.sql](lab-files/postgres/05_verify.sql) | Labs 5, 6 and 8: the checks |
| [04_governance.sql](lab-files/postgres/04_governance.sql) | Lab 7: BI logins, column and row security |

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


## Lab 3: Connect with psql and create Silver and Gold

You run `psql` from the official `postgres` Docker image on the foundation's Lab 3 host, which already has Docker and is allowed through `tini-dl-pg-sg`.

**Get the master password.** In RDS open `tini-dl-pg` → **Configuration** tab → **Master credentials ARN** → **Manage in Secrets Manager**. In the secret (named `rds!db-…`) choose **Retrieve secret value** and copy **password**.

**Open the terminal.** In **EC2 → Instances**, select `tini-dl-sqlserver` → **Connect** → **EC2 Instance Connect** → **Connect** (foundation Lab 3.1). Then:

```bash
mkdir -p ~/pg && cd ~/pg
export PGHOST=<PG_ENDPOINT>
alias pg='docker run --rm -it -v "$PWD":/work -w /work -e PGHOST -e PGSSLMODE=require postgres:17 psql -d amerimed'
```

The alias runs `psql` in a throwaway container. `-v "$PWD":/work` lets it read the SQL files in `~/pg`. The first run downloads the image (about 150 MB).

**Create the files.** Create the three files below in `~/pg` with `cat > file`, paste, Enter, **Ctrl+D**, exactly as in the foundation's Lab 3. In `01_setup.sql`, replace `<GLUE_WRITER_PASSWORD>` with a password of your own (letters and digits are easiest). Keep it for Lab 4.

**Download:** [01_setup.sql](lab-files/postgres/01_setup.sql), or copy it from the box below.

```sql
-- 01_setup.sql: run once in psql as the master user (postgres), connected to the amerimed database.
-- Replace <GLUE_WRITER_PASSWORD> first. Use the same value in the Secrets Manager secret (Lab 4.1).

-- The login the Glue job uses. It may load and publish Silver, nothing else.
CREATE ROLE glue_writer LOGIN PASSWORD '<GLUE_WRITER_PASSWORD>';

-- Only roles that are granted CONNECT may open the database.
REVOKE ALL ON DATABASE amerimed FROM PUBLIC;
GRANT CONNECT ON DATABASE amerimed TO glue_writer;

CREATE SCHEMA stage;   -- where the Glue job loads each run
CREATE SCHEMA silver;  -- cleaned current state, one row per key (was Iceberg in the lake)
CREATE SCHEMA gold;    -- the star schema reports read, built from silver with SQL

GRANT USAGE ON SCHEMA stage, silver, gold TO glue_writer;

SELECT current_database(), current_user, version();
```

Silver has the same columns as the foundation's Silver Iceberg tables, plus what Iceberg can't do: primary keys, foreign keys and `CHECK` rules.

**Download:** [02_silver_tables.sql](lab-files/postgres/02_silver_tables.sql), or copy it from the box below.

```sql
-- 02_silver_tables.sql: Silver in Postgres, its staging copies, the quarantine and silver.publish().
-- Run once in psql as the master user (postgres), connected to amerimed, after 01_setup.sql.

-- ---------- master tables ----------
CREATE TABLE silver.patients (
    patient_id      integer PRIMARY KEY,
    patient_name    text    NOT NULL,
    patient_number  text,
    region          text
);

CREATE TABLE silver.doctors (
    doctor_id       integer PRIMARY KEY,
    doctor_name     text    NOT NULL,
    license_number  text,
    specialty       text
);

CREATE TABLE silver.medications (
    medication_id   integer PRIMARY KEY,
    medication_name text,
    medication_code text,
    unit_cost       numeric(12,2) CHECK (unit_cost >= 0)
);

CREATE TABLE silver.encounter_types (
    encounter_type  text PRIMARY KEY,
    description     text
);

-- ---------- transaction tables: keys, foreign keys and the rules Silver promises ----------
CREATE TABLE silver.encounters (
    encounter_id        integer PRIMARY KEY,
    patient_id          integer NOT NULL REFERENCES silver.patients,
    encounter_reference text    NOT NULL,
    encounter_type      text    NOT NULL CHECK (encounter_type IN ('A', 'B', 'C')),
    status              text    NOT NULL CHECK (status IN ('Open', 'Closed', 'Pending')),
    charge              numeric(12,2) CHECK (charge >= 0),
    service_units       integer CHECK (service_units > 0),
    encounter_date      date,
    started_at          timestamp,
    recorded_at         timestamptz,
    note                text,
    backup_note         text,
    parent_encounter_id integer,
    doctor_id           integer NOT NULL REFERENCES silver.doctors,
    encounter_month     text
);

CREATE TABLE silver.prescriptions (
    prescription_id        integer PRIMARY KEY,
    encounter_id           integer NOT NULL REFERENCES silver.encounters,
    medication_id          integer NOT NULL REFERENCES silver.medications,
    prescription_reference text,
    quantity               integer CHECK (quantity > 0)
);

-- Rows that broke a rule, kept with the reason (was silver/_quarantine/ in the lake).
CREATE TABLE silver.quarantine (
    table_name     text NOT NULL,
    reject_reason  text NOT NULL,
    row_data       text,                         -- the rejected row as JSON
    quarantined_at timestamptz DEFAULT now()
);

-- ---------- staging: same columns, no keys or checks; the Glue job truncates and reloads these ----------
CREATE TABLE stage.patients        (LIKE silver.patients);
CREATE TABLE stage.doctors         (LIKE silver.doctors);
CREATE TABLE stage.medications     (LIKE silver.medications);
CREATE TABLE stage.encounter_types (LIKE silver.encounter_types);
CREATE TABLE stage.encounters      (LIKE silver.encounters);
CREATE TABLE stage.prescriptions   (LIKE silver.prescriptions);
CREATE TABLE stage.quarantine      (LIKE silver.quarantine INCLUDING DEFAULTS);

-- ---------- publish: replace all of Silver in ONE transaction ----------
-- Parents before children, so every foreign key is checked as the rows arrive.
-- SECURITY DEFINER: glue_writer can change Silver only through this procedure.
CREATE PROCEDURE silver.publish()
LANGUAGE plpgsql
SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    TRUNCATE silver.prescriptions, silver.encounters, silver.patients, silver.doctors,
             silver.medications, silver.encounter_types, silver.quarantine;
    INSERT INTO silver.patients        SELECT * FROM stage.patients;
    INSERT INTO silver.doctors         SELECT * FROM stage.doctors;
    INSERT INTO silver.medications     SELECT * FROM stage.medications;
    INSERT INTO silver.encounter_types SELECT * FROM stage.encounter_types;
    INSERT INTO silver.encounters      SELECT * FROM stage.encounters;
    INSERT INTO silver.prescriptions   SELECT * FROM stage.prescriptions;
    INSERT INTO silver.quarantine      SELECT * FROM stage.quarantine;
END $$;

-- ---------- what the Glue job may do ----------
GRANT SELECT, INSERT, TRUNCATE ON ALL TABLES IN SCHEMA stage TO glue_writer;
REVOKE EXECUTE ON PROCEDURE silver.publish() FROM PUBLIC;
GRANT EXECUTE ON PROCEDURE silver.publish() TO glue_writer;

\dt silver.*
```

Gold has the same tables as the foundation's Lab 8. `gold.refresh()` is that job's logic, written as SQL.

**Download:** [03_gold_tables.sql](lab-files/postgres/03_gold_tables.sql), or copy it from the box below.

```sql
-- 03_gold_tables.sql: the Gold star schema and gold.refresh(), which builds it from Silver with SQL.
-- Run once in psql as the master user (postgres), connected to amerimed, after 02_silver_tables.sql.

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

-- One row per refresh, so you can see when Gold last changed.
CREATE TABLE gold.load_log (
    published_at   timestamptz NOT NULL DEFAULT now(),
    published_by   text        NOT NULL DEFAULT session_user,
    rows_published bigint
);

-- ---------- refresh: rebuild all of Gold from Silver with SQL, in ONE transaction ----------
-- The same logic as the foundation's Spark job silver_to_gold.py, written as SQL.
CREATE PROCEDURE gold.refresh()
LANGUAGE plpgsql
SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    TRUNCATE gold.dim_patient, gold.dim_doctor, gold.dim_medication,
             gold.fact_prescriptions, gold.fact_encounters, gold.agg_monthly_encounters;

    -- dimensions
    INSERT INTO gold.dim_patient
    SELECT patient_id, patient_name, patient_number, region FROM silver.patients;
    INSERT INTO gold.dim_doctor
    SELECT doctor_id, doctor_name, license_number, specialty FROM silver.doctors;
    INSERT INTO gold.dim_medication
    SELECT medication_id, medication_name, medication_code, unit_cost FROM silver.medications;

    -- fact_prescriptions: one row per prescription, with its cost
    INSERT INTO gold.fact_prescriptions
    SELECT p.prescription_id, p.encounter_id, p.medication_id, e.encounter_month,
           p.quantity, m.unit_cost, (p.quantity * m.unit_cost)::numeric(12,2)
    FROM silver.prescriptions p
    LEFT JOIN silver.medications m ON m.medication_id = p.medication_id
    LEFT JOIN silver.encounters  e ON e.encounter_id  = p.encounter_id;

    -- fact_encounters: one row per encounter.
    -- Sum prescriptions per encounter FIRST (rx), so joining never repeats a charge.
    INSERT INTO gold.fact_encounters
    WITH rx AS (
        SELECT encounter_id, count(*) AS prescription_count,
               sum(medication_cost)::numeric(12,2) AS medication_cost
        FROM gold.fact_prescriptions GROUP BY encounter_id
    )
    SELECT e.encounter_id, e.patient_id, e.doctor_id, e.encounter_reference, e.encounter_date,
           e.encounter_month, e.encounter_type, t.description, e.status, e.charge,
           e.service_units, coalesce(pt.region, 'Unknown'), d.specialty,
           coalesce(rx.prescription_count, 0), coalesce(rx.medication_cost, 0),
           coalesce(rx.prescription_count, 0) > 0
    FROM silver.encounters e
    LEFT JOIN silver.patients        pt ON pt.patient_id    = e.patient_id
    LEFT JOIN silver.doctors         d  ON d.doctor_id      = e.doctor_id
    LEFT JOIN silver.encounter_types t  ON t.encounter_type = e.encounter_type
    LEFT JOIN rx                        ON rx.encounter_id  = e.encounter_id;

    -- agg_monthly_encounters: for dashboards
    INSERT INTO gold.agg_monthly_encounters
    SELECT encounter_month, patient_region, encounter_type_name,
           count(*), sum(charge), count(*) - count(charge),
           sum(medication_cost), count(*) FILTER (WHERE NOT has_prescription)
    FROM gold.fact_encounters
    GROUP BY encounter_month, patient_region, encounter_type_name;

    INSERT INTO gold.load_log (rows_published)
    SELECT count(*) FROM gold.fact_encounters;
END $$;

-- ---------- what the Glue job may do: only run the refresh ----------
REVOKE EXECUTE ON PROCEDURE gold.refresh() FROM PUBLIC;
GRANT EXECUTE ON PROCEDURE gold.refresh() TO glue_writer;

\dt gold.*
```

**Run them.** Connect as the master user and paste the password from Secrets Manager when asked:

```bash
pg -U postgres
```

```text
amerimed=> \i 01_setup.sql
amerimed=> \i 02_silver_tables.sql
amerimed=> \i 03_gold_tables.sql
amerimed=> \q
```

`\i` runs a file. Each file ends by listing what it created: six Silver tables plus `quarantine`, then six Gold tables plus `load_log`.

![Instance Connect terminal: the pg alias, psql connected to amerimed as postgres, \i 01_setup.sql printing CREATE ROLE and CREATE SCHEMA, and the table list](../images/screenshot/postgres/lab3-01-terminal-psql-setup.svg)
*Figure 3.1: `psql` in Docker on the Lab 3 host: ① connect, ② run the setup file, ③ the tables it lists. Illustration.*

> **Teaching points**
> - In the lake, Silver kept one row per key because `latest_state` made it so; Iceberg would have accepted a duplicate. Here the primary key refuses it, and the foreign keys refuse a prescription for an encounter that doesn't exist. A bug in the job now fails the publish instead of reaching Gold.
> - `stage` has the same columns but no keys or checks, so Spark's load never fails half-way on a constraint. The constraints are checked once, inside `silver.publish()`, where a failure rolls everything back.
> - `glue_writer` can write to `stage` and call the two procedures. It has no privilege on any `silver` or `gold` table: the procedures run as their owner (`SECURITY DEFINER`).

✅ **Checkpoint:** `\dt silver.*` lists seven tables and `\dt gold.*` lists seven tables.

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


## Lab 5: Bronze → Silver in Postgres with a Glue job

The job does what the foundation's Lab 7 job does: for each table it keeps the **latest state** of every key from Bronze's change history, cleans and types the columns, and **quarantines** rows that break a rule. Only the destination changes. It loads the `stage` tables over JDBC, then in **one transaction** it calls `silver.publish()` (stage → Silver) and `gold.refresh()` (Silver → Gold, Lab 6).

```text
bronze_db (S3) ──read via catalog──▶ Spark: latest state, clean, quarantine ──JDBC──▶ stage.*
   └── one transaction: CALL silver.publish(); CALL gold.refresh(); COMMIT
```

The job's script:

**Download:** [bronze_to_pg_silver.py](lab-files/glue/bronze_to_pg_silver.py), or copy it from the box below.

```python
import json
import sys
from functools import reduce

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "PG_SECRET"])
glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)

# ---------- where Silver goes: the secret holds the login and the address ----------
secret = json.loads(boto3.client("secretsmanager").get_secret_value(SecretId=args["PG_SECRET"])["SecretString"])
PG = {
    "url": f"jdbc:postgresql://{secret['host']}:{secret.get('port', 5432)}/{secret['dbname']}",
    "user": secret["username"],
    "password": secret["password"],
    "driver": "org.postgresql.Driver",
}
rejected_rows = []  # one DataFrame per table, written to stage.quarantine at the end


def read(table):
    """Read Bronze through the Data Catalog, so Lake Formation permissions apply."""
    return glue.create_dynamic_frame.from_catalog(database="bronze_db", table_name=table).toDF()


def latest_state(df, key):
    """DMS writes one row per change. Keep the newest version of each key; drop deleted keys."""
    w = Window.partitionBy(key).orderBy(F.col("dms_commit_ts").cast("timestamp").desc())
    return (df.withColumn("_rn", F.row_number().over(w))
              .filter("_rn = 1")
              .filter(F.col("op") != "D")
              .drop("_rn", "op", "dms_commit_ts"))


def keep_valid(df, table, rule, reason):
    """Quarantine, don't drop: rows that break a rule go to silver.quarantine as JSON."""
    ok = F.coalesce(rule, F.lit(False))
    rejected = df.filter(~ok)
    rejected_rows.append(rejected.select(
        F.lit(table).alias("table_name"),
        F.lit(reason).alias("reject_reason"),
        F.to_json(F.struct(*df.columns)).alias("row_data")))
    print(f"quarantined {table}: {rejected.count()}")
    return df.filter(ok)


def load_stage(df, table):
    """Empty stage.<table> and load it. 'truncate' keeps the table's definition and grants."""
    (df.write.format("jdbc").options(**PG)
       .option("dbtable", f"stage.{table}")
       .option("truncate", "true")
       .mode("overwrite")
       .save())
    print(f"stage.{table}: {df.count()} rows")


def run_sql(*statements):
    """Run SQL statements in Postgres from the Spark driver, all in ONE transaction."""
    jvm = spark.sparkContext._jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", PG["user"])
    props.setProperty("password", PG["password"])
    conn = jvm.org.postgresql.Driver().connect(PG["url"], props)
    try:
        conn.setAutoCommit(False)
        for statement in statements:
            conn.createStatement().execute(statement)
            print(f"ran: {statement}")
        conn.commit()
        print("committed")
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# ---------- patients (master) ----------
patients = latest_state(read("patients"), "patientid").select(
    F.col("patientid").cast("int").alias("patient_id"),
    F.trim("patientname").alias("patient_name"),
    F.upper(F.trim("patientnumber")).alias("patient_number"),
    F.initcap(F.trim("region")).alias("region"),
)
patients = keep_valid(patients, "patients",
                      F.col("patient_id").isNotNull() & (F.length("patient_name") > 0),
                      "missing key or empty name")

# ---------- doctors (master) ----------
doctors = latest_state(read("doctors"), "doctorid").select(
    F.col("doctorid").cast("int").alias("doctor_id"),
    F.trim("doctorname").alias("doctor_name"),
    F.upper(F.trim("licensenumber")).alias("license_number"),
    F.initcap(F.trim("specialty")).alias("specialty"),
)
doctors = keep_valid(doctors, "doctors",
                     F.col("doctor_id").isNotNull() & (F.length("doctor_name") > 0),
                     "missing key or empty name")

# ---------- medications (master) ----------
medications = latest_state(read("medications"), "medicationid").select(
    F.col("medicationid").cast("int").alias("medication_id"),
    F.trim("medicationname").alias("medication_name"),
    F.upper(F.trim("medicationcode")).alias("medication_code"),
    F.col("unitcost").cast("decimal(12,2)").alias("unit_cost"),
)
medications = keep_valid(medications, "medications",
                         F.col("medication_id").isNotNull() & (F.col("unit_cost") >= 0),
                         "missing key or negative cost")

# ---------- encounters (transaction) ----------
# DMS lands datetimeoffset as text such as '2024-01-01 12:30:45.1230000 +00:00'.
recorded = F.regexp_replace(F.trim(F.col("recordedat").cast("string")), r"(\.\d{3})\d*", "$1")
recorded = F.regexp_replace(recorded, r"\s+([+-]\d{2}:\d{2})$", "$1")

encounters = latest_state(read("encounters"), "encounterid").select(
    F.col("encounterid").cast("int").alias("encounter_id"),
    F.col("patientid").cast("int").alias("patient_id"),
    F.trim("encounterreference").alias("encounter_reference"),
    F.upper(F.trim("encountertype")).alias("encounter_type"),
    F.initcap(F.trim("status")).alias("status"),
    F.col("charge").cast("decimal(12,2)").alias("charge"),
    F.col("serviceunits").cast("int").alias("service_units"),
    F.to_date("encounterdate").alias("encounter_date"),
    F.col("startedat").cast("timestamp").alias("started_at"),
    F.to_timestamp(recorded).alias("recorded_at"),
    F.trim("note").alias("note"),
    F.trim("backupnote").alias("backup_note"),
    F.col("parentencounterid").cast("int").alias("parent_encounter_id"),
    F.col("doctorid").cast("int").alias("doctor_id"),
).withColumn("encounter_month", F.date_format("encounter_date", "yyyy-MM"))

encounters = keep_valid(encounters, "encounters",
    F.col("encounter_id").isNotNull() & F.col("patient_id").isNotNull()
    & F.col("doctor_id").isNotNull() & (F.length("encounter_reference") > 0)
    & F.col("encounter_type").isin("A", "B", "C")
    & F.col("status").isin("Open", "Closed", "Pending")
    & (F.col("charge").isNull() | (F.col("charge") >= 0))
    & (F.col("service_units") > 0),
    "breaks an encounter rule")

# ---------- prescriptions (transaction) ----------
prescriptions = latest_state(read("prescriptions"), "prescriptionid").select(
    F.col("prescriptionid").cast("int").alias("prescription_id"),
    F.col("encounterid").cast("int").alias("encounter_id"),
    F.col("medicationid").cast("int").alias("medication_id"),
    F.upper(F.trim("prescriptionreference")).alias("prescription_reference"),
    F.col("quantity").cast("int").alias("quantity"),
)
prescriptions = keep_valid(prescriptions, "prescriptions",
    F.col("prescription_id").isNotNull() & F.col("encounter_id").isNotNull()
    & F.col("medication_id").isNotNull() & (F.col("quantity") > 0),
    "missing key or quantity <= 0")

# ---------- encounter_types (from the file feed) ----------
encounter_types = (read("encounter_types")
                   .select(F.upper(F.trim("encounter_type")).alias("encounter_type"),
                           F.initcap(F.trim("description")).alias("description"))
                   .dropDuplicates(["encounter_type"]))
encounter_types = keep_valid(encounter_types, "encounter_types",
                             F.col("encounter_type").isin("A", "B", "C"),
                             "unknown encounter type code")

# ---------- load stage.*, then publish Silver and rebuild Gold in ONE transaction ----------
for df, table in [(patients, "patients"), (doctors, "doctors"), (medications, "medications"),
                  (encounter_types, "encounter_types"), (encounters, "encounters"),
                  (prescriptions, "prescriptions"),
                  (reduce(DataFrame.unionByName, rejected_rows), "quarantine")]:
    load_stage(df, table)

run_sql("CALL silver.publish()", "CALL gold.refresh()")

job.commit()
```

Create the job like the foundation's Lab 4B.2 (**ETL jobs → Script editor → Spark → Start fresh**), paste the script, and set the **Job details**:

| Setting | Value |
|---|---|
| Name | `dl-bronze-to-pg-silver` |
| IAM Role | `tini-dl-glue-role` |
| Glue version / Language | Glue 5.0 / Python 3 |
| Worker type / workers | G 1X / `2` |
| Job bookmark | **Disable** |
| Advanced properties → **Connections** | `tini-dl-pg` ① |
| Advanced properties → **Job parameters** | `--PG_SECRET` = `tini-dl-pg-glue-writer` ② |

No Iceberg parameters: this job reads Parquet in Bronze and writes to Postgres.

![Glue job details for dl-bronze-to-pg-silver: the role, Glue 5.0, the connection tini-dl-pg and the job parameter --PG_SECRET](../images/screenshot/postgres/silver-lab5-01-job-details.svg)
*Figure 5.1: Job details: ① the connection puts the job in your VPC, ② the secret's name. Illustration.*

Choose **Save**, then **Run**. On the **Runs** tab, wait for *Succeeded* (2–4 minutes). Open **Output logs**: `quarantined encounter_types: 1` (every other table 0), the seven `stage.*` row counts (5, 5, 5, 3, 12, 5 and 1), then the two `CALL`s and `committed`.

![Glue Runs tab: dl-bronze-to-pg-silver Succeeded; Output logs list the quarantine counts, the stage row counts, CALL silver.publish(), CALL gold.refresh() and committed](../images/screenshot/postgres/silver-lab5-02-run-output.svg)
*Figure 5.2: ① the run, ② the quarantine and stage counts, ③ one transaction for both layers. Illustration.*

**Check Silver.** On the Lab 3 host, create `05_verify.sql` in `~/pg` and run it as `postgres`. Its Gold half is for Lab 6.

**Download:** [05_verify.sql](lab-files/postgres/05_verify.sql), or copy it from the box below.

```sql
-- 05_verify.sql: the Silver and Gold checks (Labs 5, 6 and 8). Run in psql as postgres, connected to amerimed.
-- Expected values are in the comments: before the foundation's Lab 10 changes / after them.

-- ---------- Silver ----------
-- Row counts                              -- before: 5 5 5 12 5 3 | after: 5 6 5 13 5 3
SELECT 'patients' AS table_name, count(*) FROM silver.patients
UNION ALL SELECT 'doctors', count(*) FROM silver.doctors
UNION ALL SELECT 'medications', count(*) FROM silver.medications
UNION ALL SELECT 'encounters', count(*) FROM silver.encounters
UNION ALL SELECT 'prescriptions', count(*) FROM silver.prescriptions
UNION ALL SELECT 'encounter_types', count(*) FROM silver.encounter_types;

-- Cleaned values: no spaces left in the references
SELECT encounter_id, '[' || encounter_reference || ']' AS reference, recorded_at
FROM silver.encounters WHERE encounter_id IN (1, 3, 4);

-- The quarantine: the file feed's code D, with its reason and the row as JSON
SELECT table_name, reject_reason, row_data FROM silver.quarantine;

-- ---------- Gold ----------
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

-- When was Gold last refreshed, and by whom?
SELECT * FROM gold.load_log ORDER BY published_at DESC LIMIT 5;
```

```bash
pg -U postgres -f 05_verify.sql
```

The Silver counts are 5, 5, 5, 12, 5 and 3 (after the foundation's Lab 10 changes: 5, 6, 5, 13, 5 and 3). The references have no spaces left, and `silver.quarantine` holds one row: `encounter_types`, *unknown encounter type code*, `{"encounter_type":"D","description":"Home Visit"}`.

> **Teaching points**
> - `latest_state` is unchanged from the lake version: Bronze is still the history, and Spark still turns it into current state. Only the storage of the result moved.
> - The quarantine keeps the whole rejected row as JSON text, so one table holds rejects from every source table. Query a field with `row_data::jsonb ->> 'encounter_type'`.
> - The job publishes Silver and refreshes Gold in the same transaction. A report never sees new Silver with old Gold, or the other way round.

✅ **Checkpoint:** the run *Succeeded* and printed `committed`; the Silver counts and the quarantine row match.

---

## Lab 6: Gold with SQL inside the database

`gold.refresh()` already ran at the end of the job. This lab reads it, checks it, and runs it by hand.

**Read the procedure.** In `03_gold_tables.sql` (Lab 3), compare `gold.refresh()` with the foundation's Spark job [silver_to_gold.py](../lab-files/glue/silver_to_gold.py):

| Spark (foundation Lab 8) | SQL (this lab) |
|---|---|
| `prescriptions.join(medications…).withColumn("medication_cost", …)` | `INSERT INTO gold.fact_prescriptions SELECT … p.quantity * m.unit_cost …` |
| `rx_per_encounter = fact_prescriptions.groupBy("encounter_id").agg(…)` | `WITH rx AS (SELECT encounter_id, count(*), sum(medication_cost) … GROUP BY encounter_id)` |
| `.join(rx_per_encounter, "encounter_id", "left")` | `LEFT JOIN rx ON rx.encounter_id = e.encounter_id` |
| `F.sum(F.when(~F.col("has_prescription"), 1).otherwise(0))` | `count(*) FILTER (WHERE NOT has_prescription)` |
| `glue.purge_s3_path(...)` + write Parquet | `TRUNCATE` + `INSERT`, in one transaction |

The rule that protects the charges is the same in both: **sum prescriptions per encounter first** (`rx`), then join, so each encounter keeps one row and one charge.

**Check Gold.** The Gold half of `05_verify.sql` (Lab 5) has the expected values in its comments: North 5 770 / South 3 400 with 1 unknown / West 4 530, total 1700, medication cost 145.00 (after the foundation's Lab 10: East 1 90 / North 3 420 / South 5 925 / West 4 530, total 1965, cost 102.50).

**Run the refresh yourself.** As `postgres`:

```sql
CALL gold.refresh();
SELECT * FROM gold.load_log ORDER BY published_at DESC;
-- two rows: glue_writer (the job, Lab 5) and postgres (you, just now)
SELECT sum(charge) FROM gold.fact_encounters;   -- unchanged: the refresh is repeatable
```

![psql: CALL gold.refresh(), the load_log rows from glue_writer and postgres, and the region totals North 5 770, South 3 400, West 4 530](../images/screenshot/postgres/silver-lab6-01-psql-gold-refresh.svg)
*Figure 6.1: ① the refresh by hand, ② one log row per refresh, ③ the same totals. Illustration.*

**The repeated-charge trap, at the Silver grain.**

```sql
SELECT sum(e.charge) AS wrong_total
FROM silver.encounters e
LEFT JOIN silver.prescriptions p ON p.encounter_id = e.encounter_id;   -- 1800 (2065 after Lab 10)

SELECT sum(charge) AS right_total FROM gold.fact_encounters;           -- 1700 (1965 after Lab 10)
```

**Compare with the lake's Gold (if you did foundation Lab 8).** In Athena, `SELECT patient_region, count(*), sum(charge) FROM gold_db.fact_encounters GROUP BY 1 ORDER BY 1;` must match Postgres row for row, as long as both were built after the same Bronze changes.

> **Teaching points**
> - **ELT inside the database.** Spark did the heavy, history-sized step (Bronze → Silver). Gold is a few joins over current state, so the database does it where the data already is: nothing is copied out and back in.
> - Why tables, not views? A view would recompute the joins on every dashboard query. `gold.refresh()` computes them once per load. A **materialized view** is the middle way: `CREATE MATERIALIZED VIEW … ` plus `REFRESH MATERIALIZED VIEW CONCURRENTLY`, which needs a unique index.
> - `gold.refresh()` reads `silver` and writes `gold` as their owner. `glue_writer` can run it but can't touch either schema's tables directly.

✅ **Checkpoint:** the Gold checks match, and `load_log` has a row from `glue_writer` and one from `postgres`.

---

## Lab 7: Who may read Gold: tables, columns and rows

In the lake, Lake Formation granted tables, excluded PII columns and filtered rows (foundation Labs 6 and 9). Postgres has the same three levels, as `GRANT` on tables, `GRANT` on columns and row-level security.

| Level | Lake Formation (foundation) | PostgreSQL (this lab) |
|---|---|---|
| Table | grant `SELECT` on a table | `GRANT SELECT ON gold.fact_encounters` |
| Column | grant with excluded columns | `GRANT SELECT (patient_id, region) ON gold.dim_patient` |
| Row | data filter `patient_region = 'South'` | `CREATE POLICY … USING (patient_region = 'South')` |

Create `04_governance.sql` in `~/pg`, replace the two passwords, and run it as `postgres`.

**Download:** [04_governance.sql](lab-files/postgres/04_governance.sql), or copy it from the box below.

```sql
-- 04_governance.sql (Lab 7): who may read Gold, and which columns and rows.
-- Run in psql as the master user (postgres), connected to amerimed.
-- Replace <BI_READER_PASSWORD> and <BI_SOUTH_PASSWORD> first.

CREATE ROLE bi_reader LOGIN PASSWORD '<BI_READER_PASSWORD>';   -- the clinic's reporting tool
CREATE ROLE bi_south  LOGIN PASSWORD '<BI_SOUTH_PASSWORD>';    -- the South region's analyst
GRANT CONNECT ON DATABASE amerimed TO bi_reader, bi_south;
GRANT USAGE ON SCHEMA gold TO bi_reader, bi_south;             -- no USAGE on stage or silver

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
-- The owner (postgres, and so gold.refresh) is not subject to these policies.

\dp gold.*
```

```bash
pg -U postgres -f 04_governance.sql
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
SELECT * FROM silver.patients;                             -- ERROR: permission denied for schema silver
```

Then connect as `bi_reader`: the first query returns every region.

![psql as bi_south: the region query returns only South, the allowed columns of dim_patient work, and patient_name and the stage schema are denied](../images/screenshot/postgres/lab7-01-psql-row-column-security.svg)
*Figure 7.1: as `bi_south`: ① only South rows, ② allowed columns, ③ PII denied, ④ no access to `silver`. Illustration.*

Rerun the Glue job: it still succeeds. `gold.refresh()` runs as the tables' owner, and the owner is not subject to row-level security.

> **Teaching points**
> - `SELECT *` on `dim_patient` fails for `bi_south` rather than quietly dropping the PII columns. Lake Formation behaves the same way in Athena. BI tools must list the columns they may read.
> - Postgres grants live in the database, not in IAM or Lake Formation. Lake Formation governs the lake, here Bronze; once data leaves the lake, the database's own grants govern it. Keep both in your access reviews.
> - For many regions, put the region in a mapping table (`login → region`) and write one policy, `USING (patient_region IN (SELECT region FROM gold.user_regions WHERE login = current_user))`. That is the Postgres equivalent of Lab 9's LF-Tags: one rule, many users.

✅ **Checkpoint:** `bi_south` sees only South encounters and cannot read `patient_name` or `silver`.

---


## Lab 8: Changes end to end

Source changes now flow SQL Server → DMS → Bronze (the lake) → Silver and Gold (Postgres).

### 8.1 Add the Postgres job to the workflow

If you built the foundation's `dl-medallion` workflow (Lab 10.2), add the new job after the crawler:

1. **AWS Glue → Workflows (orchestration)** → `dl-medallion`.
2. In the graph choose the trigger `dl-after-crawl` (it starts `dl-bronze-to-silver` when the crawler succeeds), then **Add node** → **Jobs** tab → tick `dl-bronze-to-pg-silver` → **Add**.

The crawler finds any new Bronze partitions first, then the lake's Silver and Postgres Silver refresh in parallel.

![Glue workflow dl-medallion: the trigger dl-after-crawl starts both dl-bronze-to-silver and dl-bronze-to-pg-silver](../images/screenshot/postgres/silver-lab8-01-workflow.svg)
*Figure 8.1: `dl-after-crawl` ① now also starts `dl-bronze-to-pg-silver` ②. Illustration.*

No workflow, or no lake Silver? Run the foundation's `dl-bronze-crawler`, then `dl-bronze-to-pg-silver`, by hand.

### 8.2 Change the source and run

If you haven't run the foundation's Lab 10.1 yet, run its `changes.sql` now (patient 3 moves South, encounter 4 is closed at 175, encounter 13 is added, medication 5 is deleted, and so on). Wait a minute for DMS to write the CDC files, then **Actions → Run workflow** on `dl-medallion` (or run the two steps by hand).

If you already ran Lab 10.1 earlier, Postgres already shows the changes; run it anyway to see the publish happen again.

### 8.3 Verify

```bash
pg -U postgres -f 05_verify.sql
```

Compare with the *after* values: Silver 5, 6, 5, 13, 5, 3; Gold East 1 90 / North 3 420 / South 5 925 / West 4 530, total 1965, medication cost 102.50; a new row in `load_log`. Then:

```sql
SELECT medication_id, unit_cost FROM silver.medications ORDER BY medication_id;
-- 1 5.00 / 2 12.50 / 3 15.00 / 4 20.00 / 6 30.00   (5 deleted)
SELECT encounter_id, status, charge, note FROM silver.encounters WHERE encounter_id = 4;
-- 4 Closed 175.00 charge confirmed   (two updates in Bronze, the latest one in Silver)
```

As `bi_south`, the South query now returns `South 5 925`: nobody changed the policy; patient 3 moved to the South.

**Watch the foreign keys work (optional).** Medication 5 could be deleted only because no prescription used it. Imagine the source had deleted medication 1 instead: Bronze records the `D`, `latest_state` drops medication 1 from Silver, and `silver.publish()` stops on `violates foreign key constraint` because prescriptions still use it. The previous Silver and Gold stay in place until someone decides what a prescription for a deleted medication means. The lake's Iceberg Silver would have accepted it silently.

> **Teaching point:** this course still rebuilds Silver from all Bronze history on every run, which is right while Bronze is small. For large tables, read only the new Bronze files (Glue job bookmarks), load just those keys into `stage`, and publish with `INSERT … ON CONFLICT (encounter_id) DO UPDATE` plus a `DELETE` for `D` rows, still in one transaction.

✅ **Checkpoint:** Silver and Gold match the *after* values and `load_log` has a new row.

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| Test connection or job times out | missing self-referencing rule, or `tini-dl-pg-sg` lacks the 5432 rule from `tini-dl-glue-sg` | Lab 1.1 |
| Job hangs, then fails reading S3 or the catalog | no S3 gateway endpoint, or an interface endpoint missing or not *Available* | Lab 1.2 |
| `AccessDeniedException … secretsmanager:GetSecretValue` | inline policy missing, or its ARN has the wrong region or account | Lab 4.2 |
| `password authentication failed for user "glue_writer"` | the secret's password differs from `01_setup.sql` | `ALTER ROLE glue_writer PASSWORD '…';` as `postgres`, or edit the secret |
| `permission denied for schema stage` / `for table …` | the grants at the end of `02_silver_tables.sql` / `03_gold_tables.sql` not run | rerun them |
| `duplicate key value violates unique constraint` in `silver.publish` | the job produced two rows for one key | `SELECT encounter_id, count(*) FROM stage.encounters GROUP BY 1 HAVING count(*) > 1` as `postgres`; Silver and Gold keep the previous version until it is fixed |
| `violates foreign key constraint` in `silver.publish` | a child row points at a parent that Silver no longer has (Lab 8.3) | find it in `stage`, then fix the source or quarantine the child |
| `violates check constraint` in `silver.publish` | a row passed the job's rule but not the table's | make the job's `keep_valid` rule match the table's `CHECK` |
| `psql: could not translate host name` | `PGHOST` not set in a new terminal | `export PGHOST=<PG_ENDPOINT>` |
| `psql` connection timeout from the Lab 3 host | `tini-dl-pg-sg` lacks the rule from `tini-dl-sqlserver-sg` | Lab 1.1 |
| `Insufficient Lake Formation permission(s)` reading Bronze | the Glue role's Bronze grants from foundation Lab 2.4 were removed | grant them again |

---


## Lab 9: Cleanup

> **Doing the companion course next?** It reuses this course's network, database instance, secret and connection (Labs 1–4). Skip steps 4–9 below and delete only this course's job and schemas (steps 1–3).

Delete the billing resources first.

1. **Glue → Workflows:** in `dl-medallion`, remove the `dl-bronze-to-pg-silver` node (if you added it). → **ETL jobs:** delete `dl-bronze-to-pg-silver`.
2. **psql** (as `postgres`), only if you keep the instance for the companion course:

   ```sql
   DROP SCHEMA gold, silver, stage CASCADE;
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
2. Bronze stays in S3 but Silver moves to Postgres. What can Athena and other Spark jobs no longer do, and when is that acceptable?
3. Why do the `stage` tables have no keys, while the `silver` tables do?
4. The job calls `silver.publish()` and `gold.refresh()` in one transaction. What could a report see if they were two transactions?
5. The source deletes a medication that prescriptions still use. What happens in Postgres Silver, and what would have happened in the lake's Iceberg Silver?
6. Why is `gold.refresh()` written as SQL in the database, while Bronze → Silver stays in Spark?
