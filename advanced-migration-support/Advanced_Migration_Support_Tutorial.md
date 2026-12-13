# Enterprise Data Lake Migration, Governance and Production Support

## 0. Course purpose

This course begins where the foundation tutorial ends. Bronze already contains the DMS history of the **AmeriMed** SQL Server database (`patients`, `doctors`, `medications`, `encounters`, `prescriptions`). `silver_db` holds the Lab 7 Iceberg tables and is registered with Lake Formation, and students understand the medallion pattern. The goal here is to operate the platform like a migration support engineer:
- run Spark on EMR;
- apply incremental changes;
- prove correctness;
- enforce access;
- diagnose failures;
- communicate an evidence-backed resolution.

### How the labs are done

Like the foundation course, every lab is done in the **AWS Management Console**:
- S3, IAM, Lake Formation, Athena, CloudTrail;
- **EMR Studio** for EMR Serverless.

You need no terminal. Use the same region as the foundation course (the examples use us-east-1) and the same names. `<LAKE_BUCKET>`, `<ATHENA_BUCKET>` and `<ACCOUNT_ID>` are the values from foundation Lab 1.1. The CLI versions of the steps are in the optional appendix at the end.

> **Before you start:** the foundation course must be complete through Lab 10, and its cleanup (Lab 11) **not** run yet. This course reads `bronze_db` and `silver_db`, and the Gold tables, the workgroup `dl-analysts` and the data filter `south_only` (foundation Lab 9.4).
>
> Lab 5 uses the console's **Switch role**. That needs you to be signed in as an IAM user or role with administrator rights, not as the account's root user.

> The pictures are **illustrations** of the consoles, drawn to show where to click. Labels and positions on your screen can differ slightly. The yellow numbers match the numbered steps.

### Files you download

| File | Used in | What it is |
|---|---|---|
| [config/migration_manifest.json](config/migration_manifest.json) | Labs 1, 3 | The migration contract: one entry per table |
| [emr/bronze_to_silver.py](emr/bronze_to_silver.py) | Lab 3 | The EMR Serverless Spark job |
| [iam/tini-dl-emr-runtime-policy.json](iam/tini-dl-emr-runtime-policy.json) | Lab 2 | The EMR runtime role's IAM policy |
| [validation/reconcile.sql](validation/reconcile.sql) | Lab 4 | All reconciliation checks as one Athena query |
| [../lab-files/iam/athena-analyst.json](../lab-files/iam/athena-analyst.json) | Lab 5 | The foundation analyst policy, reused for the test roles |
| [incidents/scenarios.md](incidents/scenarios.md), [incidents/rca-template.md](incidents/rca-template.md) | Labs 7, 10 | Fault scenarios and the RCA form |

To download one, open the link and use the download button (on GitHub, **Download raw file**), or right-click the link → **Save link as**.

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
       Gold consumers   Reconciliation    Metadata
       Athena / EMR     checks (Athena)   Glue/LF/EMR status
```

## Lab 1: Establish the operational contract

Define every migration as configuration rather than writing a new Spark job per table. Download and open [config/migration_manifest.json](config/migration_manifest.json) in any text editor.

The contract has one entry for each of the five AmeriMed tables. Each entry gives:
- the source and target table;
- the primary key;
- the CDC ordering column;
- the partition strategy;
- the quality rules;
- a `columns` map.

Each `columns` entry is a Spark SQL expression over the Bronze columns. So renaming (`encounterreference` → `encounter_reference`), casting, trimming and UTC conversion are configuration too. `emr/bronze_to_silver.py` has no table-specific code, and a production change to a table begins with a reviewed manifest change.

The table order is the load order: patients, doctors and medications before the encounters and prescriptions that reference them.

**Check the contract against the catalog in the console:**

1. Open **AWS Glue → Data Catalog → Tables**. Confirm that every `source` (`bronze_db.…`) and every `target` (`silver_db.…`) in the manifest is listed.
2. Open `bronze_db` → `encounters` and look at the **Schema** tab ①. Every Bronze column used in an `encounters` expression ② (`encounterid`, `encounterreference`, `serviceunits`, …) must be there.
3. Open `silver_db` → `encounters`. Its schema must list exactly the manifest's `columns` keys, in the same names and types.
4. Repeat steps 2–3 for one master table (for example `patients`).

![Glue table bronze_db.encounters, Schema tab, next to the manifest's encounters expressions, each Bronze column found](../images/screenshot/advanced/lab1-01-glue-schema.svg)
*Figure A1.1: Glue → Tables → encounters → Schema, checked against the manifest. Illustration.*

**Checkpoint:**
- every configured table exists in the Glue Data Catalog;
- every Bronze column used in an expression exists in the source schema;
- every primary key is one of the table's `columns`;
- the `columns` produce the same schema as the foundation Lab 7 Silver table;
- no two targets collide.

> **Teaching point:** configuration is metadata. Validate it before starting expensive distributed compute.

## Lab 2: Create an EMR Serverless Spark application

EMR Serverless runs Spark without a cluster to manage. A job runs **as a runtime role**, just as a Glue job runs as its Glue role.

### 2.1 The runtime role (IAM console)

The role needs:
- Glue Data Catalog access;
- `lakeformation:GetDataAccess`;
- read access to the job's script and manifest;
- write access to the quarantine folder.

It needs no direct S3 access to Bronze or Silver: Lake Formation hands out the data access.

1. **IAM → Policies → Create policy → JSON.** Paste the policy below and replace `<LAKE_BUCKET>` in all three places. Name it `tini-dl-emr-runtime-policy` and choose **Create policy**.

   **Download:** [tini-dl-emr-runtime-policy.json](iam/tini-dl-emr-runtime-policy.json)

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {"Sid": "UseTheDataCatalog", "Effect": "Allow",
        "Action": ["glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
                   "glue:GetPartition", "glue:GetPartitions", "glue:BatchGetPartition",
                   "glue:CreateTable", "glue:UpdateTable"],
        "Resource": "*"},
       {"Sid": "LakeFormationCredentials", "Effect": "Allow",
        "Action": ["lakeformation:GetDataAccess"], "Resource": "*"},
       {"Sid": "ReadScriptAndManifest", "Effect": "Allow",
        "Action": ["s3:GetObject"], "Resource": "arn:aws:s3:::<LAKE_BUCKET>/scripts/advanced/*"},
       {"Sid": "WriteQuarantine", "Effect": "Allow",
        "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"],
        "Resource": "arn:aws:s3:::<LAKE_BUCKET>/silver/_quarantine/*"},
       {"Sid": "ListLakeBucket", "Effect": "Allow",
        "Action": ["s3:ListBucket", "s3:GetBucketLocation"], "Resource": "arn:aws:s3:::<LAKE_BUCKET>"}
     ]
   }
   ```

2. **IAM → Roles → Create role.** Trusted entity **AWS service** ①. For **Service or use case**, choose **EMR Serverless** ②. Choose **Next** ③.

   ![IAM Create role, Select trusted entity: AWS service, the use case EMR Serverless, and the trust policy for emr-serverless.amazonaws.com](../images/screenshot/advanced/lab2-01-iam-emr-trust.svg)
   *Figure A2.1: IAM → Roles → Create role, trusted by EMR Serverless. Illustration.*

3. Tick `tini-dl-emr-runtime-policy`, choose **Next**, name the role `tini-dl-emr-runtime-role` and choose **Create role**.

### 2.2 Lake Formation grants for the runtime role

In **Lake Formation → Permissions → Data lake permissions → Grant**, give `tini-dl-emr-runtime-role` the same pattern the Glue role got in foundation Lab 2.4. Use **Named Data Catalog resources** for each grant.

| Grant | Resource | Permissions |
|---|---|---|
| 1 | database `bronze_db` | Database: **Describe** |
| 2 | database `bronze_db`, tables **All tables** | Table: **Select**, **Describe** |
| 3 | database `silver_db` | Database: **Create table**, **Describe** |
| 4 | database `silver_db`, tables **All tables** | Table: **Super** |

Then grant the location: **Permissions → Data locations → Grant**, IAM role `tini-dl-emr-runtime-role`, storage location `s3://<LAKE_BUCKET>/silver`, **Grant**.

The role can read Bronze but not change it, and it fully manages Silver. It has nothing on Gold.

![Lake Formation Data lake permissions filtered on tini-dl-emr-runtime-role: the four grants, and its data location on silver](../images/screenshot/advanced/lab2-03-lf-runtime-role-grants.svg)
*Figure A2.2: the runtime role's grants after 2.2: ① filter on the role, ② the four grants, ③ the data location. Illustration.*

### 2.3 Create the application (EMR Studio)

1. Open the **Amazon EMR** console. In the left menu, under **EMR Serverless**, choose **Get started** (the first time) or **Applications**. If asked, choose **Create and launch EMR Studio**; the studio opens in a new tab.
2. In EMR Studio choose **Applications → Create application**. **Name:** `tini-dl-migration` ①.
3. **Type:** Spark. **Release version:** `emr-7.14.0`, or the newest `emr-7` release in the list ②.
4. **Application setup options:** choose **Use custom settings** ③.
5. Under **Additional configurations**, tick **Use Lake Formation for fine-grained access control** ④. Leave capacity, limits and network at their defaults. Choose **Create and start application** ⑤.

![EMR Studio Create application: the name tini-dl-migration, type Spark, release emr-7.14.0, custom settings, and Lake Formation fine-grained access control ticked](../images/screenshot/advanced/lab2-02-emr-create-application.svg)
*Figure A2.3: EMR Studio → Applications → Create application. Illustration.*

> If your console has no Lake Formation box, look for **Application configuration** in the custom settings. Add a `spark-defaults` classification with the property `spark.emr-serverless.lakeformation.enabled` = `true`.

Lake Formation-enabled Spark runs each job in two parts: a user profile for your code, and a system profile that reads the governed data. The application's resource limits must leave capacity for both.

**Checkpoint:** in **Applications**, `tini-dl-migration` shows **Status: Created** or **Started**. Write down its **Application ID** (for the optional appendix and the metadata API).

## Lab 3: Run incremental Bronze-to-Silver processing

The EMR job replaces the foundation's rebuild-everything Glue job with an incremental `MERGE INTO` for the five AmeriMed tables in `silver_db`. It does four things:
- reads only DMS events newer than the watermark;
- keeps the newest event per key;
- quarantines rows that break a manifest rule;
- applies inserts, updates and deletes in one Iceberg commit per table.

The `encounter_types` file feed has no CDC and stays with the foundation Glue job.

Two other AmeriMed implementations exist for comparison:

- [domains/healthcare-amerimed/](domains/healthcare-amerimed/README.md): the same logic as a Glue 5.0 job writing to a separate `silver_healthcare_db`.
- [domains/healthcare-amerimed/s3-to-iceberg/](domains/healthcare-amerimed/s3-to-iceberg/README.md): the foundation's Bonus lab, with explicit Athena DDL and `MERGE` from CSV files.

### 3.1 Upload the job and the manifest

1. Download [emr/bronze_to_silver.py](emr/bronze_to_silver.py) and [config/migration_manifest.json](config/migration_manifest.json). The manifest needs no edits: the job takes the bucket name as an argument.
2. In the **S3** console open `<LAKE_BUCKET>` → `scripts/`. Choose **Create folder**, name it `advanced`, and open it.
3. Choose **Upload** ① **→ Add files**, pick both files and choose **Upload**. The folder lists both ②.

![S3 folder scripts/advanced/ with bronze_to_silver.py and migration_manifest.json, and their S3 URIs](../images/screenshot/advanced/lab3-01-s3-upload.svg)
*Figure A3.1: S3 → `<LAKE_BUCKET>` → `scripts/` → `advanced/`. Illustration.*

### 3.2 Submit the job run

1. In EMR Studio open **Applications → `tini-dl-migration`** and choose **Submit job run**.
2. Fill in the form:

| Field | Value |
|---|---|
| **Name** ① | `bronze-to-silver-001` |
| **Runtime role** ② | `tini-dl-emr-runtime-role` |
| **Script location** ③ | `s3://<LAKE_BUCKET>/scripts/advanced/bronze_to_silver.py` |
| **Script arguments** ④ | the JSON list below |
| **Spark properties** ⑤ | choose **Edit in text** and paste the `--conf` lines below |

Script arguments (replace `<LAKE_BUCKET>` in both places):

```text
["--manifest", "s3://<LAKE_BUCKET>/scripts/advanced/migration_manifest.json", "--run-id", "manual-001", "--lake-bucket", "<LAKE_BUCKET>", "--since-timestamp", "2026-01-01T00:00:00Z"]
```

Spark properties:

```text
--conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog
--conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog
--conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO
--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
```

<ol start="3"><li>Choose <strong>Submit job run</strong> ⑥.</li></ol>

![EMR Studio Submit job run: name, runtime role, script location, script arguments, Spark properties in text, and the Submit job run button](../images/screenshot/advanced/lab3-02-emr-submit-job-run.svg)
*Figure A3.2: Applications → tini-dl-migration → Submit job run. Illustration.*

The run's status goes **Pending → Scheduled → Running → Success** in a few minutes. Open the run and choose **View logs** ① **→ Driver → stdout** ②. There is one JSON line per table with `inserts_or_updates`, `deletes` and `rejected`.

![EMR Studio job run bronze-to-silver-001 with status Success, the View logs, Spark UI and Clone job run buttons, and five JSON lines in driver stdout](../images/screenshot/advanced/lab3-03-emr-job-run.svg)
*Figure A3.3: the job run page and its driver stdout. Illustration.*

**About the arguments:**
- **`--since-timestamp`** is the last successfully committed watermark. Record the new maximum `dms_commit_ts` only after reconciliation (Lab 4) passes.
- **Rerunning the same window is safe**, because the Iceberg merge is idempotent.
- **`--run-id`** labels the quarantine rows and the logs. Use a new one for every run (`manual-002`, …).

The job must:
- distinguish inserts, updates and deletes;
- reject bad records;
- commit Silver atomically.

**Checkpoint:** the job run shows **Success**, and stdout lists counts for all five tables. Then check in **Athena** (as the administrator):

```sql
SELECT 'patients' t, count(*) n FROM silver_db.patients
UNION ALL SELECT 'doctors', count(*) FROM silver_db.doctors
UNION ALL SELECT 'medications', count(*) FROM silver_db.medications
UNION ALL SELECT 'encounters', count(*) FROM silver_db.encounters
UNION ALL SELECT 'prescriptions', count(*) FROM silver_db.prescriptions;

SELECT status, charge FROM silver_db.encounters WHERE encounter_id = 4;
SELECT sum(charge) AS known_charges FROM silver_db.encounters;
SELECT committed_at, operation FROM "silver_db"."encounters$snapshots" ORDER BY committed_at DESC;
```

After the foundation Lab 10 changes:
- the counts are patients 5, doctors 6, medications 5, encounters 13 and prescriptions 5;
- encounter 4 is `Closed` with charge 175;
- the known charges total 1965;
- `encounters$snapshots` shows a new snapshot from this run.

## Lab 4: Reconcile source and target

A migration is not complete merely because Spark returned `SUCCESS`. Reconciliation proves that Silver equals what Bronze says the current state should be. It covers:
- every key is unique and not null;
- Silver row counts equal the Bronze latest state;
- every foreign key is valid: encounter → patient and doctor, prescription → encounter and medication;
- the encounter and prescription rules hold;
- Silver's known encounter charges equal Bronze's.

1. Download [validation/reconcile.sql](validation/reconcile.sql) and open it in a text editor.
2. In **Athena → Query editor**, as the administrator, paste the whole file into a new query tab and choose **Run**. It needs no edits.
3. Read the result: one row per check with `check_name`, `kind` and `result`. The last row is `release_decision` ②.

| `kind` | Meaning |
|---|---|
| `mandatory` | must be `true`; any `false` makes the decision `FAIL` |
| `informational` | recorded for the run (Silver encounter count, known charges, encounters without prescriptions) |
| `decision` | `PASS` or `FAIL` |

4. Keep the evidence. Athena already saved the result as CSV in `s3://<ATHENA_BUCKET>/…`. Copy the **Query ID** ① from the query's details into your run log, next to the EMR job run ID, or choose **Download results**.

![Athena query results for reconcile.sql: mandatory checks true, informational values 13, 1965.00 and 9, and release_decision PASS](../images/screenshot/advanced/lab4-01-athena-reconcile.svg)
*Figure A4.1: the reconciliation result in the Athena query editor. Illustration.*

**Checkpoint:** every mandatory check is `true` and `release_decision` is `PASS`.

Then prove that the checks catch errors:
1. Change one Silver amount in Athena: `UPDATE silver_db.encounters SET charge = charge + 1 WHERE encounter_id = 1`.
2. Run `reconcile.sql` again: `encounter_charges_match_bronze` is `false` and the decision is `FAIL`.
3. Undo it with `UPDATE silver_db.encounters SET charge = charge - 1 WHERE encounter_id = 1`, and confirm `PASS`.

> `reconcile.sql` is generated from `validation/reconcile.py`, which runs the same checks from a script and exits non-zero on `FAIL`. That suits a scheduled pipeline. After changing a check in the Python file, regenerate the SQL with `python validation/reconcile.py --print-sql > validation/reconcile.sql`.

## Lab 5: Validate Lake Formation fine-grained access control (FGAC)

A console grant is configuration, not proof. Here you create four consumer roles, grant each one exactly its access, then **switch to each role** and test what it can and cannot query.

| Role | Expected access |
|---|---|
| `migration-engineer-role` | Bronze read; Silver read and write |
| `south-analyst-role` | Gold `fact_encounters`, only rows where `patient_region = 'South'`; no PII |
| `pii-auditor-role` | Gold `dim_patient` including the PII columns (`patient_name`, `patient_number`), with an audit trail |
| `consumer-application-role` | Gold `agg_monthly_encounters`, and `dim_patient` without the PII columns |

### 5.1 Create the four roles (IAM console)

1. **IAM → Policies → Create policy → JSON.** Paste the foundation analyst policy, [athena-analyst.json](../lab-files/iam/athena-analyst.json) (the same JSON as foundation Lab 1.5), and replace `<ATHENA_BUCKET>`. Name it `tini-dl-athena-query-policy`.
2. **IAM → Roles → Create role.** Trusted entity type **AWS account** ①, then **This account (`<ACCOUNT_ID>`)** ②. Choose **Next** ③.

   ![IAM Create role, Select trusted entity: AWS account, This account, and the trust policy for the account root](../images/screenshot/advanced/lab5-01-iam-role-this-account.svg)
   *Figure A5.1: IAM → Roles → Create role, trusted by this account. Illustration.*

3. Tick `tini-dl-athena-query-policy`, choose **Next**, name the role `migration-engineer-role` and choose **Create role**.
4. Repeat steps 2–3 for `south-analyst-role`, `pii-auditor-role` and `consumer-application-role`.

The trust policy "This account" lets IAM principals in your account that are allowed `sts:AssumeRole` take the role; your administrator identity is one of them. The IAM policy only lets the role use Athena; **what data it sees is decided by Lake Formation**.

### 5.2 Grant each role its data (Lake Formation console)

Use **Permissions → Data lake permissions → Grant**, **IAM users and roles**, **Named Data Catalog resources**, as in foundation Labs 6 and 9:

| Role | Database grant (**Describe**) | Table grant |
|---|---|---|
| `migration-engineer-role` | `bronze_db`, `silver_db` | `bronze_db` All tables: **Select**, **Describe**. `silver_db` All tables: **Select**, **Insert**, **Delete**, **Describe** |
| `south-analyst-role` | `gold_db` | table `fact_encounters` → under **Data filters** choose `south_only` → **Data filter permissions: Select** |
| `pii-auditor-role` | `gold_db` | table `dim_patient`: **Select**, **Describe** (all columns) |
| `consumer-application-role` | `gold_db` | table `agg_monthly_encounters`: **Select**, **Describe**. Table `dim_patient`: **Select**, with **Column-based access → Exclude columns** `patient_name`, `patient_number` |

If you skipped foundation Lab 9.4, create the `south_only` filter first as described there.

![Lake Formation Grant for consumer-application-role on gold_db.dim_patient: Select with column-based access excluding patient_name and patient_number](../images/screenshot/advanced/lab5-05-lf-column-exclude-grant.svg)
*Figure A5.2: the `consumer-application-role` grant on `dim_patient`: ③ column-based access, ④ the excluded PII columns. Illustration.*

### 5.3 Test as each role (Switch role)

1. At the top right of the console open the account menu and choose **Switch role**. If the console shows an introduction page, choose **Switch role** again.
2. **Account ID:** `<ACCOUNT_ID>` ①. **IAM role name:** `south-analyst-role` ②. **Display name:** `south-analyst` ③. Choose **Switch Role** ④.

![Switch Role: the account ID, the IAM role name south-analyst-role, a display name, and the Switch Role button; after switching the top bar shows the display name](../images/screenshot/advanced/lab5-02-switch-role.svg)
*Figure A5.3: account menu → Switch role. Illustration.*

3. Open **Athena**, choose the workgroup **`dl-analysts`** at the top of the query editor, and run that role's queries from the matrix below.
4. Choose **Switch back** in the account menu, then switch to the next role. The console remembers recent roles in the account menu.

| As | Query | Expected |
|---|---|---|
| `migration-engineer-role` | `SELECT count(*) FROM silver_db.encounters` | works: 13 |
| `migration-engineer-role` | `SELECT count(*) FROM bronze_db.encounters` | works |
| `migration-engineer-role` | `SELECT * FROM gold_db.fact_encounters LIMIT 5` | **denied**: `gold_db` is not visible |
| `south-analyst-role` | `SELECT patient_region, count(*) FROM gold_db.fact_encounters GROUP BY patient_region` | only `South` (5 after foundation Lab 10) |
| `south-analyst-role` | `SELECT * FROM gold_db.dim_patient LIMIT 5` | **denied** |
| `pii-auditor-role` | `SELECT patient_name, patient_number FROM gold_db.dim_patient` | works: names and numbers |
| `consumer-application-role` | `SELECT * FROM gold_db.agg_monthly_encounters` | works |
| `consumer-application-role` | `SELECT * FROM gold_db.dim_patient` | works, without `patient_name` and `patient_number` |
| `consumer-application-role` | `SELECT patient_name FROM gold_db.dim_patient` | **fails**: the column cannot be resolved |
| `consumer-application-role` | `SELECT * FROM gold_db.fact_encounters LIMIT 5` | **denied** |

Write down the **exact error text** of each denial. A denial is a passing test only if it fails for the expected reason. A Lake Formation denial is "Insufficient Lake Formation permission(s)" or a missing table or column. An IAM denial, such as "not authorized to perform athena:…", means the IAM policy is wrong instead.

![Athena as consumer-application: SELECT * from dim_patient returns patient_id and region only; SELECT patient_name fails with COLUMN_NOT_FOUND](../images/screenshot/advanced/lab5-03-athena-allowed-denied.svg)
*Figure A5.4: one allowed and one denied query as `consumer-application-role`. Illustration.*

**Audit trail for the PII auditor.** As the administrator, open **CloudTrail → Event history**. Filter on **Event name** = `GetDataAccess` ① and open the latest events ②: each shows the role (`pii-auditor-role`) and the table it read through Lake Formation. Athena's own **Recent queries** tab, viewed as that role, shows the query text.

![CloudTrail Event history filtered on GetDataAccess, and an event record naming the assumed role pii-auditor-role and the table gold_db.dim_patient](../images/screenshot/advanced/lab5-04-cloudtrail-getdataaccess.svg)
*Figure A5.5: CloudTrail → Event history, the Lake Formation audit trail. Illustration.*

**Checkpoint:** every allowed query succeeds, and every denied query fails for the expected Lake Formation reason.

> **Teaching point:** authorization is complete only after assuming the real consumer role and testing the real engine. To test an EMR consumer the same way, submit a job run with a runtime role that has only the consumer's grants. That role also needs a trust policy for EMR Serverless (Lab 2.1). Incident INC-01 in Lab 7 shows what a missing grant looks like in an EMR job.

## Lab 6: Inspect metadata and authorization

When a job or a user fails, the first question is "what does the platform actually say?" Every answer is in a console. Find each one for the Lab 3 run and for `south-analyst-role`:

| Question | Where in the console |
|---|---|
| Which tables exist, where are they stored, what is their format? | **Glue → Data Catalog → Tables** → a table → **Table details** (location, `table_type` ICEBERG or Parquet) |
| What is the schema, and has it changed? | the table's **Schema** tab, and **Versions** (compare two versions) |
| Who may read this table, and how? | **Lake Formation → Data lake permissions**, filter by **Table** or by **Principal** |
| Which LF-Tags apply? | **Lake Formation → Tables** → a table → **LF-Tags** |
| Did a job run succeed, and why not? | **EMR Studio → Applications → tini-dl-migration → Job runs** → a run: **State details**, **View logs** (driver stderr and stdout), **Spark UI** |
| Who asked Lake Formation for data, and when? | **CloudTrail → Event history**, event name `GetDataAccess` |

![Glue table silver_db.encounters, Table overview: location in silver, table type ICEBERG, format and version](../images/screenshot/advanced/lab6-01-glue-table-details.svg)
*Figure A6.1: Glue → Tables → a table: ① its type and format, ② the Versions tab. Illustration.*

![Lake Formation Data lake permissions filtered on gold_db.fact_encounters: south-analyst-role through a data filter, dl-analyst through LF-Tags, and the Glue role](../images/screenshot/advanced/lab6-02-lf-permissions-by-table.svg)
*Figure A6.2: Lake Formation → Data lake permissions filtered by table ①: who may read it and how ②. Illustration.*

**Checkpoint:** for one table and one role, write down the location, current schema version, every grant, and the last job run's state, without asking anyone.

### Optional: the metadata API (for students who code)

[metadata-api/app.py](metadata-api/app.py) collects the same facts with Boto3 behind a small FastAPI service. This is the one lab where you run code. Use **AWS CloudShell** (the terminal icon in the console's top bar):

1. In CloudShell choose **Actions → Upload file** and upload [`app.py`](metadata-api/app.py) and [`requirements.txt`](metadata-api/requirements.txt).
2. Run:

   ```bash
   python3 -m venv .venv && . .venv/bin/activate
   pip install -r requirements.txt
   uvicorn app:app --host 127.0.0.1 --port 8000 &
   curl http://127.0.0.1:8000/catalog/databases
   curl http://127.0.0.1:8000/catalog/silver_db/tables
   curl http://127.0.0.1:8000/jobs/<APPLICATION_ID>/<JOB_RUN_ID>
   ```

The application ID is on the application page in EMR Studio; the job run ID is on the run's page. Compare each answer with the console.

![CloudShell: starting the metadata API and three curl calls returning the databases, the silver_db tables and a job run's state](../images/screenshot/advanced/lab6-03-cloudshell-metadata-api.svg)
*Figure A6.3: the optional metadata API in CloudShell. Illustration.*

The API is diagnostic: it never bypasses Lake Formation or grants permissions.

## Lab 7: Spark troubleshooting workshop

Use the scenarios in [incidents/scenarios.md](incidents/scenarios.md). Its **How to introduce it** column says where in the console to make each change. Work on one scenario at a time:
1. Introduce one fault.
2. Rerun the job by **cloning the last job run**: open the run → **Clone job run**, change the name and `--run-id`, and submit.
3. Capture the failed job run ID and the logs.
4. Form a hypothesis and test it.
5. Apply the smallest fix in the console and rerun the validation (Lab 4).

![EMR Studio job run inc-01-run Failed: State details with an insufficient Lake Formation permission error, the driver stderr, and Clone job run](../images/screenshot/advanced/lab7-01-emr-failed-run.svg)
*Figure A7.1: a failed run (INC-01): ① State details, ② driver stderr, ③ the exception, ④ Clone job run after the fix. Illustration.*

The required scenarios:
- missing Lake Formation permissions;
- schema drift;
- duplicate keys;
- executor memory pressure;
- shuffle skew;
- small files;
- a bad catalog identifier;
- Iceberg commit conflict;
- EMR runtime-role failure.

**Checkpoint:** complete [incidents/rca-template.md](incidents/rca-template.md) for at least three incidents.

## Lab 8: Tune with evidence

Capture a baseline before changing configuration. For each run, open it in EMR Studio:
- **Spark UI** → **Stages**: duration ①, input bytes and shuffle read/write ②. The **SQL / DataFrame** tab ③ shows the plan: broadcast or sort-merge join, and the AQE changes.
- **Job run details**: total vCPU-hours, memory GB-hours and storage, which drive the cost.

![Spark UI Stages tab: duration, tasks, input and shuffle read and write per stage, with the SQL / DataFrame tab](../images/screenshot/advanced/lab8-01-spark-ui-stages.svg)
*Figure A8.1: Spark UI → Stages (example values). Illustration.*

Change one setting per run, using **Clone job run** and adding a `--conf` line in **Spark properties**:

| Setting | Spark property to try |
|---|---|
| Adaptive Query Execution | `spark.sql.adaptive.enabled=false`, then `true` |
| Shuffle partition count | `spark.sql.shuffle.partitions=4` / `200` |
| Broadcast versus shuffle joins | `spark.sql.autoBroadcastJoinThreshold=-1` (off) / default |
| Dynamic allocation | `spark.dynamicAllocation.maxExecutors=2` / `20` |
| Executor memory and cores | `spark.executor.memory=4g`, `spark.executor.cores=2` |

For **Iceberg partition pruning and file compaction**, compare the Athena **Query stats** (data scanned, run time) of a query filtered on `encounter_month` before and after `OPTIMIZE silver_db.encounters REWRITE DATA USING BIN_PACK`.

**Checkpoint:** the report shows, for each run:
- before and after runtime;
- input bytes;
- shuffle bytes;
- executor count;
- the cost implication.

## Lab 9: End-to-end consumer validation

Run the Lab 5 matrix again after the latest job run. Use **Switch role** for every role, and include the expected denials. Add two rows:
- **the producer and engine**: the latest EMR run is **Success** and reconciliation is `PASS`;
- **the platform administrator**: Gold totals match reconciliation. In Athena, `SELECT sum(charge) FROM gold_db.fact_encounters` equals the `known_encounter_charges` value in the reconciliation result.

Record the release decision with the run ID, the reconciliation query ID and the matrix results.

![Athena: the Gold sum of charges 1965.00 next to the reconciliation result known_encounter_charges 1965.00 and release_decision PASS](../images/screenshot/advanced/lab9-01-gold-matches-reconcile.svg)
*Figure A9.1: ① the Gold total equals ② the reconciliation value. Illustration.*

## Lab 10: Production triage simulation

Triage three simultaneous issues:

1. A critical migration job fails after a schema change.
2. A regional analyst receives `AccessDeniedException`.
3. A consumer reports that monthly encounter charges are too high (for example, a report joined encounters to prescriptions and repeated each charge).

For each issue:
- assign severity, owner, next update time and evidence;
- use the Lab 6 table to find the evidence in the consoles;
- separate mitigation from permanent correction.

Close an issue only after a targeted technical test and end-to-end consumer validation (Lab 9).

![Athena: joining encounters to prescriptions before summing gives 2065.00; Gold's one row per encounter gives 1965.00](../images/screenshot/advanced/lab10-01-athena-repeated-charge.svg)
*Figure A10.1: issue 3's evidence: ① the report's repeated charge, ② the correct Gold total. Illustration.*

## Lab 11: Cleanup

Delete what this course created. Leave the foundation resources for the foundation's own Lab 11.

1. **EMR Studio → Applications:** select `tini-dl-migration` → **Actions → Stop**, wait for **Stopped**, then **Actions → Delete**.

   ![EMR Studio Applications: tini-dl-migration selected and the Actions menu with Stop and Delete](../images/screenshot/advanced/lab11-01-emr-stop-delete.svg)
   *Figure A11.1: EMR Studio → Applications: ① select, ② Actions, ③ Stop, then Delete. Illustration.*
2. **Lake Formation → Data lake permissions:** filter by each principal below and **Revoke** its grants:
   - `tini-dl-emr-runtime-role`;
   - `migration-engineer-role`, `south-analyst-role`, `pii-auditor-role`, `consumer-application-role`.

   In **Data locations**, revoke the runtime role's `silver` grant.
3. **IAM:**
   - **Roles:** delete `tini-dl-emr-runtime-role` and the four test roles.
   - **Policies:** delete `tini-dl-emr-runtime-policy` and `tini-dl-athena-query-policy`.
4. **S3:** in `<LAKE_BUCKET>`:
   - delete the folder `scripts/advanced/`;
   - delete `silver/_quarantine/` if the job created it.
5. Keep the Silver Iceberg tables: they belong to the foundation course and are deleted by its cleanup.

## Appendix: CLI equivalents (optional)

The same steps as AWS CLI commands for **AWS CloudShell**, for instructors or repeat runs. Set the variables first:

```bash
export AWS_REGION=us-east-1
export ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
export LAKE_BUCKET=tini-dl-lake-${ACCOUNT_ID}
export ATHENA_BUCKET=tini-dl-athena-${ACCOUNT_ID}
export EMR_APP_NAME=tini-dl-migration
export EMR_RELEASE=emr-7.14.0
export EMR_RUNTIME_ROLE_ARN=arn:aws:iam::${ACCOUNT_ID}:role/tini-dl-emr-runtime-role
```

### A2 Runtime role and application

```bash
sed "s/<LAKE_BUCKET>/${LAKE_BUCKET}/g" iam/tini-dl-emr-runtime-policy.json > runtime-policy.json
aws iam create-policy --policy-name tini-dl-emr-runtime-policy --policy-document file://runtime-policy.json
aws iam create-role --role-name tini-dl-emr-runtime-role --assume-role-policy-document \
  '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"emr-serverless.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
aws iam attach-role-policy --role-name tini-dl-emr-runtime-role \
  --policy-arn arn:aws:iam::${ACCOUNT_ID}:policy/tini-dl-emr-runtime-policy

for p in "Database={Name=bronze_db}:DESCRIBE" "Table={DatabaseName=bronze_db,TableWildcard={}}:SELECT DESCRIBE" \
         "Database={Name=silver_db}:CREATE_TABLE DESCRIBE" "Table={DatabaseName=silver_db,TableWildcard={}}:ALL"; do
  aws lakeformation grant-permissions --principal DataLakePrincipalIdentifier=$EMR_RUNTIME_ROLE_ARN \
    --resource "${p%%:*}" --permissions ${p#*:}
done
aws lakeformation grant-permissions --principal DataLakePrincipalIdentifier=$EMR_RUNTIME_ROLE_ARN \
  --permissions DATA_LOCATION_ACCESS \
  --resource "{\"DataLocation\":{\"ResourceArn\":\"arn:aws:s3:::${LAKE_BUCKET}/silver\"}}"

aws emr-serverless create-application \
  --name $EMR_APP_NAME --type SPARK --release-label $EMR_RELEASE \
  --runtime-configuration '[{"classification":"spark-defaults","properties":{"spark.emr-serverless.lakeformation.enabled":"true","spark.dynamicAllocation.enabled":"true","spark.dynamicAllocation.maxExecutors":"20","spark.dynamicAllocation.maxExecutorsRatio":"0.8"}}]'
export EMR_APP_ID=$(aws emr-serverless list-applications \
  --query "applications[?name=='${EMR_APP_NAME}'].id | [0]" --output text)
aws emr-serverless get-application --application-id $EMR_APP_ID --query application.state
```

### A3 Upload and submit

```bash
aws s3 cp emr/bronze_to_silver.py s3://$LAKE_BUCKET/scripts/advanced/
aws s3 cp config/migration_manifest.json s3://$LAKE_BUCKET/scripts/advanced/

aws emr-serverless start-job-run \
  --application-id $EMR_APP_ID \
  --execution-role-arn $EMR_RUNTIME_ROLE_ARN \
  --job-driver '{"sparkSubmit":{"entryPoint":"s3://'"$LAKE_BUCKET"'/scripts/advanced/bronze_to_silver.py","entryPointArguments":["--manifest","s3://'"$LAKE_BUCKET"'/scripts/advanced/migration_manifest.json","--run-id","manual-001","--lake-bucket","'"$LAKE_BUCKET"'","--since-timestamp","2026-01-01T00:00:00Z"],"sparkSubmitParameters":"--conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog --conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"}}'
```

### A4 Reconciliation from a script

```bash
pip install boto3
python validation/reconcile.py --athena-output s3://$ATHENA_BUCKET/results/   # exit code 2 on FAIL
```

### A5 Test roles

```bash
sed "s/<ATHENA_BUCKET>/${ATHENA_BUCKET}/g" ../lab-files/iam/athena-analyst.json > athena-query.json
aws iam create-policy --policy-name tini-dl-athena-query-policy --policy-document file://athena-query.json
for r in migration-engineer-role south-analyst-role pii-auditor-role consumer-application-role; do
  aws iam create-role --role-name $r --assume-role-policy-document \
    '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::'"$ACCOUNT_ID"':root"},"Action":"sts:AssumeRole"}]}'
  aws iam attach-role-policy --role-name $r --policy-arn arn:aws:iam::${ACCOUNT_ID}:policy/tini-dl-athena-query-policy
done
# Lake Formation grants: as in Lab 5.2 (or with aws lakeformation grant-permissions, as in A2).
```

### A11 Cleanup

```bash
aws emr-serverless stop-application --application-id $EMR_APP_ID
aws emr-serverless delete-application --application-id $EMR_APP_ID
aws s3 rm s3://$LAKE_BUCKET/scripts/advanced/ --recursive
aws s3 rm s3://$LAKE_BUCKET/silver/_quarantine/ --recursive
for r in tini-dl-emr-runtime-role migration-engineer-role south-analyst-role pii-auditor-role consumer-application-role; do
  for p in $(aws iam list-attached-role-policies --role-name $r --query 'AttachedPolicies[].PolicyArn' --output text); do
    aws iam detach-role-policy --role-name $r --policy-arn $p
  done
  aws iam delete-role --role-name $r
done
aws iam delete-policy --policy-arn arn:aws:iam::${ACCOUNT_ID}:policy/tini-dl-emr-runtime-policy
aws iam delete-policy --policy-arn arn:aws:iam::${ACCOUNT_ID}:policy/tini-dl-athena-query-policy
# Revoke the Lake Formation grants in the console (Lab 11, step 2).
```

## Interview evidence produced

By completing this flow, you can explain a concrete incident using:
- context and symptom;
- evidence;
- the Spark or authorization root cause;
- the code or configuration fix;
- validation;
- prevention;
- stakeholder communication.
