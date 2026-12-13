# AmeriMed: from S3 files to Apache Iceberg tables

This lab follows the five AmeriMed tables of the foundation tutorial from raw
CSV files in S3 to typed Silver **Apache Iceberg** tables. Every step uses
explicit SQL DDL/DML in Athena, so you can see what each layer is and when data
is copied. Everything is done in the **S3** and **Athena** consoles. The
foundation tutorial's *Bonus lab* is the same walk-through with every statement
printed on the page.

| Step | What happens | File |
|---|---|---|
| 0 | Upload the raw CSV files to `landing/` in S3 | `data/landing/*.csv` |
| 1 | DDL: Athena **external tables** over the CSV (schema only, no copy) | `sql/01_landing_external_tables.sql` |
| 2 | DDL: empty, typed **Iceberg** tables in `silver/` | `sql/02_silver_iceberg_ddl.sql` |
| 3 | Load: cast, clean and validate the rows, then `INSERT` them into Iceberg | `sql/03_load_landing_to_iceberg.sql` |
| 4 | Verify counts, business totals, keys and foreign keys | `sql/04_verify.sql` |
| 5 | CDC: new change files in S3, then `MERGE INTO` Iceberg | `sql/05_cdc_merge.sql` |
| 6 | Inspect Iceberg snapshots, files, partitions and time travel | `sql/06_iceberg_metadata_time_travel.sql` |
| 7 | Optional: `OPTIMIZE` and `VACUUM` | `sql/07_maintenance.sql` |
| — | Cleanup | `sql/99_cleanup.sql` |

```mermaid
flowchart LR
    SQL[(SQL Server<br/>AmeriMed)] -->|export / DMS| CSV["S3 landing/<br/>healthcare-amerimed/&lt;table&gt;/*.csv"]
    CSV --> EXT["landing_healthcare_db.&lt;table&gt;<br/>EXTERNAL table, all STRING"]
    EXT -->|"INSERT ... SELECT<br/>cast · trim · rules"| ICE["silver_healthcare_db.&lt;table&gt;<br/>ICEBERG table, typed"]
    CDC["S3 landing/.../cdc/&lt;table&gt;/*.csv<br/>Op = I / U / D"] --> EXTC["&lt;table&gt;_cdc<br/>EXTERNAL table"]
    EXTC -->|MERGE INTO| ICE
    ICE --> S3I["S3 silver/healthcare-amerimed/&lt;table&gt;/<br/>data/*.parquet + metadata/*"]
```

## The five tables

| Source table (SQL Server) | Raw file in S3 | Iceberg table | Key | Cleaning on the way in |
|---|---|---|---|---|
| `Patients` | `landing/healthcare-amerimed/patients/patients.csv` | `silver_healthcare_db.patients` | `patient_id` | trim, upper `patient_number` |
| `Doctors` | `.../doctors/doctors.csv` | `silver_healthcare_db.doctors` | `doctor_id` | trim, upper `license_number` |
| `Medications` | `.../medications/medications.csv` | `silver_healthcare_db.medications` | `medication_id` | upper code, `decimal(12,2)` cost, cost ≥ 0 |
| `Encounters` | `.../encounters/encounters.csv` | `silver_healthcare_db.encounters` (partitioned by `encounter_month`) | `encounter_id` | trim references, `yyyyMMdd` text to `date`, offset text to UTC `timestamp`, the source CHECK rules |
| `Prescriptions` | `.../prescriptions/prescriptions.csv` | `silver_healthcare_db.prescriptions` | `prescription_id` | upper reference, quantity > 0 |

The CSV files hold the domain page's sample rows exactly, including the messy
encounter references (`'  Alpha-One  '`, `'Gamma-Three '`, `' Delta-Four'`).
Empty fields are `NULL`.

### Type mapping

| SQL Server | Raw CSV / external table | Iceberg |
|---|---|---|
| `int` | `string` | `int` |
| `nvarchar(n)`, `varchar(n)` | `string` | `string` |
| `decimal(12,2)` | `string` | `decimal(12,2)` |
| `date` | `string` (`20240101`) | `date` |
| `datetime2(3)` | `string` (`2024-01-01T12:30:45.123`) | `timestamp` |
| `datetimeoffset(3)` | `string` (`...+00:00`) | `timestamp` (UTC) |

Iceberg does **not** enforce `PRIMARY KEY`, `UNIQUE`, `FOREIGN KEY` or `CHECK`.
In this lab the source constraints become `WHERE` filters in the load, the `ON`
key of `MERGE`, and the duplicate and orphan checks in `04_verify.sql`.

## Prerequisites

- The foundation lab is complete: the buckets `<LAKE_BUCKET>` and
  `<ATHENA_BUCKET>` exist (foundation Lab 1.1) and `silver/` is registered with
  Lake Formation.
- You work as the Lake Formation administrator, with data location access on
  `s3://<LAKE_BUCKET>/silver` (Athena creates the Iceberg tables there). In
  **Lake Formation → Permissions → Data locations → Grant**, choose yourself,
  enter `s3://<LAKE_BUCKET>/silver` and choose **Grant**.
- Athena engine version 3 (the default). `MERGE`, `OPTIMIZE` and `VACUUM` on
  Iceberg require it.
- Use **either** this lab **or** the Glue job (`../bronze_to_silver_iceberg.py`)
  to build `silver_healthcare_db`. Both write the same table names. Run
  `99_cleanup.sql` before you switch.

## Step 0: upload the raw files to S3

1. Download the five files: [`patients.csv`](data/landing/patients.csv), [`doctors.csv`](data/landing/doctors.csv), [`medications.csv`](data/landing/medications.csv), [`encounters.csv`](data/landing/encounters.csv), [`prescriptions.csv`](data/landing/prescriptions.csv).
2. In the **S3** console open `<LAKE_BUCKET>` → `landing/`. Choose **Create
   folder** `healthcare-amerimed`, open it, and inside it create one folder per
   table: `patients`, `doctors`, `medications`, `encounters`, `prescriptions`.
3. Open each table folder, choose **Upload → Add files**, pick that table's CSV
   and choose **Upload**. For example `encounters.csv` goes to
   `landing/healthcare-amerimed/encounters/`.

![S3 folder landing/healthcare-amerimed/ with the five table folders patients, doctors, medications, encounters and prescriptions](../../../../images/screenshot/advanced/s3iceberg-01-s3-landing-folders.svg)
*Figure 1: S3 → `<LAKE_BUCKET>` → `landing/` → `healthcare-amerimed/`, one folder per table. Illustration.*

Each table gets its own **folder**, because an Athena table's `LOCATION` is a
folder and every file in it belongs to the table.

## Steps 1–4: files to Iceberg

Download the SQL files and open them in order: [`01_landing_external_tables.sql`](sql/01_landing_external_tables.sql), [`02_silver_iceberg_ddl.sql`](sql/02_silver_iceberg_ddl.sql), [`03_load_landing_to_iceberg.sql`](sql/03_load_landing_to_iceberg.sql), [`04_verify.sql`](sql/04_verify.sql). Run each in the **Athena query editor**, as the administrator in the
workgroup **primary**:

1. Paste the file into a new query tab.
2. Replace every `${LAKE_BUCKET}` with your lake bucket name. The editor's
   find-and-replace (Ctrl+H) does it in one go.
3. Run one statement at a time: highlight it and choose **Run**.

![Athena query editor with the find-and-replace bar changing ${LAKE_BUCKET} to the bucket name, one CREATE TABLE statement highlighted, and the Run button](../../../../images/screenshot/advanced/s3iceberg-02-athena-replace-run.svg)
*Figure 2: replace the bucket placeholder, highlight one statement, choose Run. Illustration.*

What to point out:

- **After step 1** the reference column still shows `[  Alpha-One  ]`. The
  external table is just a lens over the CSV; nothing was copied.
- **After step 2** the Iceberg folder holds only metadata. In the **S3**
  console open `<LAKE_BUCKET>` → `silver/healthcare-amerimed/encounters/`:
  there is only `metadata/00000-<uuid>.metadata.json` (the schema and
  partition spec, no snapshots).

- **After step 3** the same folder shows Parquet data files, one folder per
  `encounter_month`, plus a new metadata file, a manifest list
  (`snap-*.avro`) and manifests (`*-m0.avro`):

  ```text
  silver/healthcare-amerimed/encounters/
    data/.../encounter_month=2024-01/....parquet
    data/.../encounter_month=2024-02/....parquet
    ...
    metadata/00000-....metadata.json   (step 2: CREATE TABLE)
    metadata/00001-....metadata.json   (step 3: INSERT = snapshot 1)
    metadata/snap-....avro
    metadata/....-m0.avro
  ```

  Athena may add a hash folder under `data/`. Do not delete or edit files here
  by hand: always change an Iceberg table with SQL.

### Expected results after step 4

| Check | Expected |
|---|---|
| Row counts (landing = silver) | patients 5, doctors 5, medications 5, encounters 12, prescriptions 5 |
| Known encounter charges | 1700 (encounter 4 has an unknown charge) |
| Encounters without prescriptions | 8 (ids 4, 5, 7, 8, 9, 10, 11, 12) |
| Duplicate keys / orphan foreign keys | none / all 0 |
| `encounters$partitions` (step 6) | 6 months: 2024-01, 02, 03, 11, 12 and 2025-01 |

## Step 5: change data (CDC) with MERGE

Upload the change files, which follow the DMS layout (`Op`, change timestamp,
full row). They hold **the same changes that Lab 10.1 of the foundation
tutorial makes in SQL Server**, one file per table:

1. Download the five change files: [`patients`](data/cdc/patients_cdc_20250115.csv), [`doctors`](data/cdc/doctors_cdc_20250115.csv), [`medications`](data/cdc/medications_cdc_20250115.csv), [`encounters`](data/cdc/encounters_cdc_20250115.csv), [`prescriptions`](data/cdc/prescriptions_cdc_20250115.csv) (each named `<table>_cdc_20250115.csv`).
2. In the **S3** console open `landing/healthcare-amerimed/`, create the folder
   `cdc`, and inside it one folder per table (`patients`, `doctors`, …).
3. Upload each change file into its table's folder, for example
   `landing/healthcare-amerimed/cdc/encounters/encounters_cdc_20250115.csv`.
4. In Athena, run [`sql/05_cdc_merge.sql`](sql/05_cdc_merge.sql) the same way as steps 1–4, then run
   `sql/04_verify.sql` again.

| Change in the file | Result in Iceberg |
|---|---|
| `U` patient 3 (`South`) | Region South |
| `I` doctor 6 (Pediatrics), `U` doctor 3 (Family Medicine) | Doctor 6 exists; doctor 3 is Family Medicine |
| `I` medication 6 (30.00), `U` medication 2 (12.50), `D` medication 5 | MED-6 added; MED-2 at 12.50; MED-5 gone |
| `U` encounter 4 at 08:00 (Pending, 160) and at 09:00 (`closed`, 175) | Only the latest change applies: **Closed**, **175** |
| `I` encounter 13 for patient 5 and doctor 6 (`'  Mu-Thirteen'`, type `b`) | New row: `Mu-Thirteen`, type `B` |
| `D` prescription 5 (`RX-5`) | Row deleted |
| `I` prescription 6 (`rx-6`) for encounter 13 and medication 6 | New row: `RX-6` |

After step 5: patients 5, doctors **6**, medications 5 (one added, one
deleted), encounters **13**, prescriptions 5, known charges **1965**,
encounters without prescriptions **9** (ids 4 to 12) and no orphan foreign
keys.

The `MERGE` source query keeps only the newest change per key
(`row_number() ... = 1`). Without that, two changes to encounter 4 would match
the same target row and `MERGE` would fail. The master tables are merged
first, then encounters, then prescriptions, so every new row's parent already
exists.

## Step 6: look inside Iceberg

Run [`sql/06_iceberg_metadata_time_travel.sql`](sql/06_iceberg_metadata_time_travel.sql) in Athena.

- `encounters$snapshots` shows one snapshot per commit: `append` for the step 3
  INSERT and `overwrite` for the MERGE.
- `encounters$files` shows `content = 1` position-delete files after the MERGE.
  This is merge-on-read: Iceberg v2 records which rows were removed instead of
  rewriting the data files.
- Time travel: copy the step 3 `snapshot_id`, then in the Athena console run

  ```sql
  SELECT encounter_id, status, charge
  FROM silver_healthcare_db.encounters FOR VERSION AS OF <snapshot_id>
  WHERE encounter_id = 4;      -- Open, NULL  (current version: Closed, 175)
  ```

Optional: [`sql/07_maintenance.sql`](sql/07_maintenance.sql) compacts the files and
removes the delete files (`OPTIMIZE`) and expires old snapshots (`VACUUM`).

## The same DDL in Spark (Glue / EMR)

The Glue job `../bronze_to_silver_iceberg.py` creates these tables implicitly
with `writeTo(...).create()`. To create the same table explicitly in Spark SQL
with the `glue_catalog` configuration from `../README.md`:

```sql
CREATE TABLE IF NOT EXISTS glue_catalog.silver_healthcare_db.encounters (
  encounter_id int, patient_id int, encounter_reference string,
  encounter_type string, status string, charge decimal(12,2),
  service_units int, encounter_date date, started_at timestamp,
  recorded_at timestamp, note string, backup_note string,
  parent_encounter_id int, doctor_id int, encounter_month string)
USING iceberg
PARTITIONED BY (encounter_month)
LOCATION 's3://<LAKE_BUCKET>/silver/healthcare-amerimed/encounters/'
TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd');
```

Athena uses `'table_type'='ICEBERG'`; Spark uses `USING iceberg`. Both produce
an Iceberg table registered in the same Glue Data Catalog.

## Troubleshooting

| Error | Cause and fix |
|---|---|
| `Insufficient Lake Formation permission(s)` | Grant your principal `DATA_LOCATION_ACCESS` on the `landing/` or `silver/` location and `CREATE_TABLE` on the database |
| `HIVE_BAD_DATA` or casts return NULL on the last column | The CSV has Windows line endings. `.gitattributes` keeps `*.csv` as LF; re-upload the file |
| Row counts doubled | `INSERT` ran twice without the `DELETE`. Iceberg has no primary key; run `03_load_landing_to_iceberg.sql` again |
| `MERGE` fails: one target row matched by several source rows | The source has two changes for the same key; keep the `row_number()` filter |
| Silver count lower than landing | A row failed a quality rule. Run the inner `SELECT` of the `INSERT` without its `WHERE` to find it |

## Cleanup

1. In Athena, run [`sql/99_cleanup.sql`](sql/99_cleanup.sql).
2. In the **S3** console, select `landing/healthcare-amerimed/` in
   `<LAKE_BUCKET>` and choose **Delete** (type *permanently delete*).

`DROP TABLE` on an Athena Iceberg table also deletes its files in `silver/`.
On an external table it deletes only the catalog entry, which is why the
`landing/` folder must be deleted in S3.

## Optional: run it from CloudShell

`run_athena.py` replaces `${LAKE_BUCKET}`, runs one statement at a time, stops
on the first failure and prints each query result. From a clone of the
repository in AWS CloudShell:

```bash
export ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
export LAKE_BUCKET=tini-dl-lake-${ACCOUNT_ID}
export ATHENA_BUCKET=tini-dl-athena-${ACCOUNT_ID}
export ATHENA_WORKGROUP=primary
cd advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg

for t in patients doctors medications encounters prescriptions; do
  aws s3 cp data/landing/$t.csv s3://$LAKE_BUCKET/landing/healthcare-amerimed/$t/$t.csv
done
for f in sql/01_*.sql sql/02_*.sql sql/03_*.sql sql/04_*.sql; do python3 run_athena.py $f; done

# step 5: change data
for t in patients doctors medications encounters prescriptions; do
  aws s3 cp data/cdc/${t}_cdc_20250115.csv s3://$LAKE_BUCKET/landing/healthcare-amerimed/cdc/$t/${t}_cdc_20250115.csv
done
for f in sql/05_*.sql sql/04_*.sql sql/06_*.sql; do python3 run_athena.py $f; done

# cleanup
python3 run_athena.py sql/99_cleanup.sql
aws s3 rm --recursive s3://$LAKE_BUCKET/landing/healthcare-amerimed/
```
