# AmeriMed Bronze to Silver Iceberg

This domain uses the AmeriMed clinic database from the foundation tutorial (Lab 3.3).

> **Step-by-step DDL walkthrough:** [`s3-to-iceberg/`](s3-to-iceberg/README.md) loads the same five tables from raw CSV files in S3 into Iceberg with explicit Athena DDL, `INSERT`, CDC `MERGE`, snapshots and time travel. Start there to see each layer; use this Glue job for the DMS-driven pipeline.

The Python job creates and maintains five Silver Iceberg v2 tables:

| Bronze Glue table | Silver Iceberg table | Primary key | Silver behavior |
|---|---|---|---|
| `patients` | `silver_healthcare_db.patients` | `patient_id` | trim names, uppercase patient number, standardize region |
| `doctors` | `silver_healthcare_db.doctors` | `doctor_id` | trim names, uppercase license, standardize specialty |
| `medications` | `silver_healthcare_db.medications` | `medication_id` | uppercase code, decimal cost, reject negative cost |
| `encounters` | `silver_healthcare_db.encounters` | `encounter_id` | typed dates/timestamps, normalized codes, partition by `encounter_month` |
| `prescriptions` | `silver_healthcare_db.prescriptions` | `prescription_id` | typed keys, uppercase reference, reject nonpositive quantity |

The first run creates each Iceberg table. Later runs use Iceberg `MERGE INTO` to apply DMS inserts, updates and deletes. Invalid upserts go to `silver/_quarantine/healthcare-amerimed/<table>/`.

## Prerequisites

- Foundation Labs 3–5 have loaded the five AmeriMed tables into `bronze_db`. (To use a separate DMS target database, pass its name as `--BRONZE_DB`.)
- The lake's `silver/` location is registered with Lake Formation.
- The Glue role has `SELECT` on Bronze, `ALL`/`SUPER` on the Silver database and data-location access.
- Use Glue 5.0 with Iceberg enabled.

This migration job uses full-table access because it performs Iceberg DDL and DML. Apply Lake Formation row, column and cell filters to analyst/consumer roles and validate those through Athena or an FGAC-enabled read job. Do not treat the migration writer as a restricted analyst role.

## Create the Silver database (Lake Formation console)

1. In **Lake Formation → Data Catalog → Databases** choose **Create database**. **Name:** `silver_healthcare_db` ①, **Location:** `s3://<LAKE_BUCKET>/silver/healthcare-amerimed/` ②, description *AmeriMed governed Silver Iceberg tables*. Untick **Use only IAM access control for new tables in this database** ③ and choose **Create database** ④.

   ![Lake Formation Create database: name silver_healthcare_db, the Silver location, and the IAM-only checkbox left unticked](../../../images/screenshot/advanced/amerimed-01-lf-create-database.svg)
   *Figure 1: Lake Formation → Databases → Create database. Illustration.*

2. **Permissions → Data lake permissions → Grant**: principal `tini-dl-glue-role`, database `silver_healthcare_db`, **Database permissions: Super**. Grant again with **All tables** and **Table permissions: Super**, the same pattern as foundation Lab 2.4.

## Upload and create the job (S3 and Glue consoles)

1. Download [bronze_to_silver_iceberg.py](bronze_to_silver_iceberg.py).
2. In the **Glue** console choose **ETL jobs → Script editor**, keep **Spark**, choose **Upload script**, pick the file and choose **Create script**.
3. On the **Job details** tab ① set the fields below (② the IAM role, ③ the job bookmark):

| Field | Value |
|---|---|
| Name | `dl-amerimed-bronze-to-silver` |
| IAM role | `tini-dl-glue-role` |
| Glue version | Glue 5.0 |
| Worker type / number | G 1X / 2 |
| Job bookmark | Disable |

![Glue job dl-amerimed-bronze-to-silver, Job details tab: IAM role tini-dl-glue-role, Glue 5.0, G 1X with 2 workers, job bookmark Disable, and the Save and Run buttons](../../../images/screenshot/advanced/amerimed-02-glue-job-details.svg)
*Figure 2: Glue → ETL jobs → the job's Job details tab. Illustration.*

Under **Advanced properties → Job parameters**, add one row per key ①. `--conf` ② takes the text below:

| Key | Value |
|---|---|
| `--LAKE_BUCKET` | `<LAKE_BUCKET>` |
| `--BRONZE_DB` | `bronze_db` |
| `--SILVER_DB` | `silver_healthcare_db` |
| `--datalake-formats` | `iceberg` |
| `--enable-glue-datacatalog` | `true` |
| `--conf` | the text below, in one line, with `<LAKE_BUCKET>` replaced |

```text
spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.glue_catalog.warehouse=s3://<LAKE_BUCKET>/silver/healthcare-amerimed/ --conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog --conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO
```

![Glue Advanced properties, Job parameters: the six keys --LAKE_BUCKET, --BRONZE_DB, --SILVER_DB, --datalake-formats, --enable-glue-datacatalog and --conf with their values](../../../images/screenshot/advanced/amerimed-03-glue-job-parameters.svg)
*Figure 3: the job parameters under Advanced properties. Illustration.*

<ol start="4"><li>Choose <strong>Save</strong> ④, then <strong>Run</strong> ⑤. Watch the <strong>Runs</strong> tab until the run is <em>Succeeded</em>.</li></ol>

<details>
<summary>Optional: the same with the AWS CLI (CloudShell)</summary>

```bash
aws glue create-database --database-input '{"Name":"silver_healthcare_db","Description":"AmeriMed governed Silver Iceberg tables"}'

export SCRIPT=s3://$LAKE_BUCKET/scripts/healthcare-amerimed/bronze_to_silver_iceberg.py
aws s3 cp bronze_to_silver_iceberg.py $SCRIPT

cat > amerimed-iceberg-job.json <<EOF
{
  "Name":"dl-amerimed-bronze-to-silver",
  "Role":"${GLUE_ROLE_ARN}",
  "GlueVersion":"5.0",
  "WorkerType":"G.1X",
  "NumberOfWorkers":2,
  "Command":{"Name":"glueetl","ScriptLocation":"${SCRIPT}","PythonVersion":"3"},
  "DefaultArguments":{
    "--LAKE_BUCKET":"${LAKE_BUCKET}",
    "--BRONZE_DB":"bronze_db",
    "--SILVER_DB":"silver_healthcare_db",
    "--datalake-formats":"iceberg",
    "--enable-glue-datacatalog":"true",
    "--conf":"spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.glue_catalog.warehouse=s3://${LAKE_BUCKET}/silver/healthcare-amerimed/ --conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog --conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO"
  }
}
EOF

aws glue create-job --cli-input-json file://amerimed-iceberg-job.json
aws glue start-job-run --job-name dl-amerimed-bronze-to-silver
```

The Lake Formation grants for `silver_healthcare_db` are as in the foundation tutorial's appendix A2.

</details>

## Verify in Athena

Run these in the **Athena** query editor as the Lake Formation administrator.

```sql
SHOW TABLES IN silver_healthcare_db;

SELECT 'patients' table_name, count(*) row_count FROM silver_healthcare_db.patients
UNION ALL SELECT 'doctors', count(*) FROM silver_healthcare_db.doctors
UNION ALL SELECT 'medications', count(*) FROM silver_healthcare_db.medications
UNION ALL SELECT 'encounters', count(*) FROM silver_healthcare_db.encounters
UNION ALL SELECT 'prescriptions', count(*) FROM silver_healthcare_db.prescriptions;

SELECT encounter_id, encounter_reference, status, charge, encounter_month
FROM silver_healthcare_db.encounters ORDER BY encounter_id;

SELECT committed_at, snapshot_id, operation
FROM "silver_healthcare_db"."encounters$snapshots"
ORDER BY committed_at DESC;
```

For the foundation sample data, expected counts are patients 5, doctors 5, medications 5, encounters 12 and prescriptions 5. Known encounter charges total 1700.

![Athena query editor: the row-count query on silver_healthcare_db and its result, patients 5, doctors 5, medications 5, encounters 12, prescriptions 5](../../../images/screenshot/advanced/amerimed-04-athena-silver-counts.svg)
*Figure 4: the Silver row counts in the Athena query editor. Illustration.*

## Demonstrate CDC

Run the change script from Lab 10.1 of the foundation tutorial (`DataLake_Formation_Tutorial.md`) against the AmeriMed SQL Server database. It changes all five tables: patient 3 moves to the South, doctor 6 is added and doctor 3 changes specialty, medication 6 is added, medication 2's cost changes and medication 5 is deleted, encounter 4 is updated twice and encounter 13 is added, RX-5 is deleted and RX-6 is added. Wait for DMS, choose **Run** on the Glue job again, then verify that the Silver Iceberg tables show the current state (doctors 6, encounters 13, known charges 1965) and `encounters$snapshots` contains a new snapshot. The `s3-to-iceberg/` lab applies the same changes as CDC files.

