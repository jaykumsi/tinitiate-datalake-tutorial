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
