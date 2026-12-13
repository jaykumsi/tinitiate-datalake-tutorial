import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F, Window

args = getResolvedOptions(sys.argv, ["JOB_NAME", "LAKE_BUCKET"])
glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)
bucket = args["LAKE_BUCKET"]


def read(db, table):
    """Read through the Data Catalog, so Lake Formation permissions apply."""
    return glue.create_dynamic_frame.from_catalog(database=db, table_name=table).toDF()


def latest_state(df, key):
    """DMS writes one row per change. Keep the newest version of each key; drop deleted keys."""
    w = Window.partitionBy(key).orderBy(F.col("dms_commit_ts").cast("timestamp").desc())
    return (df.withColumn("_rn", F.row_number().over(w))
              .filter("_rn = 1")
              .filter(F.col("op") != "D")
              .drop("_rn", "op", "dms_commit_ts"))


def keep_valid(df, table, rule, reason):
    """Quarantine, don't drop: rows that break a rule go to silver/_quarantine/<table>/."""
    ok = F.coalesce(rule, F.lit(False))
    rejected = df.filter(~ok).withColumn("reject_reason", F.lit(reason))
    rejected.write.mode("overwrite").parquet(f"s3://{bucket}/silver/_quarantine/{table}/")
    print(f"quarantined {table}: {rejected.count()}")
    return df.filter(ok)


def write_iceberg(df, table, partitioned_by=None):
    """Create an Iceberg table, then atomically overwrite it with a new snapshot."""
    identifier = f"glue_catalog.silver_db.{table}"
    writer = (df.writeTo(identifier)
                .using("iceberg")
                .tableProperty("format-version", "2")
                .tableProperty("write.parquet.compression-codec", "zstd"))
    if spark.catalog.tableExists(identifier):
        writer.overwrite(F.lit(True))
    else:
        if partitioned_by:
            writer = writer.partitionedBy(*partitioned_by)
        writer.create()
    print(f"silver_db.{table}: {df.count()} rows")


# ---------- patients (master) ----------
patients = latest_state(read("bronze_db", "patients"), "patientid").select(
    F.col("patientid").cast("int").alias("patient_id"),
    F.trim("patientname").alias("patient_name"),
    F.upper(F.trim("patientnumber")).alias("patient_number"),
    F.initcap(F.trim("region")).alias("region"),
)
patients = keep_valid(patients, "patients",
                      F.col("patient_id").isNotNull() & (F.length("patient_name") > 0),
                      "missing key or empty name")
write_iceberg(patients, "patients")

# ---------- doctors (master) ----------
doctors = latest_state(read("bronze_db", "doctors"), "doctorid").select(
    F.col("doctorid").cast("int").alias("doctor_id"),
    F.trim("doctorname").alias("doctor_name"),
    F.upper(F.trim("licensenumber")).alias("license_number"),
    F.initcap(F.trim("specialty")).alias("specialty"),
)
doctors = keep_valid(doctors, "doctors",
                     F.col("doctor_id").isNotNull() & (F.length("doctor_name") > 0),
                     "missing key or empty name")
write_iceberg(doctors, "doctors")

# ---------- medications (master) ----------
medications = latest_state(read("bronze_db", "medications"), "medicationid").select(
    F.col("medicationid").cast("int").alias("medication_id"),
    F.trim("medicationname").alias("medication_name"),
    F.upper(F.trim("medicationcode")).alias("medication_code"),
    F.col("unitcost").cast("decimal(12,2)").alias("unit_cost"),
)
medications = keep_valid(medications, "medications",
                         F.col("medication_id").isNotNull() & (F.col("unit_cost") >= 0),
                         "missing key or negative cost")
write_iceberg(medications, "medications")

# ---------- encounters (transaction, partitioned by month) ----------
# DMS lands datetimeoffset as text such as '2024-01-01 12:30:45.1230000 +00:00'.
recorded = F.regexp_replace(F.trim(F.col("recordedat").cast("string")), r"(\.\d{3})\d*", "$1")
recorded = F.regexp_replace(recorded, r"\s+([+-]\d{2}:\d{2})$", "$1")

encounters = latest_state(read("bronze_db", "encounters"), "encounterid").select(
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
write_iceberg(encounters, "encounters", partitioned_by=["encounter_month"])

# ---------- prescriptions (transaction) ----------
prescriptions = latest_state(read("bronze_db", "prescriptions"), "prescriptionid").select(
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
write_iceberg(prescriptions, "prescriptions")

# ---------- encounter_types (from the file feed) ----------
encounter_types = (read("bronze_db", "encounter_types")
                   .select(F.upper(F.trim("encounter_type")).alias("encounter_type"),
                           F.initcap(F.trim("description")).alias("description"))
                   .dropDuplicates(["encounter_type"]))
encounter_types = keep_valid(encounter_types, "encounter_types",
                             F.col("encounter_type").isin("A", "B", "C"),
                             "unknown encounter type code")
write_iceberg(encounter_types, "encounter_types")

job.commit()
