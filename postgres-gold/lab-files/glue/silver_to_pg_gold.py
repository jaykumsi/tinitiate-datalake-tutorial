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
