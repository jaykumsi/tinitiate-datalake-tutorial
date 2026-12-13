import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "LAKE_BUCKET"])
glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)
bucket = args["LAKE_BUCKET"]


def read(table):
    return glue.create_dynamic_frame.from_catalog(database="silver_db", table_name=table).toDF()


def write(df, table, partition_keys=None):
    path = f"s3://{bucket}/gold/{table}/"
    glue.purge_s3_path(path, {"retentionPeriod": 0})
    sink = glue.getSink(connection_type="s3", path=path, enableUpdateCatalog=True,
                        updateBehavior="UPDATE_IN_DATABASE",
                        partitionKeys=partition_keys or [])
    sink.setFormat("glueparquet")
    sink.setCatalogInfo(catalogDatabase="gold_db", catalogTableName=table)
    sink.writeFrame(DynamicFrame.fromDF(df, glue, table))
    print(f"gold_db.{table}: {df.count()} rows")


patients, doctors, medications, encounters, prescriptions, encounter_types = (
    read(t) for t in ["patients", "doctors", "medications", "encounters",
                      "prescriptions", "encounter_types"])

# ---------- dimensions ----------
write(patients, "dim_patient")
write(doctors, "dim_doctor")
write(medications, "dim_medication")

# ---------- fact_prescriptions: one row per prescription ----------
fact_prescriptions = (prescriptions
    .join(medications.select("medication_id", "unit_cost"), "medication_id", "left")
    .join(encounters.select("encounter_id", "encounter_month"), "encounter_id", "left")
    .withColumn("medication_cost", (F.col("quantity") * F.col("unit_cost")).cast("decimal(12,2)"))
    .select("prescription_id", "encounter_id", "medication_id", "encounter_month",
            "quantity", "unit_cost", "medication_cost"))
write(fact_prescriptions, "fact_prescriptions")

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
write(fact_encounters, "fact_encounters", partition_keys=["encounter_month"])

# ---------- agg_monthly_encounters: for dashboards ----------
agg = (fact_encounters
       .groupBy("encounter_month", "patient_region", "encounter_type_name")
       .agg(F.count("*").alias("encounters"),
            F.sum("charge").cast("decimal(14,2)").alias("known_charges"),
            F.sum(F.when(F.col("charge").isNull(), 1).otherwise(0)).alias("unknown_charges"),
            F.sum("medication_cost").cast("decimal(14,2)").alias("medication_cost"),
            F.sum(F.when(~F.col("has_prescription"), 1).otherwise(0)).alias("encounters_without_rx")))
write(agg, "agg_monthly_encounters")

job.commit()
