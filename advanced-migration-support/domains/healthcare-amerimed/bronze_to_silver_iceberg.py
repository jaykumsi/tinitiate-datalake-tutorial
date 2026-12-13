"""AmeriMed Bronze DMS tables to governed Silver Apache Iceberg tables."""

import sys
from datetime import datetime, timezone

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


args = getResolvedOptions(
    sys.argv, ["JOB_NAME", "LAKE_BUCKET", "BRONZE_DB", "SILVER_DB"]
)
glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)

LAKE_BUCKET = args["LAKE_BUCKET"]
BRONZE_DB = args["BRONZE_DB"]
SILVER_DB = args["SILVER_DB"]
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


TABLES = {
    "patients": {"key": "patient_id"},
    "doctors": {"key": "doctor_id"},
    "medications": {"key": "medication_id"},
    "encounters": {"key": "encounter_id", "partition": "encounter_month"},
    "prescriptions": {"key": "prescription_id"},
}


def bronze(table: str) -> DataFrame:
    """Read a Glue table and normalize SQL Server/DMS column names to snake_case."""
    # Bronze is a plain Parquet table (DMS + crawler), so read it through the session
    # catalog that --enable-glue-datacatalog points at Glue, not the Iceberg glue_catalog.
    df = spark.table(f"{BRONZE_DB}.{table}")
    aliases = {
        "patientid": "patient_id", "patientname": "patient_name",
        "patientnumber": "patient_number", "doctorid": "doctor_id",
        "doctorname": "doctor_name", "licensenumber": "license_number",
        "medicationid": "medication_id", "medicationname": "medication_name",
        "medicationcode": "medication_code", "unitcost": "unit_cost",
        "encounterid": "encounter_id", "encounterreference": "encounter_reference",
        "encountertype": "encounter_type", "serviceunits": "service_units",
        "encounterdate": "encounter_date", "startedat": "started_at",
        "recordedat": "recorded_at", "backupnote": "backup_note",
        "parentencounterid": "parent_encounter_id",
        "prescriptionid": "prescription_id",
        "prescriptionreference": "prescription_reference",
    }
    for old in df.columns:
        compact = old.lower().replace("_", "")
        df = df.withColumnRenamed(old, aliases.get(compact, old.lower()))
    return df


def latest(df: DataFrame, key: str) -> DataFrame:
    """Keep the newest DMS event for each business key."""
    if "op" not in df.columns:
        df = df.withColumn("op", F.lit("I"))
    if "dms_commit_ts" not in df.columns:
        df = df.withColumn("dms_commit_ts", F.current_timestamp())
    window = Window.partitionBy(key).orderBy(
        F.col("dms_commit_ts").cast("timestamp").desc()
    )
    return df.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn")


def clean(table: str, df: DataFrame) -> DataFrame:
    """Apply the AmeriMed Silver schema and deterministic normalization rules."""
    if table == "patients":
        return df.select(
            F.col("patient_id").cast("int"),
            F.initcap(F.trim("patient_name")).alias("patient_name"),
            F.upper(F.trim("patient_number")).alias("patient_number"),
            F.initcap(F.trim("region")).alias("region"), "op")
    if table == "doctors":
        return df.select(
            F.col("doctor_id").cast("int"),
            F.initcap(F.trim("doctor_name")).alias("doctor_name"),
            F.upper(F.trim("license_number")).alias("license_number"),
            F.initcap(F.trim("specialty")).alias("specialty"), "op")
    if table == "medications":
        return df.select(
            F.col("medication_id").cast("int"),
            F.trim("medication_name").alias("medication_name"),
            F.upper(F.trim("medication_code")).alias("medication_code"),
            F.col("unit_cost").cast("decimal(12,2)"), "op")
    if table == "encounters":
        return (df.select(
            F.col("encounter_id").cast("int"), F.col("patient_id").cast("int"),
            F.trim("encounter_reference").alias("encounter_reference"),
            F.upper(F.trim("encounter_type")).alias("encounter_type"),
            F.initcap(F.lower(F.trim("status"))).alias("status"),
            F.col("charge").cast("decimal(12,2)"),
            F.col("service_units").cast("int"),
            F.to_date("encounter_date").alias("encounter_date"),
            F.col("started_at").cast("timestamp"),
            F.col("recorded_at").cast("timestamp"),
            F.trim("note").alias("note"), F.trim("backup_note").alias("backup_note"),
            F.col("parent_encounter_id").cast("int"), F.col("doctor_id").cast("int"), "op")
            .withColumn("encounter_month", F.date_format("encounter_date", "yyyy-MM")))
    return df.select(
        F.col("prescription_id").cast("int"), F.col("encounter_id").cast("int"),
        F.col("medication_id").cast("int"),
        F.upper(F.trim("prescription_reference")).alias("prescription_reference"),
        F.col("quantity").cast("int"), "op")


def quality(table: str):
    rules = {
        "patients": F.col("patient_id").isNotNull() & (F.length("patient_name") > 0),
        "doctors": F.col("doctor_id").isNotNull() & (F.length("doctor_name") > 0),
        "medications": F.col("medication_id").isNotNull() & (F.col("unit_cost") >= 0),
        "encounters": (
            F.col("encounter_id").isNotNull()
            & F.col("patient_id").isNotNull()
            & F.col("doctor_id").isNotNull()
            & (F.col("service_units") > 0)
            & F.col("encounter_type").isin("A", "B", "C")
            & F.col("status").isin("Open", "Closed", "Pending")
        ),
        "prescriptions": (
            F.col("prescription_id").isNotNull()
            & F.col("encounter_id").isNotNull()
            & F.col("medication_id").isNotNull()
            & (F.col("quantity") > 0)
        ),
    }
    return rules[table]


def create_or_merge(table: str, changes: DataFrame, key: str, partition=None):
    identifier = f"glue_catalog.{SILVER_DB}.{table}"
    deletes = changes.filter(F.col("op") == "D").select(key, "op")
    upserts = changes.filter(F.col("op") != "D")
    rejected = (upserts.filter(~quality(table))
                .withColumn("reject_reason", F.lit("AmeriMed Silver quality rule failed"))
                .withColumn("run_id", F.lit(RUN_ID)))
    accepted = upserts.filter(quality(table))

    if not rejected.isEmpty():
        rejected.write.mode("append").parquet(
            f"s3://{LAKE_BUCKET}/silver/_quarantine/healthcare-amerimed/{table}/"
        )

    data_columns = [column for column in accepted.columns if column != "op"]
    if not spark.catalog.tableExists(identifier):
        writer = (accepted.drop("op").writeTo(identifier).using("iceberg")
                  .tableProperty("format-version", "2")
                  .tableProperty("write.parquet.compression-codec", "zstd"))
        if partition:
            writer = writer.partitionedBy(partition)
        writer.create()
    else:
        merge_source = accepted.unionByName(
            deletes.select(*[F.col(c) if c in deletes.columns else F.lit(None).alias(c)
                             for c in accepted.columns]), allowMissingColumns=True
        )
        merge_source.createOrReplaceTempView(f"{table}_changes")
        updates = ", ".join(f"t.{c}=s.{c}" for c in data_columns if c != key)
        cols = ", ".join(data_columns)
        vals = ", ".join(f"s.{c}" for c in data_columns)
        spark.sql(f"""
            MERGE INTO {identifier} t USING {table}_changes s ON t.{key}=s.{key}
            WHEN MATCHED AND s.op='D' THEN DELETE
            WHEN MATCHED AND s.op<>'D' THEN UPDATE SET {updates}
            WHEN NOT MATCHED AND s.op<>'D' THEN INSERT ({cols}) VALUES ({vals})
        """)
    print(f"{identifier}: accepted={accepted.count()}, rejected={rejected.count()}, deletes={deletes.count()}")


for table, config in TABLES.items():
    current = clean(table, latest(bronze(table), config["key"]))
    create_or_merge(table, current, config["key"], config.get("partition"))

job.commit()

