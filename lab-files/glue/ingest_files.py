import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "LAKE_BUCKET"])
glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)
bucket = args["LAKE_BUCKET"]

df = (spark.read.option("header", "true")
      .csv(f"s3://{bucket}/landing/encounter_types/")
      .withColumn("ingest_ts", F.current_timestamp())
      .withColumn("source_file", F.input_file_name()))

df.write.mode("overwrite").parquet(f"s3://{bucket}/bronze/files/encounter_types/")
print(f"rows written: {df.count()}")
job.commit()
