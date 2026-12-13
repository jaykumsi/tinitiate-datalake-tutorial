"""Configuration-driven Bronze CDC to Silver Iceberg processing on EMR Serverless.

Every table is described in config/migration_manifest.json: source and target,
primary key, CDC ordering column, partitioning, a Spark SQL expression for each
Silver column and the quality rules. This job contains no table-specific code.
"""

import argparse
import json
from functools import reduce

import boto3
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--lake-bucket", required=True)
    parser.add_argument("--since-timestamp", default=None,
                        help="Exclusive CDC watermark in ISO-8601 form; omit for initial load")
    return parser.parse_args()


def read_json(uri):
    if uri.startswith("s3://"):
        bucket, key = uri[5:].split("/", 1)
        body = boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read()
        return json.loads(body)
    with open(uri, encoding="utf-8") as handle:
        return json.load(handle)


def clean(bronze, config):
    """Rename, cast and clean Bronze columns with the manifest's expressions.

    The CDC operation and ordering columns are carried through as `op` and `_seq`.
    """
    columns = [F.expr(expression).alias(name) for name, expression in config["columns"].items()]
    return bronze.select(
        *columns,
        F.upper(F.trim(F.col(config["operation_column"]))).alias("op"),
        F.col(config["sequence_column"]).cast("timestamp").alias("_seq"),
    )


def latest_cdc(df, config):
    """Keep the newest event per primary key; a delete stays as an `op = 'D'` row."""
    window = Window.partitionBy(*config["primary_key"]).orderBy(F.col("_seq").desc())
    return df.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn", "_seq")


def valid_expression(rules):
    """All rules must be true. NULL counts as a failure, so no row escapes both branches."""
    combined = reduce(lambda left, right: left & right, (F.expr(rule) for rule in rules))
    return F.coalesce(combined, F.lit(False))


def merge_table(spark, changes, config, lake_bucket, run_id):
    target = f"glue_catalog.{config['target']}"
    table_name = config["target"].split(".")[-1]
    keys = config["primary_key"]

    # Deletes need only the key, so quality rules apply to inserts and updates.
    valid = valid_expression(config.get("quality_rules", ["true"])) | (F.col("op") == "D")
    rejected = (changes.filter(~valid)
                .withColumn("reject_reason", F.lit("manifest quality rule failed"))
                .withColumn("run_id", F.lit(run_id)))
    accepted = changes.filter(valid)

    rejected_count = rejected.count()
    if rejected_count:
        rejected.write.mode("append").parquet(
            f"s3://{lake_bucket}/silver/_quarantine/{table_name}/"
        )

    data_columns = list(config["columns"])
    if not spark.catalog.tableExists(target):
        # Normally foundation Lab 7 created the table; create it here only if it is missing.
        writer = (accepted.filter(F.col("op") != "D").select(*data_columns)
                  .writeTo(target).using("iceberg")
                  .tableProperty("format-version", "2")
                  .tableProperty("write.parquet.compression-codec", "zstd"))
        if config.get("partition_columns"):
            writer = writer.partitionedBy(*config["partition_columns"])
        writer.create()
    else:
        view = f"changes_{table_name}"
        accepted.createOrReplaceTempView(view)
        join = " AND ".join(f"t.{key} = s.{key}" for key in keys)
        updates = ", ".join(f"t.{column} = s.{column}" for column in data_columns if column not in keys)
        insert_columns = ", ".join(data_columns)
        insert_values = ", ".join(f"s.{column}" for column in data_columns)
        spark.sql(f"""
            MERGE INTO {target} t
            USING {view} s
            ON {join}
            WHEN MATCHED AND s.op = 'D' THEN DELETE
            WHEN MATCHED AND s.op <> 'D' THEN UPDATE SET {updates}
            WHEN NOT MATCHED AND s.op <> 'D'
              THEN INSERT ({insert_columns}) VALUES ({insert_values})
        """)

    counts = {row["op"]: row["count"] for row in accepted.groupBy("op").count().collect()}
    return counts, rejected_count


def main():
    args = parse_args()
    manifest = read_json(args.manifest)
    # Hive support makes the session catalog use EMR Serverless's default metastore,
    # the Glue Data Catalog, so plain names such as bronze_db.encounters resolve.
    spark = (SparkSession.builder.appName(f"migration-{args.run_id}")
             .enableHiveSupport().getOrCreate())

    # List order matters: masters before the transactions that reference them.
    for config in manifest["tables"]:
        # Bronze is a plain Parquet table registered by the crawler, so it is read through
        # the session catalog (Glue Data Catalog as metastore), not the Iceberg glue_catalog.
        bronze = spark.table(config["source"])
        if args.since_timestamp:
            bronze = bronze.filter(
                F.col(config["sequence_column"]).cast("timestamp")
                > F.to_timestamp(F.lit(args.since_timestamp))
            )
        changes = latest_cdc(clean(bronze, config), config)
        counts, rejected = merge_table(spark, changes, config, args.lake_bucket, args.run_id)
        print(json.dumps({
            "run_id": args.run_id,
            "source": config["source"],
            "target": config["target"],
            "inserts_or_updates": counts.get("I", 0) + counts.get("U", 0),
            "deletes": counts.get("D", 0),
            "rejected": rejected,
        }))

    spark.stop()


if __name__ == "__main__":
    main()
