#!/usr/bin/env python3
"""Run an Athena SQL file one statement at a time and print each result.

Usage (CloudShell):
    python3 run_athena.py sql/02_silver_iceberg_ddl.sql

Environment:
    LAKE_BUCKET       required; replaces ${LAKE_BUCKET} in the SQL
    ATHENA_BUCKET     optional; results go to s3://$ATHENA_BUCKET/results/
    ATHENA_WORKGROUP  optional; default "primary"
    AWS_REGION        optional; the region of the lake

Rules for the SQL files: statements end with ';', comment lines start with
'--', and no ';' appears inside a string literal.
"""

import os
import sys
import time

import boto3


def statements(path: str) -> list[str]:
    with open(path, encoding="utf-8") as handle:
        text = handle.read()
    text = text.replace("${LAKE_BUCKET}", os.environ["LAKE_BUCKET"])
    lines = [line for line in text.splitlines() if not line.strip().startswith("--")]
    return [part.strip() for part in "\n".join(lines).split(";") if part.strip()]


def run(athena, sql: str) -> None:
    request = {"QueryString": sql,
               "WorkGroup": os.environ.get("ATHENA_WORKGROUP", "primary")}
    if os.environ.get("ATHENA_BUCKET"):
        request["ResultConfiguration"] = {
            "OutputLocation": f"s3://{os.environ['ATHENA_BUCKET']}/results/"}
    query_id = athena.start_query_execution(**request)["QueryExecutionId"]

    while True:
        execution = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
        state = execution["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)

    if state != "SUCCEEDED":
        reason = execution["Status"].get("StateChangeReason", "")
        sys.exit(f"  {state}: {reason}")

    stats = execution.get("Statistics", {})
    print(f"  OK  {stats.get('TotalExecutionTimeInMillis', 0)} ms, "
          f"{stats.get('DataScannedInBytes', 0)} bytes scanned")

    if execution.get("StatementType") == "DDL" and not sql.upper().startswith("SHOW"):
        return
    rows = []
    for page in athena.get_paginator("get_query_results").paginate(QueryExecutionId=query_id):
        rows += [[col.get("VarCharValue", "NULL") for col in row["Data"]]
                 for row in page["ResultSet"]["Rows"]]
        if len(rows) > 200:
            break
    if not rows:
        return
    widths = [min(60, max(len(row[i]) for row in rows if i < len(row)))
              for i in range(len(rows[0]))]
    for number, row in enumerate(rows):
        print("  " + " | ".join(value[:60].ljust(width) for value, width in zip(row, widths)))
        if number == 0 and execution.get("StatementType") == "DML":
            print("  " + "-+-".join("-" * width for width in widths))


def main() -> None:
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    athena = boto3.client("athena")
    for number, sql in enumerate(statements(sys.argv[1]), start=1):
        print(f"\n[{number}] {sql.splitlines()[0][:100]}")
        run(athena, sql)


if __name__ == "__main__":
    main()
