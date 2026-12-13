"""Run repeatable Athena reconciliation checks on AmeriMed Silver and return a release decision.

Mandatory checks must return true. Informational values are reported for the
run record but do not decide PASS or FAIL.
"""

import argparse
import json
import time

import boto3

# (Silver table, Silver key, Bronze key). Bronze keeps the lower-cased SQL Server names.
TABLES = [
    ("patients", "patient_id", "patientid"),
    ("doctors", "doctor_id", "doctorid"),
    ("medications", "medication_id", "medicationid"),
    ("encounters", "encounter_id", "encounterid"),
    ("prescriptions", "prescription_id", "prescriptionid"),
]

# Bronze latest state: newest DMS event per key, deleted keys removed.
BRONZE_CURRENT = """(
  SELECT * FROM (
    SELECT b.*, row_number() OVER (PARTITION BY {key} ORDER BY dms_commit_ts DESC) AS rn
    FROM bronze_db.{table} b
  ) WHERE rn = 1 AND op <> 'D'
)"""

# (child table, child column, parent table, parent column)
FOREIGN_KEYS = [
    ("encounters", "patient_id", "patients", "patient_id"),
    ("encounters", "doctor_id", "doctors", "doctor_id"),
    ("prescriptions", "encounter_id", "encounters", "encounter_id"),
    ("prescriptions", "medication_id", "medications", "medication_id"),
]


def execute(athena, sql, database, output):
    query_id = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": database},
        ResultConfiguration={"OutputLocation": output},
    )["QueryExecutionId"]
    while True:
        execution = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
        state = execution["Status"]["State"]
        if state in {"SUCCEEDED", "FAILED", "CANCELLED"}:
            break
        time.sleep(1)
    if state != "SUCCEEDED":
        raise RuntimeError(execution["Status"].get("StateChangeReason", state))
    rows = athena.get_query_results(QueryExecutionId=query_id)["ResultSet"]["Rows"]
    return [[cell.get("VarCharValue") for cell in row["Data"]] for row in rows[1:]]


def mandatory_checks():
    checks = {}
    for table, key, bronze_key in TABLES:
        checks[f"{table}_unique_key"] = (
            f"SELECT count(*) = count(DISTINCT {key}) FROM silver_db.{table}")
        checks[f"{table}_no_null_key"] = (
            f"SELECT count(*) = 0 FROM silver_db.{table} WHERE {key} IS NULL")
        checks[f"{table}_count_matches_bronze"] = (
            f"SELECT (SELECT count(*) FROM silver_db.{table}) = "
            f"(SELECT count(*) FROM {BRONZE_CURRENT.format(table=table, key=bronze_key)})")

    for child, column, parent, parent_column in FOREIGN_KEYS:
        checks[f"{child}_{column}_has_parent"] = (
            f"SELECT count(*) = 0 FROM silver_db.{child} c "
            f"LEFT JOIN silver_db.{parent} p ON p.{parent_column} = c.{column} "
            f"WHERE p.{parent_column} IS NULL")

    checks["encounters_follow_rules"] = (
        "SELECT count(*) = 0 FROM silver_db.encounters "
        "WHERE encounter_type NOT IN ('A', 'B', 'C') "
        "OR status NOT IN ('Open', 'Closed', 'Pending') "
        "OR service_units <= 0 OR charge < 0")
    checks["prescriptions_valid_quantity"] = (
        "SELECT count(*) = 0 FROM silver_db.prescriptions WHERE quantity <= 0")
    # Aggregate check: changing one Silver charge makes this FAIL.
    checks["encounter_charges_match_bronze"] = (
        "SELECT coalesce((SELECT sum(charge) FROM silver_db.encounters), 0) = "
        f"coalesce((SELECT sum(charge) FROM {BRONZE_CURRENT.format(table='encounters', key='encounterid')}), 0)")
    return checks


INFORMATIONAL = {
    "silver_encounters_count": "SELECT count(*) FROM silver_db.encounters",
    "known_encounter_charges": "SELECT sum(charge) FROM silver_db.encounters",
    "encounters_without_prescriptions": (
        "SELECT count(*) FROM silver_db.encounters e "
        "LEFT JOIN silver_db.prescriptions p ON p.encounter_id = e.encounter_id "
        "WHERE p.prescription_id IS NULL"),
}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--athena-output", required=True)
    parser.add_argument("--region", default="us-east-1")
    args = parser.parse_args()
    athena = boto3.client("athena", region_name=args.region)

    def run(sql):
        return execute(athena, sql, "silver_db", args.athena_output)[0][0]

    checks = {name: run(sql) for name, sql in mandatory_checks().items()}
    info = {name: run(sql) for name, sql in INFORMATIONAL.items()}

    failed = [name for name, value in checks.items() if str(value).lower() != "true"]
    decision = "FAIL" if failed else "PASS"
    print(json.dumps({"decision": decision, "failed": failed,
                      "checks": checks, "informational": info}, indent=2))
    raise SystemExit(0 if decision == "PASS" else 2)


if __name__ == "__main__":
    main()
