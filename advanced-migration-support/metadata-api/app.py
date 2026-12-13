"""Read-only operational API for Glue, Lake Formation and EMR Serverless."""

import os

import boto3
from fastapi import FastAPI, HTTPException


REGION = os.getenv("AWS_REGION", "us-east-1")
glue = boto3.client("glue", region_name=REGION)
lakeformation = boto3.client("lakeformation", region_name=REGION)
emr = boto3.client("emr-serverless", region_name=REGION)
app = FastAPI(title="Tinitiate Data Lake Operations API", version="1.0.0")


@app.get("/health")
def health():
    return {"status": "ok", "region": REGION}


@app.get("/catalog/databases")
def databases():
    paginator = glue.get_paginator("get_databases")
    return {"databases": [db["Name"] for page in paginator.paginate() for db in page["DatabaseList"]]}


@app.get("/catalog/{database}/tables")
def tables(database: str):
    try:
        paginator = glue.get_paginator("get_tables")
        items = []
        for page in paginator.paginate(DatabaseName=database):
            items.extend({
                "name": table["Name"],
                "type": table.get("TableType"),
                "location": table.get("StorageDescriptor", {}).get("Location"),
                "parameters": table.get("Parameters", {}),
            } for table in page["TableList"])
        return {"database": database, "tables": items}
    except glue.exceptions.EntityNotFoundException as exc:
        raise HTTPException(status_code=404, detail="Database not found") from exc


@app.get("/catalog/{database}/{table}/schema")
def schema(database: str, table: str):
    try:
        item = glue.get_table(DatabaseName=database, Name=table)["Table"]
        descriptor = item.get("StorageDescriptor", {})
        return {
            "database": database,
            "table": table,
            "columns": descriptor.get("Columns", []),
            "partitions": item.get("PartitionKeys", []),
            "location": descriptor.get("Location"),
            "parameters": item.get("Parameters", {}),
        }
    except glue.exceptions.EntityNotFoundException as exc:
        raise HTTPException(status_code=404, detail="Table not found") from exc


@app.get("/permissions/{principal:path}")
def permissions(principal: str):
    paginator = lakeformation.get_paginator("list_permissions")
    grants = []
    for page in paginator.paginate(Principal={"DataLakePrincipalIdentifier": principal}):
        grants.extend(page.get("PrincipalResourcePermissions", []))
    return {"principal": principal, "grants": grants}


@app.get("/jobs/{application_id}/{job_run_id}")
def job(application_id: str, job_run_id: str):
    try:
        run = emr.get_job_run(applicationId=application_id, jobRunId=job_run_id)["jobRun"]
        return {
            "id": run["id"], "state": run["state"],
            "state_details": run.get("stateDetails"),
            "created_at": run.get("createdAt"), "updated_at": run.get("updatedAt"),
            "execution_role": run.get("executionRole"),
        }
    except emr.exceptions.ResourceNotFoundException as exc:
        raise HTTPException(status_code=404, detail="Application or job run not found") from exc

