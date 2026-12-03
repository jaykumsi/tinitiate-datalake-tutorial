# Building a Governed Data Lake on AWS
### Instructor-led, hands-on tutorial: On-Prem → Bronze → Silver → Gold with DMS, Glue, Athena and Lake Formation

---

## 0. About this tutorial

### What you will build

A working **medallion data lake** on Amazon S3 that:

1. Pulls data from an "on-prem" PostgreSQL database with **AWS DMS** (full load + ongoing change data capture).
2. Pulls a reference file (CSV) with an **AWS Glue** ingest job.
3. Lands everything raw in **Bronze**, where analysts can explore it with **Amazon Athena** before it is transformed.
4. Cleans and de-duplicates the data into **Silver** with a Glue ETL job.
5. Builds business-ready facts, dimensions and aggregates in **Gold** with a second Glue ETL job.
6. Protects all of it with **AWS Lake Formation**: registered locations, database and table grants, hidden PII columns, LF-Tags and row filters.
7. Runs end to end as a **Glue Workflow**.

### Architecture

```mermaid
flowchart LR
    subgraph SRC["On-Prem Sources (simulated)"]
        direction TB
        PG[("PostgreSQL<br/>salesdb")]
        CSV["state_region.csv"]
    end

    subgraph ING["Ingestion"]
        direction TB
        DMS["AWS DMS<br/>Full Load + CDC"]
        GLI["Glue Job<br/>dl-ingest-files"]
    end

    subgraph LAKE["S3 Data Lake"]
        direction LR
        BRZ[("🥉 Bronze<br/>raw, as-is")]
        SLV[("🥈 Silver<br/>clean, latest state")]
        GLD[("🥇 Gold<br/>facts, dims, aggregates")]
    end

    ATH["🔍 Athena<br/>explore raw data"]
    CAT["Glue Data Catalog"]
    LF["🔐 Lake Formation<br/>grants, LF-Tags,<br/>column & row security"]
    BI["Athena / QuickSight<br/>business users"]

    PG --> DMS --> BRZ
    CSV --> GLI --> BRZ
    BRZ -->|"Glue ETL<br/>bronze_to_silver"| SLV
    SLV -->|"Glue ETL<br/>silver_to_gold"| GLD
    BRZ ==> ATH
    GLD --> BI
    BRZ -.-> CAT
    SLV -.-> CAT
    GLD -.-> CAT
    LF -.governs.-> CAT
    LF -.governs.-> ATH
    LF -.governs.-> BI

    classDef bronze fill:#cd7f32,stroke:#7a4a1a,color:#fff
    classDef silver fill:#c0c0c0,stroke:#666,color:#000
    classDef gold fill:#ffd700,stroke:#b8860b,color:#000
    classDef gov fill:#e1bee7,stroke:#4a148c,color:#000
    classDef ath fill:#c8e6c9,stroke:#1b5e20,color:#000
    class BRZ bronze
    class SLV silver
    class GLD gold
    class LF,CAT gov
    class ATH,BI ath
```

### Learning objectives

By the end, students can:

- Explain the medallion (Bronze / Silver / Gold) pattern and what belongs in each layer.
- Replicate a relational database to S3 with DMS, including CDC.
- Catalog raw data with a Glue crawler and query it with Athena.
- Write Glue PySpark jobs that de-duplicate CDC data, clean it and build a star schema.
- Explain why Lake Formation replaces S3 bucket policies for data access, and set it up.
- Hide PII columns, filter rows and grant access by tag instead of by table.

### Suggested agenda (one full day)

| Module | Topic | Time |
|---|---|---|
| 1 | Concepts: data lake, medallion, Lake Formation | 30 min |
| Lab 1 | Environment: buckets, IAM roles | 30 min |
| Lab 2 | Lake Formation foundation | 30 min |
| Lab 3 | Simulated on-prem source (RDS PostgreSQL) | 30 min |
| Lab 4 | Ingest to Bronze: DMS + Glue file ingest | 60 min |
| Lab 5 | Catalog Bronze with a crawler | 20 min |
| Lab 6 | Explore Bronze with Athena (PII hidden) | 40 min |
| Lab 7 | Bronze → Silver Glue ETL | 50 min |
| Lab 8 | Silver → Gold Glue ETL | 40 min |
| Lab 9 | LF-Tags and row-level security | 40 min |
| Lab 10 | CDC end-to-end + Glue Workflow | 30 min |
| Lab 11 | Cleanup | 10 min |

### Prerequisites

- An AWS account where you are an administrator (a sandbox or training account, **not production**: Lab 2 changes account-wide Lake Formation settings).
- AWS CloudShell (recommended) or a terminal with AWS CLI v2.
- Basic SQL and basic Python.

### Cost note

RDS `db.t3.micro`, a DMS `dms.t3.medium` instance and a few short Glue runs. Expect a few dollars for the day **if you complete Lab 11 (cleanup)**. DMS and RDS bill by the hour while running.

---

## Module 1: Concepts (instructor talk track)

**Data lake**: one S3 store for all data, in open formats (Parquet), with the schema kept separately in a catalog. Compute (Glue, Athena, EMR, Redshift Spectrum) is separate from storage.

**Medallion layers**

| Layer | Contents | Who uses it | Rule of thumb |
|---|---|---|---|
| Bronze | Exact copy of the source, plus load metadata (`op`, `dms_commit_ts`, `ingest_ts`) | Data engineers, analysts doing profiling | Never edit; append only; can always replay from here |
| Silver | Cleaned, typed, de-duplicated, latest state per key; bad rows quarantined | Data engineers, data scientists | One table per business entity |
| Gold | Facts, dimensions, aggregates shaped for questions | Analysts, BI, executives | Built for reading, not for storing history |

**Why Lake Formation?** Without it, access is controlled by IAM + S3 bucket policies, which only understand *files*. You cannot say "this analyst can read the `customers` table but not the `email` column" with an S3 policy. Lake Formation adds a permission layer on the **catalog** (databases, tables, columns, rows). When an engine like Athena runs a query, Lake Formation checks the grant and hands the engine short-lived credentials to read only the allowed data. Users then need **no S3 permissions at all** on the lake.

Key Lake Formation terms:

| Term | Meaning |
|---|---|
| Data lake administrator | The principal that can grant anything in Lake Formation |
| Registered location | An S3 path Lake Formation manages access to |
| Data location permission | Permission to create tables that point at a registered path |
| `IAMAllowedPrincipals` | Legacy compatibility group that lets plain IAM policies keep working. We switch it off so Lake Formation is in charge |
| LF-Tag | A key/value label on databases, tables and columns; grants can target tags instead of names |
| Data cells filter | A saved row filter and/or column list on a table |

---

## Lab 1: Environment setup

Open **AWS CloudShell** in the region you will use for the whole day (examples use `us-east-1`).

### 1.1 Variables

Run this at the start of **every** CloudShell session (CloudShell forgets variables when it restarts).

```bash
export AWS_REGION=us-east-1
export ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
export PREFIX=tini-dl                      # change if you share an account
export LAKE_BUCKET=${PREFIX}-lake-${ACCOUNT_ID}
export ATHENA_BUCKET=${PREFIX}-athena-${ACCOUNT_ID}
export GLUE_ROLE=${PREFIX}-glue-role
export DMS_S3_ROLE=${PREFIX}-dms-s3-role
echo $LAKE_BUCKET $ATHENA_BUCKET
```

### 1.2 Buckets and folder layout

```bash
aws s3 mb s3://$LAKE_BUCKET
aws s3 mb s3://$ATHENA_BUCKET

aws s3api put-public-access-block --bucket $LAKE_BUCKET \
  --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
```

Layout we will use:

```
s3://<LAKE_BUCKET>/
├── landing/        files dropped by source systems (CSV)
├── bronze/
│   ├── dms/        written by DMS  (bronze/dms/public/<table>/)
│   └── files/      written by the Glue ingest job
├── silver/
├── gold/
└── scripts/        Glue job scripts
```

### 1.3 IAM role for Glue (jobs and crawlers)

```bash
cat > glue-trust.json <<'EOF'
{"Version":"2012-10-17","Statement":[{"Effect":"Allow",
 "Principal":{"Service":"glue.amazonaws.com"},"Action":"sts:AssumeRole"}]}
EOF

aws iam create-role --role-name $GLUE_ROLE --assume-role-policy-document file://glue-trust.json
aws iam attach-role-policy --role-name $GLUE_ROLE \
  --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole

cat > glue-inline.json <<EOF
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject","s3:ListBucket"],
  "Resource":["arn:aws:s3:::${LAKE_BUCKET}","arn:aws:s3:::${LAKE_BUCKET}/*"]},
 {"Effect":"Allow","Action":["lakeformation:GetDataAccess"],"Resource":"*"}]}
EOF
aws iam put-role-policy --role-name $GLUE_ROLE --policy-name lake-access \
  --policy-document file://glue-inline.json

export GLUE_ROLE_ARN=arn:aws:iam::${ACCOUNT_ID}:role/${GLUE_ROLE}
```

> **Teaching point:** the Glue role has IAM permission to touch S3, *and* it will need Lake Formation grants (Lab 2). Both checks must pass. Lake Formation never grants more than IAM allows; it narrows access.

### 1.4 IAM roles for DMS

DMS needs a role it uses to write to S3, plus a role with the **exact name** `dms-vpc-role` to manage networking. Skip the `dms-vpc-role` commands if the role already exists in the account.

```bash
cat > dms-trust.json <<'EOF'
{"Version":"2012-10-17","Statement":[{"Effect":"Allow",
 "Principal":{"Service":"dms.amazonaws.com"},"Action":"sts:AssumeRole"}]}
EOF

aws iam create-role --role-name dms-vpc-role --assume-role-policy-document file://dms-trust.json
aws iam attach-role-policy --role-name dms-vpc-role \
  --policy-arn arn:aws:iam::aws:policy/service-role/AmazonDMSVPCManagementRole

aws iam create-role --role-name $DMS_S3_ROLE --assume-role-policy-document file://dms-trust.json
cat > dms-s3.json <<EOF
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":["s3:PutObject","s3:DeleteObject","s3:PutObjectTagging"],
  "Resource":"arn:aws:s3:::${LAKE_BUCKET}/bronze/dms/*"},
 {"Effect":"Allow","Action":["s3:ListBucket"],"Resource":"arn:aws:s3:::${LAKE_BUCKET}"}]}
EOF
aws iam put-role-policy --role-name $DMS_S3_ROLE --policy-name bronze-write \
  --policy-document file://dms-s3.json

export DMS_S3_ROLE_ARN=arn:aws:iam::${ACCOUNT_ID}:role/${DMS_S3_ROLE}
```

### 1.5 An analyst user (for Labs 6 and 9)

```bash
aws iam create-user --user-name dl-analyst
aws iam create-login-profile --user-name dl-analyst \
  --password 'ChangeMe-Analyst-2026!' --password-reset-required

cat > analyst.json <<EOF
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":["athena:StartQueryExecution","athena:GetQueryExecution",
   "athena:GetQueryResults","athena:StopQueryExecution","athena:GetWorkGroup",
   "athena:ListWorkGroups","athena:ListQueryExecutions","athena:ListDataCatalogs",
   "athena:ListDatabases","athena:ListTableMetadata","athena:GetTableMetadata",
   "athena:GetDatabase","athena:GetDataCatalog"],"Resource":"*"},
 {"Effect":"Allow","Action":["glue:GetDatabase","glue:GetDatabases","glue:GetTable",
   "glue:GetTables","glue:GetPartition","glue:GetPartitions","glue:BatchGetPartition"],
  "Resource":"*"},
 {"Effect":"Allow","Action":["lakeformation:GetDataAccess"],"Resource":"*"},
 {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:ListBucket","s3:GetBucketLocation"],
  "Resource":["arn:aws:s3:::${ATHENA_BUCKET}","arn:aws:s3:::${ATHENA_BUCKET}/*"]}]}
EOF
aws iam put-user-policy --user-name dl-analyst --policy-name athena-analyst \
  --policy-document file://analyst.json

export ANALYST_ARN=arn:aws:iam::${ACCOUNT_ID}:user/dl-analyst
```

> **Teaching point:** look closely at the analyst policy. It has **no S3 access to the lake bucket**, only to the Athena results bucket. Every byte the analyst reads from the lake will come through Lake Formation.

### 1.6 Athena workgroup

```bash
cat > wg.json <<EOF
{"ResultConfiguration":{"OutputLocation":"s3://${ATHENA_BUCKET}/results/"},
 "EnforceWorkGroupConfiguration":true}
EOF
aws athena create-work-group --name dl-analysts --configuration file://wg.json
```

✅ **Checkpoint:** `aws s3 ls` shows both buckets; `aws iam get-role --role-name $GLUE_ROLE` succeeds.

---

## Lab 2: Lake Formation foundation

> ⚠️ Run this lab **before** creating any databases. The settings below only apply to databases and tables created afterwards.

### 2.1 Make yourself the data lake administrator and switch off IAM-only mode

Find **your** principal ARN:

```bash
aws sts get-caller-identity --query Arn --output text
```

- If it looks like `arn:aws:iam::<acct>:user/<name>`, use it as is.
- If it looks like `arn:aws:sts::<acct>:assumed-role/<RoleName>/<session>`, convert it to the **role** ARN: `arn:aws:iam::<acct>:role/<RoleName>` (for SSO roles, include the path, e.g. `role/aws-reserved/sso.amazonaws.com/<RoleName>`).

```bash
export ADMIN_ARN=<your user or role ARN>

cat > lf-settings.json <<EOF
{"DataLakeAdmins":[{"DataLakePrincipalIdentifier":"${ADMIN_ARN}"}],
 "CreateDatabaseDefaultPermissions":[],
 "CreateTableDefaultPermissions":[]}
EOF
aws lakeformation put-data-lake-settings --data-lake-settings file://lf-settings.json
```

Console equivalent: **Lake Formation → Administration → Administrative roles and tasks → Add administrator**, then **Data Catalog settings → untick both "Use only IAM access control…" boxes**.

> **Teaching point:** emptying the two default-permission lists removes `IAMAllowedPrincipals` from new databases and tables. From now on, a principal sees a table only if Lake Formation says so.

### 2.2 Register the lake locations

```bash
for layer in bronze silver gold; do
  aws lakeformation register-resource \
    --resource-arn arn:aws:s3:::${LAKE_BUCKET}/${layer} \
    --use-service-linked-role
done
aws lakeformation list-resources --query 'ResourceInfoList[].ResourceArn'
```

### 2.3 Create one database per layer

```bash
for layer in bronze silver gold; do
  aws glue create-database --database-input \
    "{\"Name\":\"${layer}_db\",\"LocationUri\":\"s3://${LAKE_BUCKET}/${layer}/\"}"
done
```

### 2.4 Grant the Glue role what it needs

```bash
for layer in bronze silver gold; do
  # create tables that point at this layer's S3 path
  aws lakeformation grant-permissions \
    --principal DataLakePrincipalIdentifier=$GLUE_ROLE_ARN \
    --permissions DATA_LOCATION_ACCESS \
    --resource "{\"DataLocation\":{\"ResourceArn\":\"arn:aws:s3:::${LAKE_BUCKET}/${layer}\"}}"

  # create / alter tables in the database
  aws lakeformation grant-permissions \
    --principal DataLakePrincipalIdentifier=$GLUE_ROLE_ARN \
    --permissions ALL \
    --resource "{\"Database\":{\"Name\":\"${layer}_db\"}}"

  # read / write every table in the database (current and future)
  aws lakeformation grant-permissions \
    --principal DataLakePrincipalIdentifier=$GLUE_ROLE_ARN \
    --permissions ALL \
    --resource "{\"Table\":{\"DatabaseName\":\"${layer}_db\",\"TableWildcard\":{}}}"
done
```

### 2.5 Let yourself query the tables

Being a data lake administrator lets you *grant* anything, but it does not let you *read* tables that another principal (the Glue role) creates. Grant yourself read access so you can check each lab's output in Athena:

```bash
for layer in bronze silver gold; do
  aws lakeformation grant-permissions \
    --principal DataLakePrincipalIdentifier=$ADMIN_ARN \
    --permissions SELECT DESCRIBE \
    --resource "{\"Table\":{\"DatabaseName\":\"${layer}_db\",\"TableWildcard\":{}}}"
done
```

✅ **Checkpoint:** **Lake Formation → Data permissions** lists the Glue role on all three databases. **Data lake locations** lists three paths.

---

## Lab 3: Simulated on-prem source (RDS PostgreSQL)

In real projects the source is in your data center and DMS reaches it over **VPN or Direct Connect**. In class we use an RDS PostgreSQL instance as a stand-in; DMS treats it the same way.

### 3.1 Parameter group with logical replication (needed for CDC)

```bash
aws rds create-db-parameter-group --db-parameter-group-name ${PREFIX}-pg16-cdc \
  --db-parameter-group-family postgres16 --description "logical replication for DMS CDC"
aws rds modify-db-parameter-group --db-parameter-group-name ${PREFIX}-pg16-cdc \
  --parameters "ParameterName=rds.logical_replication,ParameterValue=1,ApplyMethod=pending-reboot"
```

### 3.2 Create the database (console)

**RDS → Create database**:

| Setting | Value |
|---|---|
| Engine | PostgreSQL 16 |
| Template | Free tier / Dev-Test |
| DB identifier | `tini-dl-source` |
| Master username / password | `dl_admin` / choose one and note it |
| Instance | `db.t3.micro`, 20 GB |
| Public access | **Yes** (class only), security group allows port 5432 from **your IP only** |
| Additional configuration → Initial database name | `salesdb` |
| DB parameter group | `tini-dl-pg16-cdc` |

When the status is **Available**, note the **endpoint**.

### 3.3 Load sample data

```bash
sudo dnf install -y postgresql15
export PGHOST=<rds-endpoint> PGUSER=dl_admin PGDATABASE=salesdb PGPASSWORD='<password>'
psql -c "show rds.logical_replication;"     # must say: on
```

Save as `seed.sql` and run `psql -f seed.sql`. The data is **messy on purpose**: mixed case, stray spaces, null phones and a few zero-quantity orders give Bronze exploration and Silver cleaning something to find.

```sql
DROP TABLE IF EXISTS orders, products, customers;

CREATE TABLE customers (
  customer_id int PRIMARY KEY,
  first_name  varchar(50),
  last_name   varchar(50),
  email       varchar(100),
  phone       varchar(20),
  city        varchar(50),
  state       varchar(20),
  created_at  timestamp
);
INSERT INTO customers
SELECT g,
       (ARRAY['john','MARY',' ravi','Ana','li '])[1 + g % 5],
       (ARRAY['smith','Patel','GARCIA','lee','Brown'])[1 + g % 5],
       ' User' || g || '@Example.COM ',
       CASE WHEN g % 7 = 0 THEN NULL
            ELSE '(555) 01' || lpad(g::text, 2, '0') || '-' || lpad((g * 7 % 10000)::text, 4, '0') END,
       (ARRAY['Austin','Dallas','Newark','Chicago','Seattle'])[1 + g % 5],
       (ARRAY['tx','TX ','nj','il','Wa'])[1 + g % 5],
       now() - (g || ' days')::interval
FROM generate_series(1, 50) g;

CREATE TABLE products (
  product_id   int PRIMARY KEY,
  product_name varchar(100),
  category     varchar(50),
  unit_price   numeric(10,2)
);
INSERT INTO products VALUES
 (1,'Laptop Pro 14',' electronics',1299.00), (2,'Wireless Mouse','Electronics ',24.99),
 (3,'Standing Desk','FURNITURE',449.00),       (4,'Office Chair','furniture',289.50),
 (5,'Coffee Beans 1kg','grocery',18.75),       (6,'Green Tea 100ct','Grocery',9.99),
 (7,'Noise-Cancel Headphones','electronics',199.00), (8,'Desk Lamp','Furniture',39.90),
 (9,'Water Bottle','outdoors',14.50),          (10,'Hiking Backpack','OUTDOORS ',89.00);

CREATE TABLE orders (
  order_id    int PRIMARY KEY,
  customer_id int,
  product_id  int,
  quantity    int,
  order_ts    timestamp,
  status      varchar(20)
);
INSERT INTO orders
SELECT g,
       1 + (g * 13) % 50,
       1 + (g * 7) % 10,
       CASE WHEN g % 50 = 0 THEN 0 ELSE 1 + g % 4 END,          -- 10 bad rows (quantity 0)
       now() - ((g % 30) || ' days')::interval - ((g % 24) || ' hours')::interval,
       (ARRAY['Completed','SHIPPED','pending ','completed','Cancelled'])[1 + g % 5]
FROM generate_series(1, 500) g;

SELECT 'customers', count(*) FROM customers UNION ALL
SELECT 'products',  count(*) FROM products  UNION ALL
SELECT 'orders',    count(*) FROM orders;
```

> **Why primary keys?** PostgreSQL CDC needs a key to describe which row an UPDATE or DELETE changed. Tables without one only replicate inserts.

✅ **Checkpoint:** counts are 50, 10, 500.

---

## Lab 4: Ingest to Bronze

### 4A. Database → Bronze with AWS DMS

#### 4A.1 Replication instance (console)

**DMS → Replication instances → Create**:

| Setting | Value |
|---|---|
| Name | `tini-dl-dms` |
| Class | `dms.t3.medium` |
| Engine version | latest default |
| Multi-AZ | Dev or test (single AZ) |
| Storage | 20 GB |
| VPC | same VPC as the RDS instance |
| Publicly accessible | No |

Then edit the **RDS security group** to allow port 5432 from the **DMS replication instance's security group**.

#### 4A.2 Source endpoint (PostgreSQL)

**DMS → Endpoints → Create endpoint → Source**: engine PostgreSQL, server = RDS endpoint, port 5432, database `salesdb`, user `dl_admin`. Click **Run test** against `tini-dl-dms` → must show *successful*.

#### 4A.3 Target endpoint (S3 Bronze)

```bash
cat > s3-target.json <<EOF
{"ServiceAccessRoleArn":"${DMS_S3_ROLE_ARN}",
 "BucketName":"${LAKE_BUCKET}",
 "BucketFolder":"bronze/dms",
 "DataFormat":"parquet",
 "ParquetVersion":"parquet-2-0",
 "ParquetTimestampInMillisecond":true,
 "IncludeOpForFullLoad":true,
 "TimestampColumnName":"dms_commit_ts"}
EOF
aws dms create-endpoint --endpoint-identifier tini-dl-bronze \
  --endpoint-type target --engine-name s3 --s3-settings file://s3-target.json
```

What the settings do:

| Setting | Effect |
|---|---|
| `DataFormat: parquet` | Columnar files, cheap to scan with Athena |
| `IncludeOpForFullLoad` | Adds an `Op` column (`I`, `U`, `D`) to full-load rows too, so every Bronze row has the same shape |
| `TimestampColumnName` | Adds `dms_commit_ts`: when the change happened. Silver uses it to pick the latest version of each row |

Test this endpoint from the console as well.

#### 4A.4 Migration task: full load + CDC

**DMS → Database migration tasks → Create**:

| Setting | Value |
|---|---|
| Identifier | `tini-dl-salesdb-to-bronze` |
| Instance / source / target | `tini-dl-dms` / PostgreSQL source / `tini-dl-bronze` |
| Migration type | **Migrate existing data and replicate ongoing changes** |
| Table mappings → Selection rule | schema `public`, table `%`, action **Include** |
| Start | Automatically on create |

When the task shows **Load complete, replication ongoing**:

```bash
aws s3 ls s3://$LAKE_BUCKET/bronze/dms/public/ --recursive
# bronze/dms/public/customers/LOAD00000001.parquet
# bronze/dms/public/orders/LOAD00000001.parquet
# bronze/dms/public/products/LOAD00000001.parquet
```

Leave the task running; Lab 10 uses it for CDC.

### 4B. File → Bronze with a Glue job

#### 4B.1 Drop the file in landing

```bash
cat > state_region.csv <<'EOF'
state,region
TX,South
nj ,Northeast
IL,Midwest
wa,West
CA,West
NY,Northeast
EOF
aws s3 cp state_region.csv s3://$LAKE_BUCKET/landing/state_region/state_region.csv
```

#### 4B.2 The ingest job

Save as `ingest_files_to_bronze.py`. It copies the file **as is** (no cleaning, which is Silver's job) and only adds load metadata.

```python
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
      .csv(f"s3://{bucket}/landing/state_region/")
      .withColumn("ingest_ts", F.current_timestamp())
      .withColumn("source_file", F.input_file_name()))

df.write.mode("overwrite").parquet(f"s3://{bucket}/bronze/files/state_region/")
print(f"rows written: {df.count()}")
job.commit()
```

```bash
aws s3 cp ingest_files_to_bronze.py s3://$LAKE_BUCKET/scripts/

aws glue create-job --name dl-ingest-files --role $GLUE_ROLE_ARN \
  --glue-version 5.0 --worker-type G.1X --number-of-workers 2 \
  --command Name=glueetl,ScriptLocation=s3://$LAKE_BUCKET/scripts/ingest_files_to_bronze.py,PythonVersion=3 \
  --default-arguments "{\"--LAKE_BUCKET\":\"${LAKE_BUCKET}\"}"

aws glue start-job-run --job-name dl-ingest-files
```

✅ **Checkpoint:** `aws s3 ls s3://$LAKE_BUCKET/bronze/files/state_region/` shows Parquet files.

---

## Lab 5: Catalog Bronze with a crawler

```bash
cat > crawler-targets.json <<EOF
{"S3Targets":[
  {"Path":"s3://${LAKE_BUCKET}/bronze/dms/public/"},
  {"Path":"s3://${LAKE_BUCKET}/bronze/files/"}]}
EOF
aws glue create-crawler --name dl-bronze-crawler --role $GLUE_ROLE_ARN \
  --database-name bronze_db --targets file://crawler-targets.json
aws glue start-crawler --name dl-bronze-crawler
```

After about a minute:

```bash
aws glue get-tables --database-name bronze_db --query 'TableList[].Name'
# ["customers", "orders", "products", "state_region"]
```

> **Teaching point:** the crawler could create tables only because of the Lab 2 grants (`DATA_LOCATION_ACCESS` on `bronze/` and `ALL` on `bronze_db`). Ask the class to predict what happens if you revoke one of them and re-run. (Answer: the crawler fails with *Insufficient Lake Formation permission(s)*.)

---

## Lab 6: Explore Bronze with Athena, with PII hidden

The goal: analysts see the **raw** data before any transformation, so they can spot quality issues early, but they never see customer email or phone numbers.

### 6.1 Grant the analyst Bronze access minus PII

```bash
aws lakeformation grant-permissions --principal DataLakePrincipalIdentifier=$ANALYST_ARN \
  --permissions DESCRIBE --resource '{"Database":{"Name":"bronze_db"}}'

for t in orders products state_region; do
  aws lakeformation grant-permissions --principal DataLakePrincipalIdentifier=$ANALYST_ARN \
    --permissions SELECT \
    --resource "{\"Table\":{\"DatabaseName\":\"bronze_db\",\"Name\":\"$t\"}}"
done

# customers: every column EXCEPT email and phone
aws lakeformation grant-permissions --principal DataLakePrincipalIdentifier=$ANALYST_ARN \
  --permissions SELECT \
  --resource '{"TableWithColumns":{"DatabaseName":"bronze_db","Name":"customers",
               "ColumnWildcard":{"ExcludedColumnNames":["email","phone"]}}}'
```

### 6.2 Profile the raw data (sign in as `dl-analyst`, workgroup `dl-analysts`)

```sql
-- 1. What did DMS land? Every full-load row has op = 'I'
SELECT op, count(*) AS rows FROM bronze_db.orders GROUP BY op;

-- 2. Inconsistent status values: needs standardizing in Silver
SELECT status, count(*) FROM bronze_db.orders GROUP BY status ORDER BY 2 DESC;

-- 3. Inconsistent state codes: needs trim + upper in Silver
SELECT state, length(state) AS len, count(*) FROM bronze_db.customers GROUP BY 1, 2;

-- 4. Invalid quantities: Silver must quarantine these
SELECT * FROM bronze_db.orders WHERE quantity <= 0;

-- 5. Category casing in products
SELECT DISTINCT category FROM bronze_db.products;

-- 6. Try the hidden column
SELECT email FROM bronze_db.customers LIMIT 5;
```

Query 6 fails with a column-not-found or permission error, and `SELECT *` on `customers` returns every column except `email` and `phone`.

### 6.3 Class discussion: write the cleaning spec

From what the queries found, agree on the Silver rules as a class. This becomes the spec for Lab 7:

| Table | Issue found in Bronze | Silver rule |
|---|---|---|
| customers | names in mixed case, extra spaces | `initcap(trim())` |
| customers | email with spaces and capitals | `lower(trim())` |
| customers | `tx`, `TX `, `Wa` | `upper(trim())` |
| customers | phone formatted `(555) 0101-0007` | keep digits only; null if empty |
| products | category casing and spaces | `initcap(trim())` |
| orders | `Completed`, `completed`, `pending ` | `lower(trim())` |
| orders | `quantity <= 0` | send to quarantine, not to Silver |
| all | CDC can produce several versions of a row | keep the latest per key; drop deletes |

---

## Lab 7: Bronze → Silver with Glue ETL

Save as `bronze_to_silver.py`:

```python
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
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


def write(df, db, table, partition_keys=None):
    """Replace the table's files and create/update the catalog table."""
    path = f"s3://{bucket}/{db.replace('_db', '')}/{table}/"
    glue.purge_s3_path(path, {"retentionPeriod": 0})
    sink = glue.getSink(connection_type="s3", path=path, enableUpdateCatalog=True,
                        updateBehavior="UPDATE_IN_DATABASE",
                        partitionKeys=partition_keys or [])
    sink.setFormat("glueparquet")
    sink.setCatalogInfo(catalogDatabase=db, catalogTableName=table)
    sink.writeFrame(DynamicFrame.fromDF(df, glue, table))
    print(f"{db}.{table}: {df.count()} rows")


# ---------- customers ----------
customers = latest_state(read("bronze_db", "customers"), "customer_id")
phone_digits = F.regexp_replace("phone", "[^0-9]", "")
customers = customers.select(
    F.col("customer_id").cast("int"),
    F.initcap(F.trim("first_name")).alias("first_name"),
    F.initcap(F.trim("last_name")).alias("last_name"),
    F.lower(F.trim("email")).alias("email"),
    F.when(F.length(phone_digits) > 0, phone_digits).alias("phone"),
    F.initcap(F.trim("city")).alias("city"),
    F.upper(F.trim("state")).alias("state"),
    F.col("created_at").cast("timestamp"),
)
write(customers, "silver_db", "customers")

# ---------- products ----------
products = latest_state(read("bronze_db", "products"), "product_id").select(
    F.col("product_id").cast("int"),
    F.trim("product_name").alias("product_name"),
    F.initcap(F.trim("category")).alias("category"),
    F.col("unit_price").cast("decimal(10,2)"),
)
write(products, "silver_db", "products")

# ---------- orders (with data-quality quarantine) ----------
orders = latest_state(read("bronze_db", "orders"), "order_id").select(
    F.col("order_id").cast("int"),
    F.col("customer_id").cast("int"),
    F.col("product_id").cast("int"),
    F.col("quantity").cast("int"),
    F.col("order_ts").cast("timestamp"),
    F.lower(F.trim("status")).alias("status"),
).withColumn("order_date", F.to_date("order_ts")) \
 .withColumn("order_month", F.date_format("order_ts", "yyyy-MM"))

is_valid = (F.col("quantity") > 0) & F.col("customer_id").isNotNull() & F.col("product_id").isNotNull()
rejected = orders.filter(~is_valid).withColumn("reject_reason", F.lit("quantity<=0 or missing key"))
rejected.write.mode("overwrite").parquet(f"s3://{bucket}/silver/_quarantine/orders/")
print(f"quarantined orders: {rejected.count()}")

write(orders.filter(is_valid), "silver_db", "orders", partition_keys=["order_month"])

# ---------- state_region (from the file feed) ----------
state_region = (read("bronze_db", "state_region")
                .select(F.upper(F.trim("state")).alias("state"),
                        F.initcap(F.trim("region")).alias("region"))
                .dropDuplicates(["state"]))
write(state_region, "silver_db", "state_region")

job.commit()
```

```bash
aws s3 cp bronze_to_silver.py s3://$LAKE_BUCKET/scripts/
aws glue create-job --name dl-bronze-to-silver --role $GLUE_ROLE_ARN \
  --glue-version 5.0 --worker-type G.1X --number-of-workers 2 \
  --command Name=glueetl,ScriptLocation=s3://$LAKE_BUCKET/scripts/bronze_to_silver.py,PythonVersion=3 \
  --default-arguments "{\"--LAKE_BUCKET\":\"${LAKE_BUCKET}\"}"
aws glue start-job-run --job-name dl-bronze-to-silver
```

Watch the run in **Glue → ETL jobs → dl-bronze-to-silver → Runs**, and read the printed row counts in the CloudWatch output log.

### Verify (as admin, in Athena)

```sql
SELECT status, count(*) FROM silver_db.orders GROUP BY status;          -- 4 clean values
SELECT DISTINCT state FROM silver_db.customers;                         -- TX, NJ, IL, WA
SELECT count(*) FROM silver_db.orders;                                  -- 490 (500 - 10 quarantined)
SELECT * FROM silver_db.customers LIMIT 5;
```

> **Teaching points**
> - `latest_state` is the heart of CDC handling. Draw a timeline for one customer: `I` at 09:00, `U` at 10:00, `U` at 11:00 → Silver keeps only 11:00. If the newest is `D`, the customer disappears from Silver but stays in Bronze for audit.
> - The job rebuilds Silver from all of Bronze each run. That is simple and fine for class-sized data. In production you would switch Silver to **Apache Iceberg** tables and use `MERGE INTO` to apply only new changes. See *Going further*.
> - Quarantine, don't drop: rejected rows are kept with a reason, so someone can fix the source.

---

## Lab 8: Silver → Gold with Glue ETL

Gold answers business questions: a small **star schema** plus one pre-aggregated table for dashboards.

Save as `silver_to_gold.py`:

```python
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


customers, products, orders, regions = (read(t) for t in
                                        ["customers", "products", "orders", "state_region"])

# ---------- dim_customer ----------
dim_customer = (customers.join(regions, "state", "left")
                .withColumn("region", F.coalesce("region", F.lit("Unknown")))
                .withColumn("full_name", F.concat_ws(" ", "first_name", "last_name")))
write(dim_customer, "dim_customer")

# ---------- dim_product ----------
write(products, "dim_product")

# ---------- fact_orders ----------
fact_orders = (orders.join(products.select("product_id", "unit_price", "category"), "product_id", "left")
               .withColumn("amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(12,2)"))
               .select("order_id", "customer_id", "product_id", "category", "order_date",
                       "order_month", "status", "quantity", "unit_price", "amount"))
write(fact_orders, "fact_orders", partition_keys=["order_month"])

# ---------- agg_daily_sales (excludes cancelled orders) ----------
agg = (fact_orders.filter(F.col("status") != "cancelled")
       .join(dim_customer.select("customer_id", "region"), "customer_id", "left")
       .groupBy("order_date", "region", "category")
       .agg(F.countDistinct("order_id").alias("orders"),
            F.sum("quantity").alias("units"),
            F.sum("amount").cast("decimal(14,2)").alias("revenue")))
write(agg, "agg_daily_sales")

job.commit()
```

```bash
aws s3 cp silver_to_gold.py s3://$LAKE_BUCKET/scripts/
aws glue create-job --name dl-silver-to-gold --role $GLUE_ROLE_ARN \
  --glue-version 5.0 --worker-type G.1X --number-of-workers 2 \
  --command Name=glueetl,ScriptLocation=s3://$LAKE_BUCKET/scripts/silver_to_gold.py,PythonVersion=3 \
  --default-arguments "{\"--LAKE_BUCKET\":\"${LAKE_BUCKET}\"}"
aws glue start-job-run --job-name dl-silver-to-gold
```

### Verify

```sql
-- Revenue by region
SELECT region, sum(revenue) AS revenue, sum(orders) AS orders
FROM gold_db.agg_daily_sales GROUP BY region ORDER BY revenue DESC;

-- Top products
SELECT p.product_name, sum(f.amount) AS revenue
FROM gold_db.fact_orders f JOIN gold_db.dim_product p ON f.product_id = p.product_id
WHERE f.status <> 'cancelled'
GROUP BY p.product_name ORDER BY revenue DESC LIMIT 5;
```

---

## Lab 9: Scale governance with LF-Tags and row filters

Granting table by table (Lab 6) does not scale to hundreds of tables. **LF-Tags** let you grant on labels instead, and new tables inherit their database's tags automatically.

### 9.1 Remove the Lab 6 named grants

```bash
for t in orders products state_region; do
  aws lakeformation revoke-permissions --principal DataLakePrincipalIdentifier=$ANALYST_ARN \
    --permissions SELECT --resource "{\"Table\":{\"DatabaseName\":\"bronze_db\",\"Name\":\"$t\"}}"
done
aws lakeformation revoke-permissions --principal DataLakePrincipalIdentifier=$ANALYST_ARN \
  --permissions SELECT \
  --resource '{"TableWithColumns":{"DatabaseName":"bronze_db","Name":"customers",
               "ColumnWildcard":{"ExcludedColumnNames":["email","phone"]}}}'
aws lakeformation revoke-permissions --principal DataLakePrincipalIdentifier=$ANALYST_ARN \
  --permissions DESCRIBE --resource '{"Database":{"Name":"bronze_db"}}'
```

### 9.2 Create tags and label the lake

```bash
aws lakeformation create-lf-tag --tag-key layer --tag-values bronze silver gold
aws lakeformation create-lf-tag --tag-key pii   --tag-values true false

# every database gets its layer, and pii=false by default (tables and columns inherit)
for layer in bronze silver gold; do
  aws lakeformation add-lf-tags-to-resource \
    --resource "{\"Database\":{\"Name\":\"${layer}_db\"}}" \
    --lf-tags "[{\"TagKey\":\"layer\",\"TagValues\":[\"${layer}\"]},{\"TagKey\":\"pii\",\"TagValues\":[\"false\"]}]"
done

# override: the sensitive columns are pii=true
for target in "bronze_db customers" "silver_db customers" "gold_db dim_customer"; do
  set -- $target
  aws lakeformation add-lf-tags-to-resource \
    --resource "{\"TableWithColumns\":{\"DatabaseName\":\"$1\",\"Name\":\"$2\",\"ColumnNames\":[\"email\",\"phone\"]}}" \
    --lf-tags '[{"TagKey":"pii","TagValues":["true"]}]'
done
```

### 9.3 One policy for the analyst persona

"Analysts can read Bronze (for exploration) and Gold (for reporting), never Silver, and never PII columns":

```bash
aws lakeformation grant-permissions --principal DataLakePrincipalIdentifier=$ANALYST_ARN \
  --permissions DESCRIBE \
  --resource '{"LFTagPolicy":{"ResourceType":"DATABASE",
     "Expression":[{"TagKey":"layer","TagValues":["bronze","gold"]}]}}'

aws lakeformation grant-permissions --principal DataLakePrincipalIdentifier=$ANALYST_ARN \
  --permissions SELECT DESCRIBE \
  --resource '{"LFTagPolicy":{"ResourceType":"TABLE",
     "Expression":[{"TagKey":"layer","TagValues":["bronze","gold"]},
                   {"TagKey":"pii","TagValues":["false"]}]}}'
```

Sign in as `dl-analyst` and check:

| Query | Expected |
|---|---|
| `SELECT * FROM gold_db.dim_customer LIMIT 5` | works, no `email` / `phone` columns |
| `SELECT * FROM bronze_db.orders LIMIT 5` | works |
| `SELECT * FROM silver_db.orders LIMIT 5` | fails: `silver_db` is not visible |

### 9.4 Row-level security (stretch)

A regional analyst should only see customers in the South region.

```bash
cat > south-filter.json <<EOF
{"TableCatalogId":"${ACCOUNT_ID}","DatabaseName":"gold_db","TableName":"dim_customer",
 "Name":"south_only","RowFilter":{"FilterExpression":"region = 'South'"},
 "ColumnNames":["customer_id","full_name","city","state","region","created_at"]}
EOF
aws lakeformation create-data-cells-filter --table-data file://south-filter.json
```

Grant it to a second user (create `dl-analyst-south` the same way as in Lab 1.5):

```bash
aws lakeformation grant-permissions \
  --principal DataLakePrincipalIdentifier=arn:aws:iam::${ACCOUNT_ID}:user/dl-analyst-south \
  --permissions SELECT \
  --resource "{\"DataCellsFilter\":{\"TableCatalogId\":\"${ACCOUNT_ID}\",\"DatabaseName\":\"gold_db\",\"TableName\":\"dim_customer\",\"Name\":\"south_only\"}}"
aws lakeformation grant-permissions \
  --principal DataLakePrincipalIdentifier=arn:aws:iam::${ACCOUNT_ID}:user/dl-analyst-south \
  --permissions DESCRIBE --resource '{"Database":{"Name":"gold_db"}}'
```

`SELECT region, count(*) FROM gold_db.dim_customer GROUP BY region` as that user returns only `South`.

---

## Lab 10: CDC end to end, then automate with a Glue Workflow

### 10.1 Change the source

```sql
-- in psql against salesdb
UPDATE customers SET city = 'Houston' WHERE customer_id = 1;
DELETE FROM orders WHERE order_id = 10;
INSERT INTO orders VALUES (501, 2, 3, 2, now(), 'pending');
```

Within a minute, DMS writes new CDC files next to the load files:

```bash
aws s3 ls s3://$LAKE_BUCKET/bronze/dms/public/customers/
#   LOAD00000001.parquet
#   20261202-101503123.parquet      <- CDC file
```

In Athena, Bronze now holds **history**:

```sql
SELECT customer_id, op, city, dms_commit_ts
FROM bronze_db.customers WHERE customer_id = 1 ORDER BY dms_commit_ts;
-- I  Dallas   <load time>
-- U  Houston  <change time>
```

### 10.2 Build the workflow

```bash
aws glue create-workflow --name dl-medallion

aws glue create-trigger --name dl-start --workflow-name dl-medallion --type ON_DEMAND \
  --actions '[{"JobName":"dl-ingest-files"}]'

aws glue create-trigger --name dl-after-ingest --workflow-name dl-medallion \
  --type CONDITIONAL --start-on-creation \
  --predicate '{"Conditions":[{"LogicalOperator":"EQUALS","JobName":"dl-ingest-files","State":"SUCCEEDED"}]}' \
  --actions '[{"CrawlerName":"dl-bronze-crawler"}]'

aws glue create-trigger --name dl-after-crawl --workflow-name dl-medallion \
  --type CONDITIONAL --start-on-creation \
  --predicate '{"Conditions":[{"LogicalOperator":"EQUALS","CrawlerName":"dl-bronze-crawler","CrawlState":"SUCCEEDED"}]}' \
  --actions '[{"JobName":"dl-bronze-to-silver"}]'

aws glue create-trigger --name dl-after-silver --workflow-name dl-medallion \
  --type CONDITIONAL --start-on-creation \
  --predicate '{"Conditions":[{"LogicalOperator":"EQUALS","JobName":"dl-bronze-to-silver","State":"SUCCEEDED"}]}' \
  --actions '[{"JobName":"dl-silver-to-gold"}]'

aws glue start-workflow-run --name dl-medallion
```

Open **Glue → Workflows → dl-medallion → History** to watch the graph run.

### 10.3 Verify the changes reached Gold

```sql
SELECT customer_id, city FROM gold_db.dim_customer WHERE customer_id = 1;     -- Houston
SELECT count(*) FROM gold_db.fact_orders WHERE order_id = 10;                 -- 0 (deleted)
SELECT * FROM gold_db.fact_orders WHERE order_id = 501;                       -- new row
```

> To run on a schedule, change `dl-start` to `--type SCHEDULED --schedule "cron(0 2 * * ? *)"`.

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `Insufficient Lake Formation permission(s)` on a crawler or job | Missing `DATA_LOCATION_ACCESS` or database grant for the Glue role | Re-run Lab 2.4 |
| Athena: `Table not found` but the table exists | No `DESCRIBE`/`SELECT` grant for this user | Check **Lake Formation → Data permissions** for the principal |
| Athena: `Access denied` on S3 for a lake path | Location not registered, so Lake Formation is not vending credentials | Lab 2.2; check **Data lake locations** |
| Tables still visible to everyone | `IAMAllowedPrincipals` still granted (databases created before Lab 2.1) | Revoke `IAMAllowedPrincipals` on those databases and tables, or recreate them |
| DMS task error `logical replication` | Parameter group not applied | Attach `tini-dl-pg16-cdc` and **reboot** RDS |
| DMS endpoint test times out | Security group | Allow 5432 from the DMS instance security group |
| Crawler creates one table per file, or one merged table | Folder layout or schemas too similar | Point targets at the folder *above* the table folders (as in Lab 5) |
| `put-data-lake-settings` removed another admin | The call replaces the whole settings object | Run `get-data-lake-settings` first and merge |

---

## Lab 11: Cleanup

Delete in this order (stop the billable resources first):

```bash
# DMS: stop and delete the task, then endpoints and instance (console is easiest)
# RDS: delete tini-dl-source (skip final snapshot), then the parameter group
aws rds delete-db-parameter-group --db-parameter-group-name ${PREFIX}-pg16-cdc

# Glue
for t in dl-start dl-after-ingest dl-after-crawl dl-after-silver; do aws glue delete-trigger --name $t; done
aws glue delete-workflow --name dl-medallion
for j in dl-ingest-files dl-bronze-to-silver dl-silver-to-gold; do aws glue delete-job --job-name $j; done
aws glue delete-crawler --name dl-bronze-crawler
for db in bronze_db silver_db gold_db; do aws glue delete-database --name $db; done

# Lake Formation
aws lakeformation delete-data-cells-filter --table-catalog-id $ACCOUNT_ID \
  --database-name gold_db --table-name dim_customer --name south_only 2>/dev/null
for layer in bronze silver gold; do
  aws lakeformation deregister-resource --resource-arn arn:aws:s3:::${LAKE_BUCKET}/${layer}
done
aws lakeformation delete-lf-tag --tag-key layer
aws lakeformation delete-lf-tag --tag-key pii

# Athena, S3
aws athena delete-work-group --work-group dl-analysts --recursive-delete-option
aws s3 rb s3://$LAKE_BUCKET --force
aws s3 rb s3://$ATHENA_BUCKET --force

# IAM: delete users dl-analyst (and dl-analyst-south) and roles
#      tini-dl-glue-role, tini-dl-dms-s3-role (detach/delete policies first)
```

---

## Going further

- **Apache Iceberg in Silver/Gold**: Glue 5.0 and Athena support Iceberg natively. Replace the rebuild-everything pattern with `MERGE INTO silver.customers USING bronze_changes …` and get time travel and ACID writes.
- **Glue job bookmarks**: process only Bronze files that arrived since the last run.
- **Data quality**: add **Glue Data Quality** rulesets (`IsComplete "email"`, `ColumnValues "quantity" > 0`) to fail the workflow on bad data.
- **Cross-account sharing**: share `gold_db` with a consumer account through Lake Formation and AWS RAM.
- **Redshift Spectrum / QuickSight**: both respect Lake Formation grants on Gold.

---

## Knowledge check

1. Why does the analyst IAM policy have no S3 permissions on the lake bucket, yet Athena queries still work?
2. What does `IncludeOpForFullLoad` give you, and what breaks in `latest_state` without it?
3. A customer is inserted, updated twice, then deleted. How many rows are in Bronze? In Silver?
4. Why keep quarantined rows instead of dropping them?
5. You add a new table `bronze_db.returns`. Does the analyst see it without a new grant? Why?
6. What is `IAMAllowedPrincipals`, and why did we switch it off before creating databases?
7. When would you choose LF-Tags over named-resource grants?

<details>
<summary>Answers</summary>

1. Lake Formation checks the grant and gives Athena temporary credentials for the registered S3 location. The user never touches S3 directly.
2. It adds the `Op` column to full-load rows. Without it, load rows have a null `op`, and the files have a different shape from the CDC files.
3. Bronze: 4 rows (I, U, U, D). Silver: 0 rows, because the latest version is a delete.
4. To keep an audit trail and allow fixing and reprocessing, so data is never silently lost.
5. Yes. The new table inherits `layer=bronze` and `pii=false` from the database, which matches the tag policy.
6. It is a group that keeps plain IAM access working for compatibility. Left on, anyone with IAM Glue/S3 access sees everything, and Lake Formation grants have no effect.
7. When there are many tables, or the rules follow categories (layer, domain, sensitivity) rather than individual tables.

</details>
