# Building a Governed Data Lake on AWS
### Instructor-led, hands-on tutorial: the AmeriMed clinic database in SQL Server (Docker) → Bronze → Silver → Gold with DMS, Glue, Athena and Lake Formation

---

## 0. About this tutorial

### What you will build

A working **medallion data lake** on Amazon S3 that:

1. Pulls the **AmeriMed healthcare** clinic database (patients, doctors, medications, encounters and prescriptions) from **SQL Server 2022 Developer in Docker** with **AWS DMS** (full load + ongoing change data capture).
2. Pulls a reference file (`encounter_types.csv`) with an **AWS Glue** ingest job.
3. Lands everything raw in **Bronze**, where analysts can explore it with **Amazon Athena** before it is transformed.
4. Cleans and de-duplicates the data into **Silver** with a Glue ETL job.
5. Builds business-ready facts, dimensions and aggregates in **Gold** with a second Glue ETL job.
6. Protects all of it with **AWS Lake Formation**: registered locations, database and table grants, hidden patient-identifying columns, LF-Tags and row filters.
7. Runs end to end as a **Glue Workflow**.

> **Next course:** after this one, the [Advanced Migration Support course](advanced-migration-support/index.html) continues on the same lake. It covers EMR Serverless, incremental Iceberg `MERGE`, reconciliation, fine-grained access tests, Spark troubleshooting and production triage. Two shorter courses serve the AmeriMed data from **Amazon RDS for PostgreSQL**: [Postgres: Gold](postgres-gold/index.html) keeps Bronze and Silver in the lake and publishes Gold to Postgres, and [Postgres: Silver + Gold](postgres-silver-gold/index.html) keeps only Bronze in the lake. Don't run this course's cleanup (Lab 11) until you have finished the courses you take next.

### Architecture

```mermaid
flowchart LR
    subgraph SRC["On-Prem Sources (simulated)"]
        direction TB
        PG[("SQL Server 2022 in Docker<br/>amerimed: 5 tables")]
        CSV["encounter_types.csv"]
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
- Write Glue PySpark jobs that de-duplicate CDC data, clean it and build a star schema without double-counting.
- Explain why Lake Formation replaces S3 bucket policies for data access, and set it up.
- Hide PII columns, filter rows and grant access by tag instead of by table.

### Suggested agenda (one full day)

| Module | Topic | Time |
|---|---|---|
| 1 | Concepts: data lake, medallion, Lake Formation | 30 min |
| Lab 1 | Environment: buckets, IAM roles (Glue role in the IAM console), IAM users and groups | 60 min |
| Lab 2 | Lake Formation foundation | 30 min |
| Lab 3 | SQL Server 2022 Docker source on EC2 | 45 min |
| Lab 4 | Ingest to Bronze: DMS + Glue file ingest | 60 min |
| Lab 5 | Catalog Bronze with a crawler (Glue and Athena consoles) | 30 min |
| Lab 6 | Explore Bronze with Athena (PII hidden) | 40 min |
| Lab 7 | Bronze → Silver Iceberg tables with Glue | 60 min |
| Lab 8 | Silver → Gold Glue ETL | 40 min |
| Lab 9 | LF-Tags and row-level security | 40 min |
| Lab 10 | CDC end-to-end + Glue Workflow | 30 min |
| Bonus | AmeriMed: S3 files → Iceberg with Athena DDL and MERGE | 45 min |
| Lab 11 | Cleanup | 10 min |

### Prerequisites

- An AWS account where you are an administrator (a sandbox or training account, **not production**: Lab 2 changes account-wide Lake Formation settings).
- A web browser. Every lab is done in the AWS Management Console; Lab 3 also opens a browser terminal on an EC2 instance (EC2 Instance Connect) to run SQL Server in Docker.
- Optional: the AWS CLI in AWS CloudShell, only for the CLI appendix at the end.
- Basic SQL and basic Python.

### Cost note

An EC2 `t3.large`, a DMS `dms.t3.medium` instance and a few short Glue runs incur charges. Expect a few dollars for the day **if you complete Lab 11 (cleanup)**. EC2 and DMS bill while running. SQL Server Developer is licensed for non-production development and teaching, not production use.

---

## Module 1: Concepts (instructor talk track)

**Data lake**: one S3 store for all data, in open formats (Parquet), with the schema kept separately in a catalog. Compute (Glue, Athena, EMR, Redshift Spectrum) is separate from storage.

**Medallion layers**

| Layer | Contents | Who uses it | Rule of thumb |
|---|---|---|---|
| Bronze | Exact copy of the source, plus load metadata (`op`, `dms_commit_ts`, `ingest_ts`) | Data engineers, analysts doing profiling | Never edit; append only; can always replay from here |
| Silver | Apache Iceberg tables: cleaned, typed, de-duplicated, latest state per key; bad rows quarantined | Data engineers, data scientists | ACID tables with snapshots and time travel |
| Gold | Facts, dimensions, aggregates shaped for questions | Analysts, BI, executives | Built for reading, not for storing history |

**Why Lake Formation?** Without it, access is controlled by IAM + S3 bucket policies, which only understand *files*. You cannot say "this analyst can read the `patients` table but not the `patient_name` column" with an S3 policy. Lake Formation adds a permission layer on the **catalog** (databases, tables, columns, rows). When an engine like Athena runs a query, Lake Formation checks the grant and hands the engine short-lived credentials to read only the allowed data. Users then need **no S3 permissions at all** on the lake.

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

Every lab is done in the **AWS Management Console** in a web browser. There is nothing to install. Before you start, pick one region for the whole day (the examples use **US East (N. Virginia) us-east-1**) and select it in the region menu at the top right of the console. Glue, Athena, Lake Formation and DMS only see resources in the region you're in.

> The pictures in these labs are **illustrations** of the consoles, drawn to show where to click, except the IAM screenshots in 1.3. AWS changes its console layout from time to time, so labels and positions on your screen can differ slightly. The yellow numbers match the numbered steps.

### 1.1 Names you will use

S3 bucket names must be unique across all AWS accounts, so the two bucket names end with **your 12-digit account ID**. To find it, open the account menu at the top right of the console (your user or role name) and copy the **Account ID**, without the dashes.

Write your names down now. The labs use the placeholders in the first column.

| Placeholder | What it is | Value (example for account `123456789012`) |
|---|---|---|
| `<LAKE_BUCKET>` | The data lake bucket | `tini-dl-lake-123456789012` |
| `<ATHENA_BUCKET>` | Where Athena saves query results | `tini-dl-athena-123456789012` |
| `<ACCOUNT_ID>` | Your account ID | `123456789012` |
| — | Region | `us-east-1` |
| — | Glue role (Lab 1.3) | `tini-dl-glue-role` |
| — | DMS role (Lab 1.4) | `tini-dl-dms-s3-role` |
| — | Analyst user (Lab 1.5) | `dl-analyst` |
| — | Athena workgroup (Lab 1.6) | `dl-analysts` |
| — | IAM user group and its users (Lab 1.7) | `tini-dl-engineers`: `dl-engineer-1`, `dl-engineer-2`, `dl-engineer-3` |

> If several students share one account, give everyone a different prefix instead of `tini-dl` (for example `tini-dl-ana`), and use it in every name.

### 1.2 Buckets and folder layout

1. Open the **Amazon S3** console and choose **Create bucket** ①.
2. Keep **Bucket type: General purpose**. For **Bucket name** enter your `<LAKE_BUCKET>` name ②.
3. Leave **Block all public access** ticked ③ (the default). A data lake is never public. Leave the other settings at their defaults (versioning off, encryption SSE-S3) and choose **Create bucket** ④.

   ![S3 Create bucket: general purpose bucket type, the bucket name, Block all public access ticked, and the Create bucket button](images/screenshot/lab1/01-s3-create-bucket.svg)
   *Figure 1.1: S3 → Create bucket. Illustration.*

4. Create the second bucket the same way, named `<ATHENA_BUCKET>`.
5. Open the lake bucket. Choose **Create folder** ①, enter `landing` and choose **Create folder**. Repeat for `bronze`, `silver`, `gold` and `scripts` ②.

   ![The lake bucket with five folders: bronze, gold, landing, scripts and silver](images/screenshot/lab1/02-s3-folders.svg)
   *Figure 1.2: the lake bucket's top-level folders. Illustration.*

The layout we will use:

```
s3://<LAKE_BUCKET>/
├── landing/        files dropped by source systems (CSV), e.g. landing/encounter_types/
├── bronze/
│   ├── dms/        written by DMS  (bronze/dms/dbo/<Table>/)
│   └── files/      written by the Glue ingest job
├── silver/
├── gold/
└── scripts/        Glue job scripts
```

You only create the five top-level folders. DMS and the Glue jobs create the folders below them when they write.

> **Teaching point:** S3 has no real folders. A "folder" is a key prefix such as `bronze/`; the console shows prefixes as folders. Lake Formation (Lab 2) grants access by these prefixes.

### 1.3 IAM role for Glue (jobs and crawlers)

Every Glue crawler and Glue job runs **as an IAM role**. It never uses your own sign-in. Before you create one, know what the role must be allowed to do:

| The role needs to … | Why | Comes from |
|---|---|---|
| **Use the Glue service**: create and update tables, write logs and metrics | The crawler writes table definitions to the Data Catalog; jobs and crawlers log to CloudWatch | AWS managed policy `AWSGlueServiceRole` |
| **Read and write the data source**: list, get, put and delete objects in the lake bucket | The crawler lists folders and reads Parquet files; the jobs write Silver and Gold (and overwrite or rewrite files, so they also delete) | Your policy `tini-dl-glue-lake-policy` |
| **Get data access from Lake Formation** (`lakeformation:GetDataAccess`) | After Lab 2, Lake Formation hands out temporary S3 credentials for registered locations | Your policy `tini-dl-glue-lake-policy` |
| **Be trusted by Glue**: a trust policy with `glue.amazonaws.com` | Without it the Glue service cannot assume the role | Chosen when you create the role |

> A crawler on a database (MySQL, Oracle, SQL Server over JDBC) also needs a Glue **connection** and network access to the database. This course doesn't need that: DMS copies SQL Server to S3 first, and the crawler reads S3.

You will create one policy, then one role that uses it. The screenshots come from the Tinitiate AWS Glue course and show that course's example names (`tini-d-s3-read-write-policy-001`, `crawler-role`). Type the names given in the steps, not the ones in the pictures.

#### Step 1: Create the lake access policy

1. Sign in to the AWS Management Console, search for **IAM** in the top search bar and open it.
2. In the left menu choose **Policies** ①, then choose **Create policy** ②.

   ![IAM console Policies page: Policies in the left menu marked 1, the Create policy button marked 2](images/screenshot/iam/01-iam-policies-create-policy.png)
   *Figure 1.3: IAM → Policies → Create policy.*

3. In the **Policy editor**, switch from **Visual** to **JSON**.

   ![Create policy, Specify permissions: the JSON tab of the policy editor](images/screenshot/iam/02-policy-editor-json.png)
   *Figure 1.4: choose JSON in the policy editor.*

4. Replace the editor's contents with the policy below. Replace `<LAKE_BUCKET>` in both places with your lake bucket name from Lab 1.1 (for example `tini-dl-lake-123456789012`).

   **Download:** [tini-dl-glue-lake-policy.json](lab-files/iam/tini-dl-glue-lake-policy.json), or copy it from the box below.

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Sid": "LakeBucketReadWrite",
         "Effect": "Allow",
         "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"],
         "Resource": [
           "arn:aws:s3:::<LAKE_BUCKET>",
           "arn:aws:s3:::<LAKE_BUCKET>/*"
         ]
       },
       {
         "Sid": "LakeFormationCredentials",
         "Effect": "Allow",
         "Action": ["lakeformation:GetDataAccess"],
         "Resource": "*"
       }
     ]
   }
   ```

   - `s3:ListBucket` applies to the **bucket** ARN (no `/*`): the crawler lists the folders under `bronze/`.
   - `GetObject`, `PutObject` and `DeleteObject` apply to the **objects** (`/*`): read Bronze, write Silver and Gold, and replace old files.
   - The policy names one bucket only. Least privilege: the role can't touch any other bucket in the account.

5. Choose **Next**. For **Policy name** enter `tini-dl-glue-lake-policy`, for the description *Glue jobs and crawlers: read and write the data lake bucket*, then choose **Create policy**.

#### Step 2: Look at the AWS managed Glue policy

You don't write the Glue service permissions yourself: AWS maintains them in the managed policy **`AWSGlueServiceRole`**. In **Policies**, type `AWSGlueServiceRole` in the search box. The one with type **AWS managed** is the one you will attach. (The customer managed policies with similar names in the picture are copies someone made in that account; ignore them.)

![IAM Policies filtered by AWSGlueServiceRole: the AWS managed policy is selected](images/screenshot/iam/03-awsglueservicerole-policy.png)
*Figure 1.5: the AWS managed policy AWSGlueServiceRole.*

Choose its name to read the JSON. The main statements, shortened:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "glue:*",
        "s3:GetBucketLocation", "s3:ListBucket", "s3:ListAllMyBuckets", "s3:GetBucketAcl",
        "iam:ListRolePolicies", "iam:GetRole", "iam:GetRolePolicy",
        "cloudwatch:PutMetricData"
      ],
      "Resource": ["*"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject"],
      "Resource": ["arn:aws:s3:::aws-glue-*/*", "arn:aws:s3:::*/*aws-glue-*/*"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::crawler-public*", "arn:aws:s3:::aws-glue-*"]
    },
    {
      "Effect": "Allow",
      "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
      "Resource": ["arn:aws:logs:*:*:*:/aws-glue/*"]
    }
  ]
}
```

Notice what is **not** there: object read and write only covers buckets named `aws-glue-*` (Glue's own scripts and temporary files). That is why the role also needs `tini-dl-glue-lake-policy` for the lake bucket.

#### Step 3: Create the role

1. In the left menu choose **Roles** ①, then choose **Create role** ②.

   ![IAM Roles page: Roles in the left menu marked 1, Create role marked 2](images/screenshot/iam/04-iam-roles-create-role.png)
   *Figure 1.6: IAM → Roles → Create role.*

2. **Select trusted entity.** For **Trusted entity type** choose **AWS service** ①. For **Service or use case** choose **Glue** ② (the use case *Glue: Allows Glue to call AWS services on your behalf* is selected). Choose **Next** ③.

   ![Select trusted entity: AWS service marked 1, the Glue use case marked 2, Next marked 3](images/screenshot/iam/05-trusted-entity-glue.png)
   *Figure 1.7: the trusted entity is the Glue service.*

3. **Add permissions.** Search for and tick both policies; ticks are kept when you change the search text:
   - `tini-dl-glue-lake-policy` (the policy from Step 1),
   - `AWSGlueServiceRole` (the AWS managed policy from Step 2).

   Choose **Next**.

   ![Add permissions: two policies are ticked, then Next](images/screenshot/iam/06-add-permissions.png)
   *Figure 1.8: Add permissions. The picture shows the other course's policy names; tick `tini-dl-glue-lake-policy` and `AWSGlueServiceRole`.*

4. **Name, review, and create.** For **Role name** enter `tini-dl-glue-role`. Check the review:
   - the **trust policy** allows `glue.amazonaws.com` to call `sts:AssumeRole`;
   - the **Permissions policy summary** lists the two policies.

   Choose **Create role**.

   ![Name, review, and create: the role name, the Glue trust policy, the two attached policies, and the Create role button](images/screenshot/iam/07-name-review-create.png)
   *Figure 1.9: name and review the role. Enter `tini-dl-glue-role` where the picture shows `crawler-role`.*

5. Open the new role. The **Permissions** tab lists two policies, `AWSGlueServiceRole` and `tini-dl-glue-lake-policy`, and the **Trust relationships** tab shows `glue.amazonaws.com`.

> **Teaching point:** the Glue role has IAM permission to touch S3, *and* it will need Lake Formation grants (Lab 2). Both checks must pass. Lake Formation never grants more than IAM allows; it narrows access.

### 1.4 IAM roles for DMS

DMS needs two roles:

- **`dms-vpc-role`**, with exactly this name. DMS uses it to place the replication instance in your VPC. One per account.
- **`tini-dl-dms-s3-role`**, which DMS uses to write Parquet files to `bronze/dms/`.

Both are created with the same IAM flow as the Glue role in 1.3: a policy, then a role with a trusted service.

#### `dms-vpc-role` (only if it is missing)

In **IAM → Roles**, search for `dms-vpc-role`. If it exists, skip to the next role. If not:

1. Choose **Create role**. **Trusted entity type: AWS service**; for **Service or use case** choose **DMS**. Choose **Next**.
2. Search for and tick the AWS managed policy `AmazonDMSVPCManagementRole`. Choose **Next**.
3. For **Role name** enter exactly `dms-vpc-role` and choose **Create role**.

![IAM Create role: AWS service, the use case DMS, and the trust policy for dms.amazonaws.com](images/screenshot/lab1/08-iam-dms-trust.svg)
*Figure 1.10: IAM → Roles → Create role, trusted by DMS. Both DMS roles start here. Illustration.*

#### `tini-dl-dms-s3-role`

1. In **IAM → Policies** choose **Create policy**, switch to **JSON** and paste the policy below. Replace `<LAKE_BUCKET>` in both places.

   **Download:** [tini-dl-dms-bronze-policy.json](lab-files/iam/tini-dl-dms-bronze-policy.json), or copy it from the box below.

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Sid": "WriteBronzeDms",
         "Effect": "Allow",
         "Action": ["s3:PutObject", "s3:DeleteObject", "s3:PutObjectTagging"],
         "Resource": "arn:aws:s3:::<LAKE_BUCKET>/bronze/dms/*"
       },
       {
         "Sid": "ListLakeBucket",
         "Effect": "Allow",
         "Action": ["s3:ListBucket"],
         "Resource": "arn:aws:s3:::<LAKE_BUCKET>"
       }
     ]
   }
   ```

   Choose **Next**, name it `tini-dl-dms-bronze-policy` and choose **Create policy**.

2. In **IAM → Roles** choose **Create role**. **Trusted entity type: AWS service**, **Service or use case: DMS**. Choose **Next**.
3. Tick `tini-dl-dms-bronze-policy`, choose **Next**, enter the role name `tini-dl-dms-s3-role` and choose **Create role**.
4. Open the new role and copy its **ARN** (`arn:aws:iam::<ACCOUNT_ID>:role/tini-dl-dms-s3-role`). Lab 4 pastes it into the DMS target endpoint.

![IAM role tini-dl-dms-s3-role: the ARN with its copy button, and the attached policy tini-dl-dms-bronze-policy](images/screenshot/lab1/09-iam-role-arn.svg)
*Figure 1.11: the role's ARN ① and its policy ②. Illustration.*

> **Teaching point:** compare the two lake policies. DMS may write only under `bronze/dms/`, and it cannot read anything. The Glue role can read and write the whole lake bucket, because the jobs move data between layers. Give each service the smallest prefix it needs.

### 1.5 An analyst user (for Labs 6 and 9)

The analyst is a person who signs in to the console and runs Athena queries. You will sign in as this user later to see what Lake Formation lets them see.

1. In **IAM → Users** choose **Create user**. For **User name** enter `dl-analyst` ①.
2. Tick **Provide user access to the AWS Management Console** ②. If the console asks what kind of user, choose **I want to create an IAM user**.
3. Choose **Custom password** and enter a lab password, for example `ChangeMe-Analyst-2026!` ③. Leave **Users must create a new password at next sign-in** ticked ④. Choose **Next**.

   ![IAM Create user: the user name dl-analyst, console access ticked, a custom password and the new-password-at-next-sign-in box](images/screenshot/lab1/03-iam-create-user.svg)
   *Figure 1.12: IAM → Users → Create user. Illustration.*

4. On **Set permissions** keep **Add user to group** and don't choose a group, or choose **Attach policies directly** and tick nothing. Choose **Next**, then **Create user**. On the last page, copy the **Console sign-in URL** and keep it with the password.
5. Open the user `dl-analyst` → **Permissions** tab → **Add permissions → Create inline policy**. Switch to **JSON** and paste the policy below; replace `<ATHENA_BUCKET>` in both places.

   **Download:** [athena-analyst.json](lab-files/iam/athena-analyst.json), or copy it from the box below.

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Sid": "RunAthenaQueries",
         "Effect": "Allow",
         "Action": [
           "athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults",
           "athena:StopQueryExecution", "athena:GetWorkGroup", "athena:ListWorkGroups",
           "athena:ListQueryExecutions", "athena:ListDataCatalogs", "athena:ListDatabases",
           "athena:ListTableMetadata", "athena:GetTableMetadata", "athena:GetDatabase",
           "athena:GetDataCatalog"
         ],
         "Resource": "*"
       },
       {
         "Sid": "ReadCatalog",
         "Effect": "Allow",
         "Action": [
           "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
           "glue:GetPartition", "glue:GetPartitions", "glue:BatchGetPartition"
         ],
         "Resource": "*"
       },
       {
         "Sid": "LakeFormationCredentials",
         "Effect": "Allow",
         "Action": ["lakeformation:GetDataAccess"],
         "Resource": "*"
       },
       {
         "Sid": "AthenaResultsOnly",
         "Effect": "Allow",
         "Action": ["s3:GetObject", "s3:PutObject", "s3:ListBucket", "s3:GetBucketLocation"],
         "Resource": ["arn:aws:s3:::<ATHENA_BUCKET>", "arn:aws:s3:::<ATHENA_BUCKET>/*"]
       }
     ]
   }
   ```

   Choose **Next**, name the policy `athena-analyst` and choose **Create policy**.

> **Teaching point:** look closely at the analyst policy. It has **no S3 access to the lake bucket**, only to the Athena results bucket. Every byte the analyst reads from the lake will come through Lake Formation.

### 1.6 Athena workgroup

A workgroup holds Athena settings for a group of users. The analyst's workgroup sends every query result to the Athena bucket, and users can't change that.

1. Open the **Amazon Athena** console. In the left menu choose **Administration → Workgroups**, then **Create workgroup**.
2. For **Workgroup name** enter `dl-analysts` ①. Keep **Analytics engine: Athena SQL**.
3. Under **Query result configuration**, store results in your own S3 location (choose **Customer managed** if the console offers a choice) and enter `s3://<ATHENA_BUCKET>/results/` ②.
4. Tick **Override client-side settings** ③, so users of this workgroup cannot send results anywhere else. Choose **Create workgroup** ④.

   ![Athena Create workgroup: the name dl-analysts, the query result location in the Athena bucket, Override client-side settings ticked](images/screenshot/lab1/04-athena-workgroup.svg)
   *Figure 1.13: Athena → Workgroups → Create workgroup. Illustration.*

### 1.7 IAM user groups: access follows the group

So far each permission was given to one role or one user. With 30 data engineers that would mean 30 copies of the same policy. An **IAM user group** fixes that: you attach the policy **once, to the group**, and every user in the group gets it. A user who isn't in the group gets nothing from that policy.

In this exercise three data engineers join the group `tini-dl-engineers`, which is allowed to browse the lake bucket in the S3 console. `dl-analyst` from 1.5 stays outside the group. Then you sign in as both and compare.

![Diagram: the group tini-dl-engineers holds dl-engineer-1, 2 and 3 and has tini-dl-lake-browse-policy attached, so each member can list buckets and browse the lake folders; dl-analyst is in no group, has only its inline athena-analyst policy, and gets no S3 access](images/screenshot/lab1/05-iam-group-concept.svg)
*Figure 1.14: one policy on the group; three members inherit it, the user outside does not.*

| Who | In group `tini-dl-engineers`? | S3 console |
|---|---|---|
| `dl-engineer-1`, `dl-engineer-2`, `dl-engineer-3` | yes | sees the buckets and the lake folders |
| `dl-analyst` | no | "You don't have permissions to list buckets" |

#### Step 1: Create the group's policy

1. In **IAM → Policies** choose **Create policy**, switch to **JSON** (as in 1.3, Figures 1.3 and 1.4) and paste the policy below. Replace `<LAKE_BUCKET>`.

   **Download:** [tini-dl-lake-browse-policy.json](lab-files/iam/tini-dl-lake-browse-policy.json), or copy it from the box below.

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Sid": "SeeBucketList",
         "Effect": "Allow",
         "Action": ["s3:ListAllMyBuckets", "s3:GetBucketLocation"],
         "Resource": "*"
       },
       {
         "Sid": "BrowseLakeFolders",
         "Effect": "Allow",
         "Action": ["s3:ListBucket"],
         "Resource": "arn:aws:s3:::<LAKE_BUCKET>"
       }
     ]
   }
   ```

2. Choose **Next**, name the policy `tini-dl-lake-browse-policy` and choose **Create policy**.

![IAM Review and create: the policy name tini-dl-lake-browse-policy and S3 Limited: List access](images/screenshot/lab1/10-iam-policy-browse.svg)
*Figure 1.15: Create policy → Review and create: ① the name, ② S3 list access only, ③ Create policy. Illustration.*

The policy lets a user see the folder and file names, but not open, upload or delete files (there is no `s3:GetObject`, `s3:PutObject` or `s3:DeleteObject`). Reading the data stays with Lake Formation.

#### Step 2: Create the three engineer users

1. In **IAM → Users** choose **Create user**. Enter the user name `dl-engineer-1`.
2. Tick **Provide user access to the AWS Management Console**, choose **Custom password** and enter a lab password. To save time in class, **untick Users must create a new password at next sign-in**. Choose **Next**.
3. On **Set permissions** don't add anything: no group yet, no policy. Choose **Next**, then **Create user**.
4. Repeat for `dl-engineer-2` and `dl-engineer-3`.

Right now the three engineers have no permissions at all, exactly like a new employee on day one.

![IAM Users: dl-analyst and dl-engineer-1, 2 and 3, the engineers with no groups and no policies](images/screenshot/lab1/11-iam-engineer-users.svg)
*Figure 1.16: IAM → Users after step 2: ① Create user, ② three engineers with no permissions. Illustration.*

#### Step 3: Create the group, add the members, attach the policy

1. In the left menu choose **User groups**, then **Create user group**.
2. **User group name:** `tini-dl-engineers` ①.
3. Under **Add users to the group**, tick `dl-engineer-1`, `dl-engineer-2` and `dl-engineer-3` ②. Leave `dl-analyst` **unticked**.
4. Under **Attach permissions policies**, search for `tini-dl-lake` and tick `tini-dl-lake-browse-policy` ③. Choose **Create user group** ④.

![IAM Create user group: the name tini-dl-engineers, three engineer users ticked and dl-analyst unticked, the policy tini-dl-lake-browse-policy ticked, and the Create user group button](images/screenshot/lab1/06-iam-create-group.svg)
*Figure 1.17: IAM → User groups → Create user group. Illustration.*

#### Step 4: See where each user's permissions come from

As the administrator, open each user's **Permissions** tab in **IAM → Users**:

| User | Policies listed | **Attached via** column |
|---|---|---|
| `dl-engineer-1` | `tini-dl-lake-browse-policy` | **Group `tini-dl-engineers`** |
| `dl-analyst` | `athena-analyst` | **Inline** |

The engineer has no policy of its own; it comes from the group. The **Groups** tab confirms it: `dl-engineer-1` lists `tini-dl-engineers`, and `dl-analyst` lists no groups.

![dl-engineer-1 Permissions tab: tini-dl-lake-browse-policy attached via the group tini-dl-engineers; dl-analyst's policy is inline](images/screenshot/lab1/12-iam-attached-via-group.svg)
*Figure 1.18: a user's Permissions tab: ① its policies, ② Attached via the group. Illustration.*

#### Step 5: Test it by signing in as each user

Use a **private (incognito) browser window**, so you stay signed in as the administrator in your normal window. The sign-in page is the **Console sign-in URL** from 1.5: `https://<ACCOUNT_ID>.signin.aws.amazon.com/console`.

1. In the private window, sign in as `dl-engineer-1` and open **S3** ①. The two buckets are listed. Open `<LAKE_BUCKET>`: you see `bronze/`, `gold/`, `landing/`, `scripts/` and `silver/`. Now try **Create folder**: it fails with *Access Denied*, because the group may look but not change anything.
2. Sign out, then sign in as `dl-analyst` in the private window and open **S3** ②. The page shows **"You don't have permissions to list buckets"**. Nothing in its own policy allows S3 listing, and it isn't in the group.

![Two S3 Buckets pages side by side: dl-engineer-1, a member of tini-dl-engineers, sees the two buckets and the lake folders; dl-analyst, in no group, sees You don't have permissions to list buckets](images/screenshot/lab1/07-s3-member-vs-solo.svg)
*Figure 1.19: the same S3 page for a group member (left) and the user outside the group (right). Illustration.*

#### Step 6: Change the membership, not the policy

1. In your administrator window open **IAM → User groups → `tini-dl-engineers`**. On the **Users** tab choose **Add users**, tick `dl-analyst` and choose **Add users**.
2. In the private window, still signed in as `dl-analyst`, refresh the S3 page. The buckets now appear: `dl-analyst` inherited the group's policy the moment it joined.
3. Back in the administrator window, on the group's **Users** tab tick `dl-analyst` and choose **Remove**. Refresh the S3 page as `dl-analyst`: the error is back.

![User group tini-dl-engineers, Users tab: Add users and Remove, with dl-analyst ticked](images/screenshot/lab1/13-iam-group-membership.svg)
*Figure 1.20: the group's Users tab: ① Add users, ② the added user, ③ Remove. Illustration.*

**Leave `dl-analyst` out of the group.** Labs 6 and 9 depend on the analyst having no access to the lake bucket except through Lake Formation.

> **Teaching points:**
> - Permissions in IAM are **allowed** by policies. A user that no policy allows is denied, without any "deny" rule (an *implicit deny*).
> - A user's permissions are its own policies **plus** the policies of every group it is in. To give or take away access, change the membership; the policy stays the same.
> - Groups hold **users only**. A group can't contain another group or a role, and you can't sign in "as a group".
> - **Lake Formation can't grant to an IAM group.** Its principals are IAM users and roles (and SAML or IAM Identity Center users and groups). That is why Labs 6 and 9 grant to the user `dl-analyst`. In a company, analysts usually sign in through IAM Identity Center, and Lake Formation grants go to Identity Center groups.

✅ **Checkpoint:**
- **S3** lists both buckets, and the lake bucket has five folders.
- **IAM → Roles** lists `tini-dl-glue-role` (2 policies), `tini-dl-dms-s3-role` and `dms-vpc-role`.
- **IAM → Users** lists `dl-analyst` with the inline policy `athena-analyst` and no groups.
- **Athena → Workgroups** lists `dl-analysts`.
- **IAM → User groups** lists `tini-dl-engineers` with 3 users and the policy `tini-dl-lake-browse-policy`.

---

## Lab 2: Lake Formation foundation

> ⚠️ Do this lab **before** creating any databases. The settings in 2.1 only apply to databases and tables created afterwards.

All of Lab 2 is in the **AWS Lake Formation** console.

### 2.1 Make yourself the data lake administrator and switch off IAM-only mode

1. Open the **AWS Lake Formation** console. If a **Welcome to Lake Formation** box appears, keep **Add myself** selected and choose **Get started**. You are now a data lake administrator; skip step 2.
2. Otherwise, in the left menu choose **Administration → Administrative roles and tasks**. Under **Data lake administrators** choose **Add**, pick your IAM user or role, and choose **Confirm**. (If you signed in through single sign-on, choose the role you are using, shown in the account menu at the top right.)
3. In the left menu choose **Administration → Data Catalog settings** ①. Untick both boxes ②:
   - **Use only IAM access control for new databases**
   - **Use only IAM access control for new tables in new databases**
4. Choose **Save** ③.

![Lake Formation Data Catalog settings: both "Use only IAM access control" boxes unticked, then Save](images/screenshot/lab2/01-lf-catalog-settings.svg)
*Figure 2.1: Administration → Data Catalog settings. Illustration.*

> **Teaching point:** with those boxes ticked, Lake Formation quietly grants every new database and table to `IAMAllowedPrincipals`, so plain IAM policies keep deciding access. Unticking them puts Lake Formation in charge: from now on, a principal sees a table only if Lake Formation says so.

### 2.2 Register the lake locations

Registering a path tells Lake Formation: "you control access to the files under here".

1. In the left menu choose **Administration → Data lake locations**, then **Register location**.
2. For **Amazon S3 path** enter `s3://<LAKE_BUCKET>/bronze` ① (or choose **Browse** and pick the folder).
3. Keep **IAM role: AWSServiceRoleForLakeFormationDataAccess** ② (the service-linked role) and **Permission mode: Lake Formation** ③. Choose **Register location** ④.
4. Repeat for `s3://<LAKE_BUCKET>/silver` and `s3://<LAKE_BUCKET>/gold`.

![Register location: the S3 path of the bronze folder, the service-linked role, Lake Formation permission mode, and the Register location button](images/screenshot/lab2/02-lf-register-location.svg)
*Figure 2.2: Administration → Data lake locations → Register location. Illustration.*

`landing/` and `scripts/` are not registered: no one queries them through the catalog.

### 2.3 Create one database per layer

1. In the left menu choose **Data Catalog → Databases**, then **Create database**.
2. For **Name** enter `bronze_db`. For **Location** enter `s3://<LAKE_BUCKET>/bronze/`.
3. Check that **Use only IAM access control for new tables in this database** is **unticked** (it follows the 2.1 setting). Choose **Create database**.
4. Repeat for `silver_db` (location `s3://<LAKE_BUCKET>/silver/`) and `gold_db` (location `s3://<LAKE_BUCKET>/gold/`).

![Lake Formation Create database: name bronze_db, location in the bronze folder, the IAM-only box unticked](images/screenshot/lab2/05-lf-create-database.svg)
*Figure 2.3: Data Catalog → Databases → Create database. Illustration.*

### 2.4 Grant the Glue role what it needs

The Glue role needs three kinds of Lake Formation permission on each layer. You give them in three grants; each grant covers all three layers at once.

**Grant 1: data location access** (create tables that point at the layer's S3 path)

1. In the left menu choose **Permissions → Data locations**, then **Grant**.
2. **IAM users and roles:** `tini-dl-glue-role` ①. **Storage locations:** add `s3://<LAKE_BUCKET>/bronze`, `s3://<LAKE_BUCKET>/silver` and `s3://<LAKE_BUCKET>/gold` ②. Choose **Grant** ③.

![Grant data location access: the principal tini-dl-glue-role and three storage locations](images/screenshot/lab2/03-lf-grant-data-location.svg)
*Figure 2.4: Permissions → Data locations → Grant. Illustration.*

**Grant 2: the databases** (create and alter tables)

1. In the left menu choose **Permissions → Data lake permissions**, then **Grant**.
2. **Principals:** IAM users and roles → `tini-dl-glue-role` ①.
3. **LF-Tags or catalog resources:** **Named Data Catalog resources** ②. **Databases:** choose `bronze_db`, `silver_db` and `gold_db` ③. Leave **Tables** empty.
4. **Database permissions:** tick **Super** ④ (all permissions on the database). Leave **Grantable permissions** empty. Choose **Grant** ⑤.

![Grant data lake permissions: the Glue role, named resources, three databases, and the Super permission](images/screenshot/lab2/04-lf-grant-permissions.svg)
*Figure 2.5: Permissions → Data lake permissions → Grant. The same form is used for every grant in the course. Illustration.*

**Grant 3: every table in the databases** (read and write, current and future tables)

1. **Data lake permissions → Grant** again, principal `tini-dl-glue-role`, **Named Data Catalog resources**, databases `bronze_db`, `silver_db` and `gold_db`.
2. This time, for **Tables** choose **All tables**.
3. **Table permissions:** tick **Super**. Choose **Grant**.

### 2.5 Let yourself query the tables

Being a data lake administrator lets you *grant* anything, but it does not let you *read* tables that another principal (the Glue role) creates. Grant yourself read access so you can check each lab's output in Athena:

1. **Permissions → Data lake permissions → Grant.**
2. **Principals:** your own IAM user or role (the one from 2.1).
3. **Named Data Catalog resources:** databases `bronze_db`, `silver_db` and `gold_db`; **Tables: All tables**.
4. **Table permissions:** tick **Select** and **Describe**. Choose **Grant**.

![Lake Formation Grant: your own user or role, the three databases, All tables, Select and Describe](images/screenshot/lab2/06-lf-grant-yourself.svg)
*Figure 2.6: granting yourself read access: ① you, ② all tables, ③ Select and Describe, ④ Grant. Illustration.*

✅ **Checkpoint:** **Permissions → Data lake permissions** lists `tini-dl-glue-role` on the three databases and on their tables, and your own principal with Select and Describe. **Administration → Data lake locations** lists three paths.

---

## Lab 3: SQL Server 2022 in Docker on EC2

The source is a Docker container, not an AWS-managed database. We run it on EC2 only to give DMS a stable, private network route. In a real hybrid design, the same port is reached from a data center over **Site-to-Site VPN or Direct Connect**. Do not expose SQL Server port 1433 to the internet.

### 3.1 Create the Docker host

SQL Server runs inside Docker on a Linux server, so this lab is the one place where you type commands. You type them in **EC2 Instance Connect**, a terminal that opens in a browser tab from the EC2 console. You don't need CloudShell, an SSH client or a key file.

**Launch the instance.** Open the **EC2** console and choose **Launch instance**:

| Setting | Value |
|---|---|
| Name | `tini-dl-sqlserver` |
| Application and OS image | **Amazon Linux 2023** (the default Amazon Linux AMI) |
| Instance type | `t3.large` (SQL Server needs at least 2 GB; 8 GB is smoother for class) |
| Key pair | **Proceed without a key pair** (Instance Connect sends a temporary key) |
| Network settings → **Edit** | the **default VPC** (DMS will use the same VPC); **Auto-assign public IP: Enable** |
| Firewall (security groups) | **Create security group** named `tini-dl-sqlserver-sg`, with the single rule below |
| Configure storage | 30 GiB, gp3 |

Security group rule: **Type SSH**, port 22, **Source type: Custom**, and as the source choose the prefix list **`com.amazonaws.us-east-1.ec2-instance-connect`** ① (use your region's name). That lets only the Instance Connect service reach port 22. Add **no** rule for 1433.

![EC2 launch, network settings: default VPC, public IP enabled, the new security group with one SSH rule from the EC2 Instance Connect prefix list](images/screenshot/lab3/01-ec2-network-settings.svg)
*Figure 3.1: Launch instance → Network settings. Illustration.*

Choose **Launch instance**, then **View all instances**. Wait until **Instance state** is *Running* and **Status check** shows *2/2 checks passed*.

**Open a terminal.** Select `tini-dl-sqlserver` and choose **Connect** ①. On the **EC2 Instance Connect** tab, keep **Connect using EC2 Instance Connect** and the user name `ec2-user` ②, and choose **Connect** ③. A terminal opens in a new browser tab.

![EC2 Connect page: the EC2 Instance Connect tab, the user name ec2-user and the Connect button](images/screenshot/lab3/02-ec2-instance-connect.svg)
*Figure 3.2: Connect to instance → EC2 Instance Connect. Illustration.*

> **Pasting in the terminal:** to create a file such as `compose.yaml`, type `cat > compose.yaml` and press Enter, paste the file's contents (Ctrl+Shift+V, or right-click → Paste), press Enter, then press **Ctrl+D**. Check it with `cat compose.yaml`. The labs use this for every file you create on the instance.
>
> **Or fetch the file:** every file the labs create on the instance is also in the course's `lab-files/sqlserver/` folder (`compose.yaml`, `seed.sql`, `enable-cdc.sql`, `changes.sql`). If the course page is online, you can download one straight onto the instance, for example `curl -fO <COURSE_URL>/lab-files/sqlserver/seed.sql`, where `<COURSE_URL>` is the page's address without `index.html`. Then set the passwords in it with `nano seed.sql` (Ctrl+O, Enter, Ctrl+X to save and exit).

Install Docker:

```bash
sudo dnf update -y
sudo dnf install -y docker
sudo systemctl enable --now docker
sudo usermod -aG docker ec2-user
mkdir -p ~/.docker/cli-plugins
curl -sSL https://github.com/docker/compose/releases/latest/download/docker-compose-linux-x86_64 \
  -o ~/.docker/cli-plugins/docker-compose
chmod +x ~/.docker/cli-plugins/docker-compose
exit
```

`exit` closes the terminal. Choose **Connect** again so the new `docker` group membership takes effect, then check: `docker compose version`.

> **Teaching point:** EC2 is the network host; SQL Server is still an independently packaged container. DMS connects to the EC2 private IP and Docker publishes that traffic to container port 1433.

### 3.2 Start SQL Server

In the Instance Connect terminal, create `compose.yaml` (`cat > compose.yaml`, paste, Ctrl+D). Replace both example passwords with strong lab-only values and save them in your password manager.

**Download:** [compose.yaml](lab-files/sqlserver/compose.yaml), or copy it from the box below.

```yaml
services:
  sqlserver:
    image: mcr.microsoft.com/mssql/server:2022-latest
    container_name: tini-dl-sqlserver
    hostname: tini-dl-sqlserver
    environment:
      ACCEPT_EULA: "Y"
      MSSQL_PID: "Developer"
      MSSQL_SA_PASSWORD: "<Strong-SA-password>"
      MSSQL_AGENT_ENABLED: "true"
    ports:
      - "1433:1433"
    volumes:
      - sqlserver-data:/var/opt/mssql
    restart: unless-stopped
    healthcheck:
      test: ["CMD-SHELL", "/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P '<Strong-SA-password>' -C -Q 'SELECT 1' || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 18

volumes:
  sqlserver-data:
```

```bash
docker compose up -d
docker compose ps
docker logs tini-dl-sqlserver --tail 30
```

![Instance Connect terminal: cat > compose.yaml, docker compose up -d, docker compose ps showing healthy, and the log line SQL Server is now ready for client connections](images/screenshot/lab3/04-terminal-compose-up.svg)
*Figure 3.3: starting SQL Server: ① create the file, ② start it, ③ healthy, ④ ready. Illustration.*

✅ **Checkpoint:** `docker compose ps` reports `healthy`, and the log contains `SQL Server is now ready for client connections`.

### 3.3 Create and seed `amerimed`

The source is the **AmeriMed healthcare** clinic database: five related tables in which patients see doctors in encounters, and encounters lead to prescriptions for medications.

```text
 Patients ──1:N── Encounters ──N:1── Doctors
 (PatientID)        │  ▲
                    │  └─ ParentEncounterID (optional link to an earlier encounter)
                   1:N
                    │
              Prescriptions ──N:1── Medications
              (EncounterID)         (MedicationID)
```

| Table | Role | Rows | Key | Business key |
|---|---|---|---|---|
| `Patients` | master | 5 | `PatientID` | `PatientNumber` |
| `Doctors` | master | 5 | `DoctorID` | `LicenseNumber` |
| `Medications` | master | 5 | `MedicationID` | `MedicationCode` |
| `Encounters` | transaction | 12 | `EncounterID` | `EncounterReference` |
| `Prescriptions` | transaction | 5 | `PrescriptionID` | `PrescriptionReference` |

In the terminal, create `seed.sql` the same way with the script below. SQL Server enforces every primary key, foreign key and CHECK rule, but the text is **messy on purpose**: encounter references carry leading and trailing spaces, one encounter charge is unknown (`NULL`) and another is a real zero, patient 5 has no encounters, and most encounters have no prescription. Bronze exploration and Silver cleaning will find all of it.

**Download:** [seed.sql](lab-files/sqlserver/seed.sql), or copy it from the box below.

```sql
USE master;
GO
IF DB_ID(N'amerimed') IS NOT NULL BEGIN
  ALTER DATABASE amerimed SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
  DROP DATABASE amerimed;
END;
GO
CREATE DATABASE amerimed;
GO
ALTER DATABASE amerimed SET RECOVERY FULL;
GO
USE amerimed;
GO

CREATE TABLE dbo.Patients (
  PatientID     int          NOT NULL CONSTRAINT PK_Patients PRIMARY KEY,
  PatientName   nvarchar(80) NOT NULL,
  PatientNumber varchar(20)  NOT NULL CONSTRAINT UQ_Patients_PatientNumber UNIQUE,
  Region        varchar(10)  NOT NULL,
  CONSTRAINT CK_Patients_Name CHECK (LEN(LTRIM(RTRIM(PatientName))) > 0)
);
CREATE TABLE dbo.Doctors (
  DoctorID      int          NOT NULL CONSTRAINT PK_Doctors PRIMARY KEY,
  DoctorName    nvarchar(80) NOT NULL,
  LicenseNumber varchar(20)  NOT NULL CONSTRAINT UQ_Doctors_LicenseNumber UNIQUE,
  Specialty     varchar(30)  NOT NULL,
  CONSTRAINT CK_Doctors_Name CHECK (LEN(LTRIM(RTRIM(DoctorName))) > 0)
);
CREATE TABLE dbo.Medications (
  MedicationID   int           NOT NULL CONSTRAINT PK_Medications PRIMARY KEY,
  MedicationName nvarchar(80)  NOT NULL,
  MedicationCode varchar(20)   NOT NULL CONSTRAINT UQ_Medications_MedicationCode UNIQUE,
  UnitCost       decimal(12,2) NOT NULL CONSTRAINT CK_Medications_UnitCost CHECK (UnitCost >= 0),
  CONSTRAINT CK_Medications_Name CHECK (LEN(LTRIM(RTRIM(MedicationName))) > 0)
);
CREATE TABLE dbo.Encounters (
  EncounterID        int               NOT NULL CONSTRAINT PK_Encounters PRIMARY KEY,
  PatientID          int               NOT NULL CONSTRAINT FK_Encounters_Patients REFERENCES dbo.Patients (PatientID),
  EncounterReference nvarchar(80)      NOT NULL CONSTRAINT UQ_Encounters_Reference UNIQUE,
  EncounterType      varchar(10)       NOT NULL CONSTRAINT CK_Encounters_Type CHECK (EncounterType IN ('A','B','C')),
  Status             varchar(10)       NOT NULL CONSTRAINT DF_Encounters_Status DEFAULT ('Open')
                                                CONSTRAINT CK_Encounters_Status CHECK (Status IN ('Open','Closed','Pending')),
  Charge             decimal(12,2)     NULL     CONSTRAINT CK_Encounters_Charge CHECK (Charge >= 0),
  ServiceUnits       int               NOT NULL CONSTRAINT CK_Encounters_ServiceUnits CHECK (ServiceUnits > 0),
  EncounterDate      date              NOT NULL,
  StartedAt          datetime2(3)      NOT NULL,
  RecordedAt         datetimeoffset(3) NOT NULL,
  Note               nvarchar(100)     NULL,
  BackupNote         nvarchar(100)     NULL,
  ParentEncounterID  int               NULL     CONSTRAINT FK_Encounters_Parent REFERENCES dbo.Encounters (EncounterID),
  DoctorID           int               NOT NULL CONSTRAINT FK_Encounters_Doctors REFERENCES dbo.Doctors (DoctorID),
  CONSTRAINT CK_Encounters_NotOwnParent CHECK (ParentEncounterID IS NULL OR ParentEncounterID <> EncounterID),
  CONSTRAINT CK_Encounters_Reference CHECK (LEN(LTRIM(RTRIM(EncounterReference))) > 0)
);
CREATE TABLE dbo.Prescriptions (
  PrescriptionID        int         NOT NULL CONSTRAINT PK_Prescriptions PRIMARY KEY,
  EncounterID           int         NOT NULL CONSTRAINT FK_Prescriptions_Encounters REFERENCES dbo.Encounters (EncounterID),
  MedicationID          int         NOT NULL CONSTRAINT FK_Prescriptions_Medications REFERENCES dbo.Medications (MedicationID),
  PrescriptionReference varchar(20) NOT NULL CONSTRAINT UQ_Prescriptions_Reference UNIQUE,
  Quantity              int         NOT NULL CONSTRAINT CK_Prescriptions_Quantity CHECK (Quantity > 0),
  CONSTRAINT CK_Prescriptions_Reference CHECK (LEN(LTRIM(RTRIM(PrescriptionReference))) > 0)
);
GO

-- Parents before children
INSERT dbo.Patients (PatientID, PatientName, PatientNumber, Region) VALUES
 (1, N'Patients Alpha', 'PAT-1', 'North'), (2, N'Patients Beta', 'PAT-2', 'South'),
 (3, N'Patients Gamma', 'PAT-3', 'North'), (4, N'Patients Delta', 'PAT-4', 'West'),
 (5, N'Patients Unused', 'PAT-5', 'East');

INSERT dbo.Doctors (DoctorID, DoctorName, LicenseNumber, Specialty) VALUES
 (1, N'Doctor 1', 'LIC-1', 'General'), (2, N'Doctor 2', 'LIC-2', 'Cardiology'),
 (3, N'Doctor 3', 'LIC-3', 'General'), (4, N'Doctor 4', 'LIC-4', 'Dermatology'),
 (5, N'Doctor 5', 'LIC-5', 'Neurology');

INSERT dbo.Medications (MedicationID, MedicationName, MedicationCode, UnitCost) VALUES
 (1, N'Training medication 1', 'MED-1', 5), (2, N'Training medication 2', 'MED-2', 10),
 (3, N'Training medication 3', 'MED-3', 15), (4, N'Training medication 4', 'MED-4', 20),
 (5, N'Training medication 5', 'MED-5', 25);

INSERT dbo.Encounters (EncounterID, PatientID, EncounterReference, EncounterType, Status, Charge,
  ServiceUnits, EncounterDate, StartedAt, RecordedAt, Note, BackupNote, ParentEncounterID, DoctorID) VALUES
 (1,  1, N'  Alpha-One  ', 'A', 'Open',    100,  1, '20240101', '2024-01-01T12:30:45.123', '2024-01-01T12:30:45.123+00:00', NULL,         N'backup', NULL, 1),
 (2,  1, N'beta-Two',      'B', 'Closed',  200,  2, '20240102', '2024-01-02T12:30:45.123', '2024-01-02T12:30:45.123+00:00', N'confirmed', NULL,      1,    2),
 (3,  2, N'Gamma-Three ',  'C', 'Pending', 200,  3, '20240102', '2024-01-02T12:30:45.123', '2024-01-02T12:30:45.123+00:00', N'confirmed', N'backup', 1,    3),
 (4,  2, N' Delta-Four',   'A', 'Open',    NULL, 4, '20240103', '2024-01-03T12:30:45.123', '2024-01-03T12:30:45.123+00:00', NULL,         NULL,      2,    4),
 (5,  3, N'Echo-Five',     'B', 'Closed',  50,   1, '20240201', '2024-02-01T12:30:45.123', '2024-02-01T12:30:45.123+00:00', N'confirmed', N'backup', 2,    1),
 (6,  3, N'ALPHA-Six',     'C', 'Pending', 300,  2, '20240210', '2024-02-10T12:30:45.123', '2024-02-10T12:30:45.123+00:00', N'confirmed', NULL,      3,    2),
 (7,  4, N'Zero-Seven',    'A', 'Open',    0,    3, '20240229', '2024-02-29T12:30:45.123', '2024-02-29T12:30:45.123+00:00', NULL,         N'backup', 3,    3),
 (8,  4, N'Review-Eight',  'B', 'Closed',  150,  4, '20240301', '2024-03-01T12:30:45.123', '2024-03-01T12:30:45.123+00:00', N'confirmed', NULL,      4,    4),
 (9,  4, N'Zulu-Nine',     'C', 'Pending', 300,  1, '20240310', '2024-03-10T12:30:45.123', '2024-03-10T12:30:45.123+00:00', N'confirmed', N'backup', 4,    1),
 (10, 4, N'Iota-Ten',      'A', 'Open',    80,   2, '20241103', '2024-11-03T12:30:45.123', '2024-11-03T12:30:45.123+00:00', NULL,         NULL,      5,    2),
 (11, 1, N'Kappa-Eleven',  'B', 'Closed',  120,  3, '20241231', '2024-12-31T12:30:45.123', '2024-12-31T12:30:45.123+00:00', N'confirmed', N'backup', 5,    3),
 (12, 2, N'Last-Twelve',   'C', 'Pending', 200,  4, '20250101', '2025-01-01T12:30:45.123', '2025-01-01T12:30:45.123+00:00', N'confirmed', NULL,      6,    4);

INSERT dbo.Prescriptions (PrescriptionID, EncounterID, MedicationID, PrescriptionReference, Quantity) VALUES
 (1, 1, 1, 'RX-1', 2), (2, 1, 2, 'RX-2', 3), (3, 2, 3, 'RX-3', 1),
 (4, 3, 1, 'RX-4', 2), (5, 6, 4, 'RX-5', 4);
GO

CREATE LOGIN dms_user WITH PASSWORD = '<Strong-DMS-password>', CHECK_POLICY = ON;
CREATE USER dms_user FOR LOGIN dms_user;
ALTER ROLE db_owner ADD MEMBER dms_user;
GRANT VIEW DEFINITION TO dms_user;
GO
SELECT 'Patients' AS table_name, COUNT(*) AS row_count FROM dbo.Patients
UNION ALL SELECT 'Doctors', COUNT(*) FROM dbo.Doctors
UNION ALL SELECT 'Medications', COUNT(*) FROM dbo.Medications
UNION ALL SELECT 'Encounters', COUNT(*) FROM dbo.Encounters
UNION ALL SELECT 'Prescriptions', COUNT(*) FROM dbo.Prescriptions;
SELECT SUM(Charge) AS known_encounter_charges FROM dbo.Encounters;
GO
```

Copy it into the container and run it with `sqlcmd`:

```bash
docker cp seed.sql tini-dl-sqlserver:/tmp/seed.sql
docker exec tini-dl-sqlserver /opt/mssql-tools18/bin/sqlcmd \
  -S localhost -U sa -P '<Strong-SA-password>' -C -b -i /tmp/seed.sql
```

The terminal shows the copy ② and the `sqlcmd` run ③, then the two result sets at the end of the script ④ ⑤:

![EC2 Instance Connect terminal: cat > seed.sql, docker cp, the sqlcmd command, and the output with row counts 5, 5, 5, 12, 5 and known charges 1700.00](images/screenshot/lab3/03-terminal-seed.svg)
*Figure 3.4: creating `seed.sql` ① and running it in the Instance Connect terminal. Illustration.*

✅ **Checkpoint:** counts are 5, 5, 5, 12 and 5, and the known encounter charges total **1700** (encounter 4's charge is unknown).

### 3.4 Prepare SQL Server for ongoing replication

DMS uses SQL Server replication for these primary-key tables. A self-managed SQL Server source needs full recovery, a full backup, SQL Server Agent and a local distribution database. Run:

**Download:** [enable-cdc.sql](lab-files/sqlserver/enable-cdc.sql), or copy it from the box below.

```sql
USE master;
GO
BACKUP DATABASE amerimed TO DISK = N'/var/opt/mssql/data/amerimed-full.bak' WITH INIT;
GO
DECLARE @server sysname = @@SERVERNAME;
EXEC sys.sp_adddistributor @distributor=@server, @password=N'<Strong-Distributor-password>';
EXEC sys.sp_adddistributiondb @database=N'distribution';
EXEC sys.sp_adddistpublisher @publisher=@server, @distribution_db=N'distribution', @security_mode=1;
GO
GRANT VIEW SERVER STATE TO dms_user;
GO
USE msdb;
GO
CREATE USER dms_user FOR LOGIN dms_user;
GRANT SELECT ON dbo.backupset TO dms_user;
GRANT SELECT ON dbo.backupmediafamily TO dms_user;
GRANT SELECT ON dbo.backupfile TO dms_user;
GO
EXEC sys.sp_get_distributor;
GO
```

Create it as `enable-cdc.sql` in the terminal, then run it with the same pattern:

```bash
docker cp enable-cdc.sql tini-dl-sqlserver:/tmp/enable-cdc.sql
docker exec tini-dl-sqlserver /opt/mssql-tools18/bin/sqlcmd \
  -S localhost -U sa -P '<Strong-SA-password>' -C -b -i /tmp/enable-cdc.sql
```

![Instance Connect terminal: running enable-cdc.sql, the full backup messages, and sp_get_distributor returning installed 1 and tini-dl-sqlserver](images/screenshot/lab3/05-terminal-enable-cdc.svg)
*Figure 3.5: running `enable-cdc.sql`: ③ the backup, ④ the distributor. Illustration.*

✅ **Checkpoint:** `sp_get_distributor` returns `tini-dl-sqlserver`, and SQL Server Agent is running.

> **Teaching point:** the initial backup establishes a recoverable log chain. DMS then reads transaction-log changes through SQL Server replication; primary keys identify the row affected by an update or delete.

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
| VPC | same VPC as the SQL Server EC2 host |
| Publicly accessible | No |

![DMS Create replication instance: name tini-dl-dms, dms.t3.medium, Single-AZ, 20 GiB, the SQL Server host's VPC, not publicly accessible](images/screenshot/lab4/04-dms-replication-instance.svg)
*Figure 4.1: DMS → Replication instances → Create. Illustration.*

After DMS creates the replication instance, note its security group. Edit the **SQL Server EC2 security group** and add one inbound rule: TCP 1433 with the **DMS replication instance's security group** as the source. Do not use `0.0.0.0/0`.

![EC2 security group inbound rules: SSH from the Instance Connect prefix list, and MS SQL 1433 from the DMS replication instance's security group](images/screenshot/lab4/05-ec2-sg-1433-from-dms.svg)
*Figure 4.2: the SQL Server security group: ① the 1433 rule from DMS, ② Save rules. Illustration.*

#### 4A.2 Source endpoint (SQL Server)

In **EC2 → Instances**, copy the **private IPv4 address** of `tini-dl-sqlserver`.

**DMS → Endpoints → Create endpoint → Source**:

| Setting | Value |
|---|---|
| Endpoint identifier | `tini-dl-sqlserver-source` |
| Source engine | Microsoft SQL Server |
| Server / port | EC2 private IPv4 / `1433` |
| SSL mode | none (private classroom VPC only) |
| User / password | `dms_user` / the DMS password from Lab 3 |
| Database name | `amerimed` |
| Extra connection attribute | `SetUpMsCdcForTables=true` |

Click **Run test** against `tini-dl-dms` → it must show *successful*.

![DMS Create endpoint, Source: SQL Server on the private IP, port 1433, dms_user, database amerimed, SetUpMsCdcForTables=true, and a successful test](images/screenshot/lab4/06-dms-source-endpoint.svg)
*Figure 4.3: the source endpoint: ① Source, ② the private IP, ③ the extra attribute, ④ Run test. Illustration.*

#### 4A.3 Target endpoint (S3 Bronze)

**DMS → Endpoints → Create endpoint**:

1. **Endpoint type: Target endpoint**. **Endpoint identifier:** `tini-dl-bronze`. **Target engine: Amazon S3**.
2. **Amazon Resource Name (ARN) for service access role:** paste the ARN of `tini-dl-dms-s3-role` (Lab 1.4) ①.
3. **Bucket name:** `<LAKE_BUCKET>`. **Bucket folder:** `bronze/dms` ②.
4. Open **Endpoint settings**, choose **Use endpoint connection attributes**, and paste this into **Extra connection attributes** ③, as one line:

   ```text
   dataFormat=parquet;parquetVersion=PARQUET_2_0;parquetTimestampInMillisecond=true;includeOpForFullLoad=true;timestampColumnName=dms_commit_ts;
   ```

5. Under **Test endpoint connection**, choose the replication instance `tini-dl-dms` and **Run test** ④. When it shows *successful*, choose **Create endpoint**.

![DMS Create endpoint for S3: the service access role ARN, bucket name and folder, the extra connection attributes, and Run test](images/screenshot/lab4/01-dms-s3-endpoint.svg)
*Figure 4.4: DMS → Endpoints → Create endpoint (target: Amazon S3). Illustration.*

What the settings do:

| Setting | Effect |
|---|---|
| `dataFormat=parquet` | Columnar files, cheap to scan with Athena |
| `includeOpForFullLoad=true` | Adds an `Op` column (`I`, `U`, `D`) to full-load rows too, so every Bronze row has the same shape |
| `timestampColumnName=dms_commit_ts` | Adds `dms_commit_ts`: when the change happened. Silver uses it to pick the latest version of each row |

#### 4A.4 Migration task: full load + CDC

**DMS → Database migration tasks → Create task**:

| Setting | Value |
|---|---|
| Task identifier | `tini-dl-amerimed-to-bronze` |
| Replication instance / source / target | `tini-dl-dms` / `tini-dl-sqlserver-source` / `tini-dl-bronze` |
| Migration type | **Migrate existing data and replicate ongoing changes** |
| Table mappings → **Add new selection rule** | schema: **Enter a schema** `dbo`, table name `%`, action **Include** |
| Migration task startup configuration | **Automatically on create** |

![DMS Create task: the three names, Migrate existing data and replicate ongoing changes, the selection rule dbo / % / Include, start automatically](images/screenshot/lab4/07-dms-create-task.svg)
*Figure 4.5: DMS → Database migration tasks → Create task. Illustration.*

Choose **Create task**. When **Status** shows **Load complete, replication ongoing**, open the **Table statistics** tab: five tables, with 5, 5, 5, 12 and 5 rows loaded.

![DMS task status Load complete, replication ongoing, and the Table statistics tab with full load rows 5, 12, 5, 5, 5](images/screenshot/lab4/08-dms-table-statistics.svg)
*Figure 4.6: ① the task status, ② Table statistics, ③ the loaded rows. Illustration.*

Then open the **S3** console and browse to `<LAKE_BUCKET>` → `bronze/` → `dms/` → `dbo/`. There is one folder per table, each with a `LOAD00000001.parquet` file:

```text
bronze/dms/dbo/Doctors/LOAD00000001.parquet
bronze/dms/dbo/Encounters/LOAD00000001.parquet
bronze/dms/dbo/Medications/LOAD00000001.parquet
bronze/dms/dbo/Patients/LOAD00000001.parquet
bronze/dms/dbo/Prescriptions/LOAD00000001.parquet
```

DMS keeps the SQL Server names, so folders and columns are PascalCase (`Encounters/`, `EncounterReference`). Leave the task running; Lab 10 uses it for CDC.

### 4B. File → Bronze with a Glue job

#### 4B.1 Drop the file in landing

Encounters store a one-letter `EncounterType`. The clinic's reference team sends the meaning of each code as a spreadsheet export. Like most hand-made files, it is messy: mixed case, trailing spaces, a duplicate and a code (`D`) the clinic database does not allow.

```text
encounter_type,description
a ,office visit
B,Follow-up
b,follow-up
c,TELEHEALTH
D ,Home visit
```

1. Download the file: right-click [encounter_types.csv](lab-files/encounter_types.csv) → **Save link as** (or save the text above as `encounter_types.csv`; keep the spaces after `a` and `D`).
2. In the **S3** console open `<LAKE_BUCKET>` → `landing/`. Choose **Create folder**, name it `encounter_types`, and open it.
3. Choose **Upload → Add files**, pick `encounter_types.csv` and choose **Upload**.

The file is now at `s3://<LAKE_BUCKET>/landing/encounter_types/encounter_types.csv`.

![S3 folder landing/encounter_types/ with encounter_types.csv uploaded, its S3 URI, and the messy file contents](images/screenshot/lab4/09-s3-landing-encounter-types.svg)
*Figure 4.7: S3 → `landing/` → `encounter_types/` after the upload ①②. Illustration.*

#### 4B.2 The ingest job

The job copies the file **as is** (no cleaning, which is Silver's job) and only adds load metadata. You create it in the Glue console's script editor; Labs 7 and 8 create their jobs the same way.

1. Open the **AWS Glue** console. In the left menu choose **ETL jobs**, then **Script editor** ①. Keep **Engine: Spark** and **Start fresh**, and choose **Create script**. (If you downloaded the script, you can choose **Upload script** instead of **Start fresh**, pick the `.py` file, and skip step 2.)
2. Delete the sample code in the **Script** tab and paste the script below ②.

**Download:** [ingest_files.py](lab-files/glue/ingest_files.py), or copy it from the box below.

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
      .csv(f"s3://{bucket}/landing/encounter_types/")
      .withColumn("ingest_ts", F.current_timestamp())
      .withColumn("source_file", F.input_file_name()))

df.write.mode("overwrite").parquet(f"s3://{bucket}/bronze/files/encounter_types/")
print(f"rows written: {df.count()}")
job.commit()
```

![Glue script editor: the Script tab with the pasted PySpark code, the Job details tab, and the Save and Run buttons](images/screenshot/lab4/02-glue-script-editor.svg)
*Figure 4.8: ETL jobs → Script editor. Illustration.*

3. Open the **Job details** tab ③ and set these values:


| Setting | Value |
|---|---|
| Name | `dl-ingest-files` (replace *Untitled job*) |
| IAM Role | `tini-dl-glue-role` |
| Type | Spark |
| Glue version | **Glue 5.0** |
| Language | Python 3 |
| Worker type | **G 1X** |
| Requested number of workers | `2` |
| Job bookmark | **Disable** |
| Advanced properties → **Job parameters** | Key `--LAKE_BUCKET`, Value `<LAKE_BUCKET>` (your bucket name, without `s3://`) |

![Glue Job details: name, IAM role, Glue 5.0, worker type and count, job bookmark disabled, and the --LAKE_BUCKET job parameter](images/screenshot/lab4/03-glue-job-details.svg)
*Figure 4.9: the Job details tab. Illustration.*

4. Choose **Save** ④, then **Run** ⑤.
5. Open the **Runs** tab. After a minute or two, **Run status** is *Succeeded*. Choose **Output logs** to open CloudWatch and find the line `rows written: 5`.

> Glue saves the script in its own `aws-glue-assets-<account>-<region>` bucket. The `AWSGlueServiceRole` policy (Lab 1.3) already allows the role to read buckets named `aws-glue-*`, so you don't need to move it to `scripts/`.

✅ **Checkpoint:** in S3, `bronze/files/encounter_types/` contains Parquet files, and the job's output log says `rows written: 5`.

---

## Lab 5: Catalog Bronze with a crawler

Lab 4 left Parquet files in S3, but nothing can query them yet: Athena needs a table definition (columns, types, location) in the **Glue Data Catalog**. A **crawler** reads the files, infers the schema and writes those definitions for you. In this lab you build the crawler in the **AWS Glue console**, run it, check what it created, and then query Bronze in the **Athena console**. No code is needed.

### 5.1 Create the crawler (Glue console)

1. Open the **AWS Glue** console in the region from Lab 1. In the left menu choose **Data Catalog → Crawlers**, then choose **Create crawler** ①.

   ![Glue console: the Crawlers page with the Create crawler button marked 1](images/screenshot/lab5/01-crawlers-list.svg)
   *Figure 5.1: Data Catalog → Crawlers. Illustration.*

2. **Step 1, Set crawler properties.** Enter the name `dl-bronze-crawler` ①. The description is optional (for example, *Catalogs AmeriMed Bronze: 5 DMS tables + encounter_types file feed*). Choose **Next** ②.

   ![Step 1: the crawler name dl-bronze-crawler is entered and Next is marked](images/screenshot/lab5/02-step1-properties.svg)
   *Figure 5.2: Step 1, Set crawler properties. Illustration.*

3. **Step 2, Choose data sources and classifiers.**
   - For *Is your data already mapped to Glue tables?* leave **Not yet** ①.
   - Choose **Add a data source** ②. In the panel, keep **Data source: S3** and **In this account**, and enter the S3 path `s3://<LAKE_BUCKET>/bronze/dms/dbo/` ③ (your bucket name from Lab 1.1). Keep **Crawl all sub-folders** and choose **Add an S3 data source** ④.
   - Choose **Add a data source** again and add the second path, `s3://<LAKE_BUCKET>/bronze/files/`.
   - The **Data sources** list now shows two S3 paths. Leave custom classifiers empty: the built-in classifiers recognise Parquet. Choose **Next**.

   ![Step 2: two S3 data sources, bronze/dms/dbo/ and bronze/files/, and the Add data source panel](images/screenshot/lab5/03-step2-data-sources.svg)
   *Figure 5.3: Step 2, with the Add data source panel open. Illustration.*

   > Why point at `bronze/dms/dbo/` and not at each table folder? The crawler treats each sub-folder (`Patients/`, `Doctors/`, `Encounters/` ...) as one table. One path per source keeps the crawler simple, and a new SQL Server table becomes a new Bronze table on the next run.

4. **Step 3, Configure security settings.** For **Existing IAM role** choose `tini-dl-glue-role` ① (Lab 1.3 created it). Leave **Use Lake Formation credentials for crawling S3 data source** unticked ②: the role already reads the bucket with IAM, and Lab 2.4 gave it Lake Formation permission to create tables in `bronze_db`. Leave the security configuration as *(none)* and choose **Next**.

   ![Step 3: the IAM role tini-dl-glue-role is selected; the Lake Formation credentials box is unticked](images/screenshot/lab5/04-step3-security.svg)
   *Figure 5.4: Step 3, Configure security settings. Illustration.*

5. **Step 4, Set output and scheduling.** For **Target database** choose `bronze_db` ① (Lab 2.3 created it). Leave the table name prefix empty, so the tables are named after their folders. Keep the defaults under **Advanced options**. For **Frequency** keep **On demand** ②: Lab 10 runs the crawler from a Glue Workflow. Choose **Next**.

   ![Step 4: target database bronze_db and frequency On demand](images/screenshot/lab5/05-step4-output.svg)
   *Figure 5.5: Step 4, Set output and scheduling. Illustration.*

6. **Step 5, Review and create.** Check the name, both S3 paths, the role and the database, then choose **Create crawler**.

### 5.2 Run the crawler

1. On the **Crawlers** page, select `dl-bronze-crawler` ① and choose **Run** ②.
2. **State** changes from *Running* to *Stopping* and back to *Ready*. This takes about a minute; refresh the page if needed.
3. When it finishes, **Last run** says *Succeeded* and **Table changes** says **6 created** ③: five DMS tables and the `encounter_types` file feed.

![Crawlers page: dl-bronze-crawler selected, the Run button, and Table changes showing 6 created](images/screenshot/lab5/06-crawler-run.svg)
*Figure 5.6: the crawler after its first run. Illustration.*

If the run fails, open the crawler and choose **View CloudWatch logs**. The most common message is *Insufficient Lake Formation permission(s)*: go back to Lab 2.4 and check the two grants for the Glue role on `bronze/` and `bronze_db`.

### 5.3 Check the tables in the Data Catalog

1. In the left menu choose **Data Catalog → Databases**, then choose `bronze_db`.
2. The **Tables** list shows six tables ①. Each **Location** is one S3 folder and each **Classification** is `parquet`.
3. Choose `encounters` to open its schema ②. The first two columns are `op` and `dms_commit_ts`, which DMS added. Every name is in **lower case**: SQL Server's `EncounterReference` is now `encounterreference`.

![bronze_db: six tables with their S3 locations, and the encounters schema with lower-case column names](images/screenshot/lab5/07-bronze-db-tables.svg)
*Figure 5.7: Data Catalog → Databases → bronze_db. Illustration.*

### 5.4 Query Bronze in the Athena console

You (the administrator) query in the **primary** workgroup. Lab 2.5 gave you SELECT on every Bronze table.

1. Open the **Amazon Athena** console and choose **Launch query editor**. If Athena asks for a **query result location** the first time, choose **Edit settings**, enter `s3://<ATHENA_BUCKET>/results/` (your Athena bucket from Lab 1.1) and choose **Save**.
2. In the **Data** panel on the left, choose **Data source: AwsDataCatalog** and **Database: `bronze_db`** ①. The six tables appear under **Tables**.
3. Choose the **⋮** menu next to `encounters` ②:
   - **Preview Table** writes and runs `SELECT * FROM "bronze_db"."encounters" limit 10;`. Use it to see the raw rows: references with spaces, dates as `yyyyMMdd` strings.
   - **Generate table DDL** shows the `CREATE EXTERNAL TABLE` statement behind the crawler's table (Figure 5.9).
4. Clear the editor, paste the query below and choose **Run** ③ (or press Ctrl+Enter).

```sql
SELECT op, count(*) AS rows
FROM bronze_db.encounters
GROUP BY op;
```

The result is one row, `I | 12`: every full-load row arrives as an insert.

![Athena query editor: database bronze_db selected, the table menu with Preview Table and Generate table DDL, and the query result I 12](images/screenshot/lab5/08-athena-query.svg)
*Figure 5.8: Athena query editor. Illustration.*

Run these too, one at a time. To run one statement from a longer script, highlight it and choose **Run**.

```sql
SHOW TABLES IN bronze_db;
-- doctors, encounter_types, encounters, medications, patients, prescriptions

SELECT * FROM bronze_db.encounter_types;
-- 5 raw rows: codes in mixed case with spaces ('a ', 'B', 'b', 'c', 'D ').
-- Bronze stores them exactly as received; Silver cleans them in Lab 7.

SELECT count(*) AS patients FROM bronze_db.patients;
-- 5
```

The DDL from **Generate table DDL** tells you how Athena reads the files:

![Generate table DDL for bronze_db.encounters: CREATE EXTERNAL TABLE with ParquetHiveSerDe, the S3 LOCATION and the crawler's table properties](images/screenshot/lab5/09-athena-generate-ddl.svg)
*Figure 5.9: the DDL behind the crawler's table. Illustration.*

- ① It is an **external** table: dropping it removes only the definition, never the Parquet files.
- ② **LOCATION** is the S3 folder. Athena reads every file under it, so a new DMS file shows up in the next query without changing the table.
- ③ **TBLPROPERTIES** records `classification = parquet` and which crawler last updated the table.

> **Teaching points**
> - The Glue Data Catalog stores names in lower case, so `EncounterReference` becomes `encounterreference`. Bronze keeps the source's shape; Silver gives the columns readable snake_case names (`encounter_reference`).
> - The crawler could create tables only because of the Lab 2 grants (`DATA_LOCATION_ACCESS` on `bronze/` and `ALL` on `bronze_db`). Ask the class to predict what happens if you revoke one of them and re-run. (Answer: the crawler fails with *Insufficient Lake Formation permission(s)*.)
> - The crawler wrote metadata only. No data was copied: Athena reads the same Parquet files that DMS and the Glue job wrote.

✅ **Checkpoint:** `bronze_db` has six tables, and in Athena `SELECT op, count(*) FROM bronze_db.encounters GROUP BY op` returns `I | 12`.

---

## Lab 6: Explore Bronze with Athena, with PII hidden

The goal: analysts see the **raw** data before any transformation, so they can spot quality issues early, but they never see who the patient is. `patientname` and `patientnumber` identify a person, so they are PII (protected health information in a real clinic).

### 6.1 Grant the analyst Bronze access minus PII

You grant in the **Lake Formation** console, as yourself (the administrator), with **Permissions → Data lake permissions → Grant**: the form from Lab 2.4. Give three grants to the principal **IAM users and roles → `dl-analyst`**, all with **Named Data Catalog resources**:

| # | Database | Tables | Permissions |
|---|---|---|---|
| 1 | `bronze_db` | *(leave empty)* | Database permissions: **Describe** |
| 2 | `bronze_db` | `doctors`, `encounter_types`, `encounters`, `medications`, `prescriptions` | Table permissions: **Select** |
| 3 | `bronze_db` | `patients` | Table permissions: **Select**, with **column-based access** that excludes `patientname` and `patientnumber` (below) |

For grant 3, after you choose the `patients` table and tick **Select**:

1. Under **Data permissions**, choose **Column-based access** ① (in some console versions: **Simple column-based access**).
2. Choose **Exclude columns** ② and pick `patientname` and `patientnumber` ③.
3. Choose **Grant** ④.

![Grant on bronze_db.patients for dl-analyst: Select with column-based access excluding patientname and patientnumber](images/screenshot/lab6/01-lf-column-grant.svg)
*Figure 6.1: a column-level grant that hides the PII columns. Illustration.*

> **Teaching point:** you excluded columns instead of listing the allowed ones. If DMS adds a new column to `patients` later, the analyst sees it automatically, but the two PII columns stay hidden.

### 6.2 Profile the raw data as the analyst

Sign in as the analyst in a **private (incognito) browser window**, so you stay signed in as the administrator in your normal window:

1. Open the **Console sign-in URL** from Lab 1.5 (`https://<ACCOUNT_ID>.signin.aws.amazon.com/console`). Sign in as `dl-analyst` with the lab password, and set a new password when asked. The top bar shows `dl-analyst` ①.
2. Select the same region, open **Athena → Query editor**, and in the **Workgroup** menu at the top right choose **`dl-analysts`** ②. Acknowledge the workgroup's settings if Athena asks.
3. Choose **Data source: AwsDataCatalog**, **Database: `bronze_db`** ③. Only Bronze is listed: the analyst has no grants on Silver or Gold.

![Athena as dl-analyst: workgroup dl-analysts, database bronze_db with its six tables, and query 2's result showing encounters 1, 3 and 4 with spaces inside the brackets](images/screenshot/lab6/02-analyst-athena.svg)
*Figure 6.2: the analyst's Athena query editor, with query 2 run ④ and its result ⑤. Illustration.*

Run the queries one at a time (highlight one and choose **Run**):

```sql
-- 1. What did DMS land? Every full-load row has op = 'I'
SELECT op, count(*) AS rows FROM bronze_db.encounters GROUP BY op;

-- 2. References with leading or trailing spaces: Silver must trim them
SELECT encounterid, '[' || encounterreference || ']' AS raw_reference
FROM bronze_db.encounters
WHERE encounterreference <> trim(encounterreference)
ORDER BY encounterid;

-- 3. Unknown vs zero charges: NULL means unknown, 0 is a real zero
SELECT count(*) AS encounters, count(charge) AS known_charges,
       sum(charge) AS known_total, count_if(charge = 0) AS zero_charges
FROM bronze_db.encounters;

-- 4. The reference file: codes in mixed case, a duplicate and an unknown code
SELECT '[' || encounter_type || ']' AS raw_code, description
FROM bronze_db.encounter_types;

-- 5. Business question: encounters without prescriptions
SELECT e.encounterid
FROM bronze_db.encounters e
LEFT JOIN bronze_db.prescriptions p ON p.encounterid = e.encounterid
WHERE p.prescriptionid IS NULL
ORDER BY e.encounterid;

-- 6. Try the hidden column
SELECT patientname FROM bronze_db.patients LIMIT 5;
```

Expected: query 1 returns `I` 12; query 2 returns encounters 1, 3 and 4; query 3 returns 12, 11, 1700 and 1; query 5 returns 8 encounters (4, 5, 7, 8, 9, 10, 11 and 12). Query 6 fails with a column-not-found or permission error, and `SELECT *` on `patients` returns every column except `patientname` and `patientnumber`.

![Query 3 returns 12 encounters, 11 known charges, 1700.00 and 1 zero charge; query 6 fails with COLUMN_NOT_FOUND for patientname](images/screenshot/lab6/03-analyst-results.svg)
*Figure 6.3: ① query 3's result and ② query 6's error, as `dl-analyst`. Illustration.*

### 6.3 Class discussion: write the cleaning spec

From what the queries found, agree on the Silver rules as a class. This becomes the spec for Lab 7:

| Table | Issue found in Bronze | Silver rule |
|---|---|---|
| all | lower-case run-together names (`encounterreference`) | rename to snake_case (`encounter_reference`) |
| encounters | references with leading or trailing spaces | `trim()`; keep the case, because a reference is an identifier |
| encounters | `Status` and `EncounterType` may arrive in any case (SQL Server compares case-insensitively) | status `initcap(trim())`, type `upper(trim())` |
| encounters | `NULL` charge means unknown | keep `NULL`; never turn it into 0 |
| encounters | `RecordedAt` has a UTC offset and lands as text | convert to a UTC `timestamp` |
| patients, doctors, medications, prescriptions | business keys may vary in case | `upper(trim())` on patient number, license, medication code, prescription reference |
| encounter_types | `a `, `b`, `c` and a duplicate `B` | `upper(trim())`, one row per code |
| encounter_types | code `D` is not a valid encounter type | send to quarantine, not to Silver |
| all | rows that break a source rule (type, status, units, quantity, cost) | send to quarantine; SQL Server blocks them today, but Silver must not trust that |
| all | CDC can produce several versions of a row | keep the latest per key; drop deletes |

---

## Lab 7: Bronze → Silver as Apache Iceberg tables

Silver uses **Apache Iceberg**, an open table format that adds a metadata layer over Parquet files. The data still lives in S3, but each atomic write creates a snapshot. Athena and Glue can query the current table, inspect its history and time travel to an earlier snapshot.

The job's script:

**Download:** [bronze_to_silver.py](lab-files/glue/bronze_to_silver.py), or copy it from the box below.

```python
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
```

Create the job in the Glue console exactly as in Lab 4B.2 (**ETL jobs → Script editor → Spark → Start fresh**), paste the script above, then set the **Job details**:

| Setting | Value |
|---|---|
| Name | `dl-bronze-to-silver` |
| IAM Role | `tini-dl-glue-role` |
| Glue version / Language | Glue 5.0 / Python 3 |
| Worker type / workers | G 1X / `2` |
| Job bookmark | **Disable** |
| Advanced properties → **Use Glue data catalog as the Hive metastore** | ticked (the default) |

Under **Advanced properties → Job parameters**, add three parameters (choose **Add new parameter** for each). `--datalake-formats` ① and `--conf` ② are the two that Lab 4B did not need:

| Key | Value |
|---|---|
| `--LAKE_BUCKET` | `<LAKE_BUCKET>` |
| `--datalake-formats` | `iceberg` |
| `--conf` | the one-line value below, with your bucket name in place of `<LAKE_BUCKET>` |

```text
spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.glue_catalog.warehouse=s3://<LAKE_BUCKET>/silver/ --conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog --conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO
```

> Glue accepts only one `--conf` key, so the extra Spark settings go inside its value, each after its own `--conf`. `--datalake-formats iceberg` adds the Iceberg libraries; the `glue_catalog` settings tell Spark that tables named `glue_catalog.silver_db.*` are Iceberg tables stored in the Glue Data Catalog.

![Glue job parameters for dl-bronze-to-silver: --LAKE_BUCKET, --datalake-formats iceberg, and the one-line --conf value](images/screenshot/lab7/01-glue-iceberg-job-parameters.svg)
*Figure 7.1: Job details → Advanced properties → Job parameters. Illustration.*

Choose **Save**, then **Run**.

Watch the run on the job's **Runs** tab ①, and open **Output logs** ② to read the printed row counts ③: 5, 5, 5, 12, 5 and 3 rows, and `quarantined encounter_types: 1` (every other table quarantines 0).

![Glue Runs tab: the run Succeeded, and the Output logs list each Silver table's quarantined count and row count](images/screenshot/lab7/02-glue-run-output-logs.svg)
*Figure 7.2: the Runs tab and the job's Output logs. Illustration.*

### Verify (as admin, in Athena)

```sql
SELECT 'patients' AS table_name, count(*) AS row_count FROM silver_db.patients
UNION ALL SELECT 'doctors', count(*) FROM silver_db.doctors
UNION ALL SELECT 'medications', count(*) FROM silver_db.medications
UNION ALL SELECT 'encounters', count(*) FROM silver_db.encounters
UNION ALL SELECT 'prescriptions', count(*) FROM silver_db.prescriptions
UNION ALL SELECT 'encounter_types', count(*) FROM silver_db.encounter_types;  -- 5, 5, 5, 12, 5, 3

SELECT encounter_id, '[' || encounter_reference || ']' AS reference, recorded_at
FROM silver_db.encounters WHERE encounter_id IN (1, 3, 4);                       -- no spaces left

SELECT sum(charge) AS known_charges, count(*) - count(charge) AS unknown_charges
FROM silver_db.encounters;                                                       -- 1700, 1

SELECT * FROM silver_db.encounter_types ORDER BY encounter_type;
-- A Office Visit / B Follow-up / C Telehealth   (D is in silver/_quarantine/encounter_types/)

-- Iceberg metadata tables prove this is more than a folder of Parquet files.
SELECT committed_at, snapshot_id, operation
FROM "silver_db"."encounters$snapshots"
ORDER BY committed_at DESC;
```

In the **S3** console, open `<LAKE_BUCKET>` → `silver/`. Each table folder now contains both `data/` and `metadata/`, and `encounters/data/` is split into one folder per month (`encounter_month=2024-01/` …). `silver/_quarantine/encounter_types/` holds the rejected code `D`.

![S3 folder silver/encounters/ with data/ and metadata/, data/ split into encounter_month folders, and the metadata files of an Iceberg table](images/screenshot/lab7/03-s3-iceberg-folders.svg)
*Figure 7.3: S3 → `<LAKE_BUCKET>` → `silver/` → `encounters/`: ① the two folders, ② one data folder per month, ③ the Iceberg metadata. Illustration.*

> **Teaching points**
> - `latest_state` is the heart of CDC handling. Draw a timeline for encounter 4 (Lab 10 will create it): `I` at load, `U` at 08:00 (Pending, 160), `U` at 09:00 (closed, 175) → Silver keeps only 09:00. If the newest change is `D` (prescription 5 in Lab 10), the row disappears from Silver but stays in Bronze for audit.
> - SQL Server's constraints already block bad encounters, so those tables quarantine 0 rows. Silver still checks: the file feed has no constraints (code `D` is quarantined), and a source constraint can be disabled or never existed.
> - Iceberg does not enforce primary or foreign keys. Silver keeps one row per key because `latest_state` makes it so, not because the table refuses duplicates.
> - The first run creates each table; later runs use an Iceberg overwrite transaction. Readers see either the old snapshot or the new snapshot, never a half-written table, and the earlier snapshot remains available for time travel. The class job still recomputes latest state from all Bronze history; the Bonus lab shows the next step, `MERGE INTO` with only the new changes.
> - Iceberg tracks snapshots in metadata files. The data files remain Parquet, so Iceberg is a table format, not a replacement file format.
> - Quarantine, don't drop: rejected rows are kept with a reason, so someone can fix the source.

---

## Lab 8: Silver → Gold with Glue ETL

Gold answers the clinic's business questions: *follow patients through encounters with doctors and the medications prescribed, report encounters without prescriptions, and never repeat an encounter's charge*. It is a small **star schema** plus one pre-aggregated table for dashboards.

| Gold table | Grain | Built from |
|---|---|---|
| `dim_patient` | one row per patient | `patients` |
| `dim_doctor` | one row per doctor | `doctors` |
| `dim_medication` | one row per medication | `medications` |
| `fact_prescriptions` | one row per prescription | `prescriptions` + medication cost |
| `fact_encounters` | **one row per encounter** | `encounters` + patient region, doctor specialty, type name and prescription totals |
| `agg_monthly_encounters` | month × region × encounter type | `fact_encounters` |

> **Teaching point: the repeated-charge trap.** Encounter 1 has two prescriptions. Join encounters to prescriptions and sum the charge, and encounter 1's 100 is counted twice. Gold sums prescriptions **per encounter first**, then joins, so `fact_encounters` keeps exactly one row and one charge per encounter.

The job's script:

**Download:** [silver_to_gold.py](lab-files/glue/silver_to_gold.py), or copy it from the box below.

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
```

Create the job like Lab 4B.2: **ETL jobs → Script editor → Spark → Start fresh**, paste the script, and on **Job details** set the name `dl-silver-to-gold`, role `tini-dl-glue-role`, Glue 5.0, G 1X with 2 workers, job bookmark **Disable**, and the job parameter `--LAKE_BUCKET` = `<LAKE_BUCKET>`. Gold is plain Parquet, so this job needs no Iceberg parameters. **Save**, then **Run**, and wait for *Succeeded*.

The job writes the catalog entries itself, so no crawler is needed: in **Glue → Data Catalog → Tables**, filter on `gold_db` ① to see the six Gold tables ②.

![Glue Data Catalog Tables filtered on gold_db: agg_monthly_encounters, dim_doctor, dim_medication, dim_patient, fact_encounters and fact_prescriptions, each Parquet in gold/](images/screenshot/lab8/01-glue-gold-tables.svg)
*Figure 8.1: Glue → Data Catalog → Tables, filtered on `gold_db`. Illustration.*

### Verify

```sql
-- Encounters and charges by patient region
SELECT patient_region, count(*) AS encounters, sum(charge) AS known_charges,
       count(*) - count(charge) AS unknown_charges
FROM gold_db.fact_encounters GROUP BY patient_region ORDER BY patient_region;
-- North 5 770 0 / South 3 400 1 / West 4 530 0   (total 1700)

-- The repeated-charge trap: joining before aggregating counts encounter 1 twice
SELECT sum(e.charge) AS wrong_total
FROM silver_db.encounters e
LEFT JOIN silver_db.prescriptions p ON p.encounter_id = e.encounter_id;          -- 1800, not 1700

-- Encounters without prescriptions
SELECT encounter_id, encounter_type_name, status
FROM gold_db.fact_encounters WHERE NOT has_prescription ORDER BY encounter_id;   -- 8 rows

-- Medication cost
SELECT sum(medication_cost) AS medication_cost FROM gold_db.fact_prescriptions;  -- 145.00

-- Dashboard table
SELECT encounter_month, sum(encounters) AS encounters, sum(known_charges) AS charges
FROM gold_db.agg_monthly_encounters GROUP BY encounter_month ORDER BY encounter_month;
-- 2024-01 4 500 / 2024-02 3 350 / 2024-03 2 450 / 2024-11 1 80 / 2024-12 1 120 / 2025-01 1 200
```

Run each query in the **Athena** query editor (database `gold_db`): highlight it, choose **Run** ① and compare the result ② with the comment under it.

![Athena result of the first Gold query: North 5 encounters 770, South 3 encounters 400 with 1 unknown charge, West 4 encounters 530](images/screenshot/lab8/02-athena-gold-by-region.svg)
*Figure 8.2: the first Verify query in the Athena query editor. Illustration.*

---

## Lab 9: Scale governance with LF-Tags and row filters

Granting table by table (Lab 6) does not scale to hundreds of tables. **LF-Tags** let you grant on labels instead, and new tables inherit their database's tags automatically. Do this lab in the **Lake Formation** console as the administrator.

### 9.1 Remove the Lab 6 named grants

1. Choose **Permissions → Data lake permissions**. In the search box, filter on the principal `dl-analyst`.
2. Tick the analyst's rows on `bronze_db` and its tables (the database Describe, the five table Selects and the column grant on `patients`).
3. Choose **Revoke**, then confirm. The list for `dl-analyst` is now empty.

![Lake Formation Data lake permissions filtered on dl-analyst, the Lab 6 grants ticked, and the Revoke button](images/screenshot/lab9/04-lf-revoke-named-grants.svg)
*Figure 9.1: ① filter on the analyst, ② tick the Lab 6 grants, ③ Revoke. Illustration.*

### 9.2 Create tags and label the lake

**Create the two tags.** Choose **Permissions → LF-Tags and permissions** ①, then **Add LF-Tag**:

| Key | Values |
|---|---|
| `layer` | `bronze`, `silver`, `gold` |
| `pii` | `true`, `false` |

Type a value and press Enter (or choose **Add**) after each one ②, then choose **Add LF-Tag** ③.

![LF-Tags and permissions: Add LF-Tag with the key layer and the values bronze, silver and gold](images/screenshot/lab9/01-lf-tags.svg)
*Figure 9.2: Permissions → LF-Tags and permissions → Add LF-Tag. Illustration.*

**Tag the databases.** Every database gets its layer, and `pii=false` by default; tables and columns inherit both.

1. Choose **Data Catalog → Databases** and select `bronze_db`.
2. Choose **Actions → Edit LF-Tags**, then **Assign new LF-Tag**: key `layer`, value `bronze`. **Assign new LF-Tag** again: key `pii`, value `false`. Choose **Save**.
3. Repeat for `silver_db` (`layer=silver`, `pii=false`) and `gold_db` (`layer=gold`, `pii=false`).

**Override the PII columns.** The columns that identify a patient get `pii=true`:

1. Choose **Data Catalog → Tables** and open `bronze_db` → `patients`.
2. In the **Schema** section, tick the columns `patientname` and `patientnumber`, then choose **Edit LF-Tags**.
3. Change the inherited `pii` value from `false` to **`true`** and choose **Save**.
4. Repeat for `silver_db.patients` (columns `patient_name`, `patient_number`) and `gold_db.dim_patient` (columns `patient_name`, `patient_number`).

> **Teaching point:** a tag on a column overrides the value it inherits from its table and database. Tagging once, at the database, covers every table the crawler or a job adds later.

### 9.3 One policy for the analyst persona

"Analysts can read Bronze (for exploration) and Gold (for reporting), never Silver, and never PII columns." One grant says exactly that:

1. **Permissions → Data lake permissions → Grant.** **Principals:** `dl-analyst` ①.
2. Choose **Resources matched by LF-Tags** ②. Add two expressions:
   - key `layer`, values `bronze` **and** `gold` ③;
   - key `pii`, value `false` ④.
3. **Database permissions:** tick **Describe**. **Table permissions:** tick **Select** and **Describe** ⑤. Choose **Grant** ⑥.

![Grant by LF-Tags: principal dl-analyst, the expressions layer in bronze or gold and pii = false, Describe on databases, Select and Describe on tables](images/screenshot/lab9/02-lf-tag-grant.svg)
*Figure 9.3: Data lake permissions → Grant, using LF-Tags. Illustration.*

Values of one key are combined with **OR** (`bronze` or `gold`); different keys are combined with **AND**. A column tagged `pii=true` doesn't match `pii=false`, so it is left out of every table.

Sign in as `dl-analyst` again (private window, workgroup `dl-analysts`) and check:

| Query | Expected |
|---|---|
| `SELECT * FROM gold_db.dim_patient LIMIT 5` | works, no `patient_name` / `patient_number` columns |
| `SELECT * FROM gold_db.fact_encounters LIMIT 5` | works |
| `SELECT * FROM bronze_db.encounters LIMIT 5` | works |
| `SELECT * FROM silver_db.encounters LIMIT 5` | fails: `silver_db` is not visible |

### 9.4 Row-level security (stretch)

A regional analyst should only see encounters of patients in the South region.

**Create the filter.**

1. Choose **Data Catalog → Data filters**, then **Create new filter**.
2. **Data filter name:** `south_only` ①. **Target database:** `gold_db`; **Target table:** `fact_encounters` ②.
3. **Column-level access:** **Access to all columns** ③.
4. **Row filter expression:** `patient_region = 'South'` ④. Choose **Create data filter** ⑤.

![Create data filter: the name south_only on gold_db.fact_encounters, all columns, and the row filter patient_region = 'South'](images/screenshot/lab9/03-data-filter.svg)
*Figure 9.4: Data Catalog → Data filters → Create new filter. Illustration.*

**Grant it to a second user.**

1. Create the IAM user `dl-analyst-south` exactly like `dl-analyst` in Lab 1.5 (console access and the same `athena-analyst` inline policy).
2. In Lake Formation, **Data lake permissions → Grant**: principal `dl-analyst-south`, **Named Data Catalog resources**, database `gold_db`, table `fact_encounters`. Under **Data filters** choose `south_only`. **Data filter permissions:** tick **Select**. Choose **Grant**.
3. **Grant** again: principal `dl-analyst-south`, database `gold_db` only, **Database permissions: Describe**.

Sign in as `dl-analyst-south` (workgroup `dl-analysts`) and run `SELECT patient_region, count(*) FROM gold_db.fact_encounters GROUP BY patient_region`. It returns only `South 3` (encounters 3, 4 and 12).

---

## Lab 10: CDC end to end, then automate with a Glue Workflow

### 10.1 Change the source

Change **all five tables**: the three master tables and the two transaction tables. The statements run parents before children, because SQL Server enforces the foreign keys. Open the EC2 Instance Connect terminal again (Lab 3.1) and create `changes.sql`:

**Download:** [changes.sql](lab-files/sqlserver/changes.sql), or copy it from the box below.

```sql
USE amerimed;
GO
-- Patients: patient 3 moves from North to South
UPDATE dbo.Patients SET Region = 'South' WHERE PatientID = 3;

-- Doctors: a new pediatrician, and doctor 3 changes specialty
INSERT dbo.Doctors (DoctorID, DoctorName, LicenseNumber, Specialty)
VALUES (6, N'Doctor 6', 'LIC-6', 'Pediatrics');
UPDATE dbo.Doctors SET Specialty = 'Family Medicine' WHERE DoctorID = 3;

-- Medications: a new medication, a price change, and an unused medication removed
INSERT dbo.Medications (MedicationID, MedicationName, MedicationCode, UnitCost)
VALUES (6, N'Training medication 6', 'MED-6', 30.00);
UPDATE dbo.Medications SET UnitCost = 12.50 WHERE MedicationID = 2;
DELETE dbo.Medications WHERE MedicationID = 5;

-- Encounters: encounter 4 is estimated, then confirmed (two updates)...
UPDATE dbo.Encounters SET Status = 'Pending', Charge = 160, Note = N'charge estimated'
WHERE EncounterID = 4;
UPDATE dbo.Encounters SET Status = 'closed', Charge = 175, Note = N'charge confirmed',
       RecordedAt = SYSDATETIMEOFFSET()
WHERE EncounterID = 4;
-- ...and patient 5 has a first visit with the new doctor
INSERT dbo.Encounters (EncounterID, PatientID, EncounterReference, EncounterType, Status, Charge,
  ServiceUnits, EncounterDate, StartedAt, RecordedAt, Note, BackupNote, ParentEncounterID, DoctorID)
VALUES (13, 5, N'  Mu-Thirteen', 'b', 'Open', 90, 1, '20250115',
        '2025-01-15T09:02:00', '2025-01-15T09:02:00+00:00', N'first visit', NULL, NULL, 6);

-- Prescriptions: RX-5 is cancelled, and encounter 13 gets the new medication
DELETE dbo.Prescriptions WHERE PrescriptionID = 5;
INSERT dbo.Prescriptions (PrescriptionID, EncounterID, MedicationID, PrescriptionReference, Quantity)
VALUES (6, 13, 6, 'rx-6', 1);
GO
```

```bash
docker cp changes.sql tini-dl-sqlserver:/tmp/changes.sql
docker exec tini-dl-sqlserver /opt/mssql-tools18/bin/sqlcmd \
  -S localhost -U sa -P '<Strong-SA-password>' -C -b -i /tmp/changes.sql
```

| Table | Change | Op in Bronze |
|---|---|---|
| Patients | patient 3 North → South | `U` |
| Doctors | doctor 6 added; doctor 3 → Family Medicine | `I`, `U` |
| Medications | medication 6 added; medication 2 cost 10 → 12.50; medication 5 deleted | `I`, `U`, `D` |
| Encounters | encounter 4 updated twice; encounter 13 added | `U`, `U`, `I` |
| Prescriptions | RX-5 deleted; `rx-6` added | `D`, `I` |

> SQL Server accepts `'closed'` and `'b'`: the database's default collation compares case-insensitively, so they pass the CHECK constraints. Silver's `initcap` and `upper` rules exist for exactly this.

Within a minute, DMS writes new CDC files next to the load files. In the **S3** console open `bronze/dms/dbo/Medications/`:

```text
LOAD00000001.parquet
20261202-101503123.parquet      <- CDC file (named after the time it was written)
```

In Athena, Bronze now holds **history**:

```sql
SELECT encounterid, op, status, charge, dms_commit_ts
FROM bronze_db.encounters WHERE encounterid = 4 ORDER BY dms_commit_ts;
-- I  Open     NULL  <load time>
-- U  Pending  160   <change time>
-- U  closed   175   <change time>

SELECT medicationid, op, unitcost, dms_commit_ts
FROM bronze_db.medications WHERE medicationid IN (2, 5, 6)
ORDER BY medicationid, dms_commit_ts;
-- 2 I 10.00 / 2 U 12.50 / 5 I 25.00 / 5 D ... / 6 I 30.00
```

![S3 Medications folder with the load file and a new CDC file, and the Athena history of medications 2, 5 and 6](images/screenshot/lab10/02-bronze-cdc-history.svg)
*Figure 10.1: ① the new CDC file next to the load file, ② Bronze keeps every change. Illustration.*

### 10.2 Build the workflow

A **Glue Workflow** chains the jobs and the crawler, so one click runs the whole pipeline in order:

```text
dl-start (on demand) → dl-ingest-files → dl-bronze-crawler → dl-bronze-to-silver → dl-silver-to-gold
```

1. In the **AWS Glue** console choose **Workflows (orchestration)**, then **Add workflow**. Name it `dl-medallion` and choose **Create workflow**.
2. Open `dl-medallion`. In the **Graph** area choose **Add trigger**, then the **Add new** tab: name `dl-start`, **Trigger type: On demand**. Choose **Add**.
3. Choose the `dl-start` trigger in the graph, then **Add node** → **Jobs** tab → tick `dl-ingest-files` → **Add**.
4. Choose the `dl-ingest-files` node, then **Add trigger** → **Add new**: name `dl-after-ingest`, **Trigger type: Event**, **Trigger logic: Start after ALL watched event**. Choose **Add**. The new trigger watches `dl-ingest-files` and fires when it succeeds.
5. Choose `dl-after-ingest`, then **Add node** → **Crawlers** tab → `dl-bronze-crawler` → **Add**.
6. Repeat steps 4–5 down the chain:
   - after `dl-bronze-crawler`: trigger `dl-after-crawl` → job `dl-bronze-to-silver`;
   - after `dl-bronze-to-silver`: trigger `dl-after-silver` → job `dl-silver-to-gold`.
7. Choose **Actions → Run workflow**.

![Glue workflow graph: dl-start, then dl-ingest-files, dl-after-ingest, dl-bronze-crawler, dl-after-crawl, dl-bronze-to-silver, dl-after-silver and dl-silver-to-gold](images/screenshot/lab10/01-glue-workflow-graph.svg)
*Figure 10.2: the `dl-medallion` workflow graph. Illustration.*

Open the **History** tab, choose the run, and choose **View run details** to watch each node turn green. The whole run takes about 10 minutes.

### 10.3 Verify the changes reached Gold

```sql
-- Master tables
SELECT patient_id, region FROM gold_db.dim_patient WHERE patient_id = 3;               -- South
SELECT doctor_id, specialty FROM gold_db.dim_doctor WHERE doctor_id IN (3, 6);         -- Family Medicine, Pediatrics
SELECT medication_id, unit_cost FROM gold_db.dim_medication ORDER BY medication_id;
-- 1 5.00 / 2 12.50 / 3 15.00 / 4 20.00 / 6 30.00   (5 deleted)

-- Transaction tables
SELECT encounter_id, status, charge, encounter_type_name, doctor_specialty
FROM gold_db.fact_encounters WHERE encounter_id IN (4, 13);
-- 4  Closed 175 Office Visit Dermatology
-- 13 Open    90 Follow-up    Pediatrics
SELECT count(*) FROM gold_db.fact_prescriptions WHERE prescription_id = 5;             -- 0 (deleted)
SELECT sum(medication_cost) FROM gold_db.fact_prescriptions;                           -- 102.50 (was 145.00)

-- The region totals move with the patient
SELECT patient_region, count(*) AS encounters, sum(charge) AS known_charges
FROM gold_db.fact_encounters GROUP BY patient_region ORDER BY patient_region;
-- East 1 90 / North 3 420 / South 5 925 / West 4 530   (total 1965)
```

![Athena result after the workflow: East 1 90, North 3 420, South 5 925, West 4 530](images/screenshot/lab10/03-athena-gold-after-cdc.svg)
*Figure 10.3: Gold after the CDC run ①: the totals moved with patient 3. Illustration.*

Sign in as `dl-analyst-south` again: the same query now returns `South 5`. Nobody changed the filter; patient 3 moved to the South, so encounters 5 and 6 now pass it.

> **Teaching points**
> - Master-data changes flow through Gold too. Every encounter of patient 3 changed region, and medication 2's new price changed the cost of prescription 2 (3 × 12.50 = 37.50). This is a **type 1** dimension: Gold shows the current value, not the value at the time of the encounter. Keeping the old value needs a type 2 dimension (see *Going further*).
> - Medication 5 could be deleted only because no prescription used it. SQL Server's foreign key would have blocked the delete otherwise; Iceberg and Gold would not.

> To run on a schedule, open the `dl-start` trigger in the workflow graph, choose **Action → Edit**, and change the trigger type to **Schedule** (for example daily at 02:00 UTC).

---

## Bonus lab: AmeriMed healthcare, S3 files to Iceberg tables (with DDL)

Labs 4 to 7 build Silver with Glue jobs, and Spark creates the Iceberg tables implicitly. This lab takes the **same five AmeriMed tables and the same sample rows**, exported as CSV files, and does every hop in **Athena SQL**, so you can see each piece of DDL and when data is actually copied. Step B.6 applies **the same changes as Lab 10**, as change files, with `MERGE INTO`. It writes to its own databases (`landing_healthcare_db`, `silver_healthcare_db`), so it does not touch `silver_db`.

The same lab, with a script that runs each SQL file, is in the repository under `advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg/`.

```text
SQL Server tables ──export / DMS──▶ S3 landing/healthcare-amerimed/<table>/*.csv
                                         │  CREATE EXTERNAL TABLE  (schema only, all STRING)
                                         ▼
                              landing_healthcare_db.<table>
                                         │  INSERT … SELECT  (cast · trim · CHECK rules)
                                         ▼
 S3 landing/…/cdc/<table>/*.csv ──MERGE INTO──▶ silver_healthcare_db.<table>   (ICEBERG)
                                         │
                                         ▼
                 S3 silver/healthcare-amerimed/<table>/  data/*.parquet + metadata/*
```

All five Iceberg tables live in `silver_healthcare_db`:

| Table | Key | Cleaning on the way in |
|---|---|---|
| `patients` | `patient_id` | trim, upper `patient_number` |
| `doctors` | `doctor_id` | trim, upper `license_number` |
| `medications` | `medication_id` | upper code, `decimal(12,2)` cost, cost ≥ 0 |
| `encounters` | `encounter_id` | trim references, `yyyyMMdd` text to `date`, offset text to UTC `timestamp`, the source CHECK rules; partitioned by `encounter_month` |
| `prescriptions` | `prescription_id` | upper reference, quantity > 0 |

| SQL Server type | Raw CSV / external table | Iceberg type |
|---|---|---|
| `int` | `string` | `int` |
| `nvarchar(n)`, `varchar(n)` | `string` | `string` |
| `decimal(12,2)` | `string` | `decimal(12,2)` |
| `date` | `string` (`20240101`) | `date` |
| `datetime2(3)` | `string` (`2024-01-01T12:30:45.123`) | `timestamp` |
| `datetimeoffset(3)` | `string` (`…+00:00`) | `timestamp` (UTC) |

> **Running the SQL:** paste the statements into the **Athena query editor** (as the administrator, workgroup **primary**). Replace every `${LAKE_BUCKET}` with your lake bucket name from Lab 1.1; the editor's find-and-replace (Ctrl+H) does it in one go. Run one statement at a time: highlight it and choose **Run** (Figure B.2). (From a clone of the repository you can also run a whole file with `python3 run_athena.py sql/02_silver_iceberg_ddl.sql`, but the console is all you need.)

### B.1 Land the raw files in S3

The files hold the domain's sample rows exactly, including the messy encounter references (`'  Alpha-One  '`, `'Gamma-Three '`). Empty fields mean `NULL`. The first rows of `encounters.csv`:

```text
EncounterID,PatientID,EncounterReference,EncounterType,Status,Charge,ServiceUnits,EncounterDate,StartedAt,RecordedAt,Note,BackupNote,ParentEncounterID,DoctorID
1,1,  Alpha-One  ,A,Open,100,1,20240101,2024-01-01T12:30:45.123,2024-01-01T12:30:45.123+00:00,,backup,,1
2,1,beta-Two,B,Closed,200,2,20240102,2024-01-02T12:30:45.123,2024-01-02T12:30:45.123+00:00,confirmed,,1,2
3,2,Gamma-Three ,C,Pending,200,3,20240102,2024-01-02T12:30:45.123,2024-01-02T12:30:45.123+00:00,confirmed,backup,1,3
4,2, Delta-Four,A,Open,,4,20240103,2024-01-03T12:30:45.123,2024-01-03T12:30:45.123+00:00,,,2,4
```

Upload each table to **its own folder**, because an Athena table's `LOCATION` is a folder and every file in it belongs to the table.

1. Download the five files (right-click each link → **Save link as**):

| Download | Upload into the folder |
|---|---|
| [patients.csv](advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg/data/landing/patients.csv) | `landing/healthcare-amerimed/patients/` |
| [doctors.csv](advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg/data/landing/doctors.csv) | `landing/healthcare-amerimed/doctors/` |
| [medications.csv](advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg/data/landing/medications.csv) | `landing/healthcare-amerimed/medications/` |
| [encounters.csv](advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg/data/landing/encounters.csv) | `landing/healthcare-amerimed/encounters/` |
| [prescriptions.csv](advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg/data/landing/prescriptions.csv) | `landing/healthcare-amerimed/prescriptions/` |

2. In the **S3** console open `<LAKE_BUCKET>` → `landing/`, choose **Create folder** and name it `healthcare-amerimed`. Open it and create the five folders `patients`, `doctors`, `medications`, `encounters` and `prescriptions`.
3. Open each folder in turn, choose **Upload → Add files**, pick that table's file and choose **Upload**.

![S3 folder landing/healthcare-amerimed/ with the five table folders patients, doctors, medications, encounters and prescriptions](images/screenshot/advanced/s3iceberg-01-s3-landing-folders.svg)
*Figure B.1: S3 → `<LAKE_BUCKET>` → `landing/` → `healthcare-amerimed/`, one folder per table. Illustration.*

![Athena query editor with the find-and-replace bar changing ${LAKE_BUCKET} to the bucket name, one CREATE TABLE statement highlighted, and the Run button](images/screenshot/advanced/s3iceberg-02-athena-replace-run.svg)
*Figure B.2: how every SQL step of this lab is run: ① replace the bucket placeholder, ② highlight one statement, ③ choose Run. Illustration.*

Silver is already registered with Lake Formation (Lab 2.2). Give yourself location access so Athena can create tables there: in **Lake Formation → Permissions → Data locations → Grant**, choose your own user or role and the storage location `s3://<LAKE_BUCKET>/silver`, then **Grant**.

### B.2 DDL: external tables over the files

An external table copies nothing: it is a schema in the Glue Data Catalog plus an S3 `LOCATION`, and Athena reads the CSV at query time. Every column is `string` on purpose. Raw files are untyped text, so typing and cleaning happen once, on the way into Iceberg. The headers are SQL Server PascalCase; the table maps columns by position, so it can use snake_case names.

```sql
CREATE DATABASE IF NOT EXISTS landing_healthcare_db
COMMENT 'AmeriMed raw CSV files exactly as landed in S3';

CREATE EXTERNAL TABLE IF NOT EXISTS landing_healthcare_db.patients (
  patient_id      string,
  patient_name    string,
  patient_number  string,
  region          string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '')
STORED AS TEXTFILE
LOCATION 's3://${LAKE_BUCKET}/landing/healthcare-amerimed/patients/'
TBLPROPERTIES ('skip.header.line.count' = '1', 'classification' = 'csv');

CREATE EXTERNAL TABLE IF NOT EXISTS landing_healthcare_db.doctors (
  doctor_id       string,
  doctor_name     string,
  license_number  string,
  specialty       string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '')
STORED AS TEXTFILE
LOCATION 's3://${LAKE_BUCKET}/landing/healthcare-amerimed/doctors/'
TBLPROPERTIES ('skip.header.line.count' = '1', 'classification' = 'csv');

CREATE EXTERNAL TABLE IF NOT EXISTS landing_healthcare_db.medications (
  medication_id    string,
  medication_name  string,
  medication_code  string,
  unit_cost        string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '')
STORED AS TEXTFILE
LOCATION 's3://${LAKE_BUCKET}/landing/healthcare-amerimed/medications/'
TBLPROPERTIES ('skip.header.line.count' = '1', 'classification' = 'csv');

CREATE EXTERNAL TABLE IF NOT EXISTS landing_healthcare_db.encounters (
  encounter_id         string,
  patient_id           string,
  encounter_reference  string,
  encounter_type       string,
  status               string,
  charge               string,
  service_units        string,
  encounter_date       string,
  started_at           string,
  recorded_at          string,
  note                 string,
  backup_note          string,
  parent_encounter_id  string,
  doctor_id            string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '')
STORED AS TEXTFILE
LOCATION 's3://${LAKE_BUCKET}/landing/healthcare-amerimed/encounters/'
TBLPROPERTIES ('skip.header.line.count' = '1', 'classification' = 'csv');

CREATE EXTERNAL TABLE IF NOT EXISTS landing_healthcare_db.prescriptions (
  prescription_id         string,
  encounter_id            string,
  medication_id           string,
  prescription_reference  string,
  quantity                string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '')
STORED AS TEXTFILE
LOCATION 's3://${LAKE_BUCKET}/landing/healthcare-amerimed/prescriptions/'
TBLPROPERTIES ('skip.header.line.count' = '1', 'classification' = 'csv');

-- Checkpoint: the raw text is visible, whitespace included.
SELECT encounter_id,
       '[' || encounter_reference || ']' AS raw_reference,
       encounter_date,
       charge
FROM landing_healthcare_db.encounters
ORDER BY CAST(encounter_id AS int);
```

> **Teaching point:** the last query still shows `[  Alpha-One  ]`. Nothing has been cleaned or copied yet.

![Athena result of the external table: raw references with their spaces, dates as text and an empty charge](images/screenshot/bonus/02-athena-external-raw.svg)
*Figure B.3: the external table shows the raw text ①. Illustration.*

### B.3 DDL: the Iceberg tables

`'table_type'='ICEBERG'` makes Athena create an Apache Iceberg v2 table: it writes the first `metadata/*.metadata.json` under `LOCATION` and registers the table in the Glue Data Catalog. Iceberg does **not** enforce `PRIMARY KEY`, `UNIQUE`, `FOREIGN KEY` or `CHECK`, so the source constraints become `WHERE` filters in the load, the `ON` key of `MERGE`, and checks in B.5.

```sql
CREATE DATABASE IF NOT EXISTS silver_healthcare_db
COMMENT 'AmeriMed governed Silver Iceberg tables';

-- Patients: PK patient_id, business key patient_number
CREATE TABLE IF NOT EXISTS silver_healthcare_db.patients (
  patient_id      int,
  patient_name    string,
  patient_number  string,
  region          string
)
LOCATION 's3://${LAKE_BUCKET}/silver/healthcare-amerimed/patients/'
TBLPROPERTIES (
  'table_type'        = 'ICEBERG',
  'format'            = 'parquet',
  'write_compression' = 'zstd'
);

-- Doctors: PK doctor_id, business key license_number
CREATE TABLE IF NOT EXISTS silver_healthcare_db.doctors (
  doctor_id       int,
  doctor_name     string,
  license_number  string,
  specialty       string
)
LOCATION 's3://${LAKE_BUCKET}/silver/healthcare-amerimed/doctors/'
TBLPROPERTIES (
  'table_type'        = 'ICEBERG',
  'format'            = 'parquet',
  'write_compression' = 'zstd'
);

-- Medications: PK medication_id, business key medication_code
CREATE TABLE IF NOT EXISTS silver_healthcare_db.medications (
  medication_id    int,
  medication_name  string,
  medication_code  string,
  unit_cost        decimal(12,2)
)
LOCATION 's3://${LAKE_BUCKET}/silver/healthcare-amerimed/medications/'
TBLPROPERTIES (
  'table_type'        = 'ICEBERG',
  'format'            = 'parquet',
  'write_compression' = 'zstd'
);

-- Encounters: PK encounter_id, FKs patient_id, doctor_id, parent_encounter_id
CREATE TABLE IF NOT EXISTS silver_healthcare_db.encounters (
  encounter_id         int,
  patient_id           int,
  encounter_reference  string,
  encounter_type       string,
  status               string,
  charge               decimal(12,2),
  service_units        int,
  encounter_date       date,
  started_at           timestamp,
  recorded_at          timestamp,
  note                 string,
  backup_note          string,
  parent_encounter_id  int,
  doctor_id            int,
  encounter_month      string
)
PARTITIONED BY (encounter_month)
LOCATION 's3://${LAKE_BUCKET}/silver/healthcare-amerimed/encounters/'
TBLPROPERTIES (
  'table_type'        = 'ICEBERG',
  'format'            = 'parquet',
  'write_compression' = 'zstd'
);

-- Prescriptions: PK prescription_id, FKs encounter_id, medication_id
CREATE TABLE IF NOT EXISTS silver_healthcare_db.prescriptions (
  prescription_id         int,
  encounter_id            int,
  medication_id           int,
  prescription_reference  string,
  quantity                int
)
LOCATION 's3://${LAKE_BUCKET}/silver/healthcare-amerimed/prescriptions/'
TBLPROPERTIES (
  'table_type'        = 'ICEBERG',
  'format'            = 'parquet',
  'write_compression' = 'zstd'
);

-- Checkpoint: the table exists and Athena reports its Iceberg DDL.
SHOW CREATE TABLE silver_healthcare_db.encounters;
```

In the **S3** console, open `silver/healthcare-amerimed/encounters/`. It holds metadata only:

```text
metadata/00000-<uuid>.metadata.json     <- schema + partition spec, no snapshot yet
```

![S3 silver/healthcare-amerimed/encounters/ after CREATE TABLE: only a metadata folder with one metadata.json](images/screenshot/bonus/03-s3-iceberg-metadata-only.svg)
*Figure B.4: after B.3: ① only `metadata/`, ② one metadata file. Illustration.*

> Iceberg can also partition by a hidden transform: `PARTITIONED BY (month(encounter_date))`. This lab keeps an explicit `encounter_month` column to match the Glue job in the advanced course.

### B.4 Load: landing to Iceberg

Each `INSERT` reads the CSV through the external table, casts and cleans every column, filters out rows that break a source rule, and commits **one Iceberg snapshot**: readers see all of the new rows or none. The `DELETE` before each `INSERT` makes the step safe to re-run, because without a primary key a second run would duplicate every row. Load parents before children: patients, doctors, medications, encounters, prescriptions.

```sql
DELETE FROM silver_healthcare_db.patients;

INSERT INTO silver_healthcare_db.patients
  (patient_id, patient_name, patient_number, region)
SELECT patient_id, patient_name, patient_number, region
FROM (
  SELECT TRY_CAST(trim(patient_id) AS int) AS patient_id,
         trim(patient_name)                AS patient_name,
         upper(trim(patient_number))       AS patient_number,
         trim(region)                      AS region
  FROM landing_healthcare_db.patients
) p
WHERE patient_id IS NOT NULL
  AND length(patient_name) > 0;

DELETE FROM silver_healthcare_db.doctors;

INSERT INTO silver_healthcare_db.doctors
  (doctor_id, doctor_name, license_number, specialty)
SELECT doctor_id, doctor_name, license_number, specialty
FROM (
  SELECT TRY_CAST(trim(doctor_id) AS int) AS doctor_id,
         trim(doctor_name)               AS doctor_name,
         upper(trim(license_number))     AS license_number,
         trim(specialty)                 AS specialty
  FROM landing_healthcare_db.doctors
) d
WHERE doctor_id IS NOT NULL
  AND length(doctor_name) > 0;

DELETE FROM silver_healthcare_db.medications;

INSERT INTO silver_healthcare_db.medications
  (medication_id, medication_name, medication_code, unit_cost)
SELECT medication_id, medication_name, medication_code, unit_cost
FROM (
  SELECT TRY_CAST(trim(medication_id) AS int)       AS medication_id,
         trim(medication_name)                      AS medication_name,
         upper(trim(medication_code))               AS medication_code,
         TRY_CAST(trim(unit_cost) AS decimal(12,2)) AS unit_cost
  FROM landing_healthcare_db.medications
) m
WHERE medication_id IS NOT NULL
  AND length(medication_name) > 0
  AND unit_cost >= 0;

DELETE FROM silver_healthcare_db.encounters;

INSERT INTO silver_healthcare_db.encounters
  (encounter_id, patient_id, encounter_reference, encounter_type, status,
   charge, service_units, encounter_date, started_at, recorded_at,
   note, backup_note, parent_encounter_id, doctor_id, encounter_month)
SELECT encounter_id, patient_id, encounter_reference, encounter_type, status,
       charge, service_units, encounter_date, started_at, recorded_at,
       note, backup_note, parent_encounter_id, doctor_id,
       date_format(encounter_date, '%Y-%m') AS encounter_month
FROM (
  SELECT TRY_CAST(trim(encounter_id) AS int)              AS encounter_id,
         TRY_CAST(trim(patient_id) AS int)                AS patient_id,
         trim(encounter_reference)                        AS encounter_reference,
         upper(trim(encounter_type))                      AS encounter_type,
         -- 'closed' / 'CLOSED' -> 'Closed'
         upper(substr(trim(status), 1, 1)) || lower(substr(trim(status), 2)) AS status,
         TRY_CAST(trim(charge) AS decimal(12,2))          AS charge,
         TRY_CAST(trim(service_units) AS int)             AS service_units,
         -- raw yyyyMMdd text -> date
         CAST(date_parse(trim(encounter_date), '%Y%m%d') AS date) AS encounter_date,
         -- datetime2 text without offset -> timestamp
         date_parse(trim(started_at), '%Y-%m-%dT%H:%i:%s.%f')     AS started_at,
         -- datetimeoffset text -> UTC timestamp
         CAST(from_iso8601_timestamp(trim(recorded_at)) AT TIME ZONE 'UTC' AS timestamp) AS recorded_at,
         trim(note)                                       AS note,
         trim(backup_note)                                AS backup_note,
         TRY_CAST(trim(parent_encounter_id) AS int)       AS parent_encounter_id,
         TRY_CAST(trim(doctor_id) AS int)                 AS doctor_id
  FROM landing_healthcare_db.encounters
) e
WHERE encounter_id IS NOT NULL
  AND patient_id IS NOT NULL
  AND doctor_id IS NOT NULL
  AND length(encounter_reference) > 0
  AND encounter_type IN ('A', 'B', 'C')
  AND status IN ('Open', 'Closed', 'Pending')
  AND (charge IS NULL OR charge >= 0)
  AND service_units > 0
  AND (parent_encounter_id IS NULL OR parent_encounter_id <> encounter_id);

DELETE FROM silver_healthcare_db.prescriptions;

INSERT INTO silver_healthcare_db.prescriptions
  (prescription_id, encounter_id, medication_id, prescription_reference, quantity)
SELECT prescription_id, encounter_id, medication_id, prescription_reference, quantity
FROM (
  SELECT TRY_CAST(trim(prescription_id) AS int) AS prescription_id,
         TRY_CAST(trim(encounter_id) AS int)    AS encounter_id,
         TRY_CAST(trim(medication_id) AS int)   AS medication_id,
         upper(trim(prescription_reference))    AS prescription_reference,
         TRY_CAST(trim(quantity) AS int)        AS quantity
  FROM landing_healthcare_db.prescriptions
) r
WHERE prescription_id IS NOT NULL
  AND encounter_id IS NOT NULL
  AND medication_id IS NOT NULL
  AND length(prescription_reference) > 0
  AND quantity > 0;

-- Checkpoint: same rows as step 1, now trimmed and typed.
SELECT encounter_id,
       '[' || encounter_reference || ']' AS clean_reference,
       encounter_date,
       recorded_at,
       charge,
       encounter_month
FROM silver_healthcare_db.encounters
ORDER BY encounter_id;
```

List the folder again. There are now Parquet files under `data/`, one folder per `encounter_month`, plus a new metadata file, a manifest list (`snap-*.avro`) and manifests (`*-m0.avro`). Never edit or delete these files by hand; change an Iceberg table only with SQL.

![Athena result from the Iceberg table: trimmed references, real dates, decimal charges and encounter_month](images/screenshot/bonus/04-athena-iceberg-loaded.svg)
*Figure B.5: the B.4 checkpoint: trimmed and typed ①. Illustration.*

### B.5 Verify

```sql
SELECT 'patients' AS table_name,
       (SELECT count(*) FROM landing_healthcare_db.patients) AS landing_rows,
       (SELECT count(*) FROM silver_healthcare_db.patients)  AS silver_rows
UNION ALL SELECT 'doctors',
       (SELECT count(*) FROM landing_healthcare_db.doctors),
       (SELECT count(*) FROM silver_healthcare_db.doctors)
UNION ALL SELECT 'medications',
       (SELECT count(*) FROM landing_healthcare_db.medications),
       (SELECT count(*) FROM silver_healthcare_db.medications)
UNION ALL SELECT 'encounters',
       (SELECT count(*) FROM landing_healthcare_db.encounters),
       (SELECT count(*) FROM silver_healthcare_db.encounters)
UNION ALL SELECT 'prescriptions',
       (SELECT count(*) FROM landing_healthcare_db.prescriptions),
       (SELECT count(*) FROM silver_healthcare_db.prescriptions);

-- 2. Business checkpoint: total of known encounter charges (NULL = unknown).
SELECT sum(charge) AS known_encounter_charges,
       count(*) - count(charge) AS unknown_charges
FROM silver_healthcare_db.encounters;

-- 3. Business report: encounters without prescriptions.
SELECT e.encounter_id, e.encounter_reference, e.status
FROM silver_healthcare_db.encounters e
LEFT JOIN silver_healthcare_db.prescriptions p
  ON p.encounter_id = e.encounter_id
WHERE p.prescription_id IS NULL
ORDER BY e.encounter_id;

-- 4. Primary keys are not enforced by Iceberg, so check them.
SELECT 'encounters' AS table_name, encounter_id AS key_value, count(*) AS copies
FROM silver_healthcare_db.encounters GROUP BY encounter_id HAVING count(*) > 1
UNION ALL
SELECT 'prescriptions', prescription_id, count(*)
FROM silver_healthcare_db.prescriptions GROUP BY prescription_id HAVING count(*) > 1;

-- 5. Foreign keys are not enforced either: look for orphans.
SELECT 'encounters.patient_id' AS fk, count(*) AS orphans
FROM silver_healthcare_db.encounters e
LEFT JOIN silver_healthcare_db.patients p ON p.patient_id = e.patient_id
WHERE p.patient_id IS NULL
UNION ALL
SELECT 'encounters.doctor_id', count(*)
FROM silver_healthcare_db.encounters e
LEFT JOIN silver_healthcare_db.doctors d ON d.doctor_id = e.doctor_id
WHERE d.doctor_id IS NULL
UNION ALL
SELECT 'encounters.parent_encounter_id', count(*)
FROM silver_healthcare_db.encounters e
LEFT JOIN silver_healthcare_db.encounters pe ON pe.encounter_id = e.parent_encounter_id
WHERE e.parent_encounter_id IS NOT NULL AND pe.encounter_id IS NULL
UNION ALL
SELECT 'prescriptions.encounter_id', count(*)
FROM silver_healthcare_db.prescriptions r
LEFT JOIN silver_healthcare_db.encounters e ON e.encounter_id = r.encounter_id
WHERE e.encounter_id IS NULL
UNION ALL
SELECT 'prescriptions.medication_id', count(*)
FROM silver_healthcare_db.prescriptions r
LEFT JOIN silver_healthcare_db.medications m ON m.medication_id = r.medication_id
WHERE m.medication_id IS NULL;
```

| Check | Expected after B.4 | Expected after B.6 |
|---|---|---|
| Rows: patients, doctors, medications, encounters, prescriptions | 5, 5, 5, 12, 5 (landing = silver) | 5, **6**, 5, **13**, 5 |
| Known encounter charges | 1700 (encounter 4 is unknown) | **1965** |
| Encounters without prescriptions | 8: ids 4, 5, 7, 8, 9, 10, 11, 12 | 9: ids 4 to 12 |
| Duplicate keys / orphan foreign keys | none / all 0 | none / all 0 |

![Athena B.5 row counts 5, 5, 5, 12, 5 and the other expected checks: 1700, 8, no duplicates, no orphans](images/screenshot/bonus/05-athena-verify.svg)
*Figure B.6: B.5 after B.4: ① the row counts, ② the other checks. Illustration.*

### B.6 Change data: MERGE INTO

Change files follow the DMS layout: `Op` (`I`, `U`, `D`), the change time and the full row. There is one file per table, with **exactly the changes Lab 10.1 makes in SQL Server**:

| Table | Change | Op |
|---|---|---|
| patients | patient 3 North → South | `U` |
| doctors | doctor 6 added; doctor 3 → Family Medicine | `I`, `U` |
| medications | medication 6 added; medication 2 cost 10 → 12.50; medication 5 deleted | `I`, `U`, `D` |
| encounters | encounter 4 updated twice; encounter 13 added (patient 5, doctor 6) | `U`, `U`, `I` |
| prescriptions | RX-5 deleted; `rx-6` added (encounter 13, medication 6) | `D`, `I` |

For example, `encounters_cdc_20250115.csv`:

```text
Op,ChangeTs,EncounterID,PatientID,EncounterReference,EncounterType,Status,Charge,ServiceUnits,EncounterDate,StartedAt,RecordedAt,Note,BackupNote,ParentEncounterID,DoctorID
U,2025-01-15 08:00:00.000,4,2, Delta-Four,A,Pending,160,4,20240103,2024-01-03T12:30:45.123,2025-01-15T08:00:00.000+00:00,charge estimated,,2,4
U,2025-01-15 09:00:00.000,4,2, Delta-Four,A,closed,175,4,20240103,2024-01-03T12:30:45.123,2025-01-15T09:00:00.000+00:00,charge confirmed,,2,4
I,2025-01-15 09:02:00.000,13,5,  Mu-Thirteen,b,Open,90,1,20250115,2025-01-15T09:02:00.000,2025-01-15T09:02:00.000+00:00,first visit,,,6
```

1. Download the five change files (right-click → **Save link as**):

| Download | Upload into the folder |
|---|---|
| [patients_cdc_20250115.csv](advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg/data/cdc/patients_cdc_20250115.csv) | `landing/healthcare-amerimed/cdc/patients/` |
| [doctors_cdc_20250115.csv](advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg/data/cdc/doctors_cdc_20250115.csv) | `landing/healthcare-amerimed/cdc/doctors/` |
| [medications_cdc_20250115.csv](advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg/data/cdc/medications_cdc_20250115.csv) | `landing/healthcare-amerimed/cdc/medications/` |
| [encounters_cdc_20250115.csv](advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg/data/cdc/encounters_cdc_20250115.csv) | `landing/healthcare-amerimed/cdc/encounters/` |
| [prescriptions_cdc_20250115.csv](advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg/data/cdc/prescriptions_cdc_20250115.csv) | `landing/healthcare-amerimed/cdc/prescriptions/` |

2. In the **S3** console, under `landing/healthcare-amerimed/`, create a folder `cdc`, and inside it the five folders `patients`, `doctors`, `medications`, `encounters` and `prescriptions`.
3. Upload each change file into its table's folder, as in B.1.

![S3 folder landing/healthcare-amerimed/cdc/ with five table folders and their change files, and the first lines of the encounters change file](images/screenshot/bonus/06-s3-cdc-folders.svg)
*Figure B.7: ① Create folder, ② one folder per table, each with its change file. Illustration.*

`MERGE` applies all of a table's changes in one commit. The source query cleans the rows like B.4 and keeps only the **newest change per key** (`row_number() … = 1`). Without that filter, the two changes to encounter 4 would both match the same target row and `MERGE` would fail. The master tables are merged first, so encounter 13's new doctor and `rx-6`'s new medication exist before the rows that reference them.

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS landing_healthcare_db.patients_cdc (
  op              string,
  change_ts       string,
  patient_id      string,
  patient_name    string,
  patient_number  string,
  region          string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '')
STORED AS TEXTFILE
LOCATION 's3://${LAKE_BUCKET}/landing/healthcare-amerimed/cdc/patients/'
TBLPROPERTIES ('skip.header.line.count' = '1', 'classification' = 'csv');

CREATE EXTERNAL TABLE IF NOT EXISTS landing_healthcare_db.doctors_cdc (
  op              string,
  change_ts       string,
  doctor_id       string,
  doctor_name     string,
  license_number  string,
  specialty       string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '')
STORED AS TEXTFILE
LOCATION 's3://${LAKE_BUCKET}/landing/healthcare-amerimed/cdc/doctors/'
TBLPROPERTIES ('skip.header.line.count' = '1', 'classification' = 'csv');

CREATE EXTERNAL TABLE IF NOT EXISTS landing_healthcare_db.medications_cdc (
  op               string,
  change_ts        string,
  medication_id    string,
  medication_name  string,
  medication_code  string,
  unit_cost        string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '')
STORED AS TEXTFILE
LOCATION 's3://${LAKE_BUCKET}/landing/healthcare-amerimed/cdc/medications/'
TBLPROPERTIES ('skip.header.line.count' = '1', 'classification' = 'csv');

CREATE EXTERNAL TABLE IF NOT EXISTS landing_healthcare_db.encounters_cdc (
  op                   string,
  change_ts            string,
  encounter_id         string,
  patient_id           string,
  encounter_reference  string,
  encounter_type       string,
  status               string,
  charge               string,
  service_units        string,
  encounter_date       string,
  started_at           string,
  recorded_at          string,
  note                 string,
  backup_note          string,
  parent_encounter_id  string,
  doctor_id            string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '')
STORED AS TEXTFILE
LOCATION 's3://${LAKE_BUCKET}/landing/healthcare-amerimed/cdc/encounters/'
TBLPROPERTIES ('skip.header.line.count' = '1', 'classification' = 'csv');

CREATE EXTERNAL TABLE IF NOT EXISTS landing_healthcare_db.prescriptions_cdc (
  op                      string,
  change_ts               string,
  prescription_id         string,
  encounter_id            string,
  medication_id           string,
  prescription_reference  string,
  quantity                string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '')
STORED AS TEXTFILE
LOCATION 's3://${LAKE_BUCKET}/landing/healthcare-amerimed/cdc/prescriptions/'
TBLPROPERTIES ('skip.header.line.count' = '1', 'classification' = 'csv');

-- Before: encounter 4 is Open with an unknown charge; patient 3 is North.
SELECT encounter_id, status, charge, note
FROM silver_healthcare_db.encounters
WHERE encounter_id IN (4, 13)
ORDER BY encounter_id;

-- Patients. Every MERGE below has the same shape: clean like step 3,
-- keep only the LATEST change per key (row_number = 1, because MERGE fails
-- if two source rows match one target row), skip upserts that break a
-- quality rule, then DELETE / UPDATE / INSERT by Op.
MERGE INTO silver_healthcare_db.patients t
USING (
  SELECT *
  FROM (
    SELECT upper(trim(op))                    AS op,
           TRY_CAST(trim(patient_id) AS int)  AS patient_id,
           trim(patient_name)                 AS patient_name,
           upper(trim(patient_number))        AS patient_number,
           trim(region)                       AS region,
           row_number() OVER (
             PARTITION BY trim(patient_id)
             ORDER BY date_parse(trim(change_ts), '%Y-%m-%d %H:%i:%s.%f') DESC
           ) AS rn
    FROM landing_healthcare_db.patients_cdc
  ) c
  WHERE rn = 1
    AND patient_id IS NOT NULL
    AND (op = 'D' OR length(patient_name) > 0)
) s
ON t.patient_id = s.patient_id
WHEN MATCHED AND s.op = 'D' THEN DELETE
WHEN MATCHED THEN UPDATE SET
  patient_name   = s.patient_name,
  patient_number = s.patient_number,
  region         = s.region
WHEN NOT MATCHED AND s.op <> 'D' THEN INSERT
  (patient_id, patient_name, patient_number, region)
VALUES
  (s.patient_id, s.patient_name, s.patient_number, s.region);

-- Doctors
MERGE INTO silver_healthcare_db.doctors t
USING (
  SELECT *
  FROM (
    SELECT upper(trim(op))                   AS op,
           TRY_CAST(trim(doctor_id) AS int)  AS doctor_id,
           trim(doctor_name)                 AS doctor_name,
           upper(trim(license_number))       AS license_number,
           trim(specialty)                   AS specialty,
           row_number() OVER (
             PARTITION BY trim(doctor_id)
             ORDER BY date_parse(trim(change_ts), '%Y-%m-%d %H:%i:%s.%f') DESC
           ) AS rn
    FROM landing_healthcare_db.doctors_cdc
  ) c
  WHERE rn = 1
    AND doctor_id IS NOT NULL
    AND (op = 'D' OR length(doctor_name) > 0)
) s
ON t.doctor_id = s.doctor_id
WHEN MATCHED AND s.op = 'D' THEN DELETE
WHEN MATCHED THEN UPDATE SET
  doctor_name    = s.doctor_name,
  license_number = s.license_number,
  specialty      = s.specialty
WHEN NOT MATCHED AND s.op <> 'D' THEN INSERT
  (doctor_id, doctor_name, license_number, specialty)
VALUES
  (s.doctor_id, s.doctor_name, s.license_number, s.specialty);

-- Medications (one insert, one update and one delete)
MERGE INTO silver_healthcare_db.medications t
USING (
  SELECT *
  FROM (
    SELECT upper(trim(op))                            AS op,
           TRY_CAST(trim(medication_id) AS int)       AS medication_id,
           trim(medication_name)                      AS medication_name,
           upper(trim(medication_code))               AS medication_code,
           TRY_CAST(trim(unit_cost) AS decimal(12,2)) AS unit_cost,
           row_number() OVER (
             PARTITION BY trim(medication_id)
             ORDER BY date_parse(trim(change_ts), '%Y-%m-%d %H:%i:%s.%f') DESC
           ) AS rn
    FROM landing_healthcare_db.medications_cdc
  ) c
  WHERE rn = 1
    AND medication_id IS NOT NULL
    AND (op = 'D' OR (length(medication_name) > 0 AND unit_cost >= 0))
) s
ON t.medication_id = s.medication_id
WHEN MATCHED AND s.op = 'D' THEN DELETE
WHEN MATCHED THEN UPDATE SET
  medication_name = s.medication_name,
  medication_code = s.medication_code,
  unit_cost       = s.unit_cost
WHEN NOT MATCHED AND s.op <> 'D' THEN INSERT
  (medication_id, medication_name, medication_code, unit_cost)
VALUES
  (s.medication_id, s.medication_name, s.medication_code, s.unit_cost);

-- Encounters: two changes for encounter 4, so the row_number filter matters.
MERGE INTO silver_healthcare_db.encounters t
USING (
  SELECT *
  FROM (
    SELECT upper(trim(op))                                  AS op,
           TRY_CAST(trim(encounter_id) AS int)              AS encounter_id,
           TRY_CAST(trim(patient_id) AS int)                AS patient_id,
           trim(encounter_reference)                        AS encounter_reference,
           upper(trim(encounter_type))                      AS encounter_type,
           upper(substr(trim(status), 1, 1)) || lower(substr(trim(status), 2)) AS status,
           TRY_CAST(trim(charge) AS decimal(12,2))          AS charge,
           TRY_CAST(trim(service_units) AS int)             AS service_units,
           CAST(date_parse(trim(encounter_date), '%Y%m%d') AS date) AS encounter_date,
           date_parse(trim(started_at), '%Y-%m-%dT%H:%i:%s.%f')     AS started_at,
           CAST(from_iso8601_timestamp(trim(recorded_at)) AT TIME ZONE 'UTC' AS timestamp) AS recorded_at,
           trim(note)                                       AS note,
           trim(backup_note)                                AS backup_note,
           TRY_CAST(trim(parent_encounter_id) AS int)       AS parent_encounter_id,
           TRY_CAST(trim(doctor_id) AS int)                 AS doctor_id,
           date_format(date_parse(trim(encounter_date), '%Y%m%d'), '%Y-%m') AS encounter_month,
           row_number() OVER (
             PARTITION BY trim(encounter_id)
             ORDER BY date_parse(trim(change_ts), '%Y-%m-%d %H:%i:%s.%f') DESC
           ) AS rn
    FROM landing_healthcare_db.encounters_cdc
  ) c
  WHERE rn = 1
    AND encounter_id IS NOT NULL
    AND (
      op = 'D'
      OR (    patient_id IS NOT NULL
          AND doctor_id IS NOT NULL
          AND length(encounter_reference) > 0
          AND encounter_type IN ('A', 'B', 'C')
          AND status IN ('Open', 'Closed', 'Pending')
          AND (charge IS NULL OR charge >= 0)
          AND service_units > 0
          AND (parent_encounter_id IS NULL OR parent_encounter_id <> encounter_id))
    )
) s
ON t.encounter_id = s.encounter_id
WHEN MATCHED AND s.op = 'D' THEN DELETE
WHEN MATCHED THEN UPDATE SET
  patient_id          = s.patient_id,
  encounter_reference = s.encounter_reference,
  encounter_type      = s.encounter_type,
  status              = s.status,
  charge              = s.charge,
  service_units       = s.service_units,
  encounter_date      = s.encounter_date,
  started_at          = s.started_at,
  recorded_at         = s.recorded_at,
  note                = s.note,
  backup_note         = s.backup_note,
  parent_encounter_id = s.parent_encounter_id,
  doctor_id           = s.doctor_id,
  encounter_month     = s.encounter_month
WHEN NOT MATCHED AND s.op <> 'D' THEN INSERT
  (encounter_id, patient_id, encounter_reference, encounter_type, status,
   charge, service_units, encounter_date, started_at, recorded_at,
   note, backup_note, parent_encounter_id, doctor_id, encounter_month)
VALUES
  (s.encounter_id, s.patient_id, s.encounter_reference, s.encounter_type, s.status,
   s.charge, s.service_units, s.encounter_date, s.started_at, s.recorded_at,
   s.note, s.backup_note, s.parent_encounter_id, s.doctor_id, s.encounter_month);

-- Prescriptions: child rows after their parent encounter exists.
MERGE INTO silver_healthcare_db.prescriptions t
USING (
  SELECT *
  FROM (
    SELECT upper(trim(op))                          AS op,
           TRY_CAST(trim(prescription_id) AS int)   AS prescription_id,
           TRY_CAST(trim(encounter_id) AS int)      AS encounter_id,
           TRY_CAST(trim(medication_id) AS int)     AS medication_id,
           upper(trim(prescription_reference))      AS prescription_reference,
           TRY_CAST(trim(quantity) AS int)          AS quantity,
           row_number() OVER (
             PARTITION BY trim(prescription_id)
             ORDER BY date_parse(trim(change_ts), '%Y-%m-%d %H:%i:%s.%f') DESC
           ) AS rn
    FROM landing_healthcare_db.prescriptions_cdc
  ) c
  WHERE rn = 1
    AND prescription_id IS NOT NULL
    AND (
      op = 'D'
      OR (    encounter_id IS NOT NULL
          AND medication_id IS NOT NULL
          AND length(prescription_reference) > 0
          AND quantity > 0)
    )
) s
ON t.prescription_id = s.prescription_id
WHEN MATCHED AND s.op = 'D' THEN DELETE
WHEN MATCHED THEN UPDATE SET
  encounter_id           = s.encounter_id,
  medication_id          = s.medication_id,
  prescription_reference = s.prescription_reference,
  quantity               = s.quantity
WHEN NOT MATCHED AND s.op <> 'D' THEN INSERT
  (prescription_id, encounter_id, medication_id, prescription_reference, quantity)
VALUES
  (s.prescription_id, s.encounter_id, s.medication_id, s.prescription_reference, s.quantity);

-- After: patient 3 is South, doctor 6 exists, doctor 3 is Family Medicine,
-- medication 2 costs 12.50, medication 5 is gone, encounter 4 is Closed / 175
-- (the 09:00 change won over 08:00), encounter 13 exists, RX-5 is gone and
-- RX-6 is upper-cased.
SELECT patient_id, region FROM silver_healthcare_db.patients ORDER BY patient_id;

SELECT doctor_id, doctor_name, specialty FROM silver_healthcare_db.doctors ORDER BY doctor_id;

SELECT medication_id, medication_code, unit_cost FROM silver_healthcare_db.medications ORDER BY medication_id;

SELECT encounter_id, encounter_type, status, charge, note, doctor_id
FROM silver_healthcare_db.encounters
WHERE encounter_id IN (4, 13)
ORDER BY encounter_id;

SELECT prescription_id, encounter_id, medication_id, prescription_reference, quantity
FROM silver_healthcare_db.prescriptions
ORDER BY prescription_id;
```

| Change in the file | Result in Iceberg |
|---|---|
| `U` patient 3 (`South`) | Region South |
| `I` doctor 6, `U` doctor 3 | Doctor 6 exists; doctor 3 is Family Medicine |
| `I` medication 6, `U` medication 2, `D` medication 5 | MED-6 at 30.00; MED-2 at 12.50; MED-5 gone |
| `U` encounter 4 at 08:00 (Pending, 160) and 09:00 (`closed`, 175) | Latest wins: **Closed**, **175** |
| `I` encounter 13 (`'  Mu-Thirteen'`, type `b`, doctor 6) | `Mu-Thirteen`, type `B` |
| `D` prescription 5 (`RX-5`) | Row deleted |
| `I` prescription 6 (`rx-6`, medication 6) | `RX-6` |

Run the B.5 queries again and compare with the right-hand column of the table.

![Athena: encounter 4 Open with no charge before the MERGE; after it, encounter 4 Closed 175.00 and encounter 13 Open 90.00](images/screenshot/bonus/07-athena-merge-before-after.svg)
*Figure B.8: ① before and ② after the MERGE statements. Illustration.*

### B.7 Look inside Iceberg

```sql
SELECT committed_at, snapshot_id, parent_id, operation, summary
FROM "silver_healthcare_db"."encounters$snapshots"
ORDER BY committed_at;

-- Which snapshot was current, and when (used for time travel).
SELECT made_current_at, snapshot_id, is_current_ancestor
FROM "silver_healthcare_db"."encounters$history"
ORDER BY made_current_at;

-- The physical Parquet files of the CURRENT snapshot. content 0 = data
-- file, 1 = position-delete file (written by MERGE in step 5).
SELECT content, file_path, record_count, file_size_in_bytes
FROM "silver_healthcare_db"."encounters$files"
ORDER BY file_path;

-- One row per encounter_month partition (6 before CDC; still 6 after,
-- because encounter 13 falls in 2025-01, which already exists).
SELECT partition, record_count, file_count
FROM "silver_healthcare_db"."encounters$partitions";

-- Time travel. Athena does not accept a subquery here, so copy a
-- snapshot_id from the first query, then run one of these in the console:
--
--   SELECT encounter_id, status, charge
--   FROM silver_healthcare_db.encounters FOR VERSION AS OF <snapshot_id>
--   WHERE encounter_id = 4;
--
--   SELECT count(*)
--   FROM silver_healthcare_db.encounters
--   FOR TIMESTAMP AS OF TIMESTAMP '<committed_at of a snapshot> UTC';
--
-- With the snapshot of the step 3 INSERT you see encounter 4 as Open with
-- charge NULL; with the current snapshot it is Closed with 175.
```

- `$snapshots` shows one snapshot per commit: `append` for the B.4 `INSERT`, `overwrite` for the `MERGE`.
- `$files` shows `content = 1` position-delete files after the `MERGE`. This is merge-on-read: Iceberg v2 records which rows were removed instead of rewriting the data files.
- Time travel: copy the `snapshot_id` of the B.4 `INSERT` and run

```sql
SELECT encounter_id, status, charge
FROM silver_healthcare_db.encounters FOR VERSION AS OF <snapshot_id>
WHERE encounter_id = 4;      -- Open, NULL   (current version: Closed, 175)
```

![Athena: encounters$snapshots shows an append snapshot for the INSERT and an overwrite snapshot for the MERGE; time travel to the append snapshot shows encounter 4 Open with a NULL charge](images/screenshot/bonus/01-athena-iceberg-snapshots.svg)
*Figure B.9: ① the INSERT snapshot, ② the MERGE snapshot, ③ time travel to ①. Illustration.*

> **Optional maintenance:** `OPTIMIZE silver_healthcare_db.encounters REWRITE DATA USING BIN_PACK;` compacts files and folds the delete files back in. `VACUUM silver_healthcare_db.encounters;` expires snapshots older than 5 days and deletes the files no snapshot uses.

### B.8 Clean up

```sql
DROP TABLE IF EXISTS silver_healthcare_db.prescriptions;
DROP TABLE IF EXISTS silver_healthcare_db.encounters;
DROP TABLE IF EXISTS silver_healthcare_db.medications;
DROP TABLE IF EXISTS silver_healthcare_db.doctors;
DROP TABLE IF EXISTS silver_healthcare_db.patients;

-- For an EXTERNAL table, DROP TABLE removes only the catalog entry. The CSV
-- files stay in S3: delete the landing folder in the S3 console (or with aws s3 rm).
DROP TABLE IF EXISTS landing_healthcare_db.prescriptions_cdc;
DROP TABLE IF EXISTS landing_healthcare_db.encounters_cdc;
DROP TABLE IF EXISTS landing_healthcare_db.medications_cdc;
DROP TABLE IF EXISTS landing_healthcare_db.doctors_cdc;
DROP TABLE IF EXISTS landing_healthcare_db.patients_cdc;
DROP TABLE IF EXISTS landing_healthcare_db.prescriptions;
DROP TABLE IF EXISTS landing_healthcare_db.encounters;
DROP TABLE IF EXISTS landing_healthcare_db.medications;
DROP TABLE IF EXISTS landing_healthcare_db.doctors;
DROP TABLE IF EXISTS landing_healthcare_db.patients;
DROP DATABASE IF EXISTS landing_healthcare_db;
```

Then, in the **S3** console, open `landing/`, tick the `healthcare-amerimed/` folder, choose **Delete**, type *permanently delete* and confirm.

`DROP TABLE` on an Athena Iceberg table also deletes its files in `silver/`. On an external table it removes only the catalog entry, so the landing files must be deleted in S3.

![S3 Delete objects for the folder healthcare-amerimed/, with permanently delete typed and the Delete objects button](images/screenshot/bonus/08-s3-delete-landing.svg)
*Figure B.10: deleting `landing/healthcare-amerimed/`: ① the folder, ② confirm, ③ Delete objects. Illustration.*

✅ **Checkpoint:** you can name the DDL that created each layer, explain why the external table copies nothing and the `INSERT` does, and show encounter 4 before and after the `MERGE` with time travel.

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `Insufficient Lake Formation permission(s)` on a crawler or job | Missing `DATA_LOCATION_ACCESS` or database grant for the Glue role | Re-run Lab 2.4 |
| Athena: `Table not found` but the table exists | No `DESCRIBE`/`SELECT` grant for this user | Check **Lake Formation → Data permissions** for the principal |
| Athena: `Access denied` on S3 for a lake path | Location not registered, so Lake Formation is not vending credentials | Lab 2.2; check **Data lake locations** |
| Tables still visible to everyone | `IAMAllowedPrincipals` still granted (databases created before Lab 2.1) | Revoke `IAMAllowedPrincipals` on those databases and tables, or recreate them |
| DMS reports SQL Server distribution is missing | Lab 3.4 did not finish, or SQL Server Agent is off | Re-run `enable-cdc.sql`; verify `MSSQL_AGENT_ENABLED=true` and `sp_get_distributor` returns the container hostname |
| DMS reports no backup / transaction log unavailable | Full backup was not taken after setting FULL recovery | Run the Lab 3.4 `BACKUP DATABASE` command, then restart the task |
| DMS endpoint test times out | Security group or wrong address | Use the EC2 **private** IPv4 address and allow TCP 1433 only from the DMS security group |
| DMS endpoint authentication fails | Password mismatch or login missing | Test `dms_user` with `sqlcmd` in the Instance Connect terminal; re-run the login/user statements if needed |
| EC2 Instance Connect: *Failed to connect* | No SSH rule from the Instance Connect prefix list, no public IP, or the instance is still starting | Check the Lab 3.1 security group rule and **Auto-assign public IP**; wait for 2/2 status checks |
| Glue job fails with `KeyError: 'LAKE_BUCKET'` or *argument --LAKE_BUCKET is required* | The job parameter is missing or misspelled | **Job details → Advanced properties → Job parameters**: key `--LAKE_BUCKET` (two dashes), value the bucket name without `s3://` |
| Crawler creates one table per file, or one merged table | Folder layout or schemas too similar | Point targets at the folder *above* the table folders (as in Lab 5) |
| Another data lake administrator disappeared (CLI appendix only) | `put-data-lake-settings` replaces the whole settings object | Run `get-data-lake-settings` first and merge |
| Bronze columns are `encounterreference`, not `EncounterReference` | The Glue Data Catalog stores lower-case names | Expected; use the lower-case names in Bronze queries. Silver renames them to snake_case |
| `changes.sql` fails with a FOREIGN KEY or REFERENCE error | A child row was inserted before its parent, or a referenced parent was deleted | Run the statements in the Lab 10.1 order: masters first, and delete a medication only when no prescription uses it |
| `recorded_at` is NULL in Silver | DMS landed `RecordedAt` in an unexpected text format | Run `SELECT recordedat FROM bronze_db.encounters LIMIT 3` and adjust the two `regexp_replace` calls in `bronze_to_silver.py` |

---

## Lab 11: Cleanup

> **Taking the [advanced course](advanced-migration-support/index.html) or a Postgres course ([Gold](postgres-gold/index.html), [Silver + Gold](postgres-silver-gold/index.html)) next?** Stop here: they use this lake (Bronze, Silver, Gold, the roles and the grants) and the Lab 3 host. Do this cleanup after their own cleanup labs.

Delete in this order: the billable resources first (DMS and EC2), then everything else. Each step is in the console named in bold.

1. **DMS** → Database migration tasks: select `tini-dl-amerimed-to-bronze` → **Actions → Stop**, wait until *Stopped*, then **Actions → Delete**. Then delete both endpoints (`tini-dl-sqlserver-source`, `tini-dl-bronze`) and the replication instance `tini-dl-dms`.

   ![DMS Database migration tasks: the task tini-dl-amerimed-to-bronze selected, and the Actions menu with Stop and Delete](images/screenshot/lab11/01-dms-stop-delete-task.svg)
   *Figure 11.1: DMS → Database migration tasks: ① select, ② Actions, ③ Stop, then Delete. Illustration.*

2. **EC2** → Instances: select `tini-dl-sqlserver` → **Instance state → Terminate instance**. The Docker volume is on the instance's disk and goes with it. After it is terminated, delete the security group `tini-dl-sqlserver-sg`.
3. **Bonus lab** (if you ran it): run its B.8 cleanup.
4. **Glue** → Workflows: delete `dl-medallion` (it deletes its triggers). → ETL jobs: delete `dl-ingest-files`, `dl-bronze-to-silver`, `dl-silver-to-gold`. → Crawlers: delete `dl-bronze-crawler`.
5. **Lake Formation** → Data filters: delete `south_only`. → Databases: delete `bronze_db`, `silver_db` and `gold_db` (this removes their tables from the catalog). → Data lake locations: select the three paths → **Deregister**. → LF-Tags and permissions: delete `layer` and `pii`.
6. **Athena** → Workgroups: delete `dl-analysts` (tick the box to delete its saved queries too).
7. **S3**: select each bucket → **Empty** (type *permanently delete*), then **Delete** (type the bucket name). Do the lake bucket and the Athena bucket.

   ![S3 Empty bucket page: the warning, permanently delete typed in the confirmation box, and the Empty button](images/screenshot/lab11/02-s3-empty-bucket.svg)
   *Figure 11.2: S3 → Buckets → Empty: ① type *permanently delete*, ② choose Empty. Illustration.*

8. **IAM**:
   - User groups: delete `tini-dl-engineers` (this removes its members from it, not the users).
   - Users: delete `dl-analyst`, `dl-analyst-south`, `dl-engineer-1`, `dl-engineer-2` and `dl-engineer-3`.
   - Roles: delete `tini-dl-glue-role` and `tini-dl-dms-s3-role`. Keep `dms-vpc-role` if other DMS work uses the account.
   - Policies: filter by **Customer managed** and delete `tini-dl-glue-lake-policy`, `tini-dl-dms-bronze-policy` and `tini-dl-lake-browse-policy`.
9. **Lake Formation** → Administrative roles and tasks: optionally remove yourself as data lake administrator, and in Data Catalog settings tick the two IAM boxes again if the account should go back to IAM-only access.

---

## Appendix: CLI equivalents (optional)

Everything in the labs is done in the console. If you'd rather script a step, or you are repeating the course and want to go faster, this appendix has the same steps as **AWS CLI** commands for **AWS CloudShell** (the terminal icon in the console's top bar). You don't need it to complete the course.

Each command matches one lab step. Don't run a CLI step **and** its console step: the names must be unique.

### Variables

CloudShell forgets variables when it restarts, so run this first in every CloudShell session. It builds the same names as the Lab 1.1 table.

```bash
export AWS_REGION=us-east-1
export ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
export PREFIX=tini-dl                      # change if you share an account
export LAKE_BUCKET=${PREFIX}-lake-${ACCOUNT_ID}
export ATHENA_BUCKET=${PREFIX}-athena-${ACCOUNT_ID}
export GLUE_ROLE=${PREFIX}-glue-role
export DMS_S3_ROLE=${PREFIX}-dms-s3-role
export GLUE_ROLE_ARN=arn:aws:iam::${ACCOUNT_ID}:role/${GLUE_ROLE}
export DMS_S3_ROLE_ARN=arn:aws:iam::${ACCOUNT_ID}:role/${DMS_S3_ROLE}
export ANALYST_ARN=arn:aws:iam::${ACCOUNT_ID}:user/dl-analyst
export ADMIN_ARN=<your user or role ARN>   # see A2.1
echo $LAKE_BUCKET $ATHENA_BUCKET
```

### A1.2 Buckets and folders

```bash
aws s3 mb s3://$LAKE_BUCKET
aws s3 mb s3://$ATHENA_BUCKET
aws s3api put-public-access-block --bucket $LAKE_BUCKET \
  --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
for f in landing bronze silver gold scripts; do
  aws s3api put-object --bucket $LAKE_BUCKET --key $f/
done
```

### A1.3 Glue role

```bash
cat > glue-trust.json <<'EOF'
{"Version":"2012-10-17","Statement":[{"Effect":"Allow",
 "Principal":{"Service":"glue.amazonaws.com"},"Action":"sts:AssumeRole"}]}
EOF
aws iam create-role --role-name $GLUE_ROLE --assume-role-policy-document file://glue-trust.json
aws iam attach-role-policy --role-name $GLUE_ROLE \
  --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole

cat > glue-lake-policy.json <<EOF
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject","s3:ListBucket"],
  "Resource":["arn:aws:s3:::${LAKE_BUCKET}","arn:aws:s3:::${LAKE_BUCKET}/*"]},
 {"Effect":"Allow","Action":["lakeformation:GetDataAccess"],"Resource":"*"}]}
EOF
aws iam create-policy --policy-name ${PREFIX}-glue-lake-policy \
  --policy-document file://glue-lake-policy.json
aws iam attach-role-policy --role-name $GLUE_ROLE \
  --policy-arn arn:aws:iam::${ACCOUNT_ID}:policy/${PREFIX}-glue-lake-policy
```

### A1.4 DMS roles

```bash
cat > dms-trust.json <<'EOF'
{"Version":"2012-10-17","Statement":[{"Effect":"Allow",
 "Principal":{"Service":"dms.amazonaws.com"},"Action":"sts:AssumeRole"}]}
EOF

# only if dms-vpc-role does not exist yet
aws iam create-role --role-name dms-vpc-role --assume-role-policy-document file://dms-trust.json
aws iam attach-role-policy --role-name dms-vpc-role \
  --policy-arn arn:aws:iam::aws:policy/service-role/AmazonDMSVPCManagementRole

cat > dms-s3.json <<EOF
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":["s3:PutObject","s3:DeleteObject","s3:PutObjectTagging"],
  "Resource":"arn:aws:s3:::${LAKE_BUCKET}/bronze/dms/*"},
 {"Effect":"Allow","Action":["s3:ListBucket"],"Resource":"arn:aws:s3:::${LAKE_BUCKET}"}]}
EOF
aws iam create-policy --policy-name ${PREFIX}-dms-bronze-policy --policy-document file://dms-s3.json
aws iam create-role --role-name $DMS_S3_ROLE --assume-role-policy-document file://dms-trust.json
aws iam attach-role-policy --role-name $DMS_S3_ROLE \
  --policy-arn arn:aws:iam::${ACCOUNT_ID}:policy/${PREFIX}-dms-bronze-policy
```

### A1.5 Analyst user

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
```

The IAM change-password permission that the console adds automatically is not added here; attach the AWS managed policy `IAMUserChangePassword` to the user if the analyst must change the password at first sign-in.

### A1.6 Athena workgroup

```bash
cat > wg.json <<EOF
{"ResultConfiguration":{"OutputLocation":"s3://${ATHENA_BUCKET}/results/"},
 "EnforceWorkGroupConfiguration":true}
EOF
aws athena create-work-group --name dl-analysts --configuration file://wg.json
```

### A1.7 User group with three members

```bash
cat > browse.json <<EOF
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":["s3:ListAllMyBuckets","s3:GetBucketLocation"],"Resource":"*"},
 {"Effect":"Allow","Action":["s3:ListBucket"],"Resource":"arn:aws:s3:::${LAKE_BUCKET}"}]}
EOF
aws iam create-policy --policy-name tini-dl-lake-browse-policy --policy-document file://browse.json
aws iam create-group --group-name tini-dl-engineers
aws iam attach-group-policy --group-name tini-dl-engineers   --policy-arn arn:aws:iam::${ACCOUNT_ID}:policy/tini-dl-lake-browse-policy
for u in dl-engineer-1 dl-engineer-2 dl-engineer-3; do
  aws iam create-user --user-name $u
  aws iam create-login-profile --user-name $u --password 'ChangeMe-Engineer-2026!'
  aws iam add-user-to-group --group-name tini-dl-engineers --user-name $u
done

# Step 6: membership changes access
aws iam add-user-to-group      --group-name tini-dl-engineers --user-name dl-analyst
aws iam remove-user-from-group --group-name tini-dl-engineers --user-name dl-analyst
aws iam list-groups-for-user --user-name dl-analyst      # no groups again
```

### A2.1 Data lake administrator and settings

Find your principal ARN with `aws sts get-caller-identity --query Arn --output text`. If it looks like `arn:aws:sts::<acct>:assumed-role/<RoleName>/<session>`, use the **role** ARN `arn:aws:iam::<acct>:role/<RoleName>` (for SSO roles include the path, e.g. `role/aws-reserved/sso.amazonaws.com/<RoleName>`). Set `ADMIN_ARN` to it.

```bash
cat > lf-settings.json <<EOF
{"DataLakeAdmins":[{"DataLakePrincipalIdentifier":"${ADMIN_ARN}"}],
 "CreateDatabaseDefaultPermissions":[],
 "CreateTableDefaultPermissions":[]}
EOF
aws lakeformation put-data-lake-settings --data-lake-settings file://lf-settings.json
```

`put-data-lake-settings` replaces the whole settings object, including the list of administrators. In a shared account, run `aws lakeformation get-data-lake-settings` first and merge.

### A2.2–A2.5 Locations, databases and grants

```bash
for layer in bronze silver gold; do
  aws lakeformation register-resource \
    --resource-arn arn:aws:s3:::${LAKE_BUCKET}/${layer} --use-service-linked-role

  aws glue create-database --database-input \
    "{\"Name\":\"${layer}_db\",\"LocationUri\":\"s3://${LAKE_BUCKET}/${layer}/\"}"

  aws lakeformation grant-permissions \
    --principal DataLakePrincipalIdentifier=$GLUE_ROLE_ARN \
    --permissions DATA_LOCATION_ACCESS \
    --resource "{\"DataLocation\":{\"ResourceArn\":\"arn:aws:s3:::${LAKE_BUCKET}/${layer}\"}}"
  aws lakeformation grant-permissions \
    --principal DataLakePrincipalIdentifier=$GLUE_ROLE_ARN \
    --permissions ALL --resource "{\"Database\":{\"Name\":\"${layer}_db\"}}"
  aws lakeformation grant-permissions \
    --principal DataLakePrincipalIdentifier=$GLUE_ROLE_ARN \
    --permissions ALL \
    --resource "{\"Table\":{\"DatabaseName\":\"${layer}_db\",\"TableWildcard\":{}}}"

  aws lakeformation grant-permissions \
    --principal DataLakePrincipalIdentifier=$ADMIN_ARN \
    --permissions SELECT DESCRIBE \
    --resource "{\"Table\":{\"DatabaseName\":\"${layer}_db\",\"TableWildcard\":{}}}"
done
```

### A4.3 DMS target endpoint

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
aws s3 ls s3://$LAKE_BUCKET/bronze/dms/dbo/ --recursive    # after the task's full load
```

### A4.B File upload and the ingest job

Save the Lab 4B.2 script as `ingest_files_to_bronze.py` in CloudShell first.

```bash
cat > encounter_types.csv <<'EOF'
encounter_type,description
a ,office visit
B,Follow-up
b,follow-up
c,TELEHEALTH
D ,Home visit
EOF
aws s3 cp encounter_types.csv s3://$LAKE_BUCKET/landing/encounter_types/encounter_types.csv

aws s3 cp ingest_files_to_bronze.py s3://$LAKE_BUCKET/scripts/
aws glue create-job --name dl-ingest-files --role $GLUE_ROLE_ARN \
  --glue-version 5.0 --worker-type G.1X --number-of-workers 2 \
  --command Name=glueetl,ScriptLocation=s3://$LAKE_BUCKET/scripts/ingest_files_to_bronze.py,PythonVersion=3 \
  --default-arguments "{\"--LAKE_BUCKET\":\"${LAKE_BUCKET}\"}"
aws glue start-job-run --job-name dl-ingest-files
```

### A5 Crawler

```bash
cat > crawler-targets.json <<EOF
{"S3Targets":[
  {"Path":"s3://${LAKE_BUCKET}/bronze/dms/dbo/"},
  {"Path":"s3://${LAKE_BUCKET}/bronze/files/"}]}
EOF
aws glue create-crawler --name dl-bronze-crawler --role $GLUE_ROLE_ARN \
  --database-name bronze_db --targets file://crawler-targets.json
aws glue start-crawler --name dl-bronze-crawler

# after about a minute
aws glue get-tables --database-name bronze_db --query 'TableList[].Name'
# ["doctors", "encounter_types", "encounters", "medications", "patients", "prescriptions"]
```

### A6.1 Analyst grants on Bronze

```bash
aws lakeformation grant-permissions --principal DataLakePrincipalIdentifier=$ANALYST_ARN \
  --permissions DESCRIBE --resource '{"Database":{"Name":"bronze_db"}}'

for t in doctors medications encounters prescriptions encounter_types; do
  aws lakeformation grant-permissions --principal DataLakePrincipalIdentifier=$ANALYST_ARN \
    --permissions SELECT \
    --resource "{\"Table\":{\"DatabaseName\":\"bronze_db\",\"Name\":\"$t\"}}"
done

# patients: every column EXCEPT the name and the patient number
aws lakeformation grant-permissions --principal DataLakePrincipalIdentifier=$ANALYST_ARN \
  --permissions SELECT \
  --resource '{"TableWithColumns":{"DatabaseName":"bronze_db","Name":"patients",
               "ColumnWildcard":{"ExcludedColumnNames":["patientname","patientnumber"]}}}'
```

### A7 / A8 Silver and Gold jobs

Save the Lab 7 script as `bronze_to_silver.py` and the Lab 8 script as `silver_to_gold.py`.

```bash
aws s3 cp bronze_to_silver.py s3://$LAKE_BUCKET/scripts/
cat > silver-iceberg-job.json <<EOF
{
  "Name": "dl-bronze-to-silver",
  "Role": "${GLUE_ROLE_ARN}",
  "GlueVersion": "5.0",
  "WorkerType": "G.1X",
  "NumberOfWorkers": 2,
  "Command": {
    "Name": "glueetl",
    "ScriptLocation": "s3://${LAKE_BUCKET}/scripts/bronze_to_silver.py",
    "PythonVersion": "3"
  },
  "DefaultArguments": {
    "--LAKE_BUCKET": "${LAKE_BUCKET}",
    "--datalake-formats": "iceberg",
    "--enable-glue-datacatalog": "true",
    "--conf": "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.glue_catalog.warehouse=s3://${LAKE_BUCKET}/silver/ --conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog --conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO"
  }
}
EOF
aws glue create-job --cli-input-json file://silver-iceberg-job.json
aws glue start-job-run --job-name dl-bronze-to-silver

aws s3 cp silver_to_gold.py s3://$LAKE_BUCKET/scripts/
aws glue create-job --name dl-silver-to-gold --role $GLUE_ROLE_ARN \
  --glue-version 5.0 --worker-type G.1X --number-of-workers 2 \
  --command Name=glueetl,ScriptLocation=s3://$LAKE_BUCKET/scripts/silver_to_gold.py,PythonVersion=3 \
  --default-arguments "{\"--LAKE_BUCKET\":\"${LAKE_BUCKET}\"}"
aws glue start-job-run --job-name dl-silver-to-gold
```

### A9 LF-Tags and the row filter

```bash
# 9.1 remove the Lab 6 named grants
for t in doctors medications encounters prescriptions encounter_types; do
  aws lakeformation revoke-permissions --principal DataLakePrincipalIdentifier=$ANALYST_ARN \
    --permissions SELECT --resource "{\"Table\":{\"DatabaseName\":\"bronze_db\",\"Name\":\"$t\"}}"
done
aws lakeformation revoke-permissions --principal DataLakePrincipalIdentifier=$ANALYST_ARN \
  --permissions SELECT \
  --resource '{"TableWithColumns":{"DatabaseName":"bronze_db","Name":"patients",
               "ColumnWildcard":{"ExcludedColumnNames":["patientname","patientnumber"]}}}'
aws lakeformation revoke-permissions --principal DataLakePrincipalIdentifier=$ANALYST_ARN \
  --permissions DESCRIBE --resource '{"Database":{"Name":"bronze_db"}}'

# 9.2 tags
aws lakeformation create-lf-tag --tag-key layer --tag-values bronze silver gold
aws lakeformation create-lf-tag --tag-key pii   --tag-values true false
for layer in bronze silver gold; do
  aws lakeformation add-lf-tags-to-resource \
    --resource "{\"Database\":{\"Name\":\"${layer}_db\"}}" \
    --lf-tags "[{\"TagKey\":\"layer\",\"TagValues\":[\"${layer}\"]},{\"TagKey\":\"pii\",\"TagValues\":[\"false\"]}]"
done
for target in "bronze_db patients patientname patientnumber" \
              "silver_db patients patient_name patient_number" \
              "gold_db dim_patient patient_name patient_number"; do
  set -- $target
  aws lakeformation add-lf-tags-to-resource \
    --resource "{\"TableWithColumns\":{\"DatabaseName\":\"$1\",\"Name\":\"$2\",\"ColumnNames\":[\"$3\",\"$4\"]}}" \
    --lf-tags '[{"TagKey":"pii","TagValues":["true"]}]'
done

# 9.3 the analyst persona
aws lakeformation grant-permissions --principal DataLakePrincipalIdentifier=$ANALYST_ARN \
  --permissions DESCRIBE \
  --resource '{"LFTagPolicy":{"ResourceType":"DATABASE",
     "Expression":[{"TagKey":"layer","TagValues":["bronze","gold"]}]}}'
aws lakeformation grant-permissions --principal DataLakePrincipalIdentifier=$ANALYST_ARN \
  --permissions SELECT DESCRIBE \
  --resource '{"LFTagPolicy":{"ResourceType":"TABLE",
     "Expression":[{"TagKey":"layer","TagValues":["bronze","gold"]},
                   {"TagKey":"pii","TagValues":["false"]}]}}'

# 9.4 row filter for dl-analyst-south (create that user like A1.5 first)
cat > south-filter.json <<EOF
{"TableCatalogId":"${ACCOUNT_ID}","DatabaseName":"gold_db","TableName":"fact_encounters",
 "Name":"south_only","RowFilter":{"FilterExpression":"patient_region = 'South'"},
 "ColumnWildcard":{"ExcludedColumnNames":[]}}
EOF
aws lakeformation create-data-cells-filter --table-data file://south-filter.json
aws lakeformation grant-permissions \
  --principal DataLakePrincipalIdentifier=arn:aws:iam::${ACCOUNT_ID}:user/dl-analyst-south \
  --permissions SELECT \
  --resource "{\"DataCellsFilter\":{\"TableCatalogId\":\"${ACCOUNT_ID}\",\"DatabaseName\":\"gold_db\",\"TableName\":\"fact_encounters\",\"Name\":\"south_only\"}}"
aws lakeformation grant-permissions \
  --principal DataLakePrincipalIdentifier=arn:aws:iam::${ACCOUNT_ID}:user/dl-analyst-south \
  --permissions DESCRIBE --resource '{"Database":{"Name":"gold_db"}}'
```

### A10.2 Workflow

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

For a schedule, create `dl-start` with `--type SCHEDULED --schedule "cron(0 2 * * ? *)"` instead of `ON_DEMAND`.

### A11 Cleanup

```bash
for t in dl-start dl-after-ingest dl-after-crawl dl-after-silver; do aws glue delete-trigger --name $t; done
aws glue delete-workflow --name dl-medallion
for j in dl-ingest-files dl-bronze-to-silver dl-silver-to-gold; do aws glue delete-job --job-name $j; done
aws glue delete-crawler --name dl-bronze-crawler
aws lakeformation delete-data-cells-filter --table-catalog-id $ACCOUNT_ID \
  --database-name gold_db --table-name fact_encounters --name south_only 2>/dev/null
for db in bronze_db silver_db gold_db; do aws glue delete-database --name $db; done
for layer in bronze silver gold; do
  aws lakeformation deregister-resource --resource-arn arn:aws:s3:::${LAKE_BUCKET}/${layer}
done
aws lakeformation delete-lf-tag --tag-key layer
aws lakeformation delete-lf-tag --tag-key pii
aws athena delete-work-group --work-group dl-analysts --recursive-delete-option
aws s3 rb s3://$LAKE_BUCKET --force
aws s3 rb s3://$ATHENA_BUCKET --force
for u in dl-engineer-1 dl-engineer-2 dl-engineer-3; do
  aws iam remove-user-from-group --group-name tini-dl-engineers --user-name $u
  aws iam delete-login-profile --user-name $u
  aws iam delete-user --user-name $u
done
aws iam detach-group-policy --group-name tini-dl-engineers   --policy-arn arn:aws:iam::${ACCOUNT_ID}:policy/tini-dl-lake-browse-policy
aws iam delete-group --group-name tini-dl-engineers
aws iam delete-policy --policy-arn arn:aws:iam::${ACCOUNT_ID}:policy/tini-dl-lake-browse-policy
# DMS, EC2 and the other IAM users and roles: delete in the console as in Lab 11
```

---

## Going further

- **The advanced course**: the [Advanced Migration Support course](advanced-migration-support/index.html) ([manual](advanced-migration-support/Advanced_Migration_Support_Tutorial.md)) runs the Silver load incrementally on EMR Serverless, proves it with reconciliation checks, tests every Lake Formation grant as the real consumer roles, and practises incident triage on this lake.
- **Gold or Silver in PostgreSQL**: the [Postgres: Gold](postgres-gold/index.html) course publishes this course's Gold to Amazon RDS for PostgreSQL from a Glue job in your VPC; [Postgres: Silver + Gold](postgres-silver-gold/index.html) moves Silver there too and builds Gold with SQL.
- **Incremental Iceberg MERGE**: combine Glue job bookmarks with `MERGE INTO glue_catalog.silver_db.encounters USING bronze_changes …` so each run applies only new CDC rows instead of rebuilding current state from all Bronze history. The Bonus lab shows the `MERGE` in Athena; the advanced course's [`bronze_to_silver_iceberg.py`](advanced-migration-support/domains/healthcare-amerimed/bronze_to_silver_iceberg.py) shows it in Spark.
- **Type 2 dimensions**: keep the history of master data (patient 3's old region, medication 2's old price) with `valid_from` / `valid_to` columns, so past encounters keep the values they had at the time.
- **Glue job bookmarks**: process only Bronze files that arrived since the last run.
- **Data quality**: add **Glue Data Quality** rulesets (`IsComplete "patient_id"`, `ColumnValues "quantity" > 0`, `ColumnValues "encounter_type" in ["A","B","C"]`) to fail the workflow on bad data.
- **Cross-account sharing**: share `gold_db` with a consumer account through Lake Formation and AWS RAM.
- **Redshift Spectrum / QuickSight**: both respect Lake Formation grants on Gold.

---

## Knowledge check

1. Why does the analyst IAM policy have no S3 permissions on the lake bucket, yet Athena queries still work?
2. What does `IncludeOpForFullLoad` give you, and what breaks in `latest_state` without it?
3. A patient is inserted, updated twice, then deleted. How many rows are in Bronze? In Silver?
4. Why keep quarantined rows instead of dropping them?
5. You add a new table `bronze_db.lab_results`. Does the analyst see it without a new grant? Why?
6. What is `IAMAllowedPrincipals`, and why did we switch it off before creating databases?
7. When would you choose LF-Tags over named-resource grants?
8. Why does `silver_to_gold.py` sum prescriptions per encounter before joining them to encounters?
9. In Lab 10, the South analyst's row count went from 3 to 5 without any change to the filter. Why?

<details>
<summary>Answers</summary>

1. Lake Formation checks the grant and gives Athena temporary credentials for the registered S3 location. The user never touches S3 directly.
2. It adds the `Op` column to full-load rows. Without it, load rows have a null `op`, and the files have a different shape from the CDC files.
3. Bronze: 4 rows (I, U, U, D). Silver: 0 rows, because the latest version is a delete.
4. To keep an audit trail and allow fixing and reprocessing, so data is never silently lost.
5. Yes. The new table inherits `layer=bronze` and `pii=false` from the database, which matches the tag policy.
6. It is a group that keeps plain IAM access working for compatibility. Left on, anyone with IAM Glue/S3 access sees everything, and Lake Formation grants have no effect.
7. When there are many tables, or the rules follow categories (layer, domain, sensitivity) rather than individual tables.
8. An encounter with two prescriptions would appear twice after the join, so its charge would be counted twice (1800 instead of 1700). Aggregating first keeps one row per encounter.
9. The filter is evaluated on current data. Patient 3 moved to the South, so encounters 5 and 6 now have `patient_region = 'South'`.

</details>
