"""Build the AmeriMed bonus lab into the Markdown manual (run sync_index.py afterwards).

The section embeds the SQL and CSV files from
advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg/, so re-run
this script after changing them. Re-running replaces the section in place.
"""
import re
import sys
from pathlib import Path

ROOT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parents[1]
LAB = ROOT / "advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg"
MD = ROOT / "DataLake_Formation_Tutorial.md"
TITLE = "Bonus lab: AmeriMed healthcare, S3 files to Iceberg tables (with DDL)"


def sql(name: str) -> str:
    """SQL file without its leading banner comment block."""
    lines = (LAB / "sql" / name).read_text(encoding="utf-8").splitlines()
    while lines and (lines[0].startswith("--") or not lines[0].strip()):
        lines.pop(0)
    return "```sql\n" + "\n".join(lines).rstrip() + "\n```"


TABLES = ["patients", "doctors", "medications", "encounters", "prescriptions"]
DATA_URL = "advanced-migration-support/domains/healthcare-amerimed/s3-to-iceberg/data"


def upload_table(kind: str, suffix: str, folder: str) -> str:
    """Markdown table: one row per file, with a download link and the S3 folder to upload into."""
    rows = ["| Download | Upload into the folder |", "|---|---|"]
    for t in TABLES:
        name = f"{t}{suffix}.csv"
        rows.append(f"| [{name}]({DATA_URL}/{kind}/{name}) | `{folder}{t}/` |")
    return "\n".join(rows)


def preview(path: str, max_lines: int = 99) -> str:
    lines = (LAB / "data" / path).read_text(encoding="utf-8").rstrip("\n").splitlines()
    return "```text\n" + "\n".join(lines[:max_lines]) + "\n```"


landing = upload_table("landing", "", "landing/healthcare-amerimed/")
cdc = upload_table("cdc", "_cdc_20250115", "landing/healthcare-amerimed/cdc/")

section = f"""## {TITLE}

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

> **Running the SQL:** paste the statements into the **Athena query editor** (as the administrator, workgroup **primary**). Replace every `${{LAKE_BUCKET}}` with your lake bucket name from Lab 1.1; the editor's find-and-replace (Ctrl+H) does it in one go. Run one statement at a time: highlight it and choose **Run**. (From a clone of the repository you can also run a whole file with `python3 run_athena.py sql/02_silver_iceberg_ddl.sql`, but the console is all you need.)

### B.1 Land the raw files in S3

The files hold the domain's sample rows exactly, including the messy encounter references (`'  Alpha-One  '`, `'Gamma-Three '`). Empty fields mean `NULL`. The first rows of `encounters.csv`:

{preview("landing/encounters.csv", 5)}

Upload each table to **its own folder**, because an Athena table's `LOCATION` is a folder and every file in it belongs to the table.

1. Download the five files (right-click each link → **Save link as**):

{landing}

2. In the **S3** console open `<LAKE_BUCKET>` → `landing/`, choose **Create folder** and name it `healthcare-amerimed`. Open it and create the five folders `patients`, `doctors`, `medications`, `encounters` and `prescriptions`.
3. Open each folder in turn, choose **Upload → Add files**, pick that table's file and choose **Upload**.

Silver is already registered with Lake Formation (Lab 2.2). Give yourself location access so Athena can create tables there: in **Lake Formation → Permissions → Data locations → Grant**, choose your own user or role and the storage location `s3://<LAKE_BUCKET>/silver`, then **Grant**.

### B.2 DDL: external tables over the files

An external table copies nothing: it is a schema in the Glue Data Catalog plus an S3 `LOCATION`, and Athena reads the CSV at query time. Every column is `string` on purpose. Raw files are untyped text, so typing and cleaning happen once, on the way into Iceberg. The headers are SQL Server PascalCase; the table maps columns by position, so it can use snake_case names.

{sql("01_landing_external_tables.sql")}

> **Teaching point:** the last query still shows `[  Alpha-One  ]`. Nothing has been cleaned or copied yet.

### B.3 DDL: the Iceberg tables

`'table_type'='ICEBERG'` makes Athena create an Apache Iceberg v2 table: it writes the first `metadata/*.metadata.json` under `LOCATION` and registers the table in the Glue Data Catalog. Iceberg does **not** enforce `PRIMARY KEY`, `UNIQUE`, `FOREIGN KEY` or `CHECK`, so the source constraints become `WHERE` filters in the load, the `ON` key of `MERGE`, and checks in B.5.

{sql("02_silver_iceberg_ddl.sql")}

In the **S3** console, open `silver/healthcare-amerimed/encounters/`. It holds metadata only:

```text
metadata/00000-<uuid>.metadata.json     <- schema + partition spec, no snapshot yet
```

> Iceberg can also partition by a hidden transform: `PARTITIONED BY (month(encounter_date))`. This lab keeps an explicit `encounter_month` column to match the Glue job in the advanced course.

### B.4 Load: landing to Iceberg

Each `INSERT` reads the CSV through the external table, casts and cleans every column, filters out rows that break a source rule, and commits **one Iceberg snapshot**: readers see all of the new rows or none. The `DELETE` before each `INSERT` makes the step safe to re-run, because without a primary key a second run would duplicate every row. Load parents before children: patients, doctors, medications, encounters, prescriptions.

{sql("03_load_landing_to_iceberg.sql")}

List the folder again. There are now Parquet files under `data/`, one folder per `encounter_month`, plus a new metadata file, a manifest list (`snap-*.avro`) and manifests (`*-m0.avro`). Never edit or delete these files by hand; change an Iceberg table only with SQL.

### B.5 Verify

{sql("04_verify.sql")}

| Check | Expected after B.4 | Expected after B.6 |
|---|---|---|
| Rows: patients, doctors, medications, encounters, prescriptions | 5, 5, 5, 12, 5 (landing = silver) | 5, **6**, 5, **13**, 5 |
| Known encounter charges | 1700 (encounter 4 is unknown) | **1965** |
| Encounters without prescriptions | 8: ids 4, 5, 7, 8, 9, 10, 11, 12 | 9: ids 4 to 12 |
| Duplicate keys / orphan foreign keys | none / all 0 | none / all 0 |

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

{preview("cdc/encounters_cdc_20250115.csv")}

1. Download the five change files (right-click → **Save link as**):

{cdc}

2. In the **S3** console, under `landing/healthcare-amerimed/`, create a folder `cdc`, and inside it the five folders `patients`, `doctors`, `medications`, `encounters` and `prescriptions`.
3. Upload each change file into its table's folder, as in B.1.

`MERGE` applies all of a table's changes in one commit. The source query cleans the rows like B.4 and keeps only the **newest change per key** (`row_number() … = 1`). Without that filter, the two changes to encounter 4 would both match the same target row and `MERGE` would fail. The master tables are merged first, so encounter 13's new doctor and `rx-6`'s new medication exist before the rows that reference them.

{sql("05_cdc_merge.sql")}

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

### B.7 Look inside Iceberg

{sql("06_iceberg_metadata_time_travel.sql")}

- `$snapshots` shows one snapshot per commit: `append` for the B.4 `INSERT`, `overwrite` for the `MERGE`.
- `$files` shows `content = 1` position-delete files after the `MERGE`. This is merge-on-read: Iceberg v2 records which rows were removed instead of rewriting the data files.
- Time travel: copy the `snapshot_id` of the B.4 `INSERT` and run

```sql
SELECT encounter_id, status, charge
FROM silver_healthcare_db.encounters FOR VERSION AS OF <snapshot_id>
WHERE encounter_id = 4;      -- Open, NULL   (current version: Closed, 175)
```

> **Optional maintenance:** `OPTIMIZE silver_healthcare_db.encounters REWRITE DATA USING BIN_PACK;` compacts files and folds the delete files back in. `VACUUM silver_healthcare_db.encounters;` expires snapshots older than 5 days and deletes the files no snapshot uses.

### B.8 Clean up

{sql("99_cleanup.sql")}

Then, in the **S3** console, open `landing/`, tick the `healthcare-amerimed/` folder, choose **Delete**, type *permanently delete* and confirm.

`DROP TABLE` on an Athena Iceberg table also deletes its files in `silver/`. On an external table it removes only the catalog entry, so the landing files must be deleted in S3.

✅ **Checkpoint:** you can name the DDL that created each layer, explain why the external table copies nothing and the `INSERT` does, and show encounter 4 before and after the `MERGE` with time travel.

---

"""

# ---------- Markdown manual ----------
md = MD.read_text(encoding="utf-8")
md = re.sub(rf"^## {re.escape(TITLE)}\n.*?(?=^## Troubleshooting)", "", md,
            flags=re.MULTILINE | re.DOTALL)
md = md.replace("\n## Troubleshooting\n", "\n" + section + "## Troubleshooting\n", 1)
row_old = "| Lab 10 | CDC end-to-end + Glue Workflow | 30 min |\n"
row_new = "| Bonus | AmeriMed: S3 files → Iceberg with Athena DDL and MERGE | 45 min |\n"
if row_new not in md:
    assert row_old in md
    md = md.replace(row_old, row_old + row_new, 1)
MD.write_text(md, encoding="utf-8", newline="")

print("Bonus lab rebuilt in", MD.name, "- now run: python scripts/sync_index.py")
