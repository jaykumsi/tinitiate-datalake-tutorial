"""Draw the console illustrations for the advanced course's AmeriMed pages.

Writes images/screenshot/advanced/amerimed-*.svg (domains/healthcare-amerimed/README.md)
and images/screenshot/advanced/s3iceberg-*.svg (its s3-to-iceberg/README.md). Like the
other console figures these are drawings of where to click, not screenshots.

    python scripts/make_amerimed_figures.py
"""

from console_svg import *  # noqa: F401,F403  (Svg, colours, W, H)

BUCKET = "tini-dl-lake-123456789012"
GREEN = "#037f0c"
LF_NAV = ["#Data Catalog", "Databases", "Tables", "Data filters", "#Permissions",
          "Data lake permissions", "LF-Tags and permissions", "Data locations",
          "#Administration", "Administrative roles and tasks", "Data lake locations"]
GLUE_NAV = ["#Data Catalog", "Databases", "Tables", "Crawlers", "#ETL", "ETL jobs",
            "Workflows (orchestration)", "#Data Integration", "Connections"]


def tabs(s, x, y, names, active, x_end=1060):
    for name in names:
        on = name == active
        s.text(x, y, name, 14, BLUE if on else INK, 700 if on else 400)
        w = 8 * len(name) + 10
        if on:
            s.add(f'<rect x="{x}" y="{y + 8}" width="{w - 10}" height="3" fill="{BLUE}"/>')
        x += w + 18
    s.add(f'<line x1="250" y1="{y + 12}" x2="{x_end}" y2="{y + 12}" stroke="{LINE}"/>')


def code_box(s, x, y, w, lines, size=12, fill="#1b1f24", color="#e6edf3", step=22):
    s.box(x, y, w, 24 + step * len(lines), fill=fill, stroke=fill, r=6)
    for i, line in enumerate(lines):
        s.text(x + 14, y + 26 + i * step, line, size, color, mono=True)


# 1. Lake Formation: create the Silver database
s = Svg("AWS Lake Formation", "Lake Formation  >  Data Catalog  >  Databases  >  Create database")
s.nav(LF_NAV, "Databases")
s.box(230, 90, 850, 520)
s.text(250, 128, "Create database", 20, INK, 700)
s.text(250, 165, "Database details", 15, INK, 700)
s.field(250, 190, "Name", "silver_healthcare_db", w=420, mono=True); s.callout(695, 217, 1)
s.field(250, 265, "Location - optional", f"s3://{BUCKET}/silver/healthcare-amerimed/", w=620, mono=True)
s.callout(895, 292, 2)
s.field(250, 340, "Description - optional", "AmeriMed governed Silver Iceberg tables", w=620)
s.text(250, 420, "Default permissions for newly created tables", 13, INK, 700)
s.check(250, 448, "Use only IAM access control for new tables in this database", False)
s.callout(720, 443, 3)
s.text(274, 470, "Leave it unticked, so Lake Formation grants control the new Iceberg tables.", 12, MUTED)
s.button(850, 560, "Cancel", w=80)
s.button(940, 560, "Create database", primary=True, w=130); s.callout(1060, 545, 4)
s.save("screenshot/advanced/amerimed-01-lf-create-database.svg")

# 2. Glue: job details
s = Svg("AWS Glue", "AWS Glue  >  ETL jobs  >  dl-amerimed-bronze-to-silver")
s.nav(GLUE_NAV, "ETL jobs")
s.box(230, 90, 850, 520)
s.text(250, 128, "dl-amerimed-bronze-to-silver", 20, INK, 700)
x = 830
x = s.button(x, 106, "Save", w=80) + 10; s.callout(870, 92, 4)
s.button(x, 106, "Run", primary=True, w=80); s.callout(960, 92, 5)
tabs(s, 250, 170, ["Script", "Job details", "Runs", "Data quality", "Schedules"], "Job details")
s.callout(395, 200, 1)
s.text(250, 210, "Basic properties", 15, INK, 700)
s.field(250, 235, "Name", "dl-amerimed-bronze-to-silver", w=380, mono=True)
s.field(660, 235, "IAM Role", "tini-dl-glue-role", w=380, dropdown=True, mono=True)
s.callout(1060, 262, 2)
s.field(250, 310, "Type", "Spark", w=180, dropdown=True)
s.field(450, 310, "Glue version", "Glue 5.0", w=180, dropdown=True)
s.field(660, 310, "Language", "Python 3", w=180, dropdown=True)
s.field(250, 385, "Worker type", "G 1X", w=180, dropdown=True)
s.field(450, 385, "Requested number of workers", "2", w=180)
s.field(660, 385, "Job bookmark", "Disable", w=180, dropdown=True); s.callout(865, 412, 3)
s.text(250, 475, "Advanced properties ▸", 14, BLUE, 700)
s.text(250, 500, "Open it to add the job parameters (next figure).", 13, MUTED)
s.text(250, 560, "Runs tab: wait for Run status Succeeded (about 2–4 minutes).", 13, INK, 700)
s.save("screenshot/advanced/amerimed-02-glue-job-details.svg")

# 3. Glue: job parameters
s = Svg("AWS Glue", "AWS Glue  >  ETL jobs  >  dl-amerimed-bronze-to-silver  >  Job details  >  Advanced properties")
s.nav(GLUE_NAV, "ETL jobs")
s.box(230, 90, 850, 520)
s.text(250, 128, "Job parameters", 20, INK, 700)
s.text(250, 152, "Keys start with two dashes. Choose Add new parameter for each row.", 13, MUTED)
rows = [("--LAKE_BUCKET", BUCKET), ("--BRONZE_DB", "bronze_db"), ("--SILVER_DB", "silver_healthcare_db"),
        ("--datalake-formats", "iceberg"), ("--enable-glue-datacatalog", "true"),
        ("--conf", "spark.sql.extensions=org.apache.iceberg.spark…")]
s.text(250, 185, "Key", 13, INK, 700); s.text(530, 185, "Value - optional", 13, INK, 700)
for i, (k, v) in enumerate(rows):
    y = 195 + i * 46
    s.box(250, y, 260, 34, r=6, stroke="#8c96a3"); s.text(262, y + 22, k, 13, INK, mono=True)
    s.box(530, y, 440, 34, r=6, stroke="#8c96a3"); s.text(542, y + 22, v, 13, INK, mono=True)
    s.button(985, y + 1, "Remove", w=80)
s.callout(300, 180, 1); s.callout(480, 442, 2)
s.button(250, 480, "Add new parameter", w=170)
s.text(250, 545, "--conf is one line: the whole text from the page, with <LAKE_BUCKET> replaced.", 13, INK, 700)
s.text(250, 569, "Then choose Save at the top of the job.", 13, MUTED)
s.save("screenshot/advanced/amerimed-03-glue-job-parameters.svg")

# 4. Athena: Silver row counts
s = Svg("Amazon Athena", "Amazon Athena  >  Query editor")
s.box(20, 90, 1060, 520)
s.text(40, 122, "Data source  AwsDataCatalog     Database  silver_healthcare_db     Workgroup  primary", 13, MUTED)
code_box(s, 40, 138, 1020, [
    "SELECT 'patients' table_name, count(*) row_count FROM silver_healthcare_db.patients",
    "UNION ALL SELECT 'doctors', count(*) FROM silver_healthcare_db.doctors",
    "UNION ALL SELECT 'medications', count(*) FROM silver_healthcare_db.medications",
    "UNION ALL SELECT 'encounters', count(*) FROM silver_healthcare_db.encounters",
    "UNION ALL SELECT 'prescriptions', count(*) FROM silver_healthcare_db.prescriptions;"], size=12, step=22)
s.button(40, 288, "Run", primary=True, w=80); s.callout(150, 304, 1)
s.text(40, 360, "Query results", 15, INK, 700)
s.box(170, 343, 110, 26, fill="#f2fbf3", stroke=GREEN, r=13)
s.text(225, 361, "✓ Completed", 12, GREEN, 700, "middle")
s.table(40, 380, ["table_name", "row_count"],
        [["patients", "5"], ["doctors", "5"], ["medications", "5"], ["encounters", "12"], ["prescriptions", "5"]],
        [260, 140], mono_cols=(0, 1))
s.callout(460, 395, 2)
s.text(500, 420, "Before the CDC changes: 5, 5, 5, 12, 5.", 13, INK, 700)
s.text(500, 444, "After them (Demonstrate CDC): doctors 6, encounters 13,", 13)
s.text(500, 468, "known charges 1965, and a new row in encounters$snapshots.", 13)
s.save("screenshot/advanced/amerimed-04-athena-silver-counts.svg")

# 5. S3: landing folders for the s3-to-iceberg lab
s = Svg("Amazon S3", f"Amazon S3  >  Buckets  >  {BUCKET}  >  landing/  >  healthcare-amerimed/")
s.box(20, 90, 1060, 520)
s.text(40, 128, "healthcare-amerimed/", 20, INK, 700)
s.text(40, 165, "Objects (5)", 15, INK, 700)
x = s.button(760, 145, "Create folder", w=130) + 10; s.callout(825, 130, 1)
s.button(x, 145, "Upload", primary=True, w=90)
s.table(40, 195, ["", "Name", "Type", "Last modified"],
        [["", "patients/", "Folder", "-"], ["", "doctors/", "Folder", "-"], ["", "medications/", "Folder", "-"],
         ["", "encounters/", "Folder", "-"], ["", "prescriptions/", "Folder", "-"]], [50, 520, 200, 250])
s.callout(200, 246, 2)
s.text(40, 430, "Each folder holds one file, for example encounters/encounters.csv:", 13, INK, 700)
code_box(s, 40, 445, 1020, [f"s3://{BUCKET}/landing/healthcare-amerimed/encounters/encounters.csv"], size=13)
s.text(40, 530, "An Athena table's LOCATION is a folder, and every file in it belongs to the table.", 13, MUTED)
s.text(40, 554, "Step 5 adds cdc/<table>/ folders here for the change files.", 13, MUTED)
s.save("screenshot/advanced/s3iceberg-01-s3-landing-folders.svg")

# 6. Athena: replace the bucket and run one statement
s = Svg("Amazon Athena", "Amazon Athena  >  Query editor  >  02_silver_iceberg_ddl.sql")
s.box(20, 90, 1060, 520)
s.text(40, 122, "Query 1  ×      Query 2  ×      +", 13, MUTED)
s.box(40, 136, 1020, 40, fill="#fafafa", r=6)
s.text(52, 161, "Find", 12, MUTED); s.box(90, 143, 220, 26, r=4, stroke="#8c96a3")
s.text(100, 161, "${LAKE_BUCKET}", 12, INK, mono=True)
s.text(330, 161, "Replace", 12, MUTED); s.box(390, 143, 300, 26, r=4, stroke="#8c96a3")
s.text(400, 161, BUCKET, 12, INK, mono=True)
s.button(705, 140, "Replace all", w=110); s.callout(835, 156, 1)
s.text(860, 161, "Ctrl+H opens this bar", 12, MUTED)
lines = ["CREATE TABLE silver_healthcare_db.patients (",
         "  patient_id int, patient_number string, first_name string, last_name string, ...",
         ")",
         f"LOCATION 's3://{BUCKET}/silver/healthcare-amerimed/patients/'",
         "TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet');",
         "",
         "CREATE TABLE silver_healthcare_db.doctors ( ..."]
s.box(40, 190, 1020, 190, fill="#fff", r=6)
s.add('<rect x="41" y="196" width="1018" height="118" fill="#dbeafe"/>')
for i, line in enumerate(lines):
    s.text(70, 215 + i * 24, line, 12, INK, mono=True)
    s.text(48, 215 + i * 24, str(i + 1), 11, MUTED, mono=True)
s.callout(1040, 255, 2)
s.button(40, 395, "Run", primary=True, w=80); s.callout(150, 411, 3)
s.text(175, 416, "runs only the highlighted statement", 13, MUTED)
s.text(40, 470, "1  Replace every ${LAKE_BUCKET} with your lake bucket name.", 13, INK)
s.text(40, 494, "2  Highlight one statement, from its first word to its semicolon.", 13, INK)
s.text(40, 518, "3  Choose Run, wait for Completed, then highlight the next statement.", 13, INK)
s.text(40, 560, "Run the files in order: 01, 02, 03, 04. Later: 05 (CDC), 04 again, 06.", 13, INK, 700)
s.save("screenshot/advanced/s3iceberg-02-athena-replace-run.svg")

print("wrote images/screenshot/advanced/amerimed-*.svg and s3iceberg-*.svg")
