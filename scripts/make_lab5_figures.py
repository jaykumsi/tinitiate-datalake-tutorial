"""Draw the Lab 5 console illustrations as SVG wireframes in images/screenshot/lab5/.

They show where to click in the AWS Glue and Athena consoles. They are schematic
illustrations, not screenshots: the real console's layout and labels can differ.
To use real screenshots instead, save them under the same names with a .png
extension and change the links in the Markdown manual.

    python scripts/make_lab5_figures.py
"""

from console_svg import *  # noqa: F401,F403  (Svg, colours, W, H)

GLUE_NAV = ["#Data Catalog", "Databases", "Tables", "Crawlers", "Classifiers",
            "#ETL", "ETL jobs", "Workflows", "#Data Integration", "Connections"]

# 01: Crawlers list
s = Svg("AWS Glue", "AWS Glue  >  Data Catalog  >  Crawlers")
s.nav(GLUE_NAV, "Crawlers")
s.box(230, 90, 850, 520)
s.text(250, 128, "Crawlers (0)", 20, INK, 700)
s.text(250, 152, "A crawler reads your data in S3, infers the schema and creates tables in the Data Catalog.", 13, MUTED)
s.button(760, 108, "Action ▾")
s.button(860, 108, "Run")
end = s.button(925, 108, "Create crawler", primary=True)
s.ring(925, 108, end - 925, 32); s.callout(end + 22, 90, 1)
s.table(250, 180, ["Name", "State", "Schedule", "Last run", "Table changes"],
        [], [230, 120, 140, 160, 160])
s.text(665, 250, "No crawlers", 14, MUTED, 400, "middle")
s.save("screenshot/lab5/01-crawlers-list.svg")

# 02: Step 1 properties
s = Svg("AWS Glue", "AWS Glue  >  Crawlers  >  Add crawler")
s.box(0, 84, 260, H - 84, fill="#fff", r=0); s.steps(1)
s.box(280, 90, 800, 520)
s.text(300, 128, "Set crawler properties", 20, INK, 700)
s.text(300, 170, "Crawler details", 16, INK, 700)
bottom = s.field(300, 205, "Name", "dl-bronze-crawler", mono=True)
s.ring(300, 215, 520, 34); s.callout(845, 232, 1)
s.field(300, 285, "Description - optional", "Catalogs AmeriMed Bronze: 5 DMS tables + encounter_types file feed", w=700)
s.text(300, 380, "Tags - optional", 13, INK, 700)
s.text(300, 402, "No tags associated with the resource.", 13, MUTED)
s.button(880, 560, "Cancel")
end = s.button(975, 560, "Next", primary=True, w=80)
s.callout(1035, 540, 2)
s.save("screenshot/lab5/02-step1-properties.svg")

# 03: Step 2 data sources
s = Svg("AWS Glue", "AWS Glue  >  Crawlers  >  Add crawler")
s.box(0, 84, 260, H - 84, fill="#fff", r=0); s.steps(2)
s.box(280, 90, 470, 520)
s.text(300, 128, "Choose data sources and classifiers", 18, INK, 700)
s.text(300, 165, "Is your data already mapped to Glue tables?", 13, INK, 700)
s.radio(300, 192, "Not yet", on=True); s.radio(400, 192, "Yes")
s.callout(480, 186, 1)
s.text(300, 235, "Data sources (2)", 15, INK, 700)
s.table(300, 248, ["Type", "Data source"], [["S3", "s3://<LAKE_BUCKET>/bronze/dms/dbo/"],
                                             ["S3", "s3://<LAKE_BUCKET>/bronze/files/"]],
        [60, 370], mono_cols=(1,))
s.button(300, 370, "Add a data source")
s.callout(455, 386, 2)
s.text(300, 440, "Custom classifiers - optional", 13, INK, 700)
s.text(300, 462, "None. The built-in classifiers recognise Parquet.", 13, MUTED)
s.button(560, 560, "Previous"); s.button(670, 560, "Next", primary=True, w=70)
# side panel: the Add data source dialog
s.box(765, 90, 320, 520, fill="#fff", stroke="#0b0b0c")
s.text(785, 125, "Add data source", 17, INK, 700)
s.field(785, 160, "Data source", "S3", w=280, dropdown=True)
s.text(785, 238, "Location of S3 data", 13, INK, 700)
s.radio(785, 263, "In this account", on=True)
s.radio(785, 290, "In a different account")
s.field(785, 325, "S3 path", "s3://<LAKE_BUCKET>/bronze/dms/dbo/", w=280, mono=True)
s.callout(1070, 352, 3)
s.text(785, 405, "Subsequent crawler runs", 13, INK, 700)
s.radio(785, 430, "Crawl all sub-folders", on=True)
s.radio(785, 457, "Crawl new sub-folders only")
s.button(785, 560, "Cancel")
s.button(870, 560, "Add an S3 data source", primary=True, w=200)
s.callout(1070, 545, 4)
s.save("screenshot/lab5/03-step2-data-sources.svg")

# 04: Step 3 security
s = Svg("AWS Glue", "AWS Glue  >  Crawlers  >  Add crawler")
s.box(0, 84, 260, H - 84, fill="#fff", r=0); s.steps(3)
s.box(280, 90, 800, 520)
s.text(300, 128, "Configure security settings", 20, INK, 700)
s.text(300, 170, "IAM role", 16, INK, 700)
s.field(300, 205, "Existing IAM role", "tini-dl-glue-role", dropdown=True, mono=True)
s.ring(300, 215, 520, 34); s.callout(845, 232, 1)
s.text(300, 290, "Lab 1.3 created this role; Lab 2.4 gave it Lake Formation access to bronze/ and bronze_db.", 12, MUTED)
s.text(300, 340, "Lake Formation configuration - optional", 16, INK, 700)
s.check(300, 372, "Use Lake Formation credentials for crawling S3 data source")
s.text(324, 396, "Leave unticked: the role already has IAM access to the lake bucket.", 12, MUTED)
s.callout(760, 366, 2)
s.text(300, 445, "Security configuration - optional", 16, INK, 700)
s.field(300, 460, "", "(none)", dropdown=True)
s.button(880, 560, "Previous"); s.button(985, 560, "Next", primary=True, w=70)
s.save("screenshot/lab5/04-step3-security.svg")

# 05: Step 4 output
s = Svg("AWS Glue", "AWS Glue  >  Crawlers  >  Add crawler")
s.box(0, 84, 260, H - 84, fill="#fff", r=0); s.steps(4)
s.box(280, 90, 800, 520)
s.text(300, 128, "Set output and scheduling", 20, INK, 700)
s.text(300, 170, "Output configuration", 16, INK, 700)
s.field(300, 205, "Target database", "bronze_db", dropdown=True, mono=True)
s.ring(300, 215, 520, 34); s.callout(845, 232, 1)
s.field(300, 285, "Table name prefix - optional", "")
s.text(830, 315, "leave empty", 12, MUTED)
s.text(300, 375, "▸ Advanced options", 13, BLUE, 700)
s.text(300, 398, "Keep the defaults: one table per folder, update the schema when it changes.", 12, MUTED)
s.text(300, 440, "Crawler schedule", 16, INK, 700)
s.field(300, 470, "Frequency", "On demand", dropdown=True)
s.ring(300, 480, 520, 34); s.callout(845, 497, 2)
s.button(880, 560, "Previous"); s.button(985, 560, "Next", primary=True, w=70)
s.save("screenshot/lab5/05-step4-output.svg")

# 06: Crawler ran
s = Svg("AWS Glue", "AWS Glue  >  Data Catalog  >  Crawlers")
s.nav(GLUE_NAV, "Crawlers")
s.box(230, 90, 850, 520)
s.text(250, 128, "Crawlers (1)", 20, INK, 700)
s.button(760, 108, "Action ▾")
end = s.button(860, 108, "Run")
s.ring(860, 108, end - 860, 32); s.callout(end + 18, 96, 2)
s.button(925, 108, "Create crawler", primary=True)
s.table(250, 180, ["", "Name", "State", "Schedule", "Last run", "Table changes"],
        [["", "dl-bronze-crawler", "Ready", "On demand", "Succeeded", "6 created"]],
        [40, 210, 110, 130, 150, 170])
s.text(262, 236, "◉", 15, BLUE)
s.callout(270, 205, 1)
s.ring(880, 214, 170, 34); s.callout(1062, 231, 3)
s.text(250, 300, "While it runs, State shows Running, then Stopping, then Ready (about one minute).", 13, MUTED)
s.text(250, 324, "Table changes counts the tables created or updated by the last run.", 13, MUTED)
s.save("screenshot/lab5/06-crawler-run.svg")

# 07: Tables in bronze_db
s = Svg("AWS Glue", "AWS Glue  >  Data Catalog  >  Databases  >  bronze_db")
s.nav(GLUE_NAV, "Databases")
s.box(230, 90, 850, 520)
s.text(250, 128, "Tables (6)", 20, INK, 700)
s.table(250, 145, ["Name", "Location", "Classification"],
        [["doctors", "s3://<LAKE_BUCKET>/bronze/dms/dbo/Doctors/", "parquet"],
         ["encounter_types", "s3://<LAKE_BUCKET>/bronze/files/encounter_types/", "parquet"],
         ["encounters", "s3://<LAKE_BUCKET>/bronze/dms/dbo/Encounters/", "parquet"],
         ["medications", "s3://<LAKE_BUCKET>/bronze/dms/dbo/Medications/", "parquet"],
         ["patients", "s3://<LAKE_BUCKET>/bronze/dms/dbo/Patients/", "parquet"],
         ["prescriptions", "s3://<LAKE_BUCKET>/bronze/dms/dbo/Prescriptions/", "parquet"]],
        [180, 520, 110], mono_cols=(1,))
s.callout(372, 248, 1)
s.text(250, 410, "encounters  ›  Schema", 15, INK, 700)
s.table(250, 422, ["#", "Column name", "Data type"],
        [["1", "op", "string"], ["2", "dms_commit_ts", "string"], ["3", "encounterid", "int"],
         ["4", "encounterreference", "string"]], [50, 300, 160], mono_cols=(1, 2))
s.text(780, 470, "Names are lower case:", 13, INK, 700)
s.text(780, 492, "EncounterReference →", 13, MUTED)
s.text(780, 512, "encounterreference", 13, MUTED, mono=True)
s.callout(760, 465, 2)
s.save("screenshot/lab5/07-bronze-db-tables.svg")

# 08: Athena query editor
s = Svg("Amazon Athena", "Amazon Athena  >  Query editor")
s.box(0, 84, 270, H - 84, fill="#fff", r=0)
s.text(18, 112, "Data", 15, INK, 700)
s.field(18, 135, "Data source", "AwsDataCatalog", w=234, dropdown=True)
s.field(18, 205, "Database", "bronze_db", w=234, dropdown=True, mono=True)
s.callout(255, 232, 1)
s.text(18, 290, "Tables (6)", 13, INK, 700)
for i, t in enumerate(["doctors", "encounter_types", "encounters", "medications", "patients", "prescriptions"]):
    s.text(32, 318 + i * 26, "▸ " + t, 13, INK, mono=True)
s.text(245, 370, "⋮", 18, INK, 700)
s.box(50, 380, 190, 112, fill="#fff", stroke="#0b0b0c", r=6)
for i, item in enumerate(["Preview Table", "Generate table DDL", "Show properties"]):
    s.text(65, 405 + i * 30, item, 13, BLUE)
s.callout(255, 420, 2)
s.text(290, 112, "Workgroup:", 13, MUTED); s.text(365, 112, "primary ▾", 13, BLUE, 700)
s.box(290, 125, 790, 170, r=6)
for i, line in enumerate(["SELECT op, count(*) AS rows", "FROM bronze_db.encounters", "GROUP BY op;"]):
    s.text(305, 155 + i * 24, f"{i + 1}   {line}", 14, INK, mono=True)
end = s.button(290, 305, "Run", primary=True, w=80)
s.callout(392, 321, 3)
s.text(290, 375, "Query results", 15, INK, 700)
s.text(420, 375, "Completed · Data scanned: 2.1 KB", 12, MUTED)
s.table(290, 390, ["#", "op", "rows"], [["1", "I", "12"]], [60, 200, 200], mono_cols=(1, 2))
s.save("screenshot/lab5/08-athena-query.svg")

# 09: Generate table DDL
s = Svg("Amazon Athena", "Amazon Athena  >  Query editor  >  Generate table DDL")
s.box(20, 90, 1060, 520, r=6)
s.text(40, 125, "SHOW CREATE TABLE bronze_db.encounters  (written by Generate table DDL)", 14, MUTED)
ddl = ["CREATE EXTERNAL TABLE `bronze_db`.`encounters`(",
       "  `op` string,",
       "  `dms_commit_ts` string,",
       "  `encounterid` int,",
       "  `patientid` int,",
       "  `encounterreference` string,",
       "  ...",
       "  `doctorid` int)",
       "ROW FORMAT SERDE 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'",
       "STORED AS INPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'",
       "  OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'",
       "LOCATION 's3://<LAKE_BUCKET>/bronze/dms/dbo/Encounters/'",
       "TBLPROPERTIES ('classification'='parquet', 'UPDATED_BY_CRAWLER'='dl-bronze-crawler', ...)"]
for i, line in enumerate(ddl):
    s.text(40, 165 + i * 27, line, 14, INK, mono=True)
s.callout(450, 160, 1); s.callout(560, 457, 2); s.callout(800, 484, 3)
s.save("screenshot/lab5/09-athena-generate-ddl.svg")

print("wrote the Lab 5 figures to images/screenshot/lab5/")
