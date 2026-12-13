-- =====================================================================
-- STEP 1  Raw CSV in S3  ->  Athena/Glue EXTERNAL tables (landing zone)
-- =====================================================================
-- An external table copies nothing. It is only a schema in the Glue Data
-- Catalog plus an S3 LOCATION. Athena reads the CSV files at query time.
--
-- Every column is STRING on purpose: raw files are untyped text and keep
-- the source's whitespace, casing and date formats. Typing and cleaning
-- happen once, on the way into Iceberg (step 3).
--
-- Header names in the files are SQL Server PascalCase (PatientID). The
-- external table maps columns by position, so we give snake_case names here.
-- An empty field is read as NULL ('serialization.null.format'='').
-- ${LAKE_BUCKET} is replaced by run_athena.py.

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
