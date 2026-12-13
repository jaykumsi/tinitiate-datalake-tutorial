-- =====================================================================
-- STEP 2  Iceberg DDL: create the empty, typed Silver tables
-- =====================================================================
-- 'table_type'='ICEBERG' makes Athena create an Apache Iceberg (format v2)
-- table: it writes the first metadata/*.metadata.json file under LOCATION
-- and registers the table in the Glue Data Catalog. No data files exist yet.
--
-- SQL Server -> Iceberg type mapping used here
--   int                -> int
--   nvarchar/varchar   -> string     (Iceberg has no length-limited varchar)
--   decimal(12,2)      -> decimal(12,2)
--   date               -> date
--   datetime2(3)       -> timestamp  (Iceberg stores microseconds)
--   datetimeoffset(3)  -> timestamp  (converted to UTC during the load)
--
-- Iceberg does not enforce PRIMARY KEY, UNIQUE, FOREIGN KEY or CHECK.
-- The SQL Server constraints become (a) WHERE filters in the load (step 3),
-- (b) the ON key of MERGE (step 5) and (c) checks in 04_verify.sql.
--
-- encounters is partitioned by encounter_month ('yyyy-MM'), the same layout
-- as bronze_to_silver_iceberg.py. Iceberg could also use a hidden partition
-- transform instead: PARTITIONED BY (month(encounter_date)).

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
