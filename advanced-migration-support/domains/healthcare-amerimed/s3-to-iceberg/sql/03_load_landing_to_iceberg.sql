-- =====================================================================
-- STEP 3  Load: landing (raw strings) -> Silver Iceberg (typed, clean)
-- =====================================================================
-- Each INSERT reads the CSV files through the external table, casts and
-- cleans every column, applies the source CHECK rules as filters, and
-- commits ONE Iceberg snapshot: Parquet files under data/ plus new
-- metadata under metadata/. Readers see all of it or none of it.
--
-- The DELETE before each INSERT makes the step safe to re-run: without it
-- a second run would duplicate every row, because Iceberg does not
-- enforce primary keys. Load order follows the foreign keys:
-- patients, doctors, medications, encounters, prescriptions.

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
