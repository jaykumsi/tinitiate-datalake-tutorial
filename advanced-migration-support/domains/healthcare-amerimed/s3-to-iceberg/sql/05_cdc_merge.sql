-- =====================================================================
-- STEP 5  Change data: new CDC files in S3 -> MERGE INTO Iceberg
-- =====================================================================
-- DMS-style change files land under landing/healthcare-amerimed/cdc/<table>/.
-- Each row has Op (I = insert, U = update, D = delete), the change time
-- and the full row image. These are the same changes that Lab 10 of the
-- foundation tutorial makes in SQL Server:
--
--   patients       U  patient 3 moves from North to South
--   doctors        I  doctor 6 (Pediatrics)
--                  U  doctor 3 specialty -> Family Medicine
--   medications    I  medication 6 (30.00)
--                  U  medication 2 unit cost 10 -> 12.50
--                  D  medication 5 (no prescription uses it)
--   encounters     U  encounter 4 twice (latest: closed, charge 175)
--                  I  encounter 13 for patient 5 with doctor 6
--   prescriptions  D  RX-5
--                  I  rx-6 for encounter 13, medication 6
--
-- MERGE applies each table's changes in ONE Iceberg commit. With format v2,
-- updates and deletes write delete files instead of rewriting every data file.
-- Master tables are merged first, so new encounters and prescriptions find
-- their parents (Iceberg would not stop an orphan; the B.5 checks would).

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
