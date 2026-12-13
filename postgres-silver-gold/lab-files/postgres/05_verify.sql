-- 05_verify.sql: the Silver and Gold checks (Labs 5, 6 and 8). Run in psql as postgres, connected to amerimed.
-- Expected values are in the comments: before the foundation's Lab 10 changes / after them.

-- ---------- Silver ----------
-- Row counts                              -- before: 5 5 5 12 5 3 | after: 5 6 5 13 5 3
SELECT 'patients' AS table_name, count(*) FROM silver.patients
UNION ALL SELECT 'doctors', count(*) FROM silver.doctors
UNION ALL SELECT 'medications', count(*) FROM silver.medications
UNION ALL SELECT 'encounters', count(*) FROM silver.encounters
UNION ALL SELECT 'prescriptions', count(*) FROM silver.prescriptions
UNION ALL SELECT 'encounter_types', count(*) FROM silver.encounter_types;

-- Cleaned values: no spaces left in the references
SELECT encounter_id, '[' || encounter_reference || ']' AS reference, recorded_at
FROM silver.encounters WHERE encounter_id IN (1, 3, 4);

-- The quarantine: the file feed's code D, with its reason and the row as JSON
SELECT table_name, reject_reason, row_data FROM silver.quarantine;

-- ---------- Gold ----------
-- Encounters and charges by patient region
SELECT patient_region, count(*) AS encounters, sum(charge) AS known_charges,
       count(*) - count(charge) AS unknown_charges
FROM gold.fact_encounters GROUP BY patient_region ORDER BY patient_region;
-- before: North 5 770 0 / South 3 400 1 / West 4 530 0                (total 1700)
-- after:  East 1 90 0 / North 3 420 0 / South 5 925 0 / West 4 530 0  (total 1965)

-- Encounters without prescriptions                                     -- before: 8 rows
SELECT encounter_id, encounter_type_name, status
FROM gold.fact_encounters WHERE NOT has_prescription ORDER BY encounter_id;

-- Medication cost                                                      -- before: 145.00 | after: 102.50
SELECT sum(medication_cost) AS medication_cost FROM gold.fact_prescriptions;

-- The dashboard table agrees with the fact table
SELECT sum(encounters) AS encounters, sum(known_charges) AS charges
FROM gold.agg_monthly_encounters;                                       -- before: 12 1700 | after: 13 1965

-- When was Gold last refreshed, and by whom?
SELECT * FROM gold.load_log ORDER BY published_at DESC LIMIT 5;
