-- 04_verify.sql: the Gold checks (Labs 6 and 8). Run in psql as postgres, connected to amerimed.
-- Expected values are in the comments: before the foundation's Lab 10 changes / after them.

-- Row counts                                    -- before: 5 5 5 5 12 | after: 5 6 5 5 13
SELECT 'dim_patient' AS table_name, count(*) FROM gold.dim_patient
UNION ALL SELECT 'dim_doctor', count(*) FROM gold.dim_doctor
UNION ALL SELECT 'dim_medication', count(*) FROM gold.dim_medication
UNION ALL SELECT 'fact_prescriptions', count(*) FROM gold.fact_prescriptions
UNION ALL SELECT 'fact_encounters', count(*) FROM gold.fact_encounters;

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

-- When was Gold last published, and by whom?
SELECT * FROM gold.load_log ORDER BY published_at DESC LIMIT 5;
