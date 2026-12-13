-- =====================================================================
-- STEP 4  Verify the Silver Iceberg tables
-- =====================================================================
-- Expected after step 3 (domain sample data):
--   row counts            patients 5, doctors 5, medications 5,
--                         encounters 12, prescriptions 5
--   landing vs silver     equal for every table (no row rejected)
--   known charges         1700
--   encounters w/o Rx     8 (ids 4, 5, 7, 8, 9, 10, 11, 12)
--   orphan FK rows        0
--   duplicate keys        0
-- Expected after step 5 (CDC, same changes as foundation Lab 10):
--   row counts            patients 5, doctors 6, medications 5,
--                         encounters 13, prescriptions 5
--   known charges         1965
--   encounters w/o Rx     9 (ids 4 to 12)
--   orphan FK rows        0 (doctor 6 and medication 6 arrived first)

-- 1. Reconciliation: landing rows vs silver rows. Before step 5 a
--    difference means rows failed a quality rule in step 3. After step 5
--    silver also contains the CDC changes (doctors 5 -> 6, encounters 12 -> 13;
--    medications stays 5 because one was added and one deleted).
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
