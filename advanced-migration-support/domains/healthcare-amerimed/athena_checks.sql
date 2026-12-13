SHOW TABLES IN silver_healthcare_db;

SELECT 'patients' AS table_name, count(*) AS row_count FROM silver_healthcare_db.patients
UNION ALL SELECT 'doctors', count(*) FROM silver_healthcare_db.doctors
UNION ALL SELECT 'medications', count(*) FROM silver_healthcare_db.medications
UNION ALL SELECT 'encounters', count(*) FROM silver_healthcare_db.encounters
UNION ALL SELECT 'prescriptions', count(*) FROM silver_healthcare_db.prescriptions;

SELECT sum(charge) AS known_encounter_charges
FROM silver_healthcare_db.encounters;

SELECT e.encounter_id, e.encounter_reference
FROM silver_healthcare_db.encounters e
LEFT JOIN silver_healthcare_db.prescriptions p ON p.encounter_id = e.encounter_id
WHERE p.prescription_id IS NULL
ORDER BY e.encounter_id;

SELECT committed_at, snapshot_id, operation
FROM "silver_healthcare_db"."encounters$snapshots"
ORDER BY committed_at DESC;

