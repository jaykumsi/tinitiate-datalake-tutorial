-- =====================================================================
-- CLEANUP
-- =====================================================================
-- For an Iceberg table created by Athena, DROP TABLE removes the table
-- from the Glue catalog AND deletes its data and metadata files in S3.
DROP TABLE IF EXISTS silver_healthcare_db.prescriptions;
DROP TABLE IF EXISTS silver_healthcare_db.encounters;
DROP TABLE IF EXISTS silver_healthcare_db.medications;
DROP TABLE IF EXISTS silver_healthcare_db.doctors;
DROP TABLE IF EXISTS silver_healthcare_db.patients;

-- For an EXTERNAL table, DROP TABLE removes only the catalog entry. The CSV
-- files stay in S3: delete the landing folder in the S3 console (or with aws s3 rm).
DROP TABLE IF EXISTS landing_healthcare_db.prescriptions_cdc;
DROP TABLE IF EXISTS landing_healthcare_db.encounters_cdc;
DROP TABLE IF EXISTS landing_healthcare_db.medications_cdc;
DROP TABLE IF EXISTS landing_healthcare_db.doctors_cdc;
DROP TABLE IF EXISTS landing_healthcare_db.patients_cdc;
DROP TABLE IF EXISTS landing_healthcare_db.prescriptions;
DROP TABLE IF EXISTS landing_healthcare_db.encounters;
DROP TABLE IF EXISTS landing_healthcare_db.medications;
DROP TABLE IF EXISTS landing_healthcare_db.doctors;
DROP TABLE IF EXISTS landing_healthcare_db.patients;
DROP DATABASE IF EXISTS landing_healthcare_db;
