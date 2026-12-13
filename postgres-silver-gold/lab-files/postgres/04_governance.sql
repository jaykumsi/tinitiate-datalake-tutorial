-- 04_governance.sql (Lab 7): who may read Gold, and which columns and rows.
-- Run in psql as the master user (postgres), connected to amerimed.
-- Replace <BI_READER_PASSWORD> and <BI_SOUTH_PASSWORD> first.

CREATE ROLE bi_reader LOGIN PASSWORD '<BI_READER_PASSWORD>';   -- the clinic's reporting tool
CREATE ROLE bi_south  LOGIN PASSWORD '<BI_SOUTH_PASSWORD>';    -- the South region's analyst
GRANT CONNECT ON DATABASE amerimed TO bi_reader, bi_south;
GRANT USAGE ON SCHEMA gold TO bi_reader, bi_south;             -- no USAGE on stage or silver

-- Table level: the Gold tables, except the patient dimension ...
GRANT SELECT ON gold.dim_doctor, gold.dim_medication, gold.fact_prescriptions,
                gold.fact_encounters, gold.agg_monthly_encounters, gold.load_log
    TO bi_reader, bi_south;

-- ... column level: the patient dimension without its PII (patient_name, patient_number).
GRANT SELECT (patient_id, region) ON gold.dim_patient TO bi_reader, bi_south;

-- Row level: bi_south sees only encounters of South patients.
ALTER TABLE gold.fact_encounters ENABLE ROW LEVEL SECURITY;
CREATE POLICY all_regions ON gold.fact_encounters FOR SELECT TO bi_reader USING (true);
CREATE POLICY south_only  ON gold.fact_encounters FOR SELECT TO bi_south  USING (patient_region = 'South');
-- The owner (postgres, and so gold.refresh) is not subject to these policies.

\dp gold.*
