-- 02_gold_tables.sql: the Gold star schema, its staging copies and the publish procedure.
-- Run once in psql as the master user (postgres), connected to amerimed, after 01_setup.sql.

-- ---------- dimensions: one row per patient, doctor, medication ----------
CREATE TABLE gold.dim_patient (
    patient_id      integer PRIMARY KEY,
    patient_name    text    NOT NULL,
    patient_number  text,
    region          text
);

CREATE TABLE gold.dim_doctor (
    doctor_id       integer PRIMARY KEY,
    doctor_name     text    NOT NULL,
    license_number  text,
    specialty       text
);

CREATE TABLE gold.dim_medication (
    medication_id   integer PRIMARY KEY,
    medication_name text,
    medication_code text,
    unit_cost       numeric(12,2)
);

-- ---------- facts ----------
-- One row per prescription.
CREATE TABLE gold.fact_prescriptions (
    prescription_id integer PRIMARY KEY,
    encounter_id    integer NOT NULL,
    medication_id   integer NOT NULL,
    encounter_month text,
    quantity        integer,
    unit_cost       numeric(12,2),
    medication_cost numeric(12,2)
);

-- One row per encounter: the primary key makes a repeated charge impossible.
CREATE TABLE gold.fact_encounters (
    encounter_id        integer PRIMARY KEY,
    patient_id          integer NOT NULL,
    doctor_id           integer NOT NULL,
    encounter_reference text,
    encounter_date      date,
    encounter_month     text,
    encounter_type      text,
    encounter_type_name text,
    status              text,
    charge              numeric(12,2),
    service_units       integer,
    patient_region      text,
    doctor_specialty    text,
    prescription_count  bigint,
    medication_cost     numeric(12,2),
    has_prescription    boolean
);
CREATE INDEX ON gold.fact_encounters (encounter_month);
CREATE INDEX ON gold.fact_encounters (patient_region);

-- For dashboards: month x region x encounter type.
CREATE TABLE gold.agg_monthly_encounters (
    encounter_month       text,
    patient_region        text,
    encounter_type_name   text,
    encounters            bigint,
    known_charges         numeric(14,2),
    unknown_charges       bigint,
    medication_cost       numeric(14,2),
    encounters_without_rx bigint
);

-- ---------- staging: same columns, no keys; the Glue job truncates and reloads these ----------
CREATE TABLE stage.dim_patient            (LIKE gold.dim_patient);
CREATE TABLE stage.dim_doctor             (LIKE gold.dim_doctor);
CREATE TABLE stage.dim_medication         (LIKE gold.dim_medication);
CREATE TABLE stage.fact_prescriptions     (LIKE gold.fact_prescriptions);
CREATE TABLE stage.fact_encounters        (LIKE gold.fact_encounters);
CREATE TABLE stage.agg_monthly_encounters (LIKE gold.agg_monthly_encounters);

-- One row per publish, so you can see when Gold last changed.
CREATE TABLE gold.load_log (
    published_at   timestamptz NOT NULL DEFAULT now(),
    published_by   text        NOT NULL DEFAULT session_user,
    rows_published bigint
);

-- ---------- publish: replace all of Gold in ONE transaction ----------
-- Readers see the old Gold or the new Gold, never a half-loaded one.
-- If any insert fails (for example a duplicate key), nothing changes.
-- SECURITY DEFINER: the procedure runs with its owner's rights, so glue_writer
-- can change Gold only through this procedure, never directly.
CREATE PROCEDURE gold.publish()
LANGUAGE plpgsql
SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    TRUNCATE gold.dim_patient, gold.dim_doctor, gold.dim_medication,
             gold.fact_prescriptions, gold.fact_encounters, gold.agg_monthly_encounters;
    INSERT INTO gold.dim_patient            SELECT * FROM stage.dim_patient;
    INSERT INTO gold.dim_doctor             SELECT * FROM stage.dim_doctor;
    INSERT INTO gold.dim_medication         SELECT * FROM stage.dim_medication;
    INSERT INTO gold.fact_prescriptions     SELECT * FROM stage.fact_prescriptions;
    INSERT INTO gold.fact_encounters        SELECT * FROM stage.fact_encounters;
    INSERT INTO gold.agg_monthly_encounters SELECT * FROM stage.agg_monthly_encounters;
    INSERT INTO gold.load_log (rows_published)
    SELECT (SELECT count(*) FROM gold.fact_encounters);
END $$;

-- ---------- what the Glue job may do ----------
-- Load the staging tables (Spark truncates them, then inserts).
GRANT SELECT, INSERT, TRUNCATE ON ALL TABLES IN SCHEMA stage TO glue_writer;
-- Publish them. No privilege on the gold tables themselves.
REVOKE EXECUTE ON PROCEDURE gold.publish() FROM PUBLIC;
GRANT EXECUTE ON PROCEDURE gold.publish() TO glue_writer;

\dt gold.*
\dt stage.*
