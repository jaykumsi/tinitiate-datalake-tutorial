-- 02_silver_tables.sql: Silver in Postgres, its staging copies, the quarantine and silver.publish().
-- Run once in psql as the master user (postgres), connected to amerimed, after 01_setup.sql.

-- ---------- master tables ----------
CREATE TABLE silver.patients (
    patient_id      integer PRIMARY KEY,
    patient_name    text    NOT NULL,
    patient_number  text,
    region          text
);

CREATE TABLE silver.doctors (
    doctor_id       integer PRIMARY KEY,
    doctor_name     text    NOT NULL,
    license_number  text,
    specialty       text
);

CREATE TABLE silver.medications (
    medication_id   integer PRIMARY KEY,
    medication_name text,
    medication_code text,
    unit_cost       numeric(12,2) CHECK (unit_cost >= 0)
);

CREATE TABLE silver.encounter_types (
    encounter_type  text PRIMARY KEY,
    description     text
);

-- ---------- transaction tables: keys, foreign keys and the rules Silver promises ----------
CREATE TABLE silver.encounters (
    encounter_id        integer PRIMARY KEY,
    patient_id          integer NOT NULL REFERENCES silver.patients,
    encounter_reference text    NOT NULL,
    encounter_type      text    NOT NULL CHECK (encounter_type IN ('A', 'B', 'C')),
    status              text    NOT NULL CHECK (status IN ('Open', 'Closed', 'Pending')),
    charge              numeric(12,2) CHECK (charge >= 0),
    service_units       integer CHECK (service_units > 0),
    encounter_date      date,
    started_at          timestamp,
    recorded_at         timestamptz,
    note                text,
    backup_note         text,
    parent_encounter_id integer,
    doctor_id           integer NOT NULL REFERENCES silver.doctors,
    encounter_month     text
);

CREATE TABLE silver.prescriptions (
    prescription_id        integer PRIMARY KEY,
    encounter_id           integer NOT NULL REFERENCES silver.encounters,
    medication_id          integer NOT NULL REFERENCES silver.medications,
    prescription_reference text,
    quantity               integer CHECK (quantity > 0)
);

-- Rows that broke a rule, kept with the reason (was silver/_quarantine/ in the lake).
CREATE TABLE silver.quarantine (
    table_name     text NOT NULL,
    reject_reason  text NOT NULL,
    row_data       text,                         -- the rejected row as JSON
    quarantined_at timestamptz DEFAULT now()
);

-- ---------- staging: same columns, no keys or checks; the Glue job truncates and reloads these ----------
CREATE TABLE stage.patients        (LIKE silver.patients);
CREATE TABLE stage.doctors         (LIKE silver.doctors);
CREATE TABLE stage.medications     (LIKE silver.medications);
CREATE TABLE stage.encounter_types (LIKE silver.encounter_types);
CREATE TABLE stage.encounters      (LIKE silver.encounters);
CREATE TABLE stage.prescriptions   (LIKE silver.prescriptions);
CREATE TABLE stage.quarantine      (LIKE silver.quarantine INCLUDING DEFAULTS);

-- ---------- publish: replace all of Silver in ONE transaction ----------
-- Parents before children, so every foreign key is checked as the rows arrive.
-- SECURITY DEFINER: glue_writer can change Silver only through this procedure.
CREATE PROCEDURE silver.publish()
LANGUAGE plpgsql
SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    TRUNCATE silver.prescriptions, silver.encounters, silver.patients, silver.doctors,
             silver.medications, silver.encounter_types, silver.quarantine;
    INSERT INTO silver.patients        SELECT * FROM stage.patients;
    INSERT INTO silver.doctors         SELECT * FROM stage.doctors;
    INSERT INTO silver.medications     SELECT * FROM stage.medications;
    INSERT INTO silver.encounter_types SELECT * FROM stage.encounter_types;
    INSERT INTO silver.encounters      SELECT * FROM stage.encounters;
    INSERT INTO silver.prescriptions   SELECT * FROM stage.prescriptions;
    INSERT INTO silver.quarantine      SELECT * FROM stage.quarantine;
END $$;

-- ---------- what the Glue job may do ----------
GRANT SELECT, INSERT, TRUNCATE ON ALL TABLES IN SCHEMA stage TO glue_writer;
REVOKE EXECUTE ON PROCEDURE silver.publish() FROM PUBLIC;
GRANT EXECUTE ON PROCEDURE silver.publish() TO glue_writer;

\dt silver.*
