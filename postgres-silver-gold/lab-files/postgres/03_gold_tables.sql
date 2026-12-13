-- 03_gold_tables.sql: the Gold star schema and gold.refresh(), which builds it from Silver with SQL.
-- Run once in psql as the master user (postgres), connected to amerimed, after 02_silver_tables.sql.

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

-- One row per refresh, so you can see when Gold last changed.
CREATE TABLE gold.load_log (
    published_at   timestamptz NOT NULL DEFAULT now(),
    published_by   text        NOT NULL DEFAULT session_user,
    rows_published bigint
);

-- ---------- refresh: rebuild all of Gold from Silver with SQL, in ONE transaction ----------
-- The same logic as the foundation's Spark job silver_to_gold.py, written as SQL.
CREATE PROCEDURE gold.refresh()
LANGUAGE plpgsql
SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    TRUNCATE gold.dim_patient, gold.dim_doctor, gold.dim_medication,
             gold.fact_prescriptions, gold.fact_encounters, gold.agg_monthly_encounters;

    -- dimensions
    INSERT INTO gold.dim_patient
    SELECT patient_id, patient_name, patient_number, region FROM silver.patients;
    INSERT INTO gold.dim_doctor
    SELECT doctor_id, doctor_name, license_number, specialty FROM silver.doctors;
    INSERT INTO gold.dim_medication
    SELECT medication_id, medication_name, medication_code, unit_cost FROM silver.medications;

    -- fact_prescriptions: one row per prescription, with its cost
    INSERT INTO gold.fact_prescriptions
    SELECT p.prescription_id, p.encounter_id, p.medication_id, e.encounter_month,
           p.quantity, m.unit_cost, (p.quantity * m.unit_cost)::numeric(12,2)
    FROM silver.prescriptions p
    LEFT JOIN silver.medications m ON m.medication_id = p.medication_id
    LEFT JOIN silver.encounters  e ON e.encounter_id  = p.encounter_id;

    -- fact_encounters: one row per encounter.
    -- Sum prescriptions per encounter FIRST (rx), so joining never repeats a charge.
    INSERT INTO gold.fact_encounters
    WITH rx AS (
        SELECT encounter_id, count(*) AS prescription_count,
               sum(medication_cost)::numeric(12,2) AS medication_cost
        FROM gold.fact_prescriptions GROUP BY encounter_id
    )
    SELECT e.encounter_id, e.patient_id, e.doctor_id, e.encounter_reference, e.encounter_date,
           e.encounter_month, e.encounter_type, t.description, e.status, e.charge,
           e.service_units, coalesce(pt.region, 'Unknown'), d.specialty,
           coalesce(rx.prescription_count, 0), coalesce(rx.medication_cost, 0),
           coalesce(rx.prescription_count, 0) > 0
    FROM silver.encounters e
    LEFT JOIN silver.patients        pt ON pt.patient_id    = e.patient_id
    LEFT JOIN silver.doctors         d  ON d.doctor_id      = e.doctor_id
    LEFT JOIN silver.encounter_types t  ON t.encounter_type = e.encounter_type
    LEFT JOIN rx                        ON rx.encounter_id  = e.encounter_id;

    -- agg_monthly_encounters: for dashboards
    INSERT INTO gold.agg_monthly_encounters
    SELECT encounter_month, patient_region, encounter_type_name,
           count(*), sum(charge), count(*) - count(charge),
           sum(medication_cost), count(*) FILTER (WHERE NOT has_prescription)
    FROM gold.fact_encounters
    GROUP BY encounter_month, patient_region, encounter_type_name;

    INSERT INTO gold.load_log (rows_published)
    SELECT count(*) FROM gold.fact_encounters;
END $$;

-- ---------- what the Glue job may do: only run the refresh ----------
REVOKE EXECUTE ON PROCEDURE gold.refresh() FROM PUBLIC;
GRANT EXECUTE ON PROCEDURE gold.refresh() TO glue_writer;

\dt gold.*
