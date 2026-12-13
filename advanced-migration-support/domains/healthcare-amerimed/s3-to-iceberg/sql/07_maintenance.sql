-- =====================================================================
-- STEP 7 (optional)  Iceberg maintenance
-- =====================================================================
-- OPTIMIZE compacts small files and merges the delete files written by
-- MERGE back into data files. It adds a new 'replace' snapshot; the rows
-- do not change.
OPTIMIZE silver_healthcare_db.encounters REWRITE DATA USING BIN_PACK;
OPTIMIZE silver_healthcare_db.prescriptions REWRITE DATA USING BIN_PACK;

-- After OPTIMIZE no position-delete files (content = 1) remain.
SELECT content, count(*) AS files, sum(record_count) AS records
FROM "silver_healthcare_db"."encounters$files"
GROUP BY content;

-- VACUUM expires snapshots older than 'vacuum_max_snapshot_age_seconds'
-- (default 5 days) and deletes files no snapshot references. After it runs,
-- time travel to the expired snapshots is no longer possible.
VACUUM silver_healthcare_db.encounters;
VACUUM silver_healthcare_db.prescriptions;
