-- =====================================================================
-- STEP 6  Look inside Iceberg: snapshots, files, partitions, time travel
-- =====================================================================
-- Athena exposes Iceberg metadata as "<table>$<metadata_table>".
-- Quote the name: "silver_healthcare_db"."encounters$snapshots".

-- One snapshot per commit: the INSERT of step 3 (plus its DELETE on a
-- re-run), then the MERGE of step 5. 'summary' shows added/deleted files and records for each one.
SELECT committed_at, snapshot_id, parent_id, operation, summary
FROM "silver_healthcare_db"."encounters$snapshots"
ORDER BY committed_at;

-- Which snapshot was current, and when (used for time travel).
SELECT made_current_at, snapshot_id, is_current_ancestor
FROM "silver_healthcare_db"."encounters$history"
ORDER BY made_current_at;

-- The physical Parquet files of the CURRENT snapshot. content 0 = data
-- file, 1 = position-delete file (written by MERGE in step 5).
SELECT content, file_path, record_count, file_size_in_bytes
FROM "silver_healthcare_db"."encounters$files"
ORDER BY file_path;

-- One row per encounter_month partition (6 before CDC; still 6 after,
-- because encounter 13 falls in 2025-01, which already exists).
SELECT partition, record_count, file_count
FROM "silver_healthcare_db"."encounters$partitions";

-- Time travel. Athena does not accept a subquery here, so copy a
-- snapshot_id from the first query, then run one of these in the console:
--
--   SELECT encounter_id, status, charge
--   FROM silver_healthcare_db.encounters FOR VERSION AS OF <snapshot_id>
--   WHERE encounter_id = 4;
--
--   SELECT count(*)
--   FROM silver_healthcare_db.encounters
--   FOR TIMESTAMP AS OF TIMESTAMP '<committed_at of a snapshot> UTC';
--
-- With the snapshot of the step 3 INSERT you see encounter 4 as Open with
-- charge NULL; with the current snapshot it is Closed with 175.
