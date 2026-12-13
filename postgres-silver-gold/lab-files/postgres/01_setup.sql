-- 01_setup.sql: run once in psql as the master user (postgres), connected to the amerimed database.
-- Replace <GLUE_WRITER_PASSWORD> first. Use the same value in the Secrets Manager secret (Lab 4.1).

-- The login the Glue job uses. It may load and publish Silver, nothing else.
CREATE ROLE glue_writer LOGIN PASSWORD '<GLUE_WRITER_PASSWORD>';

-- Only roles that are granted CONNECT may open the database.
REVOKE ALL ON DATABASE amerimed FROM PUBLIC;
GRANT CONNECT ON DATABASE amerimed TO glue_writer;

CREATE SCHEMA stage;   -- where the Glue job loads each run
CREATE SCHEMA silver;  -- cleaned current state, one row per key (was Iceberg in the lake)
CREATE SCHEMA gold;    -- the star schema reports read, built from silver with SQL

GRANT USAGE ON SCHEMA stage, silver, gold TO glue_writer;

SELECT current_database(), current_user, version();
