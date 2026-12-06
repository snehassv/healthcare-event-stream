-- =====================================================================
-- Snowflake setup for Step 4: reference data load + dbt.
-- Run in a Snowsight workspace. Paste the dbt PUBLIC key in step 3 first.
-- =====================================================================

USE ROLE ACCOUNTADMIN;

-- 1. KAFKA_LOADER also loads the reference CSVs (patients, providers,
--    organizations) into RAW. A batch load (PUT + COPY) needs a warehouse,
--    and a temporary stage and file format.
GRANT USAGE ON WAREHOUSE PROJECT2_WH TO ROLE KAFKA_LOADER;
GRANT CREATE STAGE, CREATE FILE FORMAT ON SCHEMA HEALTHCARE.RAW TO ROLE KAFKA_LOADER;

-- 2. A role for dbt. It can READ raw data and BUILD in ANALYTICS.
--    It can't write into RAW, so a dbt bug can never damage the source data.
CREATE ROLE IF NOT EXISTS TRANSFORMER;
GRANT USAGE ON WAREHOUSE PROJECT2_WH TO ROLE TRANSFORMER;
GRANT USAGE ON DATABASE HEALTHCARE TO ROLE TRANSFORMER;
GRANT USAGE ON SCHEMA HEALTHCARE.RAW TO ROLE TRANSFORMER;
GRANT SELECT ON ALL TABLES IN SCHEMA HEALTHCARE.RAW TO ROLE TRANSFORMER;
GRANT SELECT ON FUTURE TABLES IN SCHEMA HEALTHCARE.RAW TO ROLE TRANSFORMER;  -- tables made later, too
GRANT OWNERSHIP ON SCHEMA HEALTHCARE.ANALYTICS TO ROLE TRANSFORMER COPY CURRENT GRANTS;
GRANT ROLE TRANSFORMER TO ROLE SYSADMIN;

-- 3. A service user for dbt (key pair, no password). It has its own key,
--    so if one key leaks we only replace that one.
CREATE USER IF NOT EXISTS DBT_USER
  TYPE = SERVICE
  DEFAULT_ROLE = TRANSFORMER
  DEFAULT_WAREHOUSE = PROJECT2_WH
  RSA_PUBLIC_KEY = '<PASTE_DBT_PUBLIC_KEY_BODY_HERE>'
  COMMENT = 'dbt transformations (healthcare-event-stream)';
GRANT ROLE TRANSFORMER TO USER DBT_USER;

-- 4. Check: both users exist, and each has its own role.
SHOW USERS LIKE '%_USER';
