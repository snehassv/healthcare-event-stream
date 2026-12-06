-- =====================================================================
-- Snowflake setup for the Kafka connector.
-- Run in a Snowsight workspace. Paste your PUBLIC key in step 3 first.
-- (Paste it only in Snowsight. Don't commit the key into this file.)
-- =====================================================================

USE ROLE ACCOUNTADMIN;

-- 1. Database and schemas
CREATE DATABASE IF NOT EXISTS HEALTHCARE;
CREATE SCHEMA IF NOT EXISTS HEALTHCARE.RAW;        -- data exactly as it arrived from Kafka
CREATE SCHEMA IF NOT EXISTS HEALTHCARE.ANALYTICS;  -- dbt models (Step 4)

-- 2. A role for the connector. It can write into RAW and nothing else.
--    ("Least privilege": if the key leaks, the damage is small.)
CREATE ROLE IF NOT EXISTS KAFKA_LOADER;
GRANT USAGE ON DATABASE HEALTHCARE TO ROLE KAFKA_LOADER;
GRANT USAGE, CREATE TABLE ON SCHEMA HEALTHCARE.RAW TO ROLE KAFKA_LOADER;
-- Put the role under SYSADMIN, so admins can still see what it creates.
GRANT ROLE KAFKA_LOADER TO ROLE SYSADMIN;

-- 3. A service user for the connector. TYPE = SERVICE means it can't log in
--    with a password, only with the key pair.
CREATE USER IF NOT EXISTS KAFKA_CONNECT_USER
  TYPE = SERVICE
  DEFAULT_ROLE = KAFKA_LOADER
  RSA_PUBLIC_KEY = '<PASTE_PUBLIC_KEY_BODY_HERE>'
  COMMENT = 'Kafka Connect -> Snowflake sink (healthcare-event-stream)';
GRANT ROLE KAFKA_LOADER TO USER KAFKA_CONNECT_USER;

-- 4. The raw table. We create it as KAFKA_LOADER, so the connector's role owns it.
--    Column names match the JSON keys in each event. The connector's default
--    pipe matches keys to columns by name.
--    Everything stays as text here (VARCHAR). We change types later in dbt
--    staging, so a bad value can never block loading.
USE ROLE KAFKA_LOADER;
CREATE TABLE IF NOT EXISTS HEALTHCARE.RAW.PATIENT_VISITS (
  RECORD_METADATA     VARIANT,   -- Kafka facts: topic, partition, offset, key, CreateTime
  EVENT_ID            VARCHAR,
  EVENT_TYPE          VARCHAR,
  EVENT_TIME          VARCHAR,
  ENCOUNTER_ID        VARCHAR,
  PATIENT_ID          VARCHAR,
  PROVIDER_ID         VARCHAR,
  ORGANIZATION_ID     VARCHAR,
  PAYER_ID            VARCHAR,
  VISIT_START         VARCHAR,
  VISIT_END           VARCHAR,
  ENCOUNTER_CLASS     VARCHAR,
  CODE                VARCHAR,
  DESCRIPTION         VARCHAR,
  REASON_CODE         VARCHAR,
  REASON_DESCRIPTION  VARCHAR,
  BASE_COST           VARCHAR,
  TOTAL_CLAIM_COST    VARCHAR,
  PAYER_COVERAGE      VARCHAR
)
COMMENT = 'Raw patient-visit events from Kafka topic patient-visits. One row per Kafka message (duplicates included).';

-- 5. Your account URL, which you need in the .env file
USE ROLE ACCOUNTADMIN;
SELECT 'https://' || LOWER(CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME())
       || '.snowflakecomputing.com' AS snowflake_url;
