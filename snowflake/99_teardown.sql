-- =====================================================================
-- Remove everything this project created in Snowflake.
-- Run ONLY when you are completely done (after screenshots and README numbers).
-- This can't be undone (dropped objects stay recoverable for a short time with UNDROP).
-- =====================================================================

USE ROLE ACCOUNTADMIN;

-- Stop Kafka Connect first (docker compose down -v), so it doesn't try to write again.

-- Database: the RAW, ANALYTICS and GOVERNANCE schemas, all tables, views and
-- masking policies inside it
DROP DATABASE IF EXISTS HEALTHCARE;

-- Service users
DROP USER IF EXISTS KAFKA_CONNECT_USER;
DROP USER IF EXISTS DBT_USER;

-- Roles
DROP ROLE IF EXISTS PHI_VIEWER;
DROP ROLE IF EXISTS ANALYST;
DROP ROLE IF EXISTS TRANSFORMER;
DROP ROLE IF EXISTS KAFKA_LOADER;

-- Compute and the spending limit
DROP WAREHOUSE IF EXISTS PROJECT2_WH;
DROP RESOURCE MONITOR IF EXISTS PROJECT2_MONITOR;

-- Check: these should return no project rows
SHOW DATABASES LIKE 'HEALTHCARE';
SHOW WAREHOUSES LIKE 'PROJECT2_WH';
SHOW USERS LIKE '%_USER';
