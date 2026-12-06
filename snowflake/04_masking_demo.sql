-- =====================================================================
-- Step 5 demo: the same query, two roles, different results.
-- Run one block at a time in Snowsight.
-- =====================================================================

-- Snowflake can turn on all your roles at once ("secondary roles").
-- Then you would have PHI_VIEWER even while acting as ANALYST.
-- Turn that off, so only the role you pick counts.
USE SECONDARY ROLES NONE;
USE WAREHOUSE PROJECT2_WH;

-- 1. As an analyst: PHI is masked
USE ROLE ANALYST;
SELECT patient_id, first_name, last_name, ssn, birth_date, address, zip, gender, state
FROM HEALTHCARE.ANALYTICS.DIM_PATIENT
LIMIT 5;

-- Analysts can still do their job: masking keeps the year of birth, so age groups work.
SELECT FLOOR(DATEDIFF('year', birth_date, '2026-12-01') / 10) * 10 AS age_group,
       COUNT(*) AS patients
FROM HEALTHCARE.ANALYTICS.DIM_PATIENT
GROUP BY 1 ORDER BY 1;

-- Analysts can't read staging (no grant), so they can't get around the masking.
-- This should fail with "does not exist or not authorized".
SELECT * FROM HEALTHCARE.ANALYTICS.STG_PATIENTS LIMIT 1;

-- 2. As a PHI viewer: the real values
USE ROLE PHI_VIEWER;
SELECT patient_id, first_name, last_name, ssn, birth_date, address, zip, gender, state
FROM HEALTHCARE.ANALYTICS.DIM_PATIENT
LIMIT 5;

-- 3. Proof for the README: which columns have which policy
USE ROLE ACCOUNTADMIN;
SELECT ref_column_name AS column_name, policy_name, policy_kind
FROM TABLE(HEALTHCARE.INFORMATION_SCHEMA.POLICY_REFERENCES(
       REF_ENTITY_NAME   => 'HEALTHCARE.ANALYTICS.DIM_PATIENT',
       REF_ENTITY_DOMAIN => 'table'))
ORDER BY column_name;
