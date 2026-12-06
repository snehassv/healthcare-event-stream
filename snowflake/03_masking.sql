-- =====================================================================
-- Step 5: Protect patient fields (PHI) with Snowflake masking policies.
-- Run in a Snowsight workspace, BEFORE the next `dbt build`.
-- (Masking policies need Snowflake Enterprise Edition or higher.)
--
-- Who sees what:
--   PHI_VIEWER  -> real values (for example, a care team that needs them)
--   ANALYST     -> masked values. Can still count, group and join.
--   everyone else (including ACCOUNTADMIN, unless they also have PHI_VIEWER) -> masked
--
-- Who does what (separation of duties):
--   the security admin (here ACCOUNTADMIN) WRITES the policies, in this file;
--   dbt (TRANSFORMER) only ATTACHES them to columns, in a post-hook.
--   So the pipeline can't change what "masked" means.
-- =====================================================================

USE ROLE ACCOUNTADMIN;

-- 1. Roles for people who read the data
CREATE ROLE IF NOT EXISTS ANALYST
  COMMENT = 'Reads analytics tables. Sees PHI masked.';
CREATE ROLE IF NOT EXISTS PHI_VIEWER
  COMMENT = 'Allowed to see real PHI values.';
GRANT ROLE ANALYST TO ROLE PHI_VIEWER;   -- PHI_VIEWER can read everything ANALYST can

GRANT USAGE ON WAREHOUSE PROJECT2_WH TO ROLE ANALYST;
GRANT USAGE ON DATABASE HEALTHCARE TO ROLE ANALYST;
GRANT USAGE ON SCHEMA HEALTHCARE.ANALYTICS TO ROLE ANALYST;
-- No SELECT here on purpose: dbt grants SELECT on the marts tables only
-- (see "+grants" in dbt_project.yml). Analysts never see staging views,
-- which would show PHI without masking.

-- Give both roles to you, so you can test them.
-- The double quotes keep the exact case of your user name. Without them,
-- IDENTIFIER() turns the name into UPPERCASE, and a lowercase user name
-- (common in trial accounts) is "not found".
SET my_user = '"' || CURRENT_USER() || '"';
GRANT ROLE ANALYST TO USER IDENTIFIER($my_user);
GRANT ROLE PHI_VIEWER TO USER IDENTIFIER($my_user);

-- 2. A schema for security objects, separate from the data
CREATE SCHEMA IF NOT EXISTS HEALTHCARE.GOVERNANCE;

-- 3. Masking policies. The body runs every time someone reads the column.
--    IS_ROLE_IN_SESSION also checks roles inherited through the role hierarchy.
--    NULL stays NULL, so "missing" and "masked" look different.

-- Names and street address: hide completely.
CREATE MASKING POLICY IF NOT EXISTS HEALTHCARE.GOVERNANCE.MASK_PHI_TEXT
  AS (val STRING) RETURNS STRING ->
  CASE
    WHEN val IS NULL THEN NULL
    WHEN IS_ROLE_IN_SESSION('PHI_VIEWER') THEN val
    ELSE '*****'
  END
  COMMENT = 'Full mask for names and street address';

-- SSN: show only the last 4 digits (enough to confirm identity on a call).
CREATE MASKING POLICY IF NOT EXISTS HEALTHCARE.GOVERNANCE.MASK_SSN
  AS (val STRING) RETURNS STRING ->
  CASE
    WHEN val IS NULL THEN NULL
    WHEN IS_ROLE_IN_SESSION('PHI_VIEWER') THEN val
    ELSE '***-**-' || RIGHT(val, 4)
  END
  COMMENT = 'SSN: last 4 digits only';

-- Birth date: keep only the year (Jan 1). Analysts can still group by age,
-- like HIPAA Safe Harbor, which allows the year but not the full date.
CREATE MASKING POLICY IF NOT EXISTS HEALTHCARE.GOVERNANCE.MASK_BIRTH_DATE
  AS (val DATE) RETURNS DATE ->
  CASE
    WHEN val IS NULL THEN NULL
    WHEN IS_ROLE_IN_SESSION('PHI_VIEWER') THEN val
    ELSE DATE_TRUNC('year', val)
  END
  COMMENT = 'Birth date: year only';

-- ZIP: keep the first 3 digits (an area, not an address), also like Safe Harbor.
CREATE MASKING POLICY IF NOT EXISTS HEALTHCARE.GOVERNANCE.MASK_ZIP
  AS (val STRING) RETURNS STRING ->
  CASE
    WHEN val IS NULL THEN NULL
    WHEN IS_ROLE_IN_SESSION('PHI_VIEWER') THEN val
    ELSE LEFT(val, 3) || '**'
  END
  COMMENT = 'ZIP: first 3 digits only';

-- 4. Let dbt attach (APPLY) these policies, but not change them.
GRANT USAGE ON SCHEMA HEALTHCARE.GOVERNANCE TO ROLE TRANSFORMER;
GRANT APPLY ON MASKING POLICY HEALTHCARE.GOVERNANCE.MASK_PHI_TEXT   TO ROLE TRANSFORMER;
GRANT APPLY ON MASKING POLICY HEALTHCARE.GOVERNANCE.MASK_SSN        TO ROLE TRANSFORMER;
GRANT APPLY ON MASKING POLICY HEALTHCARE.GOVERNANCE.MASK_BIRTH_DATE TO ROLE TRANSFORMER;
GRANT APPLY ON MASKING POLICY HEALTHCARE.GOVERNANCE.MASK_ZIP        TO ROLE TRANSFORMER;

SHOW MASKING POLICIES IN SCHEMA HEALTHCARE.GOVERNANCE;

-- To change a policy later, use ALTER MASKING POLICY ... SET BODY -> ...
-- (CREATE OR REPLACE fails while the policy is attached to a column.)
