{#
  Attach the masking policies to the PHI columns of a table.

  Why a post-hook? dbt rebuilds a table with CREATE OR REPLACE, and a new
  table has no policies on it. Running this right after every build means a
  rebuilt table is never left unmasked.

  The policies themselves are written by the security admin
  (snowflake/03_masking.sql). dbt only attaches them.
#}

{% macro apply_phi_masking(relation) %}

    {%- set policies = {
        'first_name': 'mask_phi_text',
        'last_name':  'mask_phi_text',
        'address':    'mask_phi_text',
        'ssn':        'mask_ssn',
        'birth_date': 'mask_birth_date',
        'zip':        'mask_zip',
    } -%}

    alter table {{ relation }} modify
    {%- for column, policy in policies.items() %}
        column {{ column }} set masking policy {{ relation.database }}.governance.{{ policy }}
        {%- if not loop.last %},{% endif %}
    {%- endfor %}

{% endmacro %}
