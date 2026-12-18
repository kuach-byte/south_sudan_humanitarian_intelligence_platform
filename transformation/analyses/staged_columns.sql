{#
  Every table with its staged columns, read from stage_common_audit.
  JIAF tables have two decisions per raw column (common, jiaf); the jiaf one is what
  stg_common_<jiaf table> actually uses, so only that one is shown for them.
#}

{%- set jiaf = jiaf_tables() -%}

select
    table_name,
    staging_column,
    column_name as raw_column,
    decision_source,
    count(*) over (partition by table_name) as staged_column_count
from {{ ref('stage_common_audit') }}
where status = 'STAGED'
  and decision_source = case
        when table_name in ({% for t in jiaf %}'{{ t }}'{% if not loop.last %}, {% endif %}{% endfor %})
        then 'jiaf'
        else 'common'
      end
order by table_name, staging_column