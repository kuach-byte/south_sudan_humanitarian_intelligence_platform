{{ config(materialized='table') }}

{#
  One row per raw column per decision per common staging model, recording whether it was
  STAGED or EXCLUDED and why. decision_source = 'common' (original decision, never
  overwritten) or 'jiaf' (JIAF-specific decision, only for jiaf_tables()). Built from the same stage_common_plan() logic
  that generates the stg_common_* models.
#}

{%- set tables = [] -%}

{%- if execute -%}
    {%- for node in graph.nodes.values()
        if node.resource_type == 'model' and node.name.startswith('stg_common_') -%}
        {%- do tables.append(node.name[11:]) -%}
    {%- endfor -%}
{%- endif -%}

{%- set tables = tables | sort -%}
{%- set rows = [] -%}

{%- for t in tables -%}
    {#- common decisions for every table; JIAF decisions appended as separate records -#}
    {%- set plans = [stage_common_plan(t)] -%}
    {%- if t in jiaf_tables() -%}
        {%- do plans.append(stage_common_jiaf_plan(t)) -%}
    {%- endif -%}
    {%- for pl in plans -%}
    {%- for r in pl['audit_records'] -%}
        {%- do rows.append(
            '(' ~ audit_literal(r['table_name'])
            ~ ', ' ~ audit_literal(r['column_name'])
            ~ ', ' ~ audit_literal(r['staging_column'])
            ~ ', ' ~ audit_literal(r['status'])
            ~ ', ' ~ audit_literal(r['reason'])
            ~ ', ' ~ audit_literal(r['profile_run_id'])
            ~ ', ' ~ audit_literal(r['decision_source'])
            ~ ')'
        ) -%}
    {%- endfor -%}
    {%- endfor -%}
{%- endfor -%}

{%- if execute -%}
    {{ log('stage_common_audit: ' ~ (tables | length) ~ ' tables, ' ~ (rows | length) ~ ' columns', info=True) }}
{%- endif %}

{% if rows | length > 0 -%}
with decisions (
    table_name, column_name, staging_column, status, reason, profile_run_id, decision_source
) as (
    values
    {{ rows | join(',\n    ') }}
)

select
    table_name::text        as table_name,
    column_name::text       as column_name,
    staging_column::text    as staging_column,
    status::text            as status,
    reason::text            as reason,
    profile_run_id::bigint  as profile_run_id,
    decision_source::text   as decision_source
from decisions
{%- else -%}
select
    null::text   as table_name,
    null::text   as column_name,
    null::text   as staging_column,
    null::text   as status,
    null::text   as reason,
    null::bigint as profile_run_id,
    null::text   as decision_source
where false
{%- endif %}