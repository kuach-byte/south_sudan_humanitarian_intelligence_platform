{#
  Election context for stage_common_plan(); only tables in election_tables() use it.
  stage_election_plan builds ONE row predicate from the latest completed profiling run of the table
  and passes {filter, rename, meta} into ONE stage_common_plan call, which makes all cleaning /
  conversion / exclusion / audit decisions (the same context shape stage_common_jiaf_plan uses).

  Row filter = rule 1 AND rule 2, built at compile time from data_profiling.profile_issue
  (status open / reviewed, affected_rows > 0):
    1. every column with a missing_values issue must be non-blank:  nullif(btrim(col), '') is not null
    2. every column with a mixed_type_values issue and inferred type numeric / datetime must be blank
       or match the same regex stage_common_plan uses for that type (num_re / dt_re).
  Because stage_common_plan applies the filter to its own scans, inferred type / distinct count / mixed
  flag are recomputed on the remaining rows: a column blocked only by mixed values can convert.

  with_audit=true (stage_common_audit) also runs the baseline plan without the election context, only to
  label each column retained / recovered / excluded by election / remains excluded.
#}

{% macro election_tables() -%}
    {{- return(['political_coalitions', 'coalition_members', 'ssd_surveys_Wave_6',
                'ssd_surveys_Wave_7', 'ssd_surveys_longitudinal_wave_1_7']) -}}
{%- endmacro %}


{% macro stage_election_plan(table_name, source_name='humanitarian_db', with_audit=true) %}

{%- if not execute -%}
    {{ return({'run_id': none, 'selects': [], 'excluded': [], 'audit_records': [], 'where': none}) }}
{%- endif -%}

{%- set src = source(source_name, table_name) -%}
{# keep identical to num_re / dt_re in stage_common_plan #}
{%- set num_re = '^[-+]?([0-9]+[.]?[0-9]*|[.][0-9]+)$' -%}
{%- set dt_re = '^(19|20)[0-9]{2}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])([ T]([01][0-9]|2[0-3]):[0-5][0-9](:[0-5][0-9](\.[0-9]+)?)?)?$' -%}

{# columns of the latest completed run that carry a row-level issue #}
{%- set issue_sql -%}
with latest as (
    select cp.run_id
    from {{ source('profiling', 'column_profile') }} cp
    join {{ source('profiling', 'profile_run') }} pr on pr.run_id = cp.run_id
    where cp.table_name = '{{ table_name }}' and pr.status = 'completed'
    group by cp.run_id, pr.started_at
    order by pr.started_at desc, cp.run_id desc
    limit 1
)
select cp.column_name, cp.inferred_type,
       bool_or(pi.issue_type = 'missing_values') as has_missing,
       bool_or(pi.issue_type = 'mixed_type_values') as has_mixed
from {{ source('profiling', 'profile_issue') }} pi
join latest l on l.run_id = pi.run_id
join {{ source('profiling', 'column_profile') }} cp
  on cp.run_id = pi.run_id and cp.column_profile_id = pi.column_profile_id
where pi.issue_type in ('missing_values', 'mixed_type_values')
  and pi.status in ('open', 'reviewed') and coalesce(pi.affected_rows, 1) > 0
group by cp.column_name, cp.inferred_type
order by cp.column_name
{%- endset -%}

{%- set keep_present = [] -%}
{%- set keep_valid = [] -%}
{%- for r in run_query(issue_sql).rows -%}
    {%- set v = "nullif(btrim(" ~ adapter.quote(r['column_name']) ~ "::text), '')" -%}
    {%- if r['has_missing'] -%}
        {%- do keep_present.append(v ~ " is not null") -%}
    {%- endif -%}
    {%- if r['has_mixed'] and r['inferred_type'] in ['numeric', 'datetime'] -%}
        {%- do keep_valid.append("(" ~ v ~ " is null or " ~ v ~ " ~ '" ~ (num_re if r['inferred_type'] == 'numeric' else dt_re) ~ "')") -%}
    {%- endif -%}
{%- endfor -%}
{%- set rule1 = (keep_present | join(' and ')) if keep_present else 'true' -%}
{%- set rule2 = (keep_valid | join(' and ')) if keep_valid else 'true' -%}
{%- set data_filter = '(' ~ rule1 ~ ') and (' ~ rule2 ~ ')' -%}

{# rows dropped: rule 2 counts only rows that passed rule 1, so the two counts never overlap #}
{%- set cnt = run_query(
    'select count(*) as total, '
    ~ 'count(*) filter (where not (' ~ rule1 ~ ')) as dropped_missing, '
    ~ 'count(*) filter (where (' ~ rule1 ~ ') and not (' ~ rule2 ~ ')) as dropped_mismatch '
    ~ 'from ' ~ src
).rows[0] -%}
{%- set total = cnt['total'] | int -%}
{%- set dropped_missing = cnt['dropped_missing'] | int -%}
{%- set dropped_mismatch = cnt['dropped_mismatch'] | int -%}

{%- do log(
    'stage_election ' ~ table_name ~ ': rule 1 (missing values) dropped ' ~ dropped_missing ~ ' of ' ~ total
    ~ ' rows; rule 2 (type mismatch) dropped ' ~ dropped_mismatch ~ ' more',
    info=True
) -%}

{%- if total - dropped_missing - dropped_mismatch == 0 -%}
    {{ exceptions.raise_compiler_error(
        "stage_election: the row filter would drop every row of " ~ table_name ~ " (" ~ total ~ " rows; "
        ~ dropped_missing ~ " missing, " ~ dropped_mismatch ~ " type mismatch)"
    ) }}
{%- endif -%}

{%- set ep = stage_common_plan(table_name, source_name, {'filter': data_filter, 'rename': {}, 'meta': []}) -%}

{%- if with_audit -%}
    {# baseline without the election context, only to classify retained / recovered #}
    {%- set common = {} -%}
    {%- for r in stage_common_plan(table_name, source_name)['audit_records'] -%}
        {%- do common.update({r['column_name']: r}) -%}
    {%- endfor -%}
    {%- for r in ep['audit_records'] -%}
        {%- set c = common.get(r['column_name']) -%}
        {%- set c_staged = (c is not none and c['status'] == 'STAGED') -%}
        {%- if r['status'] == 'STAGED' -%}
            {%- set why = 'retained: staged by common staging with and without the election row filter' if c_staged else
                'recovered: excluded by common staging without the election row filter (' ~ (c['reason'] if c is not none else 'n/a')
                ~ '); staged once rows with missing or mismatched values are dropped' -%}
        {%- else -%}
            {%- set why = ('excluded by election: ' if c_staged else 'remains excluded: ') ~ r['reason'] -%}
        {%- endif -%}
        {%- do r.update({'reason': why, 'decision_source': 'election'}) -%}
    {%- endfor -%}
{%- endif -%}

{{ return({
    'run_id': ep['run_id'],
    'selects': ep['selects'],
    'excluded': ep['excluded'],
    'audit_records': ep['audit_records'] if with_audit else [],
    'where': data_filter
}) }}

{% endmacro %}
