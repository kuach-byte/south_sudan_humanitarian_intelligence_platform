{# common_column_name(name): lowercase, runs of non-alphanumerics -> one '_', trimmed; 'c_' prefix if empty or starts with a digit #}
{% macro common_column_name(name) -%}
    {%- set n = modules.re.sub('[^a-z0-9]+', '_', name | lower) | trim('_') -%}
    {{- ('c_' ~ n) if (n == '' or n[0] in '0123456789') else n -}}
{%- endmacro %}

{# SQL literal for the audit VALUES list #}
{% macro audit_literal(v) -%}
    {{- return('null' if v is none else "'" ~ (v | string | replace("'", "''")) ~ "'") -}}
{%- endmacro %}


{#
  stage_common_plan(table_name, source_name, jiaf): single source of truth for staging decisions, used for every
  dataset. Latest completed profiling run + one verification scan; a column is never converted partially.
  jiaf (default none) is the context from stage_common_jiaf_plan: {'filter': SQL predicate removing the embedded
  header row, 'rename': {raw column: staged name}, 'meta': [ingestion metadata columns]}. With it the plan applies
  the filter to its scans, recomputes inferred type / distinct count / mixed flag on the remaining rows (the
  profiled values include the header row), uses 'rename' for names and leaves 'meta' columns out. All other rules
  (blocking, normalisation, conversion checks, identifier / leading-zero preservation, collisions) are identical.
  Returns {run_id, selects, excluded, audit_records (table_name, column_name, staging_column, status, reason,
  profile_run_id, decision_source)}.
#}
{% macro stage_common_plan(table_name, source_name='humanitarian_db', jiaf=none) %}

{%- if not execute -%}
    {{ return({'run_id': none, 'selects': [], 'excluded': [], 'audit_records': []}) }}
{%- endif -%}

{%- set src = source(source_name, table_name) -%}
{%- set raw_cols = adapter.get_columns_in_relation(src) -%}
{%- set scope = (' where ' ~ jiaf['filter']) if jiaf else '' -%}
{%- set max_categorical = 10 -%}
{%- set id_name_re = '(^|_)(pcode|code|id|uuid|phone|mobile|zip|postal|iso[0-9]*)(_|$)' -%}
{%- set num_re = '^[-+]?([0-9]+[.]?[0-9]*|[.][0-9]+)$' -%}
{%- set lead0_re = '^[-+]?0[0-9]' -%}
{# ISO only, years 1900-2099, so make_date below cannot raise #}
{%- set dt_re = '^(19|20)[0-9]{2}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])([ T]([01][0-9]|2[0-3]):[0-5][0-9](:[0-5][0-9](\.[0-9]+)?)?)?$' -%}
{%- set time_re = '[ T][0-9]{2}:' -%}

{# latest completed profiling run, with each column's issues #}
{%- set profile_sql -%}
with latest as (
    select cp.run_id
    from {{ source('profiling', 'column_profile') }} cp
    join {{ source('profiling', 'profile_run') }} pr on pr.run_id = cp.run_id
    where cp.table_name = '{{ table_name }}' and pr.status = 'completed'
    group by cp.run_id, pr.started_at
    order by pr.started_at desc, cp.run_id desc
    limit 1
),
issues as (
    select pi.column_profile_id,
           bool_or(pi.severity in ('error', 'critical')
                   or pi.issue_type not in ('constant_column', 'missing_values', 'type_mismatch',
                                            'mixed_type_values', 'excessive_missingness')) as blocked,
           bool_or(pi.issue_type = 'mixed_type_values') as mixed,
           string_agg(distinct pi.issue_type || ':' || pi.severity, ', ') as issue_list
    from {{ source('profiling', 'profile_issue') }} pi
    join latest l on l.run_id = pi.run_id
    where pi.status in ('open', 'reviewed') and pi.column_profile_id is not null
      and coalesce(pi.affected_rows, 1) > 0
    group by pi.column_profile_id
)
select cp.run_id, cp.column_name, cp.inferred_type, cp.distinct_count,
       coalesce(i.blocked, false) as blocked, coalesce(i.mixed, false) as mixed, i.issue_list,
       exists (select 1 from {{ source('profiling', 'spatial_profile') }} sp
               where sp.run_id = cp.run_id and sp.column_profile_id = cp.column_profile_id) as is_spatial
from {{ source('profiling', 'column_profile') }} cp
join latest l on l.run_id = cp.run_id
left join issues i on i.column_profile_id = cp.column_profile_id
where cp.table_name = '{{ table_name }}'
{%- endset -%}
{%- set res = run_query(profile_sql) -%}

{%- if res.rows | length == 0 -%}
    {{ exceptions.raise_compiler_error("stage_common: no completed profiling run found for table '" ~ table_name ~ "'") }}
{%- endif -%}
{%- set run_id = res.rows[0]['run_id'] | int -%}
{%- set profile = {} -%}
{%- for r in res.rows -%}{%- do profile.update({r['column_name']: r}) -%}{%- endfor -%}

{# JIAF only: type / distinct / mixed recomputed without the header row, same 95% rule as data_profiling #}
{%- set jstats = {} -%}
{%- if jiaf -%}
    {%- set jcols = [] -%}
    {%- for col in raw_cols if col.is_string() and col.name in profile and col.name not in jiaf['meta'] -%}{%- do jcols.append(col) -%}{%- endfor -%}
    {%- set jaggs = [] -%}
    {%- for col in jcols -%}
        {%- set v = "nullif(btrim(" ~ adapter.quote(col.name) ~ "), '')" -%}
        {%- do jaggs.append("count(" ~ v ~ ") as n_" ~ loop.index0
            ~ ", count(*) filter (where " ~ v ~ " ~ '" ~ num_re ~ "') as num_" ~ loop.index0
            ~ ", count(*) filter (where " ~ v ~ " ~ '" ~ dt_re ~ "') as dt_" ~ loop.index0
            ~ ", count(distinct " ~ v ~ ") as d_" ~ loop.index0) -%}
    {%- endfor -%}
    {%- if jaggs -%}
        {%- set jrow = run_query('select ' ~ (jaggs | join(', ')) ~ ' from ' ~ src ~ scope).rows[0] -%}
        {%- for col in jcols -%}
            {%- set k = loop.index0 -%}
            {%- set n = jrow['n_' ~ k] | int -%}
            {%- set nm = jrow['num_' ~ k] | int -%}
            {%- set dm = jrow['dt_' ~ k] | int -%}
            {%- set inf = 'numeric' if (n > 0 and nm * 100 >= n * 95) else ('datetime' if (n > 0 and dm * 100 >= n * 95) else 'text') -%}
            {%- do jstats.update({col.name: {'inferred_type': inf, 'distinct_count': jrow['d_' ~ k] | int,
                                            'mixed': (nm if inf == 'numeric' else dm if inf == 'datetime' else n) < n}}) -%}
        {%- endfor -%}
    {%- endif -%}
{%- endif -%}

{# Pass 1: classify each raw column; numeric / datetime candidates get a verification check #}
{%- set plan = [] -%}
{%- set aggs = [] -%}
{%- for col in raw_cols -%}
    {%- set p = profile.get(col.name) -%}
    {%- set q = adapter.quote(col.name) -%}
    {%- set i = loop.index0 -%}
    {%- set alias = (jiaf['rename'][col.name] if (jiaf and col.name in jiaf['rename']) else common_column_name(col.name)) | trim -%}
    {%- set j = jstats.get(col.name) -%}
    {%- set it = {'name': col.name, 'alias': alias, 'expr': none, 'reason': none, 'check': none, 'idx': i,
                  'v': "nullif(btrim(" ~ q ~ "), '')",
                  'text': "nullif(btrim(regexp_replace(" ~ q ~ ", '[[:space:]]+', ' ', 'g')), '')"} -%}

    {%- if jiaf and col.name in jiaf['meta'] -%}
        {%- do it.update({'reason': 'ingestion metadata column: not part of JIAF header mapping'}) -%}
    {%- elif p is none -%}
        {%- do it.update({'reason': 'not in latest profiling run'}) -%}
    {%- elif p['is_spatial'] or (col.data_type | lower) in ['user-defined', 'geometry', 'geography'] -%}
        {%- do it.update({'reason': 'spatial column: handled by geospatial staging'}) -%}
    {%- elif p['blocked'] or (col.is_string() and (j['mixed'] if j else p['mixed'])) -%}
        {%- do it.update({'reason': 'unresolved profiling issues: ' ~ (p['issue_list'] or 'mixed values after header-row removal')}) -%}
    {%- elif not col.is_string() -%}
        {%- do it.update({'expr': q}) -%}
    {%- else -%}
        {%- set inferred = j['inferred_type'] if j else p['inferred_type'] -%}
        {%- set dcount = j['distinct_count'] if j else p['distinct_count'] -%}
        {# identifier-like or low-cardinality numerics stay text (preserves codes and leading zeros) #}
        {%- set keep_text = inferred == 'numeric' and (modules.re.search(id_name_re, alias) or (dcount is not none and dcount <= max_categorical)) -%}
        {%- if inferred in ['numeric', 'datetime'] and not keep_text -%}
            {%- do it.update({'check': inferred}) -%}
            {%- set pat = num_re if inferred == 'numeric' else dt_re -%}
            {%- do aggs.append("count(" ~ it['v'] ~ ") as n_" ~ i ~ ", count(*) filter (where " ~ it['v'] ~ " !~ '" ~ pat ~ "') as bad_" ~ i) -%}
            {%- if inferred == 'numeric' -%}
                {%- do aggs.append("count(*) filter (where " ~ it['v'] ~ " ~ '" ~ lead0_re ~ "') as lead0_" ~ i) -%}
            {%- else -%}
                {%- do aggs.append("count(*) filter (where " ~ it['v'] ~ " ~ '" ~ time_re ~ "') as time_" ~ i) -%}
                {# calendar check without casting invalid dates #}
                {%- do aggs.append("count(*) filter (where case when " ~ it['v'] ~ " ~ '" ~ dt_re ~ "' then substr(" ~ it['v'] ~ ", 9, 2)::int > extract(day from (make_date(substr(" ~ it['v'] ~ ", 1, 4)::int, substr(" ~ it['v'] ~ ", 6, 2)::int, 1) + interval '1 month' - interval '1 day')) else false end) as cal_" ~ i) -%}
            {%- endif -%}
        {%- else -%}
            {%- do it.update({'expr': it['text']}) -%}
        {%- endif -%}
    {%- endif -%}
    {%- do plan.append(it) -%}
{%- endfor -%}

{# one scan verifies every conversion candidate #}
{%- set chk = run_query('select ' ~ (aggs | join(', ')) ~ ' from ' ~ src ~ scope).rows[0] if aggs else none -%}

{# Pass 2: decide conversions (never partial), then build selects and audit records #}

{%- set selects = [] -%}
{%- set excluded = [] -%}
{%- set seen = {} -%}
{%- set audit_records = [] -%}

{# 1. conversion decisions (never partial) #}
{%- for it in plan -%}
    {%- set i = it['idx'] -%}
    {%- if it['check'] == 'numeric' -%}
        {%- set n = chk['n_' ~ i] | int -%}
        {%- set bad = chk['bad_' ~ i] | int -%}
        {%- if n == 0 or bad > 0 -%}
            {%- do it.update({'reason': 'unsafe numeric conversion (' ~ bad ~ ' non-conforming values)'}) -%}
        {%- else -%}
            {%- do it.update({'expr': (it['text'] if (chk['lead0_' ~ i] | int) > 0 else it['v'] ~ '::numeric')}) -%}
        {%- endif -%}
    {%- elif it['check'] == 'datetime' -%}
        {%- set n = chk['n_' ~ i] | int -%}
        {%- set bad = (chk['bad_' ~ i] | int) + (chk['cal_' ~ i] | int) -%}
        {%- if n == 0 or bad > 0 -%}
            {%- do it.update({'reason': 'unsafe datetime conversion (' ~ bad ~ ' non-ISO or invalid dates)'}) -%}
        {%- else -%}
            {%- do it.update({'expr': it['v'] ~ ('::date' if (chk['time_' ~ i] | int) == 0 else '::timestamp')}) -%}
        {%- endif -%}
    {%- endif -%}
{%- endfor -%}

{# 2. alias counts, now that every expr is final #}
{%- set alias_counts = {} -%}
{%- for it in plan if it['expr'] is not none -%}
    {%- do alias_counts.update({it['alias']: alias_counts.get(it['alias'], 0) + 1}) -%}
{%- endfor -%}
{%- set collision_n = {'n': 0} -%}

{# 3. selects and audit records #}
{%- for it in plan -%}
    {%- set rec = {'table_name': table_name, 'column_name': it['name'], 'staging_column': none, 'status': 'EXCLUDED',
                   'reason': it['reason'], 'profile_run_id': run_id, 'decision_source': 'jiaf' if jiaf else 'common'} -%}
    {%- if it['expr'] is none -%}
        {%- do excluded.append(it['name'] ~ ' (' ~ it['reason'] ~ ')') -%}
    {%- else -%}
        {%- if alias_counts[it['alias']] > 1 -%}
            {%- do collision_n.update({'n': collision_n['n'] + 1}) -%}
            {%- do it.update({'alias': 'standardized_column_' ~ collision_n['n']}) -%}
        {%- endif -%}
        {%- if it['alias'] in seen -%}
            {{ exceptions.raise_compiler_error("stage_common: output name collision on '" ~ it['alias'] ~ "' in " ~ table_name) }}
        {%- endif -%}
        {%- do seen.update({it['alias']: true}) -%}
        {%- do selects.append(it['expr'] ~ ' as ' ~ adapter.quote(it['alias'])) -%}
        {%- do rec.update({'staging_column': it['alias'], 'status': 'STAGED', 'reason': none}) -%}
    {%- endif -%}
    {%- do audit_records.append(rec) -%}
{%- endfor -%}

{{ return({'run_id': run_id, 'selects': selects, 'excluded': excluded, 'audit_records': audit_records}) }}

{{ return({'run_id': run_id, 'selects': selects, 'excluded': excluded, 'audit_records': audit_records}) }}

{% endmacro %}


{# stage_common(table_name): common staging select for every dataset; JIAF tables add their structural context #}
{% macro stage_common(table_name, source_name='humanitarian_db') %}

{%- if not execute -%}
select 1 as placeholder
{%- else -%}
{%- set plan = (stage_common_jiaf_plan(table_name, source_name, with_audit=false)
                if table_name in jiaf_tables() else stage_common_plan(table_name, source_name)) -%}
{%- if plan['selects'] | length == 0 -%}
    {{ exceptions.raise_compiler_error("stage_common: no columns eligible for common staging in '" ~ table_name ~ "'") }}
{%- endif -%}

-- common staging for {{ table_name }} (profile run {{ plan['run_id'] }})
{%- for e in plan['excluded'] %}
-- excluded: {{ e | replace('\n', ' ') }}
{%- endfor %}

select
    {{ plan['selects'] | join(',\n    ') }},
    '{{ table_name }}'::text as _source_table,
    {{ plan['run_id'] }}::bigint as _profile_run_id
from {{ source(source_name, table_name) }}
{%- if plan.get('where') %}
where {{ plan['where'] }}
{%- endif %}
{%- endif -%}
{% endmacro %}