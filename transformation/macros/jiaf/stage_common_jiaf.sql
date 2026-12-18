{#
  JIAF context for stage_common_plan(); only tables in jiaf_tables() use it.
  stage_common_jiaf_plan validates the structure (exactly one embedded header row; every header
  maps to jiaf_source_mapping() for the table's year, and every mapping entry for that year is
  present), then passes {filter, rename, meta} into ONE stage_common_plan call, which makes all
  cleaning / conversion / exclusion / audit decisions.
  with_audit=true (stage_common_audit) also runs the baseline plan without the JIAF context, only
  to label each column retained / recovered / excluded by JIAF / remains excluded.
#}

{% macro jiaf_tables() -%}
    {{- return(['jiaf_south_sudan_2025', 'jiaf_south_sudan_2026']) -}}
{%- endmacro %}


{% macro stage_common_jiaf_plan(table_name, source_name='humanitarian_db', with_audit=true) %}

{%- if not execute -%}
    {{ return({'run_id': none, 'selects': [], 'excluded': [], 'audit_records': [], 'where': none}) }}
{%- endif -%}

{%- set src = source(source_name, table_name) -%}
{%- set year = table_name[-4:] -%}
{%- set meta_candidates = ['_row_id', 'row_id', '_row_number', 'row_number', '_row_num', '_source_row',
                           '_source_row_number', '_ingested_at', '_loaded_at', '_load_id', '_batch_id',
                           '_source_file', '_source_path'] -%}

{# ingestion metadata columns vs. columns carrying JIAF headers #}
{%- set meta = [] -%}
{%- set mapped = [] -%}
{%- for c in adapter.get_columns_in_relation(src) -%}
    {%- if (c.name | lower) in meta_candidates -%}{%- do meta.append(c.name) -%}{%- else -%}{%- do mapped.append(c) -%}{%- endif -%}
{%- endfor -%}

{# this year's mapping: normalised source header -> standardised snake_case name #}
{%- set by_source = {} -%}
{%- for std_name, years in jiaf_source_mapping().items() if years.get(year) is not none -%}
    {%- set key = common_column_name(years[year]) | trim -%}
    {%- do by_source.update({key: std_name}) -%}
{%- endfor -%}

{# the embedded header row: exactly one row whose 2nd column reads 'Admin 1 P-Code' #}
{%- set header_pred = "coalesce(btrim(" ~ adapter.quote('unnamed_2') ~ ") = 'Admin 1 P-Code', false)" -%}
{%- set hsel = [] -%}
{%- for c in mapped -%}
    {%- do hsel.append("btrim(regexp_replace(" ~ adapter.quote(c.name) ~ ", '[[:space:]]+', ' ', 'g')) as h_" ~ loop.index0) -%}
{%- endfor -%}
{%- set hrows = run_query('select ' ~ (hsel | join(', ')) ~ ' from ' ~ src ~ ' where ' ~ header_pred).rows -%}
{%- if hrows | length != 1 -%}
    {{ exceptions.raise_compiler_error(
        "stage_common_jiaf: " ~ table_name ~ " has " ~ (hrows | length) ~ " header rows (unnamed_2 = 'Admin 1 P-Code'); exactly 1 required"
    ) }}
{%- endif -%}

{%- set rename = {} -%}
{%- for c in mapped -%}
    {%- set hv = hrows[0]['h_' ~ loop.index0] -%}
    {%- set alias = by_source.get(common_column_name(hv) | trim) -%}
    {%- if alias is none -%}
        {{ exceptions.raise_compiler_error(
            "stage_common_jiaf: header '" ~ hv ~ "' of " ~ table_name ~ " has no entry in jiaf_source_mapping() for " ~ year
        ) }}
    {%- endif -%}
    {%- do rename.update({c.name: alias}) -%}
{%- endfor -%}
{%- if (mapped | length) != (by_source | length) or (rename.values() | unique | list | length) != (by_source | length) -%}
    {{ exceptions.raise_compiler_error(
        "stage_common_jiaf: " ~ table_name ~ " has " ~ (mapped | length) ~ " header columns; the mapping for "
        ~ year ~ " has " ~ (by_source | length) ~ " distinct sources"
    ) }}
{%- endif -%}

{%- set data_filter = 'not (' ~ header_pred ~ ')' -%}
{%- set jp = stage_common_plan(table_name, source_name, {'filter': data_filter, 'rename': rename, 'meta': meta}) -%}

{%- if with_audit -%}
    {# baseline without the JIAF context, only to classify retained / recovered #}
    {%- set common = {} -%}
    {%- for r in stage_common_plan(table_name, source_name)['audit_records'] -%}
        {%- do common.update({r['column_name']: r}) -%}
    {%- endfor -%}
    {%- for r in jp['audit_records'] -%}
        {%- set c = common.get(r['column_name']) -%}
        {%- set c_staged = (c is not none and c['status'] == 'STAGED') -%}
        {%- if r['status'] == 'STAGED' -%}
            {%- set why = 'retained: staged by common staging with and without the JIAF context' if c_staged else
                'recovered: excluded by common staging without the JIAF context (' ~ (c['reason'] if c is not none else 'n/a')
                ~ '); staged once the header row is excluded' -%}
        {%- else -%}
            {%- set why = ('excluded by JIAF: ' if c_staged else 'remains excluded: ') ~ r['reason'] -%}
        {%- endif -%}
        {%- do r.update({'reason': why}) -%}
    {%- endfor -%}
{%- endif -%}

{{ return({
    'run_id': jp['run_id'],
    'selects': jp['selects'],
    'excluded': jp['excluded'],
    'audit_records': jp['audit_records'] if with_audit else [],
    'where': data_filter
}) }}

{% endmacro %}