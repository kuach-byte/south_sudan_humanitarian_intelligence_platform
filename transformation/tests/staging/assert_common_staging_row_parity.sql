{% set tables = ['jiaf_south_sudan_2026', 'jiaf_south_sudan_2025', 'ssd_admin1', 'ssd_admin2',
                 'ssd_admin3', 'ssd_adminpoints', 'ssd_adminlines', 'fts_incoming_funding',
                 'fts_internal_funding', 'fts_outgoing_funding', 'fts_requirements_funding'] %}
select * from (
{% for t in tables %}
select '{{ t }}' as dataset,
       {# JIAF raw tables carry one embedded header row that staging removes #}
       (select count(*) from {{ source('humanitarian_db', t) }}) - {{ 1 if t in jiaf_tables() else 0 }} as raw_rows,
       (select count(*) from {{ ref('stg_common_' ~ t) }}) as staged_rows
{% if not loop.last %}union all{% endif %}
{% endfor %}
) x
where raw_rows <> staged_rows
