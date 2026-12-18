{% macro stage_geography(table_name, source_name='humanitarian_db') %}
select *
from {{ source(source_name, table_name) }} as t
where t is not null
{% endmacro %}