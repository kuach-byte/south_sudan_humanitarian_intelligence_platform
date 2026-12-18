{% macro standardize_population_group(column_name) %}

    case
        when lower(trim({{ column_name }})) in ('idp', 'internally displaced people')
            then 'idp'
        when lower(trim({{ column_name }})) in ('host community', 'host_community')
            then 'host_community'
        when lower(trim({{ column_name }})) = 'returnee'
            then 'returnee'
        when lower(trim({{ column_name }})) = 'refugee'
            then 'refugee'
        when lower(trim({{ column_name }})) = 'residents'
            then 'residents'
        else lower(trim({{ column_name }}))
    end

{% endmacro %}