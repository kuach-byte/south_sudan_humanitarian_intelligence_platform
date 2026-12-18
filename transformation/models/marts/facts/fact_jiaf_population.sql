with jiaf_2025 as (
    select adm2_pcode, population_group,
           affected_population,
           null::numeric as affected_population_projection,
           2025 as year
    from {{ ref('int_jiaf_2025') }}
),

jiaf_2026 as (
    select adm2_pcode, population_group,
           null::numeric as affected_population,
           affected_population_projection,
           2026 as year
    from {{ ref('int_jiaf_2026') }}
)

select * from jiaf_2025
union all
select * from jiaf_2026