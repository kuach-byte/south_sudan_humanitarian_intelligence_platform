{{ config(materialized='table') }}

with source_data as (
    select admin2_name, admin2_pcode, population, year::int as year
    from {{ ref('stg_common_south_sudan_county_population_2025_2026') }}
),

deduplicated as (
    select *,
           row_number() over (
               partition by admin2_pcode, year
               order by population desc nulls last
           ) as row_num
    from source_data
)

select admin2_name, admin2_pcode, population, year
from deduplicated
where row_num = 1