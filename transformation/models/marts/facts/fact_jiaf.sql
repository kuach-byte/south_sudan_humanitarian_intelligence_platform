{{
    config(
        materialized='table'
    )
}}

with jiaf_2025 as (

    select
        adm2_pcode,
        population_group,

        pin_cccm,
        pin_education,
        pin_nutrition,
        pin_food_security,
        pin_health,
        pin_overarching_protection,
        pin_shelter,
        pin_wash,

        final_pin,
        2025 as year

    from {{ ref('int_jiaf_2025') }}

),

jiaf_2026 as (

    select
        adm2_pcode,
        population_group,

        pin_cccm,
        pin_education,
        pin_nutrition,
        pin_food_security,
        pin_health,
        pin_overarching_protection,
        pin_shelter,
        pin_wash,

        final_pin,
        2026 as year

    from {{ ref('int_jiaf_2026') }}

)

select * from jiaf_2025

union all

select * from jiaf_2026