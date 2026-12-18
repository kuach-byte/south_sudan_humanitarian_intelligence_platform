-- Grain: one row per country, requirement (plan) name and year.
-- Reads raw because common staging does not expose "requirements" or "id".
-- "funding" is money reported against the requirement, not the requirement itself.
select
    nullif(btrim("countryCode"::text), '')                    as country_code,
    nullif(btrim("id"::text), '')::numeric::bigint            as plan_id,
    nullif(btrim("name"::text), '')                           as requirement_name,
    nullif(btrim("year"::text), '')::numeric::integer         as requirement_year,
    nullif(btrim("requirements"::text), '')::numeric          as funding_required_usd,
    nullif(btrim("funding"::text), '')::numeric               as funding_received_usd
from {{ source('humanitarian_db', 'fts_requirements_funding') }}
where coalesce("countryCode"::text, '') not like '#%'
