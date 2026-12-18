-- Grain: one row per source funding record per funding type.
-- Do NOT sum amount_usd across funding types: they can describe overlapping money.
-- The '#' filter removes only the HXL tag row found in HDX CSV exports.
with unioned as (

    select
        'fts_incoming_funding' as funding_type,
        id, refcode, date, budgetyear, decisiondate, firstreporteddate, createdat, updatedat,
        amountusd, originalamount::text as originalamount, originalcurrency::text as originalcurrency,
        exchangerate::text as exchangerate,
        contributiontype, flowtype, method, status, boundary, onboundary, description,
        srcorganization, srcorganizationtypes, null::text as srclocations,
        destorganization, destorganizationtypes, destlocations, destglobalclusters,
        destplan::text as destplan, destplancode::text as destplancode, destplanid::text as destplanid
    from {{ ref('stg_common_fts_incoming_funding') }}

    union all

    select
        'fts_outgoing_funding',
        id, refcode, date, budgetyear, decisiondate, firstreporteddate, createdat, updatedat,
        amountusd::numeric, null::text, null::text, null::text,
        contributiontype, flowtype, method, status, boundary, onboundary, description,
        srcorganization, srcorganizationtypes, srclocations::text,
        destorganization, destorganizationtypes, destlocations, destglobalclusters,
        null::text, null::text, null::text
    from {{ ref('stg_common_fts_outgoing_funding') }}

    union all

    select
        'fts_internal_funding',
        id, refcode, date, budgetyear, decisiondate, firstreporteddate, createdat, updatedat,
        amountusd::numeric, null::text, null::text, null::text,
        contributiontype, flowtype, method, status, boundary, onboundary, description,
        srcorganization, srcorganizationtypes, srclocations::text,
        destorganization, destorganizationtypes, destlocations, destglobalclusters,
        destplan::text, destplancode::text, destplanid::text
    from {{ ref('stg_common_fts_internal_funding') }}

)

select
    f.funding_type_id,
    u.id::text                                          as source_record_id,
    u.funding_type                                      as source_relation,
    u.refcode::text                                     as ref_code,
    nullif(btrim(u.date::text), '')::date               as funding_date,
    nullif(btrim(u.decisiondate::text), '')::date       as decision_date,
    nullif(btrim(u.firstreporteddate::text), '')::date  as first_reported_date,
    nullif(btrim(u.createdat::text), '')::timestamptz   as source_created_at,
    nullif(btrim(u.updatedat::text), '')::timestamptz   as source_updated_at,
    u.budgetyear::text                                  as budget_year,
    nullif(btrim(u.amountusd::text), '')::numeric       as amount_usd,
    nullif(btrim(u.originalamount), '')::numeric        as original_amount,
    u.originalcurrency                                  as original_currency,
    nullif(btrim(u.exchangerate), '')::numeric          as exchange_rate,
    u.contributiontype::text                            as contribution_type,
    u.flowtype::text                                    as flow_type,
    u.method::text                                      as method,
    u.status::text                                      as status,
    u.boundary::text                                    as boundary,
    u.onboundary::text                                  as on_boundary,
    u.description::text                                 as description,
    u.srcorganization::text                             as src_organization,
    u.srcorganizationtypes::text                        as src_organization_types,
    u.srclocations                                      as src_locations,
    u.destorganization::text                            as dest_organization,
    u.destorganizationtypes::text                       as dest_organization_types,
    u.destlocations::text                               as dest_locations,
    u.destglobalclusters::text                          as dest_global_clusters,
    u.destplan                                          as dest_plan,
    u.destplancode                                      as dest_plan_code,
    u.destplanid                                        as dest_plan_id
from unioned u
left join {{ ref('dim_funding') }} f on f.funding_name = u.funding_type
where coalesce(u.id::text, '') not like '#%'
