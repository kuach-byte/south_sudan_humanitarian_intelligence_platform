
select
    row_number() over (
        order by funding_type collate "C"
    )::integer as funding_type_id,
    funding_type as funding_name
from (
    values
        ('fts_incoming_funding'),
        ('fts_outgoing_funding'),
        ('fts_internal_funding')
) as s(funding_type)
