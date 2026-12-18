select
    table_name,
    column_name,
    staging_column,
    status,
    decision_source,
    reason,
    profile_run_id
from {{ ref('stage_common_audit') }}
order by
    table_name,
    decision_source,
    status,
    column_name
