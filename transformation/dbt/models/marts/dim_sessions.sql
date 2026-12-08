-- Grain: one row per session (session_key). In the loaded data these are Races and Sprints.
-- Circuit attributes are in dim_circuits (circuit_key).
select
    session_key,
    season,
    meeting_key,
    circuit_key,
    session_type,
    session_name,
    session_start_at,
    session_end_at,
    gmt_offset,
    is_cancelled
from {{ ref('stg_openf1__sessions') }}
