-- Grain: session_key.
-- The API sends timestamps as ISO 8601 strings with an offset. CAST (not SAFE_CAST) on purpose: an
-- unexpected format fails the query instead of turning into NULL.
-- The API field "year" is dropped: it equals season, which comes from the object path.
select
    session_key,
    season,
    meeting_key,
    session_type,
    session_name,
    cast(date_start as timestamp) as session_start_at,
    cast(date_end as timestamp) as session_end_at,
    gmt_offset,
    is_cancelled,
    circuit_key,
    circuit_short_name,
    location,
    country_key,
    country_code,
    country_name
from {{ source('openf1', 'sessions') }}
