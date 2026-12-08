-- Grain: session_key, driver_number, stint_number.
-- compound stays as the API sends it (including UNKNOWN). lap_start and lap_end can be NULL.
select
    session_key,
    season,
    meeting_key,
    driver_number,
    stint_number,
    lap_start,
    lap_end,
    compound,
    tyre_age_at_start as tyre_age_at_start_laps
from {{ source('openf1', 'stints') }}
