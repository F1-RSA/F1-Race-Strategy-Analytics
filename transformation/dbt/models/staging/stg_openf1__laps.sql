-- Grain: session_key, driver_number, lap_number.
-- lap_duration_s is NULL for laps the API has no time for.
select
    session_key,
    season,
    meeting_key,
    driver_number,
    lap_number,
    cast(date_start as timestamp) as lap_started_at,
    lap_duration as lap_duration_s,
    duration_sector_1 as sector_1_duration_s,
    duration_sector_2 as sector_2_duration_s,
    duration_sector_3 as sector_3_duration_s,
    i1_speed as i1_speed_kmh,
    i2_speed as i2_speed_kmh,
    st_speed as speed_trap_kmh,
    is_pit_out_lap
from {{ source('openf1', 'laps') }}
