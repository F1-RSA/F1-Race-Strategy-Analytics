-- Grain: session_key, driver_number, pit_entry_at (one pit lane entry; not every entry is a tyre
-- change).
--
-- Pit durations: OpenF1 replaced pit_duration by lane_duration (time in the pit lane) and added
-- stop_duration (time stationary).
--   pit_lane_duration_s  lane_duration, and the deprecated pit_duration only where it is missing
--   stop_duration_s      stop_duration only. It is a different measure, so there is no fallback,
--                        and it is often NULL.
select
    session_key,
    season,
    meeting_key,
    driver_number,
    lap_number,
    cast(`date` as timestamp) as pit_entry_at,
    coalesce(lane_duration, pit_duration) as pit_lane_duration_s,
    stop_duration as stop_duration_s
from {{ source('openf1', 'pit') }}
