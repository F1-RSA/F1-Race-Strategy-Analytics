-- Grain: one row per tyre stint of a driver (session_key, driver_number, stint_number).
--
-- A stint is what OpenF1 calls one: it can also start after a pit lane pass without a tyre change
-- (fct_pit_stops.is_same_tyre_set). Neighbouring stints often share the lap of the stop, so
-- stint_length_laps summed over stints can exceed the laps driven; fct_laps counts each lap once.
select
    session_key,
    driver_number,
    stint_number,
    season,
    meeting_key,
    compound,
    lap_start,
    lap_end,
    lap_end - lap_start + 1 as stint_length_laps,
    tyre_age_at_start_laps
from {{ ref('stg_openf1__stints') }}
