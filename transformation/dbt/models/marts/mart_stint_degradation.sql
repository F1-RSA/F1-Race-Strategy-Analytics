-- Grain: one row per stint with enough usable laps (session_key, driver_number, stint_number).
--
-- degradation_s_per_lap is the least-squares slope of the lap time over the tyre age, in seconds per
-- lap of age; positive means the tyre gets slower. BigQuery has no REGR_SLOPE, so it is computed as
-- COVAR_POP / VAR_POP over the same rows (every row has both values).
--
-- Usable lap (as in docs/queries/degradation_per_stint.sql):
--   has_lap_time, not a pit-out lap, not an in-lap (fct_laps.is_in_lap: the pit data has an entry
--   for that driver and lap number), a dry compound, and a known tyre age.
-- Stints with fewer than var('degradation_min_laps') usable laps are left out.
--
-- slow_laps is a HEURISTIC warning, not a filter: it counts the usable laps of the stint that are
-- more than var('degradation_slow_lap_threshold') slower than the median lap of the session (all
-- drivers, every lap with a time). Race control data is not loaded, so safety car, virtual safety
-- car and red flag laps cannot be identified directly. Such laps can dominate a slope; filter on
-- slow_laps = 0 to leave those stints out. Slower laps below the threshold are not counted.
--
-- The slope is not corrected for fuel load (it understates degradation) or for a changing track.
with session_median as (
    select distinct
        session_key,
        percentile_cont(lap_duration_s, 0.5) over (partition by session_key) as median_lap_s
    from {{ ref('fct_laps') }}
    where has_lap_time
),

usable_laps as (
    select
        l.*,
        l.lap_duration_s > (1 + {{ var('degradation_slow_lap_threshold') }}) * m.median_lap_s
            as is_slow_lap
    from {{ ref('fct_laps') }} as l
    inner join session_median as m
        on l.session_key = m.session_key
    where l.has_lap_time
        and not l.is_pit_out_lap
        and not l.is_in_lap
        and l.compound in ('SOFT', 'MEDIUM', 'HARD')
        and l.tyre_age_laps is not null
)

select
    session_key,
    driver_number,
    stint_number,
    season,
    meeting_key,
    circuit_key,
    compound,
    count(*) as laps_used,
    countif(is_slow_lap) as slow_laps,
    min(tyre_age_laps) as first_tyre_age_laps,
    max(tyre_age_laps) as last_tyre_age_laps,
    avg(lap_duration_s) as avg_lap_duration_s,
    safe_divide(
        covar_pop(lap_duration_s, tyre_age_laps),
        var_pop(tyre_age_laps)
    ) as degradation_s_per_lap
from usable_laps
group by session_key, driver_number, stint_number, season, meeting_key, circuit_key, compound
having count(*) >= {{ var('degradation_min_laps') }}
