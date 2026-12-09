-- Physical design (F5): partitioned by season, because the analysis compares within a season and
-- every season added makes a season filter skip more. Clustered by session_key and driver_number,
-- the usual filters and join keys. One season is only a few MB, so the gain is small today.
{{ config(
    partition_by={
        "field": "season",
        "data_type": "int64",
        "range": {"start": 2023, "end": 2040, "interval": 1}
    },
    cluster_by=["session_key", "driver_number"]
) }}

-- Grain: one row per lap of a driver (session_key, driver_number, lap_number), exactly the rows of
-- the raw laps. /laps has no compound, so each lap is looked up in the stints by lap range.
--
-- Port of core.laps_enriched (ingestion/f1_ingest/sql/laps_enriched.sql):
--   * A lap that several stints cover belongs to the EARLIEST stint: it is the in-lap, driven on the
--     old tyres.
--   * A lap that no stint covers keeps NULL compound, stint_number and tyre_age_laps.
--
-- Deviation from core.laps_enriched, the in-lap rule: a lap with a pit entry takes the stint of the
-- previous lap. OpenF1 can start the new stint on the in-lap itself (old stint ends on N-1, new one
-- starts on N; observed on 2026-12-08), so there is no overlap for the first rule to resolve and the
-- in-lap would get the new tyres. Not applied
--   * if the lap is a pit-out lap: it began in the pit lane, so its own stint is the right one;
--   * if no stint covers the previous lap (including lap 1).
-- is_stint_corrected marks the laps where this gives another stint than the overlap rule alone.
with laps as (
    select * from {{ ref('stg_openf1__laps') }}
),

stints as (
    select * from {{ ref('stg_openf1__stints') }}
),

-- One row per lap with a pit entry, however many entries it has.
in_laps as (
    select distinct session_key, driver_number, lap_number
    from {{ ref('stg_openf1__pit') }}
),

own_stint as (
    select
        l.session_key,
        l.driver_number,
        l.lap_number,
        s.stint_number,
        s.compound,
        s.lap_start,
        s.tyre_age_at_start_laps
    from laps as l
    left join stints as s
        on l.session_key = s.session_key
        and l.driver_number = s.driver_number
        and l.lap_number between s.lap_start and s.lap_end
    qualify row_number() over (
        partition by l.session_key, l.driver_number, l.lap_number
        order by s.stint_number
    ) = 1
),

previous_lap_stint as (
    select
        i.session_key,
        i.driver_number,
        i.lap_number,
        s.stint_number,
        s.compound,
        s.lap_start,
        s.tyre_age_at_start_laps
    from in_laps as i
    inner join stints as s
        on i.session_key = s.session_key
        and i.driver_number = s.driver_number
        and i.lap_number - 1 between s.lap_start and s.lap_end
    qualify row_number() over (
        partition by i.session_key, i.driver_number, i.lap_number
        order by s.stint_number
    ) = 1
),

assigned as (
    select
        l.*,
        i.session_key is not null as is_in_lap,
        p.stint_number is not null and not coalesce(l.is_pit_out_lap, false)
            as takes_previous,
        o.stint_number as own_stint_number,
        o.compound as own_compound,
        o.lap_start as own_lap_start,
        o.tyre_age_at_start_laps as own_tyre_age,
        p.stint_number as previous_stint_number,
        p.compound as previous_compound,
        p.lap_start as previous_lap_start,
        p.tyre_age_at_start_laps as previous_tyre_age
    from laps as l
    inner join own_stint as o
        on l.session_key = o.session_key
        and l.driver_number = o.driver_number
        and l.lap_number = o.lap_number
    left join in_laps as i
        on l.session_key = i.session_key
        and l.driver_number = i.driver_number
        and l.lap_number = i.lap_number
    left join previous_lap_stint as p
        on l.session_key = p.session_key
        and l.driver_number = p.driver_number
        and l.lap_number = p.lap_number
)

select
    a.session_key,
    a.driver_number,
    a.lap_number,
    a.season,
    a.meeting_key,
    -- Copied from the session so that laps can be compared by circuit without a join.
    d.circuit_key,
    a.lap_started_at,
    a.lap_duration_s,
    a.lap_duration_s is not null as has_lap_time,
    a.is_pit_out_lap,
    a.is_in_lap,
    if(a.takes_previous, a.previous_stint_number, a.own_stint_number) as stint_number,
    if(a.takes_previous, a.previous_compound, a.own_compound) as compound,
    if(
        a.takes_previous,
        a.previous_tyre_age + (a.lap_number - a.previous_lap_start),
        a.own_tyre_age + (a.lap_number - a.own_lap_start)
    ) as tyre_age_laps,
    a.takes_previous and a.previous_stint_number is distinct from a.own_stint_number
        as is_stint_corrected
from assigned as a
left join {{ ref('dim_sessions') }} as d
    on a.session_key = d.session_key
