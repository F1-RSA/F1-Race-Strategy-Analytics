-- Grain: one row per pit lane entry (session_key, driver_number, pit_entry_at). Not every entry is a
-- tyre change: drive-through penalties and passes behind a safety car are entries too.
--
-- Stint in: the stint that covers the pit lap. If two cover it, the earlier one wins, the same rule
-- as in fct_laps (the pit lap is driven on the old tyres).
--   Exception: in some sessions OpenF1 starts the new stint one lap early (old stint ends on N-1,
--   new one starts on pit lap N). If lap N is not a pit-out lap, the car cannot be on new tyres yet,
--   so the previous stint is the stint in and the covering one the stint out.
-- Stint out: the next stint, if it starts on the pit lap or on the lap after. Otherwise NULL.
-- is_same_tyre_set: same compound and the tyre age simply carries on, so nothing was changed. NULL
-- if one of the two stints or a tyre age is missing.
with pit as (
    select * from {{ ref('stg_openf1__pit') }}
),

stints as (
    select * from {{ ref('stg_openf1__stints') }}
),

laps as (
    select * from {{ ref('stg_openf1__laps') }}
),

with_covering_stint as (
    select
        pit.*,
        s.stint_number as covering_stint_number,
        s.compound as covering_compound,
        s.lap_start as covering_lap_start,
        s.tyre_age_at_start_laps as covering_tyre_age
    from pit
    left join stints as s
        on pit.session_key = s.session_key
        and pit.driver_number = s.driver_number
        and pit.lap_number between s.lap_start and s.lap_end
    qualify row_number() over (
        partition by pit.session_key, pit.driver_number, pit.pit_entry_at
        order by s.stint_number
    ) = 1
),

with_stint_in as (
    select
        c.*,
        if(prev.stint_number is null, c.covering_stint_number, prev.stint_number)
            as stint_number_in,
        if(prev.stint_number is null, c.covering_compound, prev.compound) as compound_in,
        if(prev.stint_number is null, c.covering_lap_start, prev.lap_start) as lap_start_in,
        if(prev.stint_number is null, c.covering_tyre_age, prev.tyre_age_at_start_laps)
            as tyre_age_in
    from with_covering_stint as c
    left join laps as l
        on c.session_key = l.session_key
        and c.driver_number = l.driver_number
        and c.lap_number = l.lap_number
    -- Matches only in the exception above; a missing lap record changes nothing.
    left join stints as prev
        on c.session_key = prev.session_key
        and c.driver_number = prev.driver_number
        and prev.stint_number = c.covering_stint_number - 1
        and prev.lap_end = c.lap_number - 1
        and c.covering_lap_start = c.lap_number
        and l.is_pit_out_lap = false
)

select
    p.session_key,
    p.driver_number,
    p.pit_entry_at,
    p.season,
    p.meeting_key,
    p.lap_number,
    p.pit_lane_duration_s,
    p.stop_duration_s,
    p.stint_number_in,
    n.stint_number as stint_number_out,
    p.compound_in,
    n.compound as compound_out,
    n.compound = p.compound_in
    and n.tyre_age_at_start_laps = p.tyre_age_in + (n.lap_start - p.lap_start_in)
        as is_same_tyre_set
from with_stint_in as p
left join stints as n
    on p.session_key = n.session_key
    and p.driver_number = n.driver_number
    and n.lap_start between p.lap_number and p.lap_number + 1
    and n.stint_number > coalesce(p.stint_number_in, 0)
qualify row_number() over (
    partition by p.session_key, p.driver_number, p.pit_entry_at
    order by n.stint_number
) = 1
