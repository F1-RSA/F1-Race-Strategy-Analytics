-- An entry in dim_drivers that no lap refers to: a driver who did not start, or driver numbers that
-- do not match between /drivers and /laps. Flagged, not fatal. The other direction (a lap whose
-- driver is not in the dimension) is an error, see the relationship tests.
{{ config(severity='warn') }}

select d.session_key, d.driver_number, d.full_name
from {{ ref('dim_drivers') }} as d
left join (select distinct session_key, driver_number from {{ ref('fct_laps') }}) as l
    on d.session_key = l.session_key
    and d.driver_number = l.driver_number
where l.session_key is null
