-- A session in the dimension with no lap at all: cancelled, or a load that has not finished
-- (the external tables do not read the F2 markers). Flagged, not fatal.
{{ config(severity='warn') }}

select s.session_key, s.season
from {{ ref('dim_sessions') }} as s
left join (select distinct session_key from {{ ref('fct_laps') }}) as l
    on s.session_key = l.session_key
where l.session_key is null
