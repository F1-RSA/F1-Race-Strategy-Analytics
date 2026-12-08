-- Grain: one row per driver in a session (session_key, driver_number).
--
-- Not one row per driver_number: car numbers are reused across seasons and the team of a driver can
-- change between sessions. The facts join on both columns and get the team of that session.
-- To follow one person across sessions, group by full_name; OpenF1 sends no stable driver id.
select
    session_key,
    driver_number,
    season,
    full_name,
    first_name,
    last_name,
    broadcast_name,
    name_acronym,
    team_name,
    team_colour_hex,
    country_code,
    headshot_url
from {{ ref('stg_openf1__drivers') }}
