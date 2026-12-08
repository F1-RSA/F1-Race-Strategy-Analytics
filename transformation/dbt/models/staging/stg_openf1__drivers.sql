-- Grain: session_key, driver_number. A car number is only unique within a session.
select
    session_key,
    season,
    meeting_key,
    driver_number,
    full_name,
    first_name,
    last_name,
    broadcast_name,
    name_acronym,
    team_name,
    team_colour as team_colour_hex,
    country_code,
    headshot_url
from {{ source('openf1', 'drivers') }}
