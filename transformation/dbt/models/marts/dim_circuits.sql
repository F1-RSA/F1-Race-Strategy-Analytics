-- Grain: one row per circuit (circuit_key).
--
-- OpenF1 has no circuit endpoint in the raw zone; the circuit fields come with every session. A
-- circuit appears in several sessions, whose labels could differ (renaming, new spelling). The row
-- of the latest session wins, so the dimension shows the current name; session_key breaks a tie so
-- that every rebuild picks the same row.
select
    circuit_key,
    circuit_short_name as circuit_name,
    location,
    country_key,
    country_code,
    country_name
from {{ ref('stg_openf1__sessions') }}
qualify row_number() over (
    partition by circuit_key
    order by session_start_at desc, session_key desc
) = 1
