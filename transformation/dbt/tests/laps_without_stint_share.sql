-- A few laps without a stint are a known gap of OpenF1 (47 of 29052 in 2024, F4) and only warn
-- (schema.yml). More than 1 % of a season means the stint join or the source is broken.
select
    season,
    countif(stint_number is null) as laps_without_stint,
    count(*) as laps
from {{ ref('fct_laps') }}
group by season
having countif(stint_number is null) > 0.01 * count(*)
