-- Ignore each city's first and last observed_date_ist because data is loaded in UTC days,
-- so the boundary IST dates are naturally partial (05:30 IST start / 05:29 IST end).
with daily_counts as (
    select
        city_id,
        observed_date_ist,
        count(*) as hour_count,
        min(observed_date_ist) over (partition by city_id) as min_date,
        max(observed_date_ist) over (partition by city_id) as max_date
    from {{ ref('fct_air_quality_hourly') }}
    group by city_id, observed_date_ist
)

select
    city_id,
    observed_date_ist,
    hour_count
from daily_counts
where observed_date_ist > min_date
  and observed_date_ist < max_date
  and hour_count < 24
