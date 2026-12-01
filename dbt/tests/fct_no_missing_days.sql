select
    city_id,
    count(distinct observed_date_ist) as distinct_days,
    (max(observed_date_ist) - min(observed_date_ist) + 1) as expected_days
from {{ ref('fct_air_quality_hourly') }}
group by city_id
having count(distinct observed_date_ist) != (max(observed_date_ist) - min(observed_date_ist) + 1)
