select
    city_id,
    observed_at_utc,
    count(*) as row_count
from {{ ref('fct_air_quality_hourly') }}
group by city_id, observed_at_utc
having count(*) > 1
