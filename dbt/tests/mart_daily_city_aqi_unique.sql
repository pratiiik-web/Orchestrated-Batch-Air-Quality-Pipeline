select
    city_id,
    observed_date_ist,
    count(*) as row_count
from {{ ref('mart_daily_city_aqi') }}
group by city_id, observed_date_ist
having count(*) > 1
