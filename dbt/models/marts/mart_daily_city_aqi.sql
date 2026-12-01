with fct as (
    select *
    from {{ ref('fct_air_quality_hourly') }}
),
cities as (
    select *
    from {{ ref('dim_city') }}
)

select
    f.city_id,
    c.city_name,
    f.observed_date_ist,
    avg(f.pm2_5) as avg_pm2_5,
    max(f.pm2_5) as max_pm2_5,
    avg(f.us_aqi) as avg_us_aqi,
    max(f.us_aqi) as max_us_aqi,
    count(*) filter (where f.us_aqi > 100) as hours_above_100
from fct f
join cities c
    on f.city_id = c.city_id
group by
    f.city_id,
    c.city_name,
    f.observed_date_ist
