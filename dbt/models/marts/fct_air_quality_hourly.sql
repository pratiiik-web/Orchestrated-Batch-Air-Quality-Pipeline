with stg as (
    select *
    from {{ ref('stg_air_quality_hourly') }}
)

select
    city_id,
    observed_at_utc,
    (observed_at_utc AT TIME ZONE 'Asia/Kolkata')::date as observed_date_ist,
    extract(hour from (observed_at_utc AT TIME ZONE 'Asia/Kolkata'))::int as hour_of_day_ist,
    extract(isodow from (observed_at_utc AT TIME ZONE 'Asia/Kolkata')) in (6, 7) as is_weekend,
    pm10,
    pm2_5,
    carbon_monoxide,
    nitrogen_dioxide,
    sulphur_dioxide,
    ozone,
    us_aqi,
    case
        when us_aqi is null then null
        when us_aqi <= 50 then 'Good'
        when us_aqi <= 100 then 'Moderate'
        when us_aqi <= 150 then 'Unhealthy for Sensitive Groups'
        when us_aqi <= 200 then 'Unhealthy'
        when us_aqi <= 300 then 'Very Unhealthy'
        else 'Hazardous'
    end as aqi_category
from stg
