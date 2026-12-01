select
    city_id,
    observed_at as observed_at_utc,
    pm10,
    pm2_5,
    carbon_monoxide,
    nitrogen_dioxide,
    sulphur_dioxide,
    ozone,
    us_aqi,
    loaded_at,
    run_id
from {{ source('raw', 'air_quality_hourly') }}
