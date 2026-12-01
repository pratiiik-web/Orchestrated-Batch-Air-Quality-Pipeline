select *
from {{ ref('fct_air_quality_hourly') }}
where (pm2_5 is not null and (pm2_5 < 0 or pm2_5 > 1000))
   or (pm10 is not null and (pm10 < 0 or pm10 > 1000))
   or (us_aqi is not null and (us_aqi < 0 or us_aqi > 500))
