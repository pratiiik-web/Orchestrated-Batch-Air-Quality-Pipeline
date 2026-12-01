-- Deliberate failure gate for Stage 5 / failure demo.
-- References fct_air_quality_hourly so dbt build skips downstream mart_daily_city_aqi on failure.
select city_id
from {{ ref('fct_air_quality_hourly') }}
where '{{ env_var("DBT_BREAK_TEST", "no") }}' = 'yes'
limit 1
