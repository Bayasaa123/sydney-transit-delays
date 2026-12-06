{{ config(materialized = 'table') }} 
with 
  stops as (
    select 
      * 
    from 
      {{ source('transit', 'silver_stop_delays') }} 
    where 
      stop_status = 'SCHEDULED'
  ), 
  final as (
    SELECT 
      service_date, 
      route_id, 
      count(*) as stops_observed, 
      SUM(
        CASE WHEN delay_sec between -60 
        AND 300 then 1 else 0 end
      ) as on_time_stops, 
      ROUND(
        100.0 * SUM(
          CASE WHEN delay_sec between -60 
          and 300 then 1 else 0 end
        ) / count(*), 
        1
      ) as on_time_pct, 
      ROUND(
        AVG(delay_min), 
        2
      ) as avg_delay_min 
    from 
      stops 
    GROUP BY 
      service_date, 
      route_id
  ) 
select 
  * 
from 
  final
