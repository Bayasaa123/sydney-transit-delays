{{ config(materialized='table') }}

select
    service_date,
    mode,
    route_id,
    count(*) as stops_observed,
    sum(case when delay_sec between -60 and 300 then 1 else 0 end) as on_time_stops,
    round(100.0 * sum(case when delay_sec between -60 and 300 then 1 else 0 end) / count(*), 1) as on_time_pct,
    round(avg(delay_min), 2) as avg_delay_min
from {{ source('transit', 'silver_stop_delays') }}
where stop_status = 'SCHEDULED'
group by service_date, mode, route_id