{{ config(materialized='view') }}

with latest as (
    select mode, max(feed_ts) as feed_ts
    from {{ source('transit', 'silver_stop_delays') }}
    group by mode
),

upcoming as (
    select s.*,
           row_number() over (partition by s.mode, s.trip_id order by s.stop_sequence) as rn
    from {{ source('transit', 'silver_stop_delays') }} s
    join latest l
      on s.mode = l.mode and s.feed_ts = l.feed_ts
    where s.stop_status = 'SCHEDULED'
      and s.arrival_ts >= s.feed_ts
)

select
    u.mode,
    coalesce(r.route_short_name, split(u.route_id, '_')[1]) as route,
    r.route_long_name,
    u.trip_id,
    u.stop_id as next_stop_id,
    u.arrival_ts as next_arrival,
    u.delay_min,
    u.feed_ts as as_of
from upcoming u
left join {{ source('transit', 'dim_routes') }} r
  on u.mode = r.mode and u.route_id = r.route_id
where u.rn = 1