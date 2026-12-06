
select * from {{ ref('gold_route_ontime') }}
where on_time_pct < 0
or on_time_pct > 100