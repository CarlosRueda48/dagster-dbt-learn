{{
    config(materialized='view')
}}

-- Lambda architecture merged view.
-- Combines the batch layer (mart_daily_summary) with the speed layer
-- (speed_recent_trips). The speed layer fills in dates that are more recent
-- than the latest date already committed in the batch layer, so consumers
-- always see a complete, unified picture without double-counting.

with batch as (

    select
        pickup_date,
        total_trips,
        total_revenue,
        avg_fare,
        avg_tip_percentage,
        avg_trip_distance,
        avg_trip_duration_minutes,
        'batch' as data_layer
    from {{ ref('mart_daily_summary') }}

),

max_batch_date as (

    select coalesce(max(pickup_date), cast('1970-01-01' as date)) as max_date
    from batch

),

speed as (

    select
        cast(date_trunc('day', pickup_datetime) as date) as pickup_date,
        count(*)                                          as total_trips,
        sum(total_amount)                                 as total_revenue,
        avg(fare_amount)                                  as avg_fare,
        avg(tip_amount / nullif(fare_amount, 0))          as avg_tip_percentage,
        avg(trip_distance)                                as avg_trip_distance,
        avg(
            date_diff('minute', pickup_datetime, dropoff_datetime)
        )                                                 as avg_trip_duration_minutes,
        'speed'                                           as data_layer
    from {{ ref('speed_recent_trips') }}
    group by
        cast(date_trunc('day', pickup_datetime) as date)

),

-- Only keep speed rows for dates not yet present in the batch layer
speed_incremental as (

    select s.*
    from speed as s
    cross join max_batch_date as m
    where s.pickup_date > m.max_date

),

merged as (

    select * from batch
    union all
    select * from speed_incremental

)

select * from merged
order by pickup_date
