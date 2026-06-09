{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['pickup_location_id', 'pickup_date'],
        tags=['daily'],
    )
}}

-- Daily zone performance: grain is (pickup_location_id, pickup_date). This is the
-- daily-partitionable form of zone analytics -- roll up across pickup_date to get
-- lifetime-per-zone numbers when needed.

with trips as (

    select * from {{ ref('int_trips_enriched') }}

    where {{ daily_partition_filter('pickup_datetime') }}

),

zone_stats as (

    select
        pickup_location_id,
        cast(date_trunc('day', pickup_datetime) as date) as pickup_date,
        pickup_borough,
        pickup_zone,
        pickup_service_zone,

        -- volume
        count(*)                        as total_trips,

        -- revenue
        sum(total_amount)               as total_revenue,
        avg(fare_amount)                as avg_fare,
        sum(fare_amount)                as total_fare_revenue,

        -- tip
        avg(tip_amount)                 as avg_tip_amount,
        avg(
            tip_amount / nullif(fare_amount, 0)
        )                               as avg_tip_percentage,

        -- distance
        avg(trip_distance)              as avg_trip_distance,
        sum(trip_distance)              as total_miles,

        -- duration
        avg(trip_duration_minutes)      as avg_trip_duration_minutes,

        -- efficiency
        avg(cost_per_mile)              as avg_cost_per_mile,
        avg(cost_per_minute)            as avg_cost_per_minute,

        -- passenger
        avg(passenger_count)            as avg_passenger_count,

        -- time bounds
        min(pickup_datetime)            as first_trip_at,
        max(pickup_datetime)            as last_trip_at

    from trips
    where pickup_location_id is not null
    group by
        pickup_location_id,
        cast(date_trunc('day', pickup_datetime) as date),
        pickup_borough,
        pickup_zone,
        pickup_service_zone

)

select * from zone_stats
