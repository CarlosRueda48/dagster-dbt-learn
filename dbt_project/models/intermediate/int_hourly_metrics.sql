{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['pickup_hour', 'pickup_location_id'],
        tags=['daily'],
    )
}}

with trips as (

    select * from {{ ref('int_trips_enriched') }}

    where {{ daily_partition_filter('pickup_datetime') }}

),

hourly as (

    select
        date_trunc('hour', pickup_datetime)  as pickup_hour,
        pickup_location_id,
        pickup_borough,
        pickup_zone,

        -- volume
        count(*)                             as trip_count,

        -- fare metrics
        avg(fare_amount)                     as avg_fare,
        sum(total_amount)                    as total_revenue,

        -- distance metrics
        avg(trip_distance)                   as avg_distance,

        -- duration metrics
        avg(trip_duration_minutes)           as avg_duration_minutes,

        -- tip metrics
        avg(tip_amount)                      as avg_tip_amount,
        avg(
            tip_amount / nullif(fare_amount, 0)
        )                                    as avg_tip_percentage

    from trips
    group by
        date_trunc('hour', pickup_datetime),
        pickup_location_id,
        pickup_borough,
        pickup_zone

)

select * from hourly
