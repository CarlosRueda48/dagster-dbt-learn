{{
    config(
        materialized='incremental',
        unique_key='pickup_date',
        incremental_strategy='delete+insert'
    )
}}

with trips as (

    select * from {{ ref('int_trips_enriched') }}

    {% if is_incremental() %}
    -- On incremental runs, only process new or updated dates
    where date_trunc('day', pickup_datetime) > (
        select max(pickup_date) from {{ this }}
    )
    {% endif %}

),

daily as (

    select
        cast(date_trunc('day', pickup_datetime) as date) as pickup_date,

        -- volume
        count(*)                                          as total_trips,

        -- revenue
        sum(total_amount)                                 as total_revenue,
        avg(fare_amount)                                  as avg_fare,

        -- tip
        avg(
            tip_amount / nullif(fare_amount, 0)
        )                                                 as avg_tip_percentage,

        -- distance
        avg(trip_distance)                                as avg_trip_distance,

        -- duration
        avg(trip_duration_minutes)                        as avg_trip_duration_minutes,

        -- passenger
        avg(passenger_count)                              as avg_passenger_count,

        -- extras
        sum(tip_amount)                                   as total_tips,
        sum(tolls_amount)                                 as total_tolls

    from trips
    group by
        cast(date_trunc('day', pickup_datetime) as date)

)

select * from daily
