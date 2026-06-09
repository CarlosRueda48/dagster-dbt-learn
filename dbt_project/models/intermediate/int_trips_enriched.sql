{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='trip_id',
        tags=['daily'],
    )
}}

with trips as (

    select * from {{ ref('stg_taxi_trips') }}

    where {{ daily_partition_filter('pickup_datetime') }}

),

zones as (

    select * from {{ ref('stg_taxi_zones') }}

),

enriched as (

    select
        -- trip identifiers
        t.trip_id,
        t.vendor_id,
        t.rate_code_id,
        t.payment_type,

        -- timestamps
        t.pickup_datetime,
        t.dropoff_datetime,

        -- location identifiers
        t.pickup_location_id,
        t.dropoff_location_id,

        -- pickup zone details
        pu.borough  as pickup_borough,
        pu.zone     as pickup_zone,
        pu.service_zone as pickup_service_zone,

        -- dropoff zone details
        do_.borough as dropoff_borough,
        do_.zone    as dropoff_zone,
        do_.service_zone as dropoff_service_zone,

        -- trip details
        t.passenger_count,
        t.trip_distance,

        -- financials
        t.fare_amount,
        t.extra,
        t.mta_tax,
        t.tip_amount,
        t.tolls_amount,
        t.total_amount,

        -- derived metrics
        date_diff('minute', t.pickup_datetime, t.dropoff_datetime)
            as trip_duration_minutes,

        t.fare_amount / nullif(t.trip_distance, 0)
            as cost_per_mile,

        t.fare_amount / nullif(
            date_diff('minute', t.pickup_datetime, t.dropoff_datetime), 0
        )
            as cost_per_minute

    from trips as t
    left join zones as pu
        on t.pickup_location_id = pu.location_id
    left join zones as do_
        on t.dropoff_location_id = do_.location_id

)

select * from enriched
