{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='trip_id',
        tags=['daily'],
    )
}}

with source as (

    select * from {{ source('raw', 'raw_taxi_trips') }}

    -- Restrict to the day being processed (Dagster passes min_date/max_date);
    -- falls back to all rows for a full refresh.
    where {{ daily_partition_filter('tpep_pickup_datetime') }}

),

renamed as (

    select
        -- surrogate key (includes DOLocationID + fare for better uniqueness)
        {{ dbt_utils.generate_surrogate_key([
            'VendorID',
            'tpep_pickup_datetime',
            'tpep_dropoff_datetime',
            'PULocationID',
            'DOLocationID',
            'fare_amount'
        ]) }} as trip_id,

        -- identifiers
        cast(VendorID as integer)       as vendor_id,
        cast(RatecodeID as integer)     as rate_code_id,
        cast(PULocationID as integer)   as pickup_location_id,
        cast(DOLocationID as integer)   as dropoff_location_id,
        cast(payment_type as integer)   as payment_type,

        -- timestamps
        cast(tpep_pickup_datetime as timestamp)  as pickup_datetime,
        cast(tpep_dropoff_datetime as timestamp) as dropoff_datetime,

        -- trip details
        cast(passenger_count as integer)        as passenger_count,
        cast(trip_distance as double)           as trip_distance,

        -- financials
        cast(fare_amount as double)     as fare_amount,
        cast(extra as double)           as extra,
        cast(mta_tax as double)         as mta_tax,
        cast(tip_amount as double)      as tip_amount,
        cast(tolls_amount as double)    as tolls_amount,
        cast(total_amount as double)    as total_amount,

        -- dedup: keep first row per surrogate key
        row_number() over (
            partition by VendorID, tpep_pickup_datetime, tpep_dropoff_datetime,
                         PULocationID, DOLocationID, fare_amount
            order by tpep_pickup_datetime
        ) as _row_num

    from source

),

filtered as (

    select *
    from renamed
    where
        -- deduplicate
        _row_num = 1
        -- remove negative fares
        and fare_amount >= 0
        -- remove impossible pickup dates
        and pickup_datetime >= cast('2020-01-01' as timestamp)
        and pickup_datetime <= current_timestamp
        -- remove trips where dropoff is before pickup
        and dropoff_datetime > pickup_datetime
        -- remove null datetimes
        and pickup_datetime is not null
        and dropoff_datetime is not null

)

select
    trip_id,
    vendor_id,
    rate_code_id,
    pickup_location_id,
    dropoff_location_id,
    payment_type,
    pickup_datetime,
    dropoff_datetime,
    passenger_count,
    trip_distance,
    fare_amount,
    extra,
    mta_tax,
    tip_amount,
    tolls_amount,
    total_amount
from filtered
