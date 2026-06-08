with source as (

    select * from {{ source('speed', 'speed_raw_trips') }}

    -- Only process the last 24 hours of micro-batch data
    where cast(tpep_pickup_datetime as timestamp) >= current_timestamp - interval '24 hours'

),

renamed as (

    select
        -- surrogate key (same logic as stg_taxi_trips for consistency)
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
        cast(total_amount as double)    as total_amount

    from source

),

filtered as (

    select *
    from renamed
    where
        fare_amount >= 0
        and pickup_datetime is not null
        and dropoff_datetime is not null
        and dropoff_datetime > pickup_datetime

)

select * from filtered
