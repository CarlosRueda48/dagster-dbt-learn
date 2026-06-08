with source as (

    select * from {{ source('raw', 'raw_taxi_trips') }}

),

renamed as (

    select
        -- surrogate key
        {{ dbt_utils.generate_surrogate_key([
            'VendorID',
            'tpep_pickup_datetime',
            'tpep_dropoff_datetime',
            'PULocationID'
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
        -- remove negative fares
        fare_amount >= 0
        -- remove impossible pickup dates
        and pickup_datetime >= cast('2020-01-01' as timestamp)
        and pickup_datetime <= current_timestamp
        -- remove trips where dropoff is before pickup
        and dropoff_datetime > pickup_datetime
        -- remove null datetimes
        and pickup_datetime is not null
        and dropoff_datetime is not null

)

select * from filtered
