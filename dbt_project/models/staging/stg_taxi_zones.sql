with source as (

    select * from {{ ref('taxi_zones') }}

),

renamed as (

    select
        cast(LocationID as integer) as location_id,
        Borough                     as borough,
        Zone                        as zone,
        service_zone
    from source

)

select * from renamed
