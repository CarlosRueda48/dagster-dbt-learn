SELECT * FROM {{ ref('stg_taxi_trips') }}
WHERE fare_amount < 0
