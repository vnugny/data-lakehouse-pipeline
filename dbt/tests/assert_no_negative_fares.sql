-- Fails if any trip has a negative fare amount in the silver layer.
SELECT trip_id, fare_amount
FROM {{ ref('fct_trips') }}
WHERE fare_amount < 0
