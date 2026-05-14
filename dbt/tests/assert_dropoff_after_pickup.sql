-- Fails if any trip has dropoff before or equal to pickup time.
SELECT trip_id, pickup_datetime, dropoff_datetime
FROM {{ ref('fct_trips') }}
WHERE dropoff_datetime <= pickup_datetime
