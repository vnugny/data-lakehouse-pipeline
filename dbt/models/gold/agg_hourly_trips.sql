-- Hourly trip volume and revenue KPIs — primary BI reporting table.
{{
  config(materialized="table")
}}

SELECT
    pickup_date,
    pickup_hour,
    COUNT(*)                          AS trip_count,
    SUM(passenger_count)              AS total_passengers,
    ROUND(AVG(fare_amount), 2)        AS avg_fare,
    ROUND(SUM(fare_amount), 2)        AS total_fare,
    ROUND(AVG(trip_distance), 2)      AS avg_distance_miles,
    ROUND(AVG(trip_duration_mins), 1) AS avg_duration_mins,
    ROUND(AVG(tip_pct), 2)            AS avg_tip_pct
FROM {{ ref('fct_trips') }}
GROUP BY pickup_date, pickup_hour
ORDER BY pickup_date, pickup_hour
