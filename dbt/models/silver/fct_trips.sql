-- Cleaned, enriched trip facts from the silver Delta table.
{{
  config(
    materialized="incremental",
    unique_key="trip_id",
    incremental_strategy="merge"
  )
}}

WITH base AS (
    SELECT *
    FROM delta.`s3a://silver/nyc_taxi/yellow/year={{ var('year') }}/month={{ '%02d' | format(var('month')) }}`
),

enriched AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key([
            'VendorID', 'pickup_datetime', 'dropoff_datetime', 'PULocationID', 'DOLocationID'
        ]) }}                              AS trip_id,
        vendor_id,
        pickup_datetime,
        dropoff_datetime,
        pickup_date,
        pickup_hour,
        trip_duration_mins,
        passenger_count,
        trip_distance,
        pickup_location_id,
        dropoff_location_id,
        fare_amount,
        tip_amount,
        total_amount,
        payment_type,
        CASE payment_type
            WHEN 1 THEN 'Credit card'
            WHEN 2 THEN 'Cash'
            WHEN 3 THEN 'No charge'
            WHEN 4 THEN 'Dispute'
            ELSE 'Unknown'
        END                                AS payment_type_desc,
        ROUND(tip_amount / NULLIF(fare_amount, 0) * 100, 2) AS tip_pct,
        _transformed_at
    FROM base
)

SELECT * FROM enriched

{% if is_incremental() %}
WHERE _transformed_at > (SELECT MAX(_transformed_at) FROM {{ this }})
{% endif %}
