-- Raw staging view over the bronze Delta table for a given year/month.
-- Adds a surrogate trip_id used as the unique key downstream.
{{
  config(materialized="view")
}}

SELECT
    {{ dbt_utils.generate_surrogate_key([
        'VendorID', 'pickup_datetime', 'dropoff_datetime', 'PULocationID', 'DOLocationID'
    ]) }}                            AS trip_id,
    VendorID                         AS vendor_id,
    pickup_datetime,
    dropoff_datetime,
    passenger_count,
    trip_distance,
    RatecodeID                       AS rate_code_id,
    store_and_fwd_flag,
    PULocationID                     AS pickup_location_id,
    DOLocationID                     AS dropoff_location_id,
    payment_type,
    fare_amount,
    extra,
    mta_tax,
    tip_amount,
    tolls_amount,
    improvement_surcharge,
    total_amount,
    congestion_surcharge,
    airport_fee,
    _ingested_at,
    _source_year,
    _source_month
FROM delta.`s3a://bronze/nyc_taxi/yellow/year={{ var('year') }}/month={{ '%02d' | format(var('month')) }}`
