-- Daily revenue rollup with WoW comparison.
{{
  config(materialized="table")
}}

WITH daily AS (
    SELECT
        pickup_date,
        COUNT(*)                     AS trip_count,
        ROUND(SUM(total_amount), 2)  AS total_revenue,
        ROUND(AVG(fare_amount), 2)   AS avg_fare,
        ROUND(AVG(tip_pct), 2)       AS avg_tip_pct
    FROM {{ ref('fct_trips') }}
    GROUP BY pickup_date
)

SELECT
    pickup_date,
    trip_count,
    total_revenue,
    avg_fare,
    avg_tip_pct,
    LAG(total_revenue, 7) OVER (ORDER BY pickup_date) AS revenue_7d_ago,
    ROUND(
        (total_revenue - LAG(total_revenue, 7) OVER (ORDER BY pickup_date))
        / NULLIF(LAG(total_revenue, 7) OVER (ORDER BY pickup_date), 0) * 100,
        2
    )                                                  AS wow_revenue_pct
FROM daily
ORDER BY pickup_date
