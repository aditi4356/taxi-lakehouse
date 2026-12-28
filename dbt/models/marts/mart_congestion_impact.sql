SELECT
    d.congestion_period,
    z.borough,
    COUNT(DISTINCT d.full_date) AS active_days,
    COUNT(*) AS trip_count,
    ROUND(COUNT(*) * 1.0 / NULLIF(COUNT(DISTINCT d.full_date), 0), 1) AS avg_daily_trips,
    ROUND(SUM(f.total_amount), 2) AS total_revenue,
    ROUND(AVG(f.fare_amount), 2) AS avg_fare_amount,
    ROUND(AVG(f.tip_amount), 2) AS avg_tip_amount,
    ROUND(AVG(f.total_amount), 2) AS avg_total_amount,
    ROUND(AVG(f.cbd_congestion_fee), 2) AS avg_cbd_fee,
    ROUND(SUM(f.cbd_congestion_fee), 2) AS total_cbd_fee_collected,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE f.cbd_congestion_fee > 0) / COUNT(*),
        2
    ) AS pct_trips_with_cbd_fee
FROM {{ ref('fct_trips') }} f
INNER JOIN {{ ref('dim_date') }} d
    ON f.pickup_date_key = d.date_key
INNER JOIN {{ ref('dim_zone') }} z
    ON f.pu_location_id = z.location_id
GROUP BY
    d.congestion_period,
    z.borough
ORDER BY
    d.congestion_period,
    trip_count DESC
