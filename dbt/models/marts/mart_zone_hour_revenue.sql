SELECT
    f.pu_location_id,
    z.borough,
    z.zone_name,
    f.pickup_hour,
    COUNT(*) AS trip_count,
    ROUND(SUM(f.total_amount), 2) AS total_revenue,
    ROUND(SUM(f.fare_amount), 2) AS total_fare,
    ROUND(SUM(f.tip_amount), 2) AS total_tips,
    ROUND(SUM(f.cbd_congestion_fee), 2) AS total_cbd_fees,
    ROUND(AVG(f.total_amount), 2) AS avg_total_amount,
    ROUND(AVG(f.trip_distance), 2) AS avg_distance_miles,
    ROUND(AVG(f.trip_duration_minutes), 2) AS avg_duration_minutes
FROM {{ ref('fct_trips') }} f
INNER JOIN {{ ref('dim_zone') }} z
    ON f.pu_location_id = z.location_id
GROUP BY
    f.pu_location_id,
    z.borough,
    z.zone_name,
    f.pickup_hour
ORDER BY total_revenue DESC
