SELECT
    t.trip_id,
    CAST(strftime(t.pickup_date, '%Y%m%d') AS INTEGER) AS pickup_date_key,
    t.pickup_date,
    t.pickup_month,
    t.pickup_hour,
    t.pu_location_id,
    t.do_location_id,
    COALESCE(p.payment_type_id, 5) AS payment_type_id,
    t.vendor_id,
    t.ratecode_id,
    t.passenger_count,
    t.is_passenger_count_reported,
    t.trip_distance,
    t.trip_duration_minutes,
    t.fare_amount,
    t.extra,
    t.mta_tax,
    t.tip_amount,
    t.tolls_amount,
    t.improvement_surcharge,
    t.congestion_surcharge,
    t.airport_fee,
    t.cbd_congestion_fee,
    t.total_amount,
    t.source_month
FROM {{ ref('stg_silver_trips') }} t
LEFT JOIN {{ ref('dim_payment_type') }} p
    ON t.payment_type_id = p.payment_type_id
