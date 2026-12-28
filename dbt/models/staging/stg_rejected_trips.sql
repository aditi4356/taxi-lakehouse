SELECT
    trip_id,
    tpep_pickup_datetime,
    tpep_dropoff_datetime,
    pu_location_id,
    do_location_id,
    trip_distance,
    fare_amount,
    total_amount,
    rejection_reason,
    source_file,
    source_month,
    silver_processed_at
FROM iceberg_scan('{{ var("warehouse_dir") }}/silver/rejected_trips')
