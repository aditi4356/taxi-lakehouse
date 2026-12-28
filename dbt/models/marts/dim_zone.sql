SELECT
    CAST(LocationID AS INTEGER) AS location_id,
    COALESCE(Borough, 'Unknown') AS borough,
    COALESCE(Zone, 'Unknown') AS zone_name,
    COALESCE(service_zone, 'Unknown') AS service_zone,
    (Borough = 'Manhattan' AND service_zone = 'Yellow Zone') AS is_manhattan_cbd_candidate
FROM read_csv_auto('{{ var("raw_dir") }}/taxi_zone_lookup.csv', header=true)
