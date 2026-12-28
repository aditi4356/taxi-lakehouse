-- Step 1 found 71k-144k rows/month with negative fare or total amounts.
-- Gold fact table must have zero negative monetary values.
SELECT trip_id, fare_amount, total_amount, cbd_congestion_fee
FROM {{ ref('fct_trips') }}
WHERE fare_amount < 0
   OR total_amount < 0
   OR tip_amount < 0
   OR tolls_amount < 0
   OR cbd_congestion_fee < 0
