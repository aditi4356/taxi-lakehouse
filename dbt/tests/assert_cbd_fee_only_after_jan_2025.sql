-- Step 1 showed cbd_congestion_fee schema column only appeared in 2025-01
-- (with rollout starting Jan 2025). Pre-2025 trips must never carry a CBD fee.
SELECT trip_id, pickup_date, cbd_congestion_fee
FROM {{ ref('fct_trips') }}
WHERE pickup_date < DATE '2025-01-01'
  AND cbd_congestion_fee > 0
