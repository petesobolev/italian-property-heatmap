-- Aggregate zone-level data to municipality-level for municipalities missing 2026H1 data
-- These municipalities have zone data but the aggregation step was missed

-- Insert aggregated values for municipalities that have zone data but no municipality data for 2026H1
INSERT INTO mart.municipality_values_semester (
  municipality_id,
  period_id,
  property_segment,
  value_min_eur_sqm,
  value_max_eur_sqm,
  value_mid_eur_sqm,
  rent_min_eur_sqm_month,
  rent_max_eur_sqm_month,
  rent_mid_eur_sqm_month,
  zones_with_data,
  updated_at
)
SELECT
  SUBSTRING(z.omi_zone_id FROM 1 FOR 6) AS municipality_id,
  v.period_id,
  v.property_segment,
  AVG(v.value_min_eur_sqm) AS value_min_eur_sqm,
  AVG(v.value_max_eur_sqm) AS value_max_eur_sqm,
  AVG(v.value_mid_eur_sqm) AS value_mid_eur_sqm,
  AVG(v.rent_min_eur_sqm_month) AS rent_min_eur_sqm_month,
  AVG(v.rent_max_eur_sqm_month) AS rent_max_eur_sqm_month,
  AVG(v.rent_mid_eur_sqm_month) AS rent_mid_eur_sqm_month,
  COUNT(*) AS zones_with_data,
  NOW() AS updated_at
FROM mart.omi_zone_values_semester v
JOIN core.omi_zones z ON v.omi_zone_id = z.omi_zone_id
WHERE v.period_id = '2026H1'
  AND v.value_mid_eur_sqm IS NOT NULL
  AND NOT EXISTS (
    SELECT 1
    FROM mart.municipality_values_semester m
    WHERE m.municipality_id = SUBSTRING(z.omi_zone_id FROM 1 FOR 6)
      AND m.period_id = v.period_id
      AND m.property_segment = v.property_segment
  )
GROUP BY SUBSTRING(z.omi_zone_id FROM 1 FOR 6), v.period_id, v.property_segment;

-- Log how many were added
DO $$
DECLARE
  added_count INTEGER;
BEGIN
  GET DIAGNOSTICS added_count = ROW_COUNT;
  RAISE NOTICE 'Aggregated % missing municipality-period-segment combinations for 2026H1', added_count;
END $$;
