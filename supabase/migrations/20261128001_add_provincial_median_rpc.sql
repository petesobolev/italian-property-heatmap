-- Add RPC function to get provincial median value for V2 forecast model
-- This calculates the median property value for all municipalities in a province

CREATE OR REPLACE FUNCTION public.get_provincial_median_value(
    p_province_code TEXT,
    p_property_segment TEXT DEFAULT 'residential'
)
RETURNS NUMERIC
LANGUAGE sql
STABLE
AS $$
    WITH latest_values AS (
        SELECT DISTINCT ON (m.municipality_id)
            mv.value_mid_eur_sqm
        FROM core.municipalities m
        JOIN mart.municipality_values_semester mv
            ON m.municipality_id = mv.municipality_id
        WHERE m.province_code = p_province_code
          AND mv.property_segment = p_property_segment
          AND mv.value_mid_eur_sqm IS NOT NULL
          AND COALESCE(mv.data_quality_score, 100) >= 70
        ORDER BY m.municipality_id, mv.period_id DESC
    )
    SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY value_mid_eur_sqm)
    FROM latest_values;
$$;

-- Grant execute permission
GRANT EXECUTE ON FUNCTION public.get_provincial_median_value(TEXT, TEXT) TO anon;
GRANT EXECUTE ON FUNCTION public.get_provincial_median_value(TEXT, TEXT) TO authenticated;
GRANT EXECUTE ON FUNCTION public.get_provincial_median_value(TEXT, TEXT) TO service_role;

COMMENT ON FUNCTION public.get_provincial_median_value IS
'Returns the median property value (EUR/sqm) for all municipalities in a province.
Used by V2 forecast model for mean reversion component.
Only considers municipalities with data_quality_score >= 70.';
