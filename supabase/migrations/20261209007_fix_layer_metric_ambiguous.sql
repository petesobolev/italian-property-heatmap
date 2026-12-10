-- Fix ambiguous column reference in get_layer_metric_values
-- Use positional ordering (ORDER BY 1) instead of column name

CREATE OR REPLACE FUNCTION mart.get_layer_metric_values(
  p_metric text,
  p_segment text,
  p_semesters_to_average integer DEFAULT 1,
  p_limit integer DEFAULT NULL::integer,
  p_offset integer DEFAULT 0
)
RETURNS TABLE(municipality_id text, metric_value numeric, semesters_with_data integer)
LANGUAGE plpgsql
STABLE
AS $function$
DECLARE
  v_periods text[];
  v_fallback_periods text[];
BEGIN
  -- Get the periods to average (most recent N semesters)
  SELECT ARRAY_AGG(apc.period_id ORDER BY apc.period_id DESC)
  INTO v_periods
  FROM (
    SELECT period_id
    FROM mart.available_periods_cache
    WHERE property_segment = p_segment
    ORDER BY period_id DESC
    LIMIT p_semesters_to_average
  ) apc;

  -- Also get one additional fallback period for municipalities missing latest data
  SELECT ARRAY_AGG(apc.period_id ORDER BY apc.period_id DESC)
  INTO v_fallback_periods
  FROM (
    SELECT period_id
    FROM mart.available_periods_cache
    WHERE property_segment = p_segment
    ORDER BY period_id DESC
    LIMIT p_semesters_to_average + 1
  ) apc;

  IF v_periods IS NULL OR array_length(v_periods, 1) = 0 THEN
    RETURN;
  END IF;

  -- Return appropriate metric based on p_metric
  -- Uses fallback periods for municipalities missing latest data
  IF p_metric = 'value_mid_eur_sqm' THEN
    RETURN QUERY
    WITH primary_data AS (
      SELECT
        mv.municipality_id AS mid,
        AVG(mv.value_mid_eur_sqm)::numeric AS mval,
        COUNT(*)::int AS sem
      FROM mart.municipality_values_semester mv
      WHERE mv.period_id = ANY(v_periods)
        AND mv.property_segment = p_segment
        AND mv.value_mid_eur_sqm IS NOT NULL
      GROUP BY mv.municipality_id
    ),
    fallback_data AS (
      SELECT
        mv.municipality_id AS mid,
        AVG(mv.value_mid_eur_sqm)::numeric AS mval,
        COUNT(*)::int AS sem
      FROM mart.municipality_values_semester mv
      WHERE mv.period_id = ANY(v_fallback_periods)
        AND mv.property_segment = p_segment
        AND mv.value_mid_eur_sqm IS NOT NULL
        AND mv.municipality_id NOT IN (SELECT mid FROM primary_data)
      GROUP BY mv.municipality_id
    ),
    combined AS (
      SELECT mid, mval, sem FROM primary_data
      UNION ALL
      SELECT mid, mval, sem FROM fallback_data
    )
    SELECT mid, mval, sem FROM combined
    ORDER BY 1
    LIMIT p_limit
    OFFSET p_offset;

  ELSIF p_metric = 'rent_mid_eur_sqm_month' THEN
    RETURN QUERY
    WITH primary_data AS (
      SELECT
        mv.municipality_id AS mid,
        AVG(mv.rent_mid_eur_sqm_month)::numeric AS mval,
        COUNT(*)::int AS sem
      FROM mart.municipality_values_semester mv
      WHERE mv.period_id = ANY(v_periods)
        AND mv.property_segment = p_segment
        AND mv.rent_mid_eur_sqm_month IS NOT NULL
      GROUP BY mv.municipality_id
    ),
    fallback_data AS (
      SELECT
        mv.municipality_id AS mid,
        AVG(mv.rent_mid_eur_sqm_month)::numeric AS mval,
        COUNT(*)::int AS sem
      FROM mart.municipality_values_semester mv
      WHERE mv.period_id = ANY(v_fallback_periods)
        AND mv.property_segment = p_segment
        AND mv.rent_mid_eur_sqm_month IS NOT NULL
        AND mv.municipality_id NOT IN (SELECT mid FROM primary_data)
      GROUP BY mv.municipality_id
    ),
    combined AS (
      SELECT mid, mval, sem FROM primary_data
      UNION ALL
      SELECT mid, mval, sem FROM fallback_data
    )
    SELECT mid, mval, sem FROM combined
    ORDER BY 1
    LIMIT p_limit
    OFFSET p_offset;

  ELSIF p_metric = 'gross_yield_pct' THEN
    RETURN QUERY
    WITH primary_data AS (
      SELECT
        mv.municipality_id AS mid,
        CASE
          WHEN AVG(mv.value_mid_eur_sqm) > 0
          THEN (AVG(mv.rent_mid_eur_sqm_month) * 12 / AVG(mv.value_mid_eur_sqm) * 100)::numeric
          ELSE NULL
        END AS mval,
        COUNT(*)::int AS sem
      FROM mart.municipality_values_semester mv
      WHERE mv.period_id = ANY(v_periods)
        AND mv.property_segment = p_segment
        AND mv.value_mid_eur_sqm IS NOT NULL
        AND mv.rent_mid_eur_sqm_month IS NOT NULL
      GROUP BY mv.municipality_id
      HAVING AVG(mv.value_mid_eur_sqm) > 0
    ),
    fallback_data AS (
      SELECT
        mv.municipality_id AS mid,
        CASE
          WHEN AVG(mv.value_mid_eur_sqm) > 0
          THEN (AVG(mv.rent_mid_eur_sqm_month) * 12 / AVG(mv.value_mid_eur_sqm) * 100)::numeric
          ELSE NULL
        END AS mval,
        COUNT(*)::int AS sem
      FROM mart.municipality_values_semester mv
      WHERE mv.period_id = ANY(v_fallback_periods)
        AND mv.property_segment = p_segment
        AND mv.value_mid_eur_sqm IS NOT NULL
        AND mv.rent_mid_eur_sqm_month IS NOT NULL
        AND mv.municipality_id NOT IN (SELECT mid FROM primary_data)
      GROUP BY mv.municipality_id
      HAVING AVG(mv.value_mid_eur_sqm) > 0
    ),
    combined AS (
      SELECT mid, mval, sem FROM primary_data
      UNION ALL
      SELECT mid, mval, sem FROM fallback_data
    )
    SELECT mid, mval, sem FROM combined
    ORDER BY 1
    LIMIT p_limit
    OFFSET p_offset;

  ELSIF p_metric = 'condition_premium_pct' THEN
    RETURN QUERY
    WITH primary_data AS (
      SELECT
        mv.municipality_id AS mid,
        AVG(mv.condition_premium_pct)::numeric AS mval,
        COUNT(*)::int AS sem
      FROM mart.municipality_values_semester mv
      WHERE mv.period_id = ANY(v_periods)
        AND mv.property_segment = p_segment
        AND mv.condition_premium_pct IS NOT NULL
      GROUP BY mv.municipality_id
    ),
    fallback_data AS (
      SELECT
        mv.municipality_id AS mid,
        AVG(mv.condition_premium_pct)::numeric AS mval,
        COUNT(*)::int AS sem
      FROM mart.municipality_values_semester mv
      WHERE mv.period_id = ANY(v_fallback_periods)
        AND mv.property_segment = p_segment
        AND mv.condition_premium_pct IS NOT NULL
        AND mv.municipality_id NOT IN (SELECT mid FROM primary_data)
      GROUP BY mv.municipality_id
    ),
    combined AS (
      SELECT mid, mval, sem FROM primary_data
      UNION ALL
      SELECT mid, mval, sem FROM fallback_data
    )
    SELECT mid, mval, sem FROM combined
    ORDER BY 1
    LIMIT p_limit
    OFFSET p_offset;

  ELSIF p_metric = 'price_variance_pct' THEN
    RETURN QUERY
    WITH primary_data AS (
      SELECT
        mv.municipality_id AS mid,
        CASE
          WHEN AVG(mv.value_mid_eur_sqm) > 0
          THEN ((AVG(mv.value_max_eur_sqm) - AVG(mv.value_min_eur_sqm)) / AVG(mv.value_mid_eur_sqm) * 100)::numeric
          ELSE NULL
        END AS mval,
        COUNT(*)::int AS sem
      FROM mart.municipality_values_semester mv
      WHERE mv.period_id = ANY(v_periods)
        AND mv.property_segment = p_segment
        AND mv.value_mid_eur_sqm IS NOT NULL
        AND mv.value_min_eur_sqm IS NOT NULL
        AND mv.value_max_eur_sqm IS NOT NULL
      GROUP BY mv.municipality_id
      HAVING AVG(mv.value_mid_eur_sqm) > 0
    ),
    fallback_data AS (
      SELECT
        mv.municipality_id AS mid,
        CASE
          WHEN AVG(mv.value_mid_eur_sqm) > 0
          THEN ((AVG(mv.value_max_eur_sqm) - AVG(mv.value_min_eur_sqm)) / AVG(mv.value_mid_eur_sqm) * 100)::numeric
          ELSE NULL
        END AS mval,
        COUNT(*)::int AS sem
      FROM mart.municipality_values_semester mv
      WHERE mv.period_id = ANY(v_fallback_periods)
        AND mv.property_segment = p_segment
        AND mv.value_mid_eur_sqm IS NOT NULL
        AND mv.value_min_eur_sqm IS NOT NULL
        AND mv.value_max_eur_sqm IS NOT NULL
        AND mv.municipality_id NOT IN (SELECT mid FROM primary_data)
      GROUP BY mv.municipality_id
      HAVING AVG(mv.value_mid_eur_sqm) > 0
    ),
    combined AS (
      SELECT mid, mval, sem FROM primary_data
      UNION ALL
      SELECT mid, mval, sem FROM fallback_data
    )
    SELECT mid, mval, sem FROM combined
    ORDER BY 1
    LIMIT p_limit
    OFFSET p_offset;

  ELSE
    RAISE EXCEPTION 'Unknown metric: %', p_metric;
  END IF;
END;
$function$;
