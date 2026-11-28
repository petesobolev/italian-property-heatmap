# Forecast Model v2: Robust Appreciation Prediction

## Implementation Status: COMPLETE (2026-11-28)

V2 model is now live in production. Backtest results across 4 periods (2021-2025):

| Metric | V1 (Simple Avg) | V2 (Ensemble) | Improvement |
|--------|-----------------|---------------|-------------|
| MAE | 4.19% | 3.41% | **18.6% better** |
| RMSE | 8.79% | 7.48% | **14.9% better** |
| Direction Accuracy | 55.9% | 56.7% | +0.8pp |

**Files modified:**
- `frontend/src/app/api/municipality/[istatCode]/route.ts` - V2 calculation logic
- `supabase/migrations/20261128001_add_provincial_median_rpc.sql` - Provincial median RPC

**Example: Torrita di Siena**
- V1 prediction: +12.5% (skewed by +25.4% outlier)
- V2 prediction: +1.77% (more realistic)

---

## Problem Statement

The current forecast model has several limitations:
1. **Outlier sensitivity**: Simple average of 4 semester changes is heavily skewed by outliers
2. **Data quality blindness**: Doesn't account for imputed data or zone count inconsistencies
3. **No mean reversion**: Extrapolates trends indefinitely without anchoring to fundamentals
4. **Ignores context**: Doesn't consider regional/national trends or market conditions
5. **Equal weighting**: All historical periods weighted equally despite recency

## Proposed Model: Ensemble Trend + Fundamentals

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                    APPRECIATION FORECAST                        │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│   ┌───────────────┐   ┌───────────────┐   ┌───────────────┐   │
│   │   MOMENTUM    │   │    ANCHOR     │   │  ADJUSTMENT   │   │
│   │   COMPONENT   │ + │   COMPONENT   │ + │   FACTORS     │   │
│   │    (40%)      │   │    (35%)      │   │    (25%)      │   │
│   └───────────────┘   └───────────────┘   └───────────────┘   │
│          │                   │                   │             │
│          ▼                   ▼                   ▼             │
│   ┌─────────────┐     ┌─────────────┐     ┌─────────────┐     │
│   │ Exponential │     │ Regional    │     │ Demographics│     │
│   │ Weighted    │     │ Mean        │     │ Transactions│     │
│   │ Trend       │     │ Reversion   │     │ Yield Gap   │     │
│   └─────────────┘     └─────────────┘     └─────────────┘     │
│                                                                 │
│   ┌─────────────────────────────────────────────────────────┐  │
│   │              DATA QUALITY ADJUSTMENT                     │  │
│   │  Confidence = f(zone_consistency, data_completeness,    │  │
│   │               imputation_ratio, historical_depth)        │  │
│   └─────────────────────────────────────────────────────────┘  │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

### Component 1: Momentum (40% weight)

**Exponentially Weighted Moving Average (EWMA) of semester changes**

Instead of simple average, use exponential decay to weight recent changes more heavily while dampening outliers:

```python
def calculate_momentum(semester_changes: List[float],
                       data_quality_scores: List[float]) -> float:
    """
    Calculate momentum with exponential decay and quality weighting.

    Args:
        semester_changes: List of % changes, most recent first
        data_quality_scores: Quality score (0-100) for each period
    """
    if not semester_changes:
        return 0.0

    # Exponential decay weights: [0.4, 0.3, 0.2, 0.1] for 4 periods
    decay_factor = 0.6
    weights = [decay_factor ** i for i in range(len(semester_changes))]

    # Adjust weights by data quality
    quality_weights = [w * (q / 100) for w, q in zip(weights, data_quality_scores)]

    # Normalize weights
    total_weight = sum(quality_weights)
    if total_weight == 0:
        return 0.0

    normalized_weights = [w / total_weight for w in quality_weights]

    # Calculate weighted average
    weighted_change = sum(c * w for c, w in zip(semester_changes, normalized_weights))

    # Apply dampening factor (trends don't continue at full strength)
    dampening = 0.7

    # Annualize
    return weighted_change * 2 * dampening
```

**Outlier handling**: Cap individual semester changes at ±15% before averaging. Changes beyond this are likely data artifacts.

```python
def cap_outliers(changes: List[float], cap: float = 15.0) -> List[float]:
    return [max(-cap, min(cap, c)) for c in changes]
```

### Component 2: Anchor/Mean Reversion (35% weight)

**Pull toward regional equilibrium**

Municipalities that are significantly above or below their regional average tend to revert over time:

```python
def calculate_mean_reversion(
    current_value: float,
    regional_avg: float,
    regional_std: float,
    national_growth_rate: float
) -> float:
    """
    Calculate mean reversion component.

    If municipality is cheap vs region → expect above-average growth
    If municipality is expensive vs region → expect below-average growth
    """
    if regional_avg <= 0:
        return national_growth_rate  # Fallback to national trend

    # Z-score: how many std devs from regional mean
    z_score = (current_value - regional_avg) / regional_std if regional_std > 0 else 0

    # Reversion strength:
    # - At z=0 (average): expect regional growth rate
    # - At z=+2 (expensive): expect 2% below regional
    # - At z=-2 (cheap): expect 2% above regional
    reversion_rate = 1.0  # % per z-score unit

    expected_growth = national_growth_rate - (z_score * reversion_rate)

    # Clamp to reasonable range
    return max(-5.0, min(10.0, expected_growth))
```

**Regional benchmarks**:
- Calculate at province level (more granular than region)
- Use median rather than mean (robust to outliers)
- Exclude municipalities with poor data quality from benchmark calculation

### Component 3: Adjustment Factors (25% weight)

**3a. Demographics Signal (10%)**
```python
def demographic_adjustment(
    population_growth: float,      # Annual %
    young_ratio_trend: float,      # Change in 0-14 population share
    foreign_ratio: float,          # % foreign residents
    elderly_ratio: float           # % 65+
) -> float:
    """
    Demographic factors that influence housing demand.
    """
    score = 0.0

    # Population growth directly drives demand
    score += population_growth * 1.5  # 1% pop growth → 1.5% price effect

    # Young population = future household formation
    score += young_ratio_trend * 20  # Positive trend is bullish

    # Foreign residents often indicate economic dynamism
    if foreign_ratio > 0.05:  # Above 5%
        score += 0.5

    # Very elderly population = potential oversupply
    if elderly_ratio > 0.30:  # Above 30%
        score -= 1.0

    return max(-3.0, min(3.0, score))
```

**3b. Transaction Activity (10%)**
```python
def transaction_adjustment(
    ntn_change: float,           # YoY change in transactions
    absorption_rate: float,      # Transactions / listings
    national_ntn_change: float   # National benchmark
) -> float:
    """
    Market liquidity signals.
    """
    # Compare local activity to national trend
    relative_activity = ntn_change - national_ntn_change

    score = relative_activity * 0.3  # Scale down

    # High absorption = seller's market
    if absorption_rate and absorption_rate > 0.6:
        score += 1.0
    elif absorption_rate and absorption_rate < 0.3:
        score -= 0.5

    return max(-2.0, min(2.0, score))
```

**3c. Yield Gap (5%)**
```python
def yield_gap_adjustment(
    gross_yield: float,
    risk_free_rate: float = 3.5  # Current Italian BTP 10Y approx
) -> float:
    """
    If yields are compressed, prices may be stretched.
    If yields are high, there's room for price growth.
    """
    if not gross_yield:
        return 0.0

    spread = gross_yield - risk_free_rate

    # Wide spread (high yield) = room for price appreciation
    # Tight spread (low yield) = prices may be stretched
    if spread > 3.0:
        return 1.0  # Attractive yield, bullish
    elif spread < 1.0:
        return -1.0  # Compressed yield, cautious
    else:
        return 0.0
```

### Data Quality & Confidence Score

The confidence score determines how much weight to give the forecast:

```python
def calculate_confidence(
    zone_consistency: float,      # % of periods with expected zone count
    periods_available: int,       # Number of historical periods
    imputation_ratio: float,      # % of data that was imputed
    data_quality_scores: List[float]  # Per-period quality scores
) -> float:
    """
    Calculate confidence in the forecast (0-100).
    """
    confidence = 0.0

    # Base: data availability (0-30 points)
    if periods_available >= 8:
        confidence += 30
    elif periods_available >= 4:
        confidence += 20
    elif periods_available >= 2:
        confidence += 10

    # Zone consistency (0-25 points)
    confidence += zone_consistency * 25

    # Low imputation (0-20 points)
    confidence += (1 - imputation_ratio) * 20

    # Average data quality (0-25 points)
    if data_quality_scores:
        avg_quality = sum(data_quality_scores) / len(data_quality_scores)
        confidence += (avg_quality / 100) * 25

    return min(100, max(0, confidence))
```

### Final Ensemble

```python
def predict_appreciation(
    municipality_id: str,
    historical_values: List[dict],
    regional_data: dict,
    national_data: dict,
    demographics: dict,
    transactions: dict
) -> dict:
    """
    Generate appreciation forecast with confidence.
    """
    # Component weights
    MOMENTUM_WEIGHT = 0.40
    ANCHOR_WEIGHT = 0.35
    ADJUSTMENT_WEIGHT = 0.25

    # Calculate components
    momentum = calculate_momentum(
        cap_outliers([v['pct_change'] for v in historical_values[:6]]),
        [v['data_quality_score'] for v in historical_values[:6]]
    )

    anchor = calculate_mean_reversion(
        current_value=historical_values[0]['value'],
        regional_avg=regional_data['median_value'],
        regional_std=regional_data['std_value'],
        national_growth_rate=national_data['growth_rate']
    )

    adjustments = (
        demographic_adjustment(**demographics) * 0.4 +
        transaction_adjustment(**transactions) * 0.4 +
        yield_gap_adjustment(historical_values[0].get('gross_yield')) * 0.2
    )

    # Combine
    forecast = (
        MOMENTUM_WEIGHT * momentum +
        ANCHOR_WEIGHT * anchor +
        ADJUSTMENT_WEIGHT * adjustments
    )

    # Calculate confidence
    confidence = calculate_confidence(
        zone_consistency=calculate_zone_consistency(historical_values),
        periods_available=len(historical_values),
        imputation_ratio=calculate_imputation_ratio(historical_values),
        data_quality_scores=[v.get('data_quality_score', 100) for v in historical_values]
    )

    # Adjust forecast toward baseline when confidence is low
    BASELINE_APPRECIATION = 2.0  # Long-term Italian average
    confidence_factor = confidence / 100
    final_forecast = (
        confidence_factor * forecast +
        (1 - confidence_factor) * BASELINE_APPRECIATION
    )

    return {
        'forecast_appreciation_pct': round(final_forecast, 2),
        'confidence_score': round(confidence, 1),
        'components': {
            'momentum': round(momentum, 2),
            'mean_reversion': round(anchor, 2),
            'adjustments': round(adjustments, 2)
        },
        'drivers': identify_drivers(momentum, anchor, adjustments, demographics, transactions),
        'risks': identify_risks(historical_values, demographics)
    }
```

### Example: Torrita di Siena with New Model

**Current model**: +12.5% (simple average, heavily influenced by +25.4% outlier)

**New model calculation**:

1. **Momentum** (capped outliers, exponentially weighted):
   - Semester changes: [+4.2%, -4.7%, 0%, +15%*] (*capped from +25.4%)
   - Weights after decay: [0.4, 0.24, 0.14, 0.09]
   - Weighted avg: 2.8% per semester → 5.6% annualized → 3.9% after dampening

2. **Mean Reversion**:
   - Torrita: €721/m², Province median: ~€1,200/m²
   - Z-score: -1.2 (below average)
   - Expected: National 2% + 1.2% reversion bonus = 3.2%

3. **Adjustments**:
   - Demographics: Small town, slightly declining → -0.5%
   - Transactions: Average activity → 0%
   - Yield gap: ~5% yield, good spread → +0.5%
   - Net adjustments: 0%

4. **Final**:
   - Raw: 0.4(3.9) + 0.35(3.2) + 0.25(0) = 2.68%
   - Confidence: ~65% (some imputed data, decent history)
   - Adjusted: 0.65(2.68) + 0.35(2.0) = **2.4%**

This is much more conservative and realistic than +12.5%.

## Implementation Plan

### Phase 1: Data Preparation
1. Add `imputation_flag` column to zone/municipality values tables
2. Calculate province-level benchmarks (median, std, growth rate)
3. Store national aggregate metrics

### Phase 2: Model Implementation
1. Create `src/backend/model/appreciation_v2.py`
2. Add component calculation functions
3. Add ensemble prediction function
4. Add confidence calculation

### Phase 3: Integration
1. Update `model.forecasts_municipality` schema for new fields
2. Run model for all municipalities
3. Update API to return component breakdown
4. Add "Forecast Drivers" section to drawer UI

### Phase 4: Validation
1. Backtest on historical data (2020-2023 → predict 2024)
2. Calculate MAE, RMSE, directional accuracy
3. Compare to v1 model performance

## Database Schema Updates

```sql
-- Add columns to forecasts_municipality
ALTER TABLE model.forecasts_municipality
ADD COLUMN IF NOT EXISTS momentum_component numeric,
ADD COLUMN IF NOT EXISTS anchor_component numeric,
ADD COLUMN IF NOT EXISTS adjustment_component numeric,
ADD COLUMN IF NOT EXISTS zone_consistency numeric,
ADD COLUMN IF NOT EXISTS imputation_ratio numeric;

-- Create province benchmarks table
CREATE TABLE IF NOT EXISTS mart.province_benchmarks_semester (
    province_code text NOT NULL,
    period_id text NOT NULL,
    property_segment text NOT NULL,
    median_value_eur_sqm numeric,
    std_value_eur_sqm numeric,
    growth_rate_1y numeric,
    municipality_count integer,
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY (province_code, period_id, property_segment)
);

-- Create national benchmarks table
CREATE TABLE IF NOT EXISTS mart.national_benchmarks_semester (
    period_id text NOT NULL,
    property_segment text NOT NULL,
    median_value_eur_sqm numeric,
    growth_rate_1y numeric,
    total_ntn numeric,
    ntn_change_1y numeric,
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY (period_id, property_segment)
);
```

## Success Metrics

| Metric | Current Model | Target |
|--------|---------------|--------|
| MAE (Mean Absolute Error) | Unknown | < 3% |
| Directional Accuracy | Unknown | > 65% |
| Outlier Sensitivity | High | Low |
| Confidence Calibration | None | Forecasts with 80%+ confidence should be within 2% |

## Risks & Mitigations

| Risk | Mitigation |
|------|------------|
| Overfitting to historical patterns | Use simple, interpretable components |
| Regional benchmarks skewed by outliers | Use median, exclude low-quality data |
| Missing demographic data | Fall back to regional averages |
| Model complexity → maintenance burden | Keep components modular, well-documented |
