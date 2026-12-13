-- Silver Warehouse Data Quality Assertions (each query must return 0 violations)

-- 1. Zero duplicate (canonical_row_id, observed_at, run_id) in fact_price_observation
SELECT 'dup_fact_obs' AS check_name, COUNT(*) AS violations
FROM (
    SELECT canonical_row_id, shop_id, model_key, ram_gb, storage_gb, rom_subtype, observed_at, capacity_source, COUNT(*) AS c
    FROM fact_price_observation
    GROUP BY 1, 2, 3, 4, 5, 6, 7, 8
    HAVING COUNT(*) > 1
);

-- 2. Zero non-positive prices in fact_price_observation
SELECT 'non_positive_price' AS check_name, COUNT(*) AS violations
FROM fact_price_observation
WHERE price_mmk IS NULL OR price_mmk <= 0;

-- 3. Zero price-imputed rows leaking into v_regression_eligible_observations
SELECT 'price_imputed_in_reg_view' AS check_name, COUNT(*) AS violations
FROM v_regression_eligible_observations
WHERE exclude_from_regression = TRUE OR capacity_source = 'price_matched';

-- 4. Zero price-imputed rows leaking into v_wow_price_changes
SELECT 'price_imputed_in_wow_view' AS check_name, COUNT(*) AS violations
FROM v_wow_price_changes w
JOIN fact_price_observation o
  ON w.canonical_row_id = o.canonical_row_id
 AND w.current_observed_at = o.observed_at
WHERE o.exclude_from_regression = TRUE;
