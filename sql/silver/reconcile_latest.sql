-- Silver Reconciliation View: Latest Active Catalog & Freshness Breakdown
-- Separates observed_at (when price was observed) from collected_at (when pipeline ran)
-- and excludes price-imputed rows (exclude_from_regression = TRUE) from regression & WoW queries.

CREATE OR REPLACE VIEW v_latest_catalog_reconcile AS
WITH ranked AS (
    SELECT
        o.*,
        ROW_NUMBER() OVER (
            PARTITION BY o.canonical_row_id
            ORDER BY o.observed_at DESC, o.collected_at DESC, o.run_id DESC
        ) AS rn
    FROM fact_price_observation o
    WHERE o.canonical_row_id IS NOT NULL
      AND o.exclude_from_regression = FALSE
      AND o.price_mmk > 0
)
SELECT
    canonical_row_id,
    shop_id,
    shop_name,
    model_key,
    ram_gb,
    storage_gb,
    rom_subtype,
    stock_status,
    price_mmk,
    observed_at,
    collected_at,
    capacity_source,
    exclude_from_regression,
    run_id
FROM ranked
WHERE rn = 1;

CREATE OR REPLACE VIEW v_regression_eligible_observations AS
SELECT *
FROM fact_price_observation
WHERE exclude_from_regression = FALSE
  AND stock_status = 'In Stock'
  AND ram_gb IS NOT NULL
  AND storage_gb IS NOT NULL
  AND price_mmk > 0;

CREATE OR REPLACE VIEW v_wow_price_changes AS
WITH base_obs AS (
    SELECT
        canonical_row_id,
        shop_name,
        model_key,
        ram_gb,
        storage_gb,
        rom_subtype,
        price_mmk AS base_price_mmk,
        observed_at AS base_observed_at
    FROM fact_price_observation
    WHERE is_baseline_seed = TRUE
      AND exclude_from_regression = FALSE
),
fresh_obs AS (
    SELECT
        canonical_row_id,
        price_mmk AS current_price_mmk,
        observed_at AS current_observed_at,
        ROW_NUMBER() OVER (
            PARTITION BY canonical_row_id
            ORDER BY observed_at DESC, collected_at DESC
        ) AS rn
    FROM fact_price_observation
    WHERE is_baseline_seed = FALSE
      AND exclude_from_regression = FALSE
      AND canonical_row_id IS NOT NULL
)
SELECT
    b.canonical_row_id,
    b.shop_name,
    b.model_key,
    b.ram_gb,
    b.storage_gb,
    b.rom_subtype,
    b.base_price_mmk,
    f.current_price_mmk,
    ROUND((f.current_price_mmk - b.base_price_mmk) * 100.0 / b.base_price_mmk, 2) AS pct_change,
    b.base_observed_at,
    f.current_observed_at
FROM base_obs b
JOIN fresh_obs f ON b.canonical_row_id = f.canonical_row_id AND f.rn = 1;
