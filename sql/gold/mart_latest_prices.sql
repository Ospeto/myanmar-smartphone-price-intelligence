-- Gold Mart 1: Latest Verified Prices per (shop_id, sku_key)
-- Parameter placeholder: {{AS_OF_DATE}} (e.g. '2026-12-13')

CREATE OR REPLACE TABLE mart_latest_prices AS
WITH ranked AS (
    SELECT
        o.canonical_row_id,
        o.shop_id,
        o.shop_name,
        CONCAT(o.model_key, '|', COALESCE(CAST(o.ram_gb AS VARCHAR), ''), '|', COALESCE(CAST(o.storage_gb AS VARCHAR), ''), '|', o.rom_subtype) AS sku_key,
        o.model_key,
        o.ram_gb,
        o.storage_gb,
        o.rom_subtype,
        o.stock_status,
        o.ceir_registered,
        o.price_mmk,
        o.observed_at,
        o.collected_at,
        o.capacity_source,
        o.exclude_from_regression,
        o.run_id,
        o.source_url,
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
    sku_key,
    model_key,
    ram_gb,
    storage_gb,
    rom_subtype,
    stock_status,
    ceir_registered,
    price_mmk,
    observed_at,
    collected_at,
    (observed_at = '{{AS_OF_DATE}}') AS is_fresh_this_week,
    CAST(DATE_DIFF('day', CAST(observed_at AS DATE), CAST('{{AS_OF_DATE}}' AS DATE)) AS INTEGER) AS days_since_observed,
    capacity_source,
    exclude_from_regression,
    run_id,
    source_url
FROM ranked
WHERE rn = 1;
