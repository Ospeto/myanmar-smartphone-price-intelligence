-- Gold Mart 4: Multi-Week Historical SKU Price Series (Ready for 8w/12w Sparklines)

CREATE OR REPLACE TABLE mart_sku_history AS
SELECT
    CONCAT(model_key, '|', COALESCE(CAST(ram_gb AS VARCHAR), ''), '|', COALESCE(CAST(storage_gb AS VARCHAR), ''), '|', rom_subtype) AS sku_key,
    model_key,
    ram_gb,
    storage_gb,
    rom_subtype,
    observed_at,
    COUNT(DISTINCT shop_id) AS shop_count,
    MIN(price_mmk) AS min_price_mmk,
    CAST(ROUND(MEDIAN(price_mmk)) AS BIGINT) AS median_price_mmk,
    MAX(price_mmk) AS max_price_mmk
FROM fact_price_observation
WHERE exclude_from_regression = FALSE
  AND stock_status = 'In Stock'
  AND ram_gb IS NOT NULL
  AND storage_gb IS NOT NULL
  AND price_mmk > 0
GROUP BY 1, 2, 3, 4, 5, 6
ORDER BY sku_key, observed_at;
