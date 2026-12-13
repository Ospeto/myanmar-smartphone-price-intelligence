-- Gold Mart 3: Best Verified Comparable In-Stock Offer per SKU (Fresh-Offer Priority)
-- Prioritizes fresh In-Stock offers (is_fresh_this_week = TRUE) over stale offers as headline cheapest,
-- while transparently exposing any strictly cheaper older (stale) offer.

CREATE OR REPLACE TABLE mart_best_offers AS
WITH instock AS (
    SELECT *
    FROM mart_latest_prices
    WHERE stock_status = 'In Stock'
      AND ram_gb IS NOT NULL
      AND storage_gb IS NOT NULL
),
sku_stats AS (
    SELECT
        sku_key,
        model_key,
        ram_gb,
        storage_gb,
        rom_subtype,
        COUNT(DISTINCT shop_id) AS shop_count,
        MIN(price_mmk) AS min_price_mmk,
        CAST(ROUND(MEDIAN(price_mmk)) AS BIGINT) AS median_price_mmk,
        MAX(price_mmk) AS max_price_mmk,
        BOOL_OR(is_fresh_this_week) AS has_fresh_offer
    FROM instock
    GROUP BY 1, 2, 3, 4, 5
),
best_shop AS (
    SELECT
        sku_key,
        shop_id AS best_shop_id,
        shop_name AS best_shop_name,
        price_mmk AS best_price_mmk,
        observed_at AS best_observed_at,
        is_fresh_this_week AS best_is_fresh,
        source_url AS best_source_url,
        ROW_NUMBER() OVER (
            PARTITION BY sku_key
            ORDER BY is_fresh_this_week DESC, price_mmk ASC, observed_at DESC, shop_id ASC
        ) AS rn
    FROM instock
),
older_cheaper AS (
    SELECT
        i.sku_key,
        i.shop_name AS older_cheaper_shop,
        i.price_mmk AS older_cheaper_price_mmk,
        i.observed_at AS older_cheaper_date,
        ROW_NUMBER() OVER (
            PARTITION BY i.sku_key
            ORDER BY i.price_mmk ASC, i.observed_at DESC, i.shop_id ASC
        ) AS rn
    FROM instock i
    JOIN best_shop b ON i.sku_key = b.sku_key AND b.rn = 1
    WHERE b.best_is_fresh = TRUE
      AND i.is_fresh_this_week = FALSE
      AND i.price_mmk < b.best_price_mmk
)
SELECT
    s.sku_key,
    s.model_key,
    s.ram_gb,
    s.storage_gb,
    s.rom_subtype,
    b.best_shop_id,
    b.best_shop_name,
    b.best_price_mmk,
    s.median_price_mmk,
    s.max_price_mmk,
    s.shop_count,
    (s.median_price_mmk - b.best_price_mmk) AS savings_vs_median_mmk,
    CASE
        WHEN s.median_price_mmk > 0
        THEN ROUND((s.median_price_mmk - b.best_price_mmk) * 100.0 / s.median_price_mmk, 2)
        ELSE 0.0
    END AS savings_vs_median_pct,
    b.best_observed_at AS observed_at,
    b.best_is_fresh AS is_fresh_this_week,
    s.has_fresh_offer,
    oc.older_cheaper_shop,
    oc.older_cheaper_price_mmk,
    oc.older_cheaper_date,
    b.best_source_url AS source_url
FROM sku_stats s
JOIN best_shop b ON s.sku_key = b.sku_key AND b.rn = 1
LEFT JOIN older_cheaper oc ON s.sku_key = oc.sku_key AND oc.rn = 1;
