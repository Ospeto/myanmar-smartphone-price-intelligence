-- Gold Mart 2: Strict 5-Key Weekly Price Changes
-- Strict 5-key: (shop_id, model_key, ram_gb, storage_gb, rom_subtype)
-- Excludes exclude_from_regression = TRUE, rom_subtype = 'Unknown', and non-In-Stock listings.
-- Adds days_between_obs, is_weekly_window (5..9 days), and is_exact_7d (= 7 days) so exact 7-day WoW is unambiguous.

CREATE OR REPLACE TABLE mart_weekly_changes AS
WITH eligible AS (
    SELECT
        shop_id,
        shop_name,
        model_key,
        ram_gb,
        storage_gb,
        rom_subtype,
        price_mmk,
        observed_at,
        collected_at,
        ROW_NUMBER() OVER (
            PARTITION BY shop_id, model_key, ram_gb, storage_gb, rom_subtype, observed_at
            ORDER BY collected_at DESC, run_id DESC
        ) AS dedup_rn
    FROM fact_price_observation
    WHERE exclude_from_regression = FALSE
      AND stock_status = 'In Stock'
      AND rom_subtype != 'Unknown'
      AND ram_gb IS NOT NULL
      AND storage_gb IS NOT NULL
      AND price_mmk > 0
),
deduped AS (
    SELECT
        shop_id,
        shop_name,
        model_key,
        ram_gb,
        storage_gb,
        rom_subtype,
        price_mmk,
        observed_at,
        LAG(price_mmk) OVER (
            PARTITION BY shop_id, model_key, ram_gb, storage_gb, rom_subtype
            ORDER BY observed_at ASC
        ) AS prev_price_mmk,
        LAG(observed_at) OVER (
            PARTITION BY shop_id, model_key, ram_gb, storage_gb, rom_subtype
            ORDER BY observed_at ASC
        ) AS prev_observed_at,
        ROW_NUMBER() OVER (
            PARTITION BY shop_id, model_key, ram_gb, storage_gb, rom_subtype
            ORDER BY observed_at DESC
        ) AS latest_rn
    FROM eligible
    WHERE dedup_rn = 1
),
with_gap AS (
    SELECT
        *,
        CASE
            WHEN prev_observed_at IS NULL THEN NULL
            ELSE CAST(DATE_DIFF('day', CAST(prev_observed_at AS DATE), CAST(observed_at AS DATE)) AS INTEGER)
        END AS days_between_obs
    FROM deduped
    WHERE latest_rn = 1
)
SELECT
    shop_id,
    shop_name,
    model_key,
    ram_gb,
    storage_gb,
    rom_subtype,
    prev_price_mmk,
    price_mmk AS curr_price_mmk,
    CASE
        WHEN prev_price_mmk IS NULL OR prev_price_mmk <= 0 THEN NULL
        ELSE ROUND((price_mmk - prev_price_mmk) * 100.0 / prev_price_mmk, 2)
    END AS wow_pct,
    prev_observed_at,
    observed_at AS curr_observed_at,
    days_between_obs,
    CASE
        WHEN days_between_obs IS NULL THEN FALSE
        ELSE (days_between_obs BETWEEN 5 AND 9)
    END AS is_weekly_window,
    CASE
        WHEN days_between_obs IS NULL THEN FALSE
        ELSE (days_between_obs = 7)
    END AS is_exact_7d,
    CASE
        WHEN prev_price_mmk IS NULL OR prev_price_mmk <= 0 THEN FALSE
        ELSE ABS((price_mmk - prev_price_mmk) * 100.0 / prev_price_mmk) > 25.0
    END AS needs_review
FROM with_gap;
