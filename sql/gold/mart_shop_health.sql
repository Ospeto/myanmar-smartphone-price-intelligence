-- Gold Mart 5: Per-Shop Freshness & SLA Health
-- Parameter placeholder: {{AS_OF_DATE}} (e.g. '2026-12-13')

CREATE OR REPLACE TABLE mart_shop_health AS
WITH latest_run AS (
    SELECT
        shop_id,
        run_date,
        status,
        accepted_count,
        rejected_count,
        error_code,
        ROW_NUMBER() OVER (PARTITION BY shop_id ORDER BY run_date DESC, collected_at DESC) AS rn
    FROM fact_collection_run
),
last_ok AS (
    SELECT
        shop_id,
        MAX(run_date) AS last_success_date
    FROM fact_collection_run
    WHERE status = 'ok' AND accepted_count > 0
    GROUP BY shop_id
),
cat_fresh AS (
    SELECT
        shop_id,
        COUNT(*) AS total_active_rows,
        SUM(CASE WHEN is_fresh_this_week THEN 1 ELSE 0 END) AS refreshed_rows,
        SUM(CASE WHEN NOT is_fresh_this_week THEN 1 ELSE 0 END) AS carried_forward_rows,
        MAX(observed_at) AS latest_observed_at
    FROM mart_latest_prices
    GROUP BY shop_id
)
SELECT
    s.shop_id,
    s.shop_name,
    s.city,
    s.source_type,
    s.sla_days,
    COALESCE(o.last_success_date, c.latest_observed_at) AS last_success_date,
    COALESCE(r.status, 'no_run') AS last_run_status,
    COALESCE(r.error_code, '') AS last_error_code,
    COALESCE(c.total_active_rows, 0) AS total_active_rows,
    COALESCE(c.refreshed_rows, 0) AS refreshed_rows,
    COALESCE(c.carried_forward_rows, 0) AS carried_forward_rows,
    CASE
        WHEN COALESCE(c.total_active_rows, 0) > 0
        THEN ROUND(COALESCE(c.refreshed_rows, 0) * 100.0 / c.total_active_rows, 2)
        ELSE 0.0
    END AS freshness_pct,
    CAST(
        DATE_DIFF('day', CAST(COALESCE(o.last_success_date, c.latest_observed_at) AS DATE), CAST('{{AS_OF_DATE}}' AS DATE))
        AS INTEGER
    ) AS days_since_last_success,
    (
        DATE_DIFF('day', CAST(COALESCE(o.last_success_date, c.latest_observed_at) AS DATE), CAST('{{AS_OF_DATE}}' AS DATE))
        <= s.sla_days
    ) AS sla_compliant
FROM dim_shop s
LEFT JOIN latest_run r ON s.shop_id = r.shop_id AND r.rn = 1
LEFT JOIN last_ok o ON s.shop_id = o.shop_id
LEFT JOIN cat_fresh c ON s.shop_id = c.shop_id
ORDER BY refreshed_rows DESC, s.shop_name ASC;
