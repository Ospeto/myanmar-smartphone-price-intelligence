# Data Dictionary

## Bronze Layer (`data/bronze/`)

Path: `run_date=YYYY-MM-DD/run_id=YYYYMMDDTHHMMSS_<hex>/shop_id=<slug>/{raw.<ext>, metadata.json}`

- `metadata.json`: `run_date`, `run_id`, `shop_id`, `shop_name`, `source_type`, `parser_version`, `collected_at`, `raw_filename`, `content_sha256`, `byte_size`, `row_count`, `status`, `error_code`.

## Silver Layer (`data/silver/*.parquet`)

- **`dim_shop`**: `shop_id`, `shop_name`, `city`, `channel_tier`, `source_type` (`website_api` / `facebook` / `manual_baseline`), `sla_days` (`8` API / `10` FB / `14` manual).
- **`dim_model`**: `model_key`, `canonical_name`, `brand`, `soc_name`, `panel_type`, `refresh_hz`, `battery_mah`, `has_ois`, `has_telephoto`, `is_foldable`.
- **`dim_sku`**: `sku_id` (`model_key|ram_gb|storage_gb|rom_subtype`), `model_key`, `ram_gb`, `storage_gb`, `rom_subtype`.
- **`dim_spec_history`**: `model_key`, `effective_from`, `soc_name`, `gb6_multi`, `battery_mah`, `panel_type`, `refresh_hz`, `spec_source_sha256`.
- **`fact_price_observation`**: Append-only price ledger — `obs_id`, `canonical_row_id`, `run_id`, `shop_id`, `shop_name`, `model_key`, `ram_gb`, `storage_gb`, `rom_subtype`, `stock_status`, `ceir_registered`, `price_mmk`, `capacity_source`, `exclude_from_regression`, `is_baseline_seed`, `observed_at`, `collected_at`, `source_url`.
- **`fact_collection_run`**: Per-shop ingestion ledger (`run_id`, `run_date`, `shop_id`, `status`, `raw_count`, `accepted_count`, `rejected_count`, `error_code`, `collected_at`).
- **`fact_rejected_record`**: Dead-letter records (`run_id`, `run_date`, `shop_id`, `model_raw`, `price_mmk_raw`, `reject_reason`, `collected_at`).
- **`model_registry`**: Registered champion/challenger models with `model_id`, `status`, `trained_on_date`, `input_csv_sha256`, `regression_n`, `regression_models`, `adj_r2`, `wcb_bootstrap_reps`.

## Gold Layer (`data/gold/*.parquet` + JSON Manifests)

- **`mart_latest_prices`**: Latest non-imputed price per `(shop_id, sku_key)` with `is_fresh_this_week` and `days_since_observed`.
- **`mart_weekly_changes`**: Strict 5-key (`shop_id, model_key, ram_gb, storage_gb, rom_subtype`) WoW % change (`NULL` when no prior observation; `needs_review` when `|wow_pct| > 25%`; excludes Preorder, `Unknown` channel, and `exclude_from_regression = TRUE`).
- **`mart_best_offers`**: Cheapest verified In-Stock offer per `sku_key` with `median_price_mmk`, `savings_vs_median_mmk`, and `savings_vs_median_pct`.
- **`mart_sku_history`**: Multi-week `(sku_key, observed_at)` min/median/max price series for 8w/12w sparklines.
- **`mart_shop_health`**: Per-shop `last_success_date`, `refreshed_rows`, `carried_forward_rows`, `freshness_pct`, and `sla_compliant`.
- **`mart_fair_value`**: Frozen champion fair-price predictions (`predicted_fair_mmk`, 95% interval, `actual_vs_fair_gap_pct`, `log_residual`, `model_id`).
- **`release_manifest.json` & `freshness_health.json`**: Machine-readable release gate decision and public Freshness Drawer payload.
