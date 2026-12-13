# Architecture Overview

## Design Principles

1. **Immutability at Ingestion (Bronze):** Raw payloads are partitioned by `(run_date, run_id, shop_id)` with SHA-256 checksums and parser metadata. Re-running a collector on the same day creates a new `run_id` and never mutates prior raw files.
2. **Parquet-First Storage, Rebuildable Compute (Silver):** All 8 Silver tables are stored as typed Apache Arrow Parquet files under `data/silver/`. `warehouse.duckdb` is a disposable query engine rebuilt cleanly from Parquet via `SilverWarehouse.rebuild_duckdb_from_parquet()`.
3. **Fault Isolation per Shop:** Every shop run writes an independent row to `fact_collection_run` (`status`, `raw_count`, `accepted_count`, `rejected_count`, `error_code`). A social-media login failure marks that shop `failed` without corrupting API shop history or mislabeling missing rows as out-of-stock.
4. **Separation of Weekly Price Refresh from Model Refitting:** Weekly runs build 6 Gold marts and score active SKUs using frozen champion coefficients stored in `model_registry`. Model refitting is decoupled into an explicit challenger workflow gated by freshness and sample-size thresholds.
5. **Single Gated Release Path:** `src/orchestration/run_weekly_platform.sh` enforces SQL assertions, evaluates the 4-tier release mode (`FULL`, `PARTIAL`, `STALE`, `INVALID`), archives every verified release artifact for `rollback.sh`, and requires strict local-vs-live SHA-256 equality on `--prod`.

## Release Mode Policy

| Mode | Condition | Action |
|---|---|---|
| `FULL` | `>= 12` shops refreshed AND `>= 75%` active catalog refreshed | Publish normally |
| `PARTIAL` | `>= 6` shops refreshed AND `>= 20%` active catalog refreshed | Publish with public Partial Freshness banner |
| `STALE` | `< 6` shops OR `< 20%` catalog refreshed | Halt deploy; retain previous verified release |
| `INVALID` | Any SQL assertion fails OR empty catalog/scoring | Block release loudly (exit non-zero) |
