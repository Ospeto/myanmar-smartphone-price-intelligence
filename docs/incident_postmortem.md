# Incident Postmortem: 569 Validated Observations vs 228 Genuinely Refreshed Listings

**Subtitle:** Catching Silent Staleness & Building a DuckDB/Parquet Medallion Platform

## 1. Summary

During the initial weekly refresh audit of our 15-shop smartphone price explorer, the ingestion validator reported `569` validated listings across `12` shops (`85.06%` complete RAM+Storage) and classified the run as a `full_refresh`. However, canonical reconciliation against the `865`-row active catalog revealed that only **`228` listings (`26.36%`) across `9` shops** were genuinely refreshed, while **`637` listings (`73.64%`)** were carried forward from the prior week.

Left undetected, this gap would have presented a partially stale catalog as "100% freshly updated" and silently refit the pricing model on mixed-date observations.

## 2. Root Causes

1. **Conflated Metrics (Ingestion Coverage vs Published Freshness):** The pipeline checked raw validated row counts (`569`) instead of measuring how many active canonical SKUs actually received a fresh `observed_at` timestamp (`228 / 865`).
2. **Flat-CSV Overwrite Pattern:** Merging into a single flat CSV with a global header `scraped_date` hid per-row age and prevented multi-week historical lineage.
3. **Price-Imputed Capacity Circularity:** One API retailer omitted RAM/storage from product titles; matching capacities by nearest historical price created `13` price-imputed rows that risked circularity in WoW diffs and hedonic regressions.
4. **Coupled Weekly Refitting:** Re-running the hedonic regression on every weekly export tied consumer price updates to noisy partial-week sample shifts.

## 3. Resolution (Medallion Platform Redesign)

- **Immutable Bronze Partitions:** Every raw capture is stored under `run_date=.../run_id=.../shop_id=...` with SHA-256 hashes; same-day reruns never overwrite prior payloads.
- **Append-Only Silver Warehouse (Parquet + DuckDB):** Separated `observed_at` (true observation date) from `collected_at` (pipeline timestamp), added a per-shop `fact_collection_run` ledger, and routed invalid rows to `fact_rejected_record`.
- **Zero-Circularity Flagging:** Flagged all `13` price-matched rows with `exclude_from_regression = TRUE` and enforced SQL assertions verifying `0` leaks into `mart_weekly_changes` and `mart_fair_value`.
- **Frozen Champion Scoring:** Decoupled weekly consumer price scoring from model retraining, tracking `overall_log_rmse` (`0.1709`) vs baseline `sigma` (`0.1743`, `drift_ratio = 0.9805`).
- **4-Tier Keep-It-Alive Release Gate:** Reclassified the `228/865` (`26.36%`, `9/15` shops) run transparently as **`PARTIAL`** and emitted `freshness_health.json` so users see exact per-shop freshness.

## 4. Preventive Guardrails

- Automated SQL assertions run on every build (`dup_fact_obs = 0`, `non_positive_price = 0`, `price_imputed_in_reg_view = 0`, `price_imputed_in_wow_view = 0`).
- `run_weekly_platform.sh` unconditionally blocks `STALE` and `INVALID` releases and requires strict local-vs-live SHA-256 verification on `--prod`, with archive-backed `rollback.sh`.
- GitHub Actions CI runs `make demo` and `pytest -v` on 100% synthetic fixtures on every push and pull request.
