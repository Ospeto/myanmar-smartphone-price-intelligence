# Myanmar Smartphone Price Intelligence

![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?logo=githubactions&logoColor=white)
![Stack](https://img.shields.io/badge/Stack-Python%20%7C%20DuckDB%20%7C%20Parquet%20%7C%20SQL-FACC15)
![Tests](https://img.shields.io/badge/Tests-20%20Passing-22C55E)

An end-to-end, reproducible **DuckDB + Parquet Medallion Data Platform** for tracking multi-retailer smartphone prices, separating genuine weekly price movements from carried-forward catalog staleness, and scoring fair market value using a **frozen champion econometric model** without weekly refit drift.

**Live Consumer Web App:** [Myanmar Smartphone Fair Price Explorer](https://vercel-deploy-three-gold.vercel.app)

---

## Problem Statement

Emerging-market retail price tracking fails in three predictable ways:
1. **Silent Staleness:** Reporting "full refresh" based on raw scraped rows while most published catalog listings quietly carry forward stale prices from prior weeks.
2. **Capacity & Channel Contamination:** Mixing pre-order quotes, price-imputed capacities, or unverified parallel-import channels into regression models and week-over-week (WoW) diffs.
3. **Uncontrolled Model Drift:** Refitting pricing models on every noisy partial weekly scrape instead of scoring against a frozen, audited champion model and monitoring prediction RMSE drift.

This platform solves all three with immutable Bronze snapshots, an append-only Silver Parquet/DuckDB warehouse, 6 Gold SQL analytical marts, a 4-tier release gate (`FULL / PARTIAL / STALE / INVALID`), and frozen-model scoring.

---

## Medallion Architecture

```text
  API / Website Shops (6)        Social / FB Shops (6)
            │                              │
            ▼                              ▼
 ┌────────────────────────────────────────────────────────┐
 │ BRONZE (Immutable Raw Partitions — Never Overwritten)  │
 │ data/bronze/run_date=.../run_id=.../shop_id=.../       │
 │   raw.{json,txt,csv}  +  metadata.json (SHA-256)       │
 └──────────────────────────┬─────────────────────────────┘
                            ▼
 ┌────────────────────────────────────────────────────────┐
 │ SILVER (Append-Only Parquet + Rebuildable DuckDB)      │
 │ dims:  dim_shop · dim_model · dim_sku · dim_spec_hist  │
 │ facts: fact_price_observation (observed_at≠collected)  │
 │        fact_collection_run · fact_rejected_record      │
 │ gov:   model_registry (Frozen Champion SHA-256)        │
 └──────────────────────────┬─────────────────────────────┘
                            ▼
 ┌────────────────────────────────────────────────────────┐
 │ GOLD (6 SQL Marts + Frozen Champion Scoring)           │
 │ mart_latest_prices · mart_weekly_changes (5-key WoW)   │
 │ mart_best_offers · mart_sku_history (sparklines)       │
 │ mart_shop_health · mart_fair_value (drift RMSE)        │
 └──────────────────────────┬─────────────────────────────┘
                            ▼
 ┌────────────────────────────────────────────────────────┐
 │ GATED RELEASE ORCHESTRATOR (FULL/PARTIAL/STALE/INVALID)│
 │ release_manifest.json · freshness_health.json · SHA256 │
 └────────────────────────────────────────────────────────┘
```

---

## 1-Command Quick Start (100% Synthetic Public Fixture)

Zero private data or credentials required:

```bash
python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"
make demo   # Runs Bronze -> Silver -> SQL Assertions -> 6 Gold Marts on synthetic data
make test   # Runs full pytest verification suite
```

---

## Key Engineering & SQL Analytics Highlights

- **Immutable Bronze Lineage:** Same-day reruns mint a unique `run_id` with SHA-256 content hashes and fail loudly on overwrite attempts.
- **Strict `observed_at` vs `collected_at` Separation:** Carried-forward rows retain their original observation date; only genuinely refreshed listings advance `observed_at`.
- **Zero-Circularity Exclusion:** Price-matched capacity rows (`exclude_from_regression = TRUE`) remain auditable in Silver while SQL assertions guarantee `0` leaks into `mart_weekly_changes` and `mart_fair_value`.
- **Frozen Champion Scoring + Drift Monitoring:** Scores active In-Stock SKUs deterministically against frozen model coefficients (`overall_log_rmse` vs baseline `sigma`, `refit_triggered = false`).
- **4-Tier Keep-It-Alive Release Gate:** Automatically classifies releases into `FULL`, `PARTIAL`, `STALE`, or `INVALID`, halting unattended production deploys on `STALE`/`INVALID` with archive-backed rollback (`src/orchestration/rollback.sh`).

---

## Documentation

- [Architecture Overview](docs/architecture.md)
- [Data Dictionary (Bronze / Silver / Gold)](docs/data_dictionary.md)
- [Frozen Champion Model Card](docs/model_card.md)
- [Incident Postmortem Case Study: Catching Silent Staleness (569 Validated vs 228 Refreshed)](docs/incident_postmortem.md)
