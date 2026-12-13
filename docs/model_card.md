# Model Card — Frozen Champion Hedonic Fair-Price Scorer

## Model Summary

- **Model ID:** `v6-champion-2026-12-07`
- **Model Family:** Log-linear cross-sectional hedonic pricing regression with Duan smearing retransformation
- **Training Scope:** Audited In-Stock, complete-specification retail smartphone listings (Pre-Order and price-imputed capacity rows strictly excluded)
- **Inference Discipline:** Model-level cluster-robust standard errors (CR1/CR2) supplemented by retailer-clustered Webb Wild Cluster Bootstrap (`B = 4999`)

## Feature Set

- **Core Compute & Memory:** `log2(gb6_multi)`, `log2(ram_gb)`, `log2(storage_gb)`
- **Display & Hardware:** `panel_type` (`LCD` reference vs `OLED` / `LTPO_OLED`), `has_ois`, `has_telephoto`, `is_foldable`
- **Market Positioning & Channel:** Manufacturer brand indicators (`Vivo` reference) and warranty/import channel indicators (`Official` reference vs `China ROM` and `Parallel Global Import`)

## Scoring & Drift Governance

1. **No Weekly Refitting:** Weekly pipeline runs score active In-Stock SKUs deterministically using the frozen champion coefficients (`refit_triggered = false`).
2. **Prediction Interval:** Each scored SKU receives a point estimate `exp(log_pred) * smearing_factor` and an approximate 95% prediction interval `exp(log_pred ± 1.96 * sigma) * smearing_factor`.
3. **Drift Monitoring:** Every Gold build logs `overall_log_rmse`, `fresh_subset_log_rmse`, and `drift_ratio_vs_sigma` in `release_manifest.json` and `freshness_health.json`.
4. **Challenger Refit Policy:** Retraining is permitted only when a challenger snapshot satisfies strict coverage, freshness, complete-spec, and zero-price-imputation gates and beats or matches holdout RMSE without instability.
