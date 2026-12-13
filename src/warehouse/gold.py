"""Gold Analytical Marts, Frozen Champion Scoring, and Release/Freshness Manifests.

Builds 6 Gold marts under <data_root>/gold/<table>.parquet (+ DuckDB tables):
  1. mart_latest_prices
  2. mart_weekly_changes
  3. mart_best_offers
  4. mart_sku_history
  5. mart_shop_health
  6. mart_fair_value (scored strictly with Frozen Champion Model — ZERO weekly refit)

Also writes:
  - <data_root>/gold/release_manifest.json (FULL / PARTIAL / STALE / INVALID)
  - <data_root>/gold/freshness_health.json (Public Freshness Drawer payload)
"""
from __future__ import annotations

import datetime
import json
import math
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from warehouse.bronze import sha256_file
from warehouse.silver import REPO_ROOT, SilverWarehouse

SQL_GOLD_DIR = REPO_ROOT / "sql" / "gold"

GOLD_SQL_MARTS = [
    "mart_latest_prices",
    "mart_weekly_changes",
    "mart_best_offers",
    "mart_sku_history",
    "mart_shop_health",
]

ALL_GOLD_MARTS = GOLD_SQL_MARTS + ["mart_fair_value"]

FAIR_VALUE_SCHEMA = pa.schema([
    ("canonical_row_id", pa.int32()),
    ("shop_id", pa.string()),
    ("shop_name", pa.string()),
    ("sku_key", pa.string()),
    ("model_key", pa.string()),
    ("brand", pa.string()),
    ("ram_gb", pa.int32()),
    ("storage_gb", pa.int32()),
    ("rom_subtype", pa.string()),
    ("actual_price_mmk", pa.int64()),
    ("predicted_fair_mmk", pa.int64()),
    ("pred_ci95_low_mmk", pa.int64()),
    ("pred_ci95_high_mmk", pa.int64()),
    ("actual_vs_fair_gap_pct", pa.float64()),
    ("log_residual", pa.float64()),
    ("model_id", pa.string()),
    ("observed_at", pa.string()),
    ("is_fresh_this_week", pa.bool_()),
])


def determine_release_mode(
    *,
    total_active_catalog: int,
    refreshed_pct: float,
    shops_refreshed: int,
    assertions_ok: bool,
    scored_skus: int,
) -> tuple[str, str]:
    """Classify release mode per Astra Referee's 4-tier Keep-It-Alive contract."""
    if not assertions_ok or total_active_catalog <= 0 or scored_skus <= 0:
        return "INVALID", "Block release: SQL assertions failed or active/scored catalog empty."
    if shops_refreshed >= 12 and refreshed_pct >= 75.0:
        return "FULL", "Full weekly refresh (>=12 shops and >=75% catalog refreshed)."
    if shops_refreshed >= 6 and refreshed_pct >= 20.0:
        return "PARTIAL", "Partial weekly refresh (>=6 shops and >=20% catalog refreshed; display partial freshness badge)."
    return "STALE", "Stale snapshot (<6 shops or <20% catalog refreshed; keep previous good release + warning)."


def score_row_with_frozen_champion(row: dict[str, Any], coef_spec: dict[str, Any]) -> dict[str, Any] | None:
    """Deterministic scoring using Frozen Champion coefficients (NO refitting)."""
    gb6 = row.get("gb6_multi")
    ram = row.get("ram_gb")
    sto = row.get("storage_gb")
    price = row.get("price_mmk")
    if not gb6 or gb6 <= 0 or not ram or ram <= 0 or not sto or sto <= 0 or not price or price <= 0:
        return None

    coefs: dict[str, float] = coef_spec["coefs"]
    smear = float(coef_spec.get("smearing_factor", 1.0))
    sigma = float(coef_spec.get("sigma", 0.175))
    ref_brand = coef_spec.get("ref_brand", "Vivo")
    ref_panel = coef_spec.get("ref_panel", "LCD")

    is_cn = 1.0 if row.get("rom_subtype") == "China ROM" else 0.0
    is_pg = 1.0 if row.get("rom_subtype") == "Parallel Global Import" else 0.0
    panel = (row.get("panel_type") or ref_panel).strip()
    brand = (row.get("brand") or ref_brand).strip()

    log_pred = float(coefs.get("(Intercept)", 0.0))
    log_pred += float(coefs.get("is_cn_rom", 0.0)) * is_cn
    log_pred += float(coefs.get("is_parallel_global", 0.0)) * is_pg
    log_pred += float(coefs.get("log2(gb6_multi)", 0.0)) * math.log2(float(gb6))
    log_pred += float(coefs.get("log2(ram_gb)", 0.0)) * math.log2(float(ram))
    log_pred += float(coefs.get("log2(storage_gb)", 0.0)) * math.log2(float(sto))
    if panel != ref_panel:
        log_pred += float(coefs.get(f"panel_f{panel}", 0.0))
    log_pred += float(coefs.get("has_ois", 0.0)) * float(row.get("has_ois") or 0)
    log_pred += float(coefs.get("has_telephoto", 0.0)) * float(row.get("has_telephoto") or 0)
    log_pred += float(coefs.get("is_foldable", 0.0)) * float(row.get("is_foldable") or 0)
    if brand != ref_brand:
        log_pred += float(coefs.get(f"brand_grp{brand}", 0.0))

    pred_mmk = int(round(math.exp(log_pred) * smear))
    ci_low = int(round(math.exp(log_pred - 1.96 * sigma) * smear))
    ci_high = int(round(math.exp(log_pred + 1.96 * sigma) * smear))
    gap_pct = round((float(price) - pred_mmk) * 100.0 / pred_mmk, 2)
    log_resid = round(math.log(float(price)) - log_pred, 6)

    return {
        "canonical_row_id": int(row["canonical_row_id"]),
        "shop_id": row["shop_id"],
        "shop_name": row["shop_name"],
        "sku_key": row["sku_key"],
        "model_key": row["model_key"],
        "brand": brand,
        "ram_gb": int(ram),
        "storage_gb": int(sto),
        "rom_subtype": row["rom_subtype"],
        "actual_price_mmk": int(price),
        "predicted_fair_mmk": pred_mmk,
        "pred_ci95_low_mmk": ci_low,
        "pred_ci95_high_mmk": ci_high,
        "actual_vs_fair_gap_pct": gap_pct,
        "log_residual": log_resid,
        "model_id": coef_spec.get("model_id", "v6-champion-2026-12-07"),
        "observed_at": row["observed_at"],
        "is_fresh_this_week": bool(row["is_fresh_this_week"]),
    }


def build_gold_layer(
    wh: SilverWarehouse,
    *,
    as_of_date: str,
    coefs_json: Path,
    model_id: str | None = None,
) -> dict[str, Any]:
    """Build all 6 Gold marts (DuckDB + Parquet) and emit release/freshness JSON manifests."""
    gold_root = wh.data_root / "gold"
    gold_root.mkdir(parents=True, exist_ok=True)

    coefs_path = Path(coefs_json)
    actual_coefs_sha256 = sha256_file(coefs_path)
    coef_spec = json.loads(coefs_path.read_text(encoding="utf-8"))
    if model_id:
        coef_spec["model_id"] = model_id
    elif "model_id" not in coef_spec:
        coef_spec["model_id"] = "v6-champion-2026-12-07"

    con = duckdb.connect(str(wh.duckdb_path))
    try:
        # Verify immutable champion coefficient SHA-256 and Adj R2 against model_registry (fail loudly if tampered!)
        reg_row = con.execute(
            "SELECT coefs_sha256, adj_r2 FROM model_registry WHERE model_id = ?",
            [coef_spec["model_id"]],
        ).fetchone()
        if reg_row:
            expected_sha = str(reg_row[0] or "").strip()
            expected_r2 = reg_row[1]
            if expected_sha and actual_coefs_sha256 != expected_sha:
                raise ValueError(
                    f"Champion coefficient SHA-256 mismatch for {coef_spec['model_id']}: "
                    f"expected={expected_sha} actual={actual_coefs_sha256}"
                )
            if expected_r2 is not None and "adj_r2" in coef_spec:
                if abs(float(coef_spec["adj_r2"]) - float(expected_r2)) > 1e-4:
                    raise ValueError(
                        f"Champion Adj R2 mismatch for {coef_spec['model_id']}: "
                        f"expected={expected_r2} actual={coef_spec['adj_r2']}"
                    )
        # 1-5. Build SQL Gold marts and export to Parquet
        mart_counts: dict[str, int] = {}
        for mart in GOLD_SQL_MARTS:
            sql_text = (SQL_GOLD_DIR / f"{mart}.sql").read_text(encoding="utf-8")
            sql_rendered = sql_text.replace("{{AS_OF_DATE}}", as_of_date)
            con.execute(sql_rendered)
            out_pq = gold_root / f"{mart}.parquet"
            con.execute(f"COPY {mart} TO '{out_pq.as_posix()}' (FORMAT PARQUET)")
            mart_counts[mart] = int(con.execute(f"SELECT COUNT(*) FROM {mart}").fetchone()[0])

        # 6. Build mart_fair_value using Frozen Champion Model (NO weekly refit!)
        score_query = """
        SELECT
            lp.canonical_row_id,
            lp.shop_id,
            lp.shop_name,
            lp.sku_key,
            lp.model_key,
            m.brand,
            lp.ram_gb,
            lp.storage_gb,
            lp.rom_subtype,
            lp.price_mmk,
            lp.observed_at,
            lp.is_fresh_this_week,
            sh.gb6_multi,
            m.panel_type,
            m.has_ois,
            m.has_telephoto,
            m.is_foldable
        FROM mart_latest_prices lp
        JOIN dim_model m ON lp.model_key = m.model_key
        LEFT JOIN dim_spec_history sh ON lp.model_key = sh.model_key
        WHERE lp.stock_status = 'In Stock'
          AND lp.exclude_from_regression = FALSE
          AND lp.ram_gb IS NOT NULL
          AND lp.storage_gb IS NOT NULL
          AND sh.gb6_multi IS NOT NULL
          AND sh.gb6_multi > 0
        """
        cols = [d[0] for d in con.execute(score_query).description]
        raw_score_rows = [dict(zip(cols, r)) for r in con.execute(score_query).fetchall()]

        scored_rows = []
        for r in raw_score_rows:
            scored = score_row_with_frozen_champion(r, coef_spec)
            if scored is not None:
                scored_rows.append(scored)

        fv_pq = gold_root / "mart_fair_value.parquet"
        if scored_rows:
            pa_cols = {f.name: [sr[f.name] for sr in scored_rows] for f in FAIR_VALUE_SCHEMA}
            pq.write_table(pa.table(pa_cols, schema=FAIR_VALUE_SCHEMA), fv_pq)
        else:
            pq.write_table(
                pa.table({f.name: pa.array([], type=f.type) for f in FAIR_VALUE_SCHEMA}, schema=FAIR_VALUE_SCHEMA),
                fv_pq,
            )
        con.execute(f"CREATE OR REPLACE TABLE mart_fair_value AS SELECT * FROM read_parquet('{fv_pq.as_posix()}')")
        mart_counts["mart_fair_value"] = len(scored_rows)

        # Compute weekly prediction drift RMSE
        resids_all = [sr["log_residual"] for sr in scored_rows]
        resids_fresh = [sr["log_residual"] for sr in scored_rows if sr["is_fresh_this_week"]]
        overall_rmse = round(math.sqrt(sum(e * e for e in resids_all) / len(resids_all)), 4) if resids_all else None
        fresh_rmse = round(math.sqrt(sum(e * e for e in resids_fresh) / len(resids_fresh)), 4) if resids_fresh else None
        base_sigma = round(float(coef_spec.get("sigma", 0.175)), 4)
        drift_ratio = round(overall_rmse / base_sigma, 4) if (overall_rmse is not None and base_sigma > 0) else None

        # Gather freshness & shop health summary
        total_active = mart_counts["mart_latest_prices"]
        refreshed_cnt = int(con.execute("SELECT COUNT(*) FROM mart_latest_prices WHERE is_fresh_this_week").fetchone()[0])
        carried_cnt = total_active - refreshed_cnt
        refreshed_pct = round(refreshed_cnt * 100.0 / total_active, 2) if total_active else 0.0

        shop_health_rows = con.execute("SELECT * FROM mart_shop_health").fetchall()
        sh_cols = [d[0] for d in con.execute("SELECT * FROM mart_shop_health").description]
        per_shop = [dict(zip(sh_cols, r)) for r in shop_health_rows]
        shops_total = len(per_shop)
        shops_refreshed = sum(1 for s in per_shop if int(s["refreshed_rows"]) > 0)
        sla_compliant_shops = sum(1 for s in per_shop if bool(s["sla_compliant"]))

        wow_changed = int(con.execute("SELECT COUNT(*) FROM mart_weekly_changes WHERE wow_pct IS NOT NULL AND wow_pct != 0").fetchone()[0])
        wow_weekly_window = int(con.execute("SELECT COUNT(*) FROM mart_weekly_changes WHERE is_weekly_window = TRUE").fetchone()[0])
        wow_exact_7d = int(con.execute("SELECT COUNT(*) FROM mart_weekly_changes WHERE is_exact_7d = TRUE").fetchone()[0])
        wow_needs_review = int(con.execute("SELECT COUNT(*) FROM mart_weekly_changes WHERE needs_review = TRUE").fetchone()[0])
        older_cheaper_cnt = int(con.execute("SELECT COUNT(*) FROM mart_best_offers WHERE older_cheaper_shop IS NOT NULL").fetchone()[0])
    finally:
        con.close()

    # Check Silver SQL assertions
    rec = wh.reconciliation_summary(refresh_date=as_of_date)
    assertions_ok = all(v == 0 for v in rec["sql_assertions"].values())

    release_mode, release_reason = determine_release_mode(
        total_active_catalog=total_active,
        refreshed_pct=refreshed_pct,
        shops_refreshed=shops_refreshed,
        assertions_ok=assertions_ok,
        scored_skus=len(scored_rows),
    )

    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    drift_summary = {
        "champion_model_id": coef_spec["model_id"],
        "champion_coefs_sha256": actual_coefs_sha256,
        "scored_skus_count": len(scored_rows),
        "fresh_scored_skus_count": len(resids_fresh),
        "overall_log_rmse": overall_rmse,
        "fresh_subset_log_rmse": fresh_rmse,
        "champion_baseline_sigma": base_sigma,
        "drift_ratio_vs_sigma": drift_ratio,
        "refit_triggered": False,
    }

    release_manifest = {
        "as_of_date": as_of_date,
        "generated_at": now_iso,
        "release_mode": release_mode,
        "release_reason": release_reason,
        "assertions_ok": assertions_ok,
        "sql_assertions": rec["sql_assertions"],
        "catalog_freshness": {
            "total_active_catalog": total_active,
            "refreshed_count": refreshed_cnt,
            "carried_forward_count": carried_cnt,
            "refreshed_pct": refreshed_pct,
            "shops_total": shops_total,
            "shops_refreshed": shops_refreshed,
            "sla_compliant_shops": sla_compliant_shops,
            "older_cheaper_skus_flagged": older_cheaper_cnt,
        },
        "wow_summary": {
            "total_5key_rows": mart_counts["mart_weekly_changes"],
            "price_changed_count": wow_changed,
            "weekly_window_count": wow_weekly_window,
            "exact_7d_count": wow_exact_7d,
            "needs_review_count": wow_needs_review,
        },
        "gold_mart_counts": mart_counts,
        "champion_scoring": drift_summary,
    }

    freshness_health = {
        "as_of_date": as_of_date,
        "generated_at": now_iso,
        "release_mode": release_mode,
        "release_reason": release_reason,
        "summary": {
            "total_active_catalog": total_active,
            "refreshed_count": refreshed_cnt,
            "carried_forward_count": carried_cnt,
            "refreshed_pct": refreshed_pct,
            "shops_total": shops_total,
            "shops_refreshed": shops_refreshed,
            "sla_compliant_shops": sla_compliant_shops,
        },
        "drift_summary": drift_summary,
        "per_shop": per_shop,
    }

    (gold_root / "release_manifest.json").write_text(
        json.dumps(release_manifest, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (gold_root / "freshness_health.json").write_text(
        json.dumps(freshness_health, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    return release_manifest
