"""Phase 2 Acceptance Test Suite — 6 Gold SQL Marts, Frozen Champion Scoring & Freshness Health."""
from __future__ import annotations

import json
import math
import os
import subprocess
from pathlib import Path

import duckdb
import pytest

from warehouse.gold import (
    ALL_GOLD_MARTS,
    build_gold_layer,
    determine_release_mode,
    score_row_with_frozen_champion,
)
from warehouse.silver import REPO_ROOT, SilverWarehouse

_ENV_SRC = os.environ.get("MSPI_SOURCE_PROJECT_DIR", "").strip()
PROD_PROJ = Path(_ENV_SRC) if _ENV_SRC else (REPO_ROOT / "data" / "local_source")
DEC7_CSV = PROD_PROJ / "myanmar_v6_15shops_2026-12-07.csv"
DEC13_CSV = PROD_PROJ / "pipeline" / "snapshots" / "2026-12-13" / "validated.csv"
DEC13_REPORT = PROD_PROJ / "pipeline" / "snapshots" / "2026-12-13" / "report.json"
CHAMPION_COEFS = PROD_PROJ / "v6_hedonic_coefs.json"
HAS_LOCAL_REPLAY = DEC7_CSV.exists() and DEC13_CSV.exists() and CHAMPION_COEFS.exists()


@pytest.fixture(scope="module")
def gold_replay(tmp_path_factory: pytest.TempPathFactory) -> tuple[SilverWarehouse, dict]:
    if not HAS_LOCAL_REPLAY:
        pytest.skip("Local historical replay dataset not configured (set MSPI_SOURCE_PROJECT_DIR)")
    root = tmp_path_factory.mktemp("gold_wh")
    wh = SilverWarehouse(root)
    wh.seed_from_baseline(DEC7_CSV, baseline_date="2026-12-07")
    wh.ingest_validated_snapshot(DEC13_CSV, "2026-12-13", report_json=DEC13_REPORT)
    manifest = build_gold_layer(
        wh,
        as_of_date="2026-12-13",
        coefs_json=CHAMPION_COEFS,
        model_id="v6-champion-2026-12-07",
    )
    return wh, manifest


def test_p2_1_all_six_gold_marts_exist_parquet_and_duckdb(gold_replay: tuple[SilverWarehouse, dict]) -> None:
    wh, manifest = gold_replay
    gold_dir = wh.data_root / "gold"
    con = duckdb.connect(str(wh.duckdb_path), read_only=True)
    try:
        tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
    finally:
        con.close()

    for mart in ALL_GOLD_MARTS:
        assert (gold_dir / f"{mart}.parquet").exists(), f"Missing Gold Parquet: {mart}"
        assert mart in tables, f"Missing Gold DuckDB table: {mart}"
        assert manifest["gold_mart_counts"][mart] > 0

    assert (gold_dir / "release_manifest.json").exists()
    assert (gold_dir / "freshness_health.json").exists()


def test_p2_2_latest_prices_and_partial_release_mode(gold_replay: tuple[SilverWarehouse, dict]) -> None:
    wh, manifest = gold_replay
    cf = manifest["catalog_freshness"]
    assert cf["total_active_catalog"] == 865
    assert cf["refreshed_count"] == 228
    assert cf["carried_forward_count"] == 637
    assert cf["shops_total"] == 15
    assert cf["shops_refreshed"] == 9
    assert manifest["release_mode"] == "PARTIAL"
    assert manifest["assertions_ok"] is True

    health = json.loads((wh.data_root / "gold" / "freshness_health.json").read_text(encoding="utf-8"))
    assert health["release_mode"] == "PARTIAL"
    assert health["summary"]["refreshed_count"] == 228
    assert health["summary"]["carried_forward_count"] == 637
    assert len(health["per_shop"]) == 15


def test_p2_3_weekly_changes_strict_5key_and_exclusions(gold_replay: tuple[SilverWarehouse, dict]) -> None:
    wh, _ = gold_replay
    con = duckdb.connect(str(wh.duckdb_path), read_only=True)
    try:
        unknown_ch = con.execute("SELECT COUNT(*) FROM mart_weekly_changes WHERE rom_subtype = 'Unknown'").fetchone()[0]
        changed = con.execute("SELECT COUNT(*) FROM mart_weekly_changes WHERE wow_pct IS NOT NULL AND wow_pct != 0").fetchone()[0]
        null_prior = con.execute("SELECT COUNT(*) FROM mart_weekly_changes WHERE prev_price_mmk IS NULL AND wow_pct IS NULL").fetchone()[0]
        bad_null = con.execute("SELECT COUNT(*) FROM mart_weekly_changes WHERE prev_price_mmk IS NULL AND wow_pct IS NOT NULL").fetchone()[0]
        # Verify zero price-imputed rows leaked into mart_weekly_changes
        imputed_leak = con.execute(
            """
            SELECT COUNT(*) FROM mart_weekly_changes w
            JOIN fact_price_observation o
              ON w.shop_id = o.shop_id
             AND w.model_key = o.model_key
             AND w.ram_gb = o.ram_gb
             AND w.storage_gb = o.storage_gb
             AND w.rom_subtype = o.rom_subtype
             AND w.curr_observed_at = o.observed_at
            WHERE o.exclude_from_regression = TRUE
            """
        ).fetchone()[0]
    finally:
        con.close()

    assert unknown_ch == 0
    assert changed > 0
    assert null_prior > 0
    assert bad_null == 0
    assert imputed_leak == 0


def test_p2_4_best_offers_and_sku_history_sparklines(gold_replay: tuple[SilverWarehouse, dict]) -> None:
    wh, _ = gold_replay
    con = duckdb.connect(str(wh.duckdb_path), read_only=True)
    try:
        neg_savings = con.execute("SELECT COUNT(*) FROM mart_best_offers WHERE savings_vs_median_mmk < 0").fetchone()[0]
        multi_week_skus = con.execute(
            "SELECT COUNT(*) FROM (SELECT sku_key FROM mart_sku_history GROUP BY sku_key HAVING COUNT(DISTINCT observed_at) >= 2)"
        ).fetchone()[0]
    finally:
        con.close()

    assert neg_savings == 0
    assert multi_week_skus > 100


def test_p2_5_frozen_champion_scoring_exact_reproduction(gold_replay: tuple[SilverWarehouse, dict]) -> None:
    wh, manifest = gold_replay
    cs = manifest["champion_scoring"]
    assert cs["champion_model_id"] == "v6-champion-2026-12-07"
    assert cs["scored_skus_count"] == 766
    assert cs["refit_triggered"] is False
    assert cs["overall_log_rmse"] is not None and 0.05 < cs["overall_log_rmse"] < 0.40
    assert cs["fresh_subset_log_rmse"] is not None and 0.05 < cs["fresh_subset_log_rmse"] < 0.40

    # Verify exact mathematical reproduction against v6_hedonic_coefs.json on a real scored row
    coef_spec = json.loads(CHAMPION_COEFS.read_text(encoding="utf-8"))
    con = duckdb.connect(str(wh.duckdb_path), read_only=True)
    try:
        sample = con.execute(
            """
            SELECT fv.canonical_row_id, fv.shop_id, fv.shop_name, fv.sku_key, fv.model_key,
                   fv.brand, fv.ram_gb, fv.storage_gb, fv.rom_subtype, fv.actual_price_mmk,
                   fv.predicted_fair_mmk, fv.pred_ci95_low_mmk, fv.pred_ci95_high_mmk,
                   fv.observed_at, fv.is_fresh_this_week,
                   sh.gb6_multi, m.panel_type, m.has_ois, m.has_telephoto, m.is_foldable
            FROM mart_fair_value fv
            JOIN dim_model m ON fv.model_key = m.model_key
            JOIN dim_spec_history sh ON fv.model_key = sh.model_key
            LIMIT 1
            """
        ).fetchone()
        bad_ci = con.execute(
            "SELECT COUNT(*) FROM mart_fair_value WHERE NOT (pred_ci95_low_mmk < predicted_fair_mmk AND predicted_fair_mmk < pred_ci95_high_mmk)"
        ).fetchone()[0]
    finally:
        con.close()

    assert bad_ci == 0
    assert sample is not None
    recomputed = score_row_with_frozen_champion(
        {
            "canonical_row_id": sample[0],
            "shop_id": sample[1],
            "shop_name": sample[2],
            "sku_key": sample[3],
            "model_key": sample[4],
            "brand": sample[5],
            "ram_gb": sample[6],
            "storage_gb": sample[7],
            "rom_subtype": sample[8],
            "price_mmk": sample[9],
            "observed_at": sample[13],
            "is_fresh_this_week": sample[14],
            "gb6_multi": sample[15],
            "panel_type": sample[16],
            "has_ois": sample[17],
            "has_telephoto": sample[18],
            "is_foldable": sample[19],
        },
        coef_spec,
    )
    assert recomputed is not None
    assert recomputed["predicted_fair_mmk"] == sample[10]
    assert recomputed["pred_ci95_low_mmk"] == sample[11]
    assert recomputed["pred_ci95_high_mmk"] == sample[12]


def test_p2_6_release_mode_state_machine() -> None:
    assert determine_release_mode(total_active_catalog=865, refreshed_pct=80.0, shops_refreshed=12, assertions_ok=True, scored_skus=766)[0] == "FULL"
    assert determine_release_mode(total_active_catalog=865, refreshed_pct=26.36, shops_refreshed=9, assertions_ok=True, scored_skus=766)[0] == "PARTIAL"
    assert determine_release_mode(total_active_catalog=865, refreshed_pct=10.0, shops_refreshed=4, assertions_ok=True, scored_skus=766)[0] == "STALE"
    assert determine_release_mode(total_active_catalog=865, refreshed_pct=80.0, shops_refreshed=12, assertions_ok=False, scored_skus=766)[0] == "INVALID"


def test_p2_7_synthetic_make_demo_builds_gold_and_manifests() -> None:
    proc = subprocess.run(
        ["make", "demo"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"make demo failed:\n{proc.stdout}\n{proc.stderr}"
    assert '"gold_manifest"' in proc.stdout
    assert '"mart_fair_value": 9' in proc.stdout
    demo_gold = REPO_ROOT / "data" / "demo" / "gold"
    for mart in ALL_GOLD_MARTS:
        assert (demo_gold / f"{mart}.parquet").exists()
    assert (demo_gold / "release_manifest.json").exists()
    assert (demo_gold / "freshness_health.json").exists()
