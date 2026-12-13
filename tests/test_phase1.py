"""Phase 1 Acceptance Test Suite (All 9 P0/P1 Criteria)."""
from __future__ import annotations

import os
import subprocess
from pathlib import Path

import duckdb
import pytest

from warehouse.bronze import ingest_bytes, list_bronze_partitions, sha256_file
from warehouse.silver import (
    FROZEN_DEC7_SHA256,
    REPO_ROOT,
    SILVER_TABLES,
    SilverWarehouse,
)

_ENV_SRC = os.environ.get("MSPI_SOURCE_PROJECT_DIR", "").strip()
PROD_PROJ = Path(_ENV_SRC) if _ENV_SRC else (REPO_ROOT / "data" / "local_source")
DEC7_CSV = PROD_PROJ / "myanmar_v6_15shops_2026-12-07.csv"
DEC13_CSV = PROD_PROJ / "pipeline" / "snapshots" / "2026-12-13" / "validated.csv"
DEC13_REPORT = PROD_PROJ / "pipeline" / "snapshots" / "2026-12-13" / "report.json"
HAS_LOCAL_REPLAY = DEC7_CSV.exists() and DEC13_CSV.exists()


@pytest.fixture(scope="module")
def replayed_warehouse(tmp_path_factory: pytest.TempPathFactory) -> SilverWarehouse:
    """Replay read-only Dec 7 baseline + Dec 13 snapshot into an isolated temp warehouse."""
    if not HAS_LOCAL_REPLAY:
        pytest.skip("Local historical replay dataset not configured (set MSPI_SOURCE_PROJECT_DIR)")
    root = tmp_path_factory.mktemp("shadow_wh")
    wh = SilverWarehouse(root)
    wh.seed_from_baseline(DEC7_CSV, baseline_date="2026-12-07")
    wh.ingest_validated_snapshot(DEC13_CSV, "2026-12-13", report_json=DEC13_REPORT)
    return wh


def test_1_dec7_baseline_sha_freeze_and_model_registry(replayed_warehouse: SilverWarehouse) -> None:
    """Criterion 1: Dec 7 baseline SHA is frozen & Champion model registered in model_registry."""
    assert DEC7_CSV.exists(), "Frozen Dec 7 baseline CSV missing"
    assert sha256_file(DEC7_CSV) == FROZEN_DEC7_SHA256

    con = duckdb.connect(str(replayed_warehouse.duckdb_path), read_only=True)
    try:
        row = con.execute(
            "SELECT model_id, status, input_csv_sha256, regression_n, regression_models, adj_r2, wcb_bootstrap_reps "
            "FROM model_registry WHERE model_id = 'v6-champion-2026-12-07'"
        ).fetchone()
    finally:
        con.close()

    assert row is not None
    model_id, status, sha, n, models, adj_r2, wcb = row
    assert model_id == "v6-champion-2026-12-07"
    assert status == "champion_frozen"
    assert sha == FROZEN_DEC7_SHA256
    assert n == 766
    assert models == 177
    assert adj_r2 == pytest.approx(0.9485, abs=1e-4)
    assert wcb == 4999


def test_2_immutable_bronze_rerun_never_overwrites(tmp_path: Path) -> None:
    """Criterion 2: Same-day rerun creates a new run_id and preserves prior raw payload untouched."""
    bronze = tmp_path / "bronze"
    m1 = ingest_bytes(bronze, "2026-12-14", "Phone Bar", b"payload-v1", "txt", "facebook")
    m2 = ingest_bytes(bronze, "2026-12-14", "Phone Bar", b"payload-v2", "txt", "facebook")

    assert m1["run_id"] != m2["run_id"]
    assert m1["content_sha256"] != m2["content_sha256"]

    parts = list_bronze_partitions(bronze, run_date="2026-12-14")
    assert len(parts) == 2

    # Attempting to write to an existing run_id must fail loudly
    with pytest.raises(FileExistsError):
        ingest_bytes(bronze, "2026-12-14", "Phone Bar", b"overwrite-attempt", "txt", "facebook", run_id=m1["run_id"])


def test_3_shop_level_run_ledger_12_shops(replayed_warehouse: SilverWarehouse) -> None:
    """Criterion 3: fact_collection_run records all 12 shops captured on 2026-12-13."""
    con = duckdb.connect(str(replayed_warehouse.duckdb_path), read_only=True)
    try:
        cnt = con.execute(
            "SELECT COUNT(DISTINCT shop_id) FROM fact_collection_run WHERE run_date = '2026-12-13' AND status = 'ok'"
        ).fetchone()[0]
        total_accepted = con.execute(
            "SELECT SUM(accepted_count) FROM fact_collection_run WHERE run_date = '2026-12-13'"
        ).fetchone()[0]
    finally:
        con.close()

    assert cnt == 12
    assert total_accepted == 569


def test_4_silver_parquet_and_duckdb_rebuildable(replayed_warehouse: SilverWarehouse) -> None:
    """Criterion 4: All 8 Silver Parquet tables exist and DuckDB is cleanly rebuildable from Parquet."""
    for tbl in SILVER_TABLES:
        assert replayed_warehouse.parquet_path(tbl).exists(), f"Missing Parquet table: {tbl}"

    replayed_warehouse.rebuild_duckdb_from_parquet()
    con = duckdb.connect(str(replayed_warehouse.duckdb_path), read_only=True)
    try:
        tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
    finally:
        con.close()
    for tbl in SILVER_TABLES:
        assert tbl in tables


def test_5_exact_freshness_reconciliation_228_plus_637_equals_865(replayed_warehouse: SilverWarehouse) -> None:
    """Criterion 5: Active latest catalog = 865 rows (228 refreshed 2026-12-13 + 637 carried forward)."""
    rec = replayed_warehouse.reconciliation_summary(refresh_date="2026-12-13")
    assert rec["active_catalog_total"] == 865
    assert rec["refreshed_count"] == 228
    assert rec["carried_forward_count"] == 637
    assert rec["refreshed_count"] + rec["carried_forward_count"] == rec["active_catalog_total"]
    assert rec["wow_price_changed_count"] == 62
    assert rec["wow_median_pct_change"] == pytest.approx(-0.82, abs=0.02)
    assert all(v == 0 for v in rec["sql_assertions"].values()), f"SQL assertions failed: {rec['sql_assertions']}"


def test_6_13_price_imputed_rows_excluded_from_regression_and_wow(replayed_warehouse: SilverWarehouse) -> None:
    """Criterion 6: 13 Kyaw price-matched rows are flagged in Silver and excluded from regression & WoW."""
    rec = replayed_warehouse.reconciliation_summary(refresh_date="2026-12-13")
    assert rec["price_imputed_flagged_in_fact"] == 13
    assert rec["price_imputed_in_regression_view"] == 0
    assert rec["sql_assertions"]["price_imputed_in_reg_view"] == 0
    assert rec["sql_assertions"]["price_imputed_in_wow_view"] == 0


def test_7_idempotency_rerun_same_snapshot_zero_duplicates(tmp_path: Path) -> None:
    """Criterion 7: Re-running the same snapshot twice yields identical Silver row counts & 0 duplicates."""
    base_csv = DEC7_CSV if HAS_LOCAL_REPLAY else (REPO_ROOT / "sample_data" / "synthetic" / "baseline_2026-12-07.csv")
    snap_csv = DEC13_CSV if HAS_LOCAL_REPLAY else (REPO_ROOT / "sample_data" / "synthetic" / "snapshot_2026-12-13.csv")
    wh = SilverWarehouse(tmp_path / "idem")
    wh.seed_from_baseline(base_csv, baseline_date="2026-12-07")
    wh.ingest_validated_snapshot(snap_csv, "2026-12-13", report_json=DEC13_REPORT if HAS_LOCAL_REPLAY else None)
    rec1 = wh.reconciliation_summary(refresh_date="2026-12-13")

    # Second replay of exact same snapshot
    wh.ingest_validated_snapshot(snap_csv, "2026-12-13", report_json=DEC13_REPORT if HAS_LOCAL_REPLAY else None)
    rec2 = wh.reconciliation_summary(refresh_date="2026-12-13")

    assert rec1["fact_price_observation_total"] == rec2["fact_price_observation_total"]
    assert rec1["active_catalog_total"] == rec2["active_catalog_total"]
    assert rec1["refreshed_count"] == rec2["refreshed_count"]
    assert rec2["sql_assertions"]["dup_fact_obs"] == 0


def test_8_failure_simulation_fb_fails_api_intact(tmp_path: Path) -> None:
    """Criterion 8: When an FB collector fails, API shop history stays intact & run ledger records failed status."""
    wh = SilverWarehouse(tmp_path / "fail_sim")
    base_csv = REPO_ROOT / "sample_data" / "synthetic" / "baseline_2026-12-07.csv"
    snap_csv = REPO_ROOT / "sample_data" / "synthetic" / "snapshot_2026-12-13.csv"
    wh.seed_from_baseline(base_csv, baseline_date="2026-12-07")
    wh.ingest_validated_snapshot(
        snap_csv,
        "2026-12-13",
        failed_shops=[
            {"shop_name": "Phone Bar", "source_type": "facebook", "status": "failed", "error_code": "FB_LOGIN_REQUIRED"}
        ],
    )
    con = duckdb.connect(str(wh.duckdb_path), read_only=True)
    try:
        failed_row = con.execute(
            "SELECT status, error_code, accepted_count FROM fact_collection_run "
            "WHERE run_date = '2026-12-13' AND shop_name = 'Phone Bar'"
        ).fetchone()
        alpha_ok = con.execute(
            "SELECT COUNT(*) FROM v_latest_catalog_reconcile WHERE shop_name = 'Shop Alpha' AND observed_at = '2026-12-13'"
        ).fetchone()[0]
        rej_cnt = con.execute("SELECT COUNT(*) FROM fact_rejected_record").fetchone()[0]
    finally:
        con.close()

    assert failed_row == ("failed", "FB_LOGIN_REQUIRED", 0)
    assert alpha_ok == 2  # API shop refreshed normally despite FB failure
    assert rej_cnt == 1   # Invalid zero-price row routed to dead-letter table


def test_9_synthetic_make_demo_end_to_end() -> None:
    """Criterion 9: `make demo` runs standalone synthetic Bronze -> Silver -> SQL reconciliation cleanly."""
    proc = subprocess.run(
        ["make", "demo"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"make demo failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    assert '"mode": "synthetic_demo"' in proc.stdout
    assert '"active_catalog_total": 10' in proc.stdout
    assert '"refreshed_count": 5' in proc.stdout
    assert '"carried_forward_count": 5' in proc.stdout
    assert '"price_imputed_flagged_in_fact": 1' in proc.stdout
    assert '"price_imputed_in_regression_view": 0' in proc.stdout
