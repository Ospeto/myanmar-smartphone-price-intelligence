"""CLI entry point for Shadow DuckDB + Parquet Pipeline (Phase 1 Silver + Phase 2 Gold)."""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

from warehouse.gold import build_gold_layer
from warehouse.silver import FROZEN_DEC7_COEFS_PATH, REPO_ROOT, SilverWarehouse

_ENV_SRC = os.environ.get("MSPI_SOURCE_PROJECT_DIR", "").strip()
PROD_PROJ = Path(_ENV_SRC) if _ENV_SRC else (REPO_ROOT / "data" / "local_source")
DEFAULT_BASELINE = PROD_PROJ / "myanmar_v6_15shops_2026-12-07.csv"
DEFAULT_DEC13 = PROD_PROJ / "pipeline" / "snapshots" / "2026-12-13" / "validated.csv"
DEFAULT_DEC13_REPORT = PROD_PROJ / "pipeline" / "snapshots" / "2026-12-13" / "report.json"
DEFAULT_CHAMPION_COEFS = FROZEN_DEC7_COEFS_PATH

SYNTH_DIR = REPO_ROOT / "sample_data" / "synthetic"


def cmd_replay() -> int:
    wh = SilverWarehouse(REPO_ROOT / "data")
    seed_res = wh.seed_from_baseline(
        DEFAULT_BASELINE,
        baseline_date="2026-12-07",
        champion_coefs_json=DEFAULT_CHAMPION_COEFS if DEFAULT_CHAMPION_COEFS.exists() else None,
    )
    snap_res = wh.ingest_validated_snapshot(
        DEFAULT_DEC13,
        "2026-12-13",
        report_json=DEFAULT_DEC13_REPORT if DEFAULT_DEC13_REPORT.exists() else None,
    )
    rec = wh.reconciliation_summary(refresh_date="2026-12-13")
    out = {"mode": "replay", "seed": seed_res, "snapshot": snap_res, "reconciliation": rec}
    print(json.dumps(out, indent=2))
    bad = {k: v for k, v in rec["sql_assertions"].items() if v != 0}
    return 0 if not bad else 1


def cmd_gold() -> int:
    wh = SilverWarehouse(REPO_ROOT / "data")
    if not wh.duckdb_path.exists():
        wh.seed_from_baseline(
            DEFAULT_BASELINE,
            baseline_date="2026-12-07",
            champion_coefs_json=DEFAULT_CHAMPION_COEFS if DEFAULT_CHAMPION_COEFS.exists() else None,
        )
        wh.ingest_validated_snapshot(
            DEFAULT_DEC13,
            "2026-12-13",
            report_json=DEFAULT_DEC13_REPORT if DEFAULT_DEC13_REPORT.exists() else None,
        )
    manifest = build_gold_layer(
        wh,
        as_of_date="2026-12-13",
        coefs_json=DEFAULT_CHAMPION_COEFS,
        model_id="v6-champion-2026-12-07",
    )
    print(json.dumps(manifest, indent=2))
    return 0 if manifest["assertions_ok"] and manifest["release_mode"] != "INVALID" else 1


def cmd_demo() -> int:
    demo_root = REPO_ROOT / "data" / "demo"
    wh = SilverWarehouse(demo_root)
    base_csv = SYNTH_DIR / "baseline_2026-12-07.csv"
    snap_csv = SYNTH_DIR / "snapshot_2026-12-13.csv"
    demo_coefs = SYNTH_DIR / "champion_coefs_demo.json"
    seed_res = wh.seed_from_baseline(
        base_csv,
        baseline_date="2026-12-07",
        champion_coefs_json=demo_coefs,
        champion_meta={
            "model_id": "synthetic-champion-demo",
            "status": "champion_frozen",
            "trained_on_date": "2026-12-07",
            "input_csv": base_csv.name,
            "input_csv_sha256": "synthetic_demo_fixture",
            "regression_n": 9,
            "regression_models": 6,
            "regression_brands": 5,
            "adj_r2": 0.9500,
            "wcb_bootstrap_reps": 4999,
            "registered_at": "2026-12-07T00:00:00+00:00",
        },
    )
    snap_res = wh.ingest_validated_snapshot(snap_csv, "2026-12-13")
    rec = wh.reconciliation_summary(refresh_date="2026-12-13")
    gold_manifest = build_gold_layer(
        wh,
        as_of_date="2026-12-13",
        coefs_json=demo_coefs,
        model_id="synthetic-champion-demo",
    )
    out = {
        "mode": "synthetic_demo",
        "seed": seed_res,
        "snapshot": snap_res,
        "reconciliation": rec,
        "gold_manifest": gold_manifest,
    }
    print(json.dumps(out, indent=2))
    bad = {k: v for k, v in rec["sql_assertions"].items() if v != 0}
    return 0 if (not bad and gold_manifest["release_mode"] != "INVALID") else 1


def main() -> int:
    cmd = sys.argv[1] if len(sys.argv) > 1 else "demo"
    if cmd == "replay":
        return cmd_replay()
    if cmd == "gold":
        return cmd_gold()
    if cmd == "demo":
        return cmd_demo()
    print("Usage: python -m warehouse.cli [demo|replay|gold]", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
