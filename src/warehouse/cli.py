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


def _discover_snapshots(as_of_date: str | None = None) -> list[tuple[str, Path, Path | None]]:
    """Find dated validated.csv snapshots chronologically up to as_of_date."""
    snaps_dir = PROD_PROJ / "pipeline" / "snapshots"
    found: list[tuple[str, Path, Path | None]] = []
    if snaps_dir.exists():
        for d in sorted(snaps_dir.iterdir()):
            if not d.is_dir():
                continue
            name = d.name
            if len(name) != 10 or name[4] != "-" or name[7] != "-":
                continue
            if as_of_date and name > as_of_date:
                continue
            vcsv = d / "validated.csv"
            if vcsv.exists():
                rjson = d / "report.json"
                found.append((name, vcsv, rjson if rjson.exists() else None))
    if not found and DEFAULT_DEC13.exists():
        found.append(("2026-12-13", DEFAULT_DEC13, DEFAULT_DEC13_REPORT if DEFAULT_DEC13_REPORT.exists() else None))
    return found


def _parse_date_arg(argv: list[str]) -> str | None:
    for idx, a in enumerate(argv):
        if a.startswith("--date="):
            return a.split("=", 1)[1].strip()
        if a == "--date" and idx + 1 < len(argv):
            return argv[idx + 1].strip()
    env_d = os.environ.get("MSPI_RUN_DATE", "").strip()
    return env_d or None


def cmd_replay(as_of_date: str | None = None) -> int:
    wh = SilverWarehouse(REPO_ROOT / "data")
    seed_res = wh.seed_from_baseline(
        DEFAULT_BASELINE,
        baseline_date="2026-12-07",
        champion_coefs_json=DEFAULT_CHAMPION_COEFS if DEFAULT_CHAMPION_COEFS.exists() else None,
    )
    snapshots = _discover_snapshots(as_of_date)
    snap_results = []
    latest_date = as_of_date or "2026-12-13"
    for snap_date, vcsv, rjson in snapshots:
        snap_results.append(
            wh.ingest_validated_snapshot(
                vcsv,
                snap_date,
                report_json=rjson,
            )
        )
        latest_date = snap_date
    rec = wh.reconciliation_summary(refresh_date=latest_date)
    out = {
        "mode": "replay",
        "as_of_date": latest_date,
        "seed": seed_res,
        "snapshot": snap_results[-1] if snap_results else None,
        "snapshots_ingested": len(snap_results),
        "reconciliation": rec,
    }
    print(json.dumps(out, indent=2))
    bad = {k: v for k, v in rec["sql_assertions"].items() if v != 0}
    return 0 if not bad else 1


def cmd_gold(as_of_date: str | None = None) -> int:
    wh = SilverWarehouse(REPO_ROOT / "data")
    snapshots = _discover_snapshots(as_of_date)
    latest_date = as_of_date or (snapshots[-1][0] if snapshots else "2026-12-13")
    if not wh.duckdb_path.exists():
        wh.seed_from_baseline(
            DEFAULT_BASELINE,
            baseline_date="2026-12-07",
            champion_coefs_json=DEFAULT_CHAMPION_COEFS if DEFAULT_CHAMPION_COEFS.exists() else None,
        )
        for snap_date, vcsv, rjson in snapshots:
            wh.ingest_validated_snapshot(vcsv, snap_date, report_json=rjson)
    manifest = build_gold_layer(
        wh,
        as_of_date=latest_date,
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
    as_of_date = _parse_date_arg(sys.argv[2:])
    if cmd == "replay":
        return cmd_replay(as_of_date)
    if cmd == "gold":
        return cmd_gold(as_of_date)
    if cmd == "demo":
        return cmd_demo()
    print("Usage: python -m warehouse.cli [demo|replay|gold] [--date=YYYY-MM-DD]", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
