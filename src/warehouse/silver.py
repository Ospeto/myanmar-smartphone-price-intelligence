"""Silver Historical Warehouse built on Parquet + rebuildable DuckDB.

Tables materialized as Parquet under <silver_root>/<table>.parquet and loaded into
<silver_root>/warehouse.duckdb:
  - dim_shop
  - dim_model
  - dim_sku
  - dim_spec_history
  - fact_price_observation
  - fact_collection_run
  - fact_rejected_record
  - model_registry
"""
from __future__ import annotations

import csv
import datetime
import json
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from warehouse.bronze import ingest_file, make_run_id, sha256_file, slugify_shop

REPO_ROOT = Path(__file__).resolve().parents[2]
SQL_RECONCILE = REPO_ROOT / "sql" / "silver" / "reconcile_latest.sql"
SQL_ASSERTIONS = REPO_ROOT / "sql" / "tests" / "assertions.sql"

FROZEN_DEC7_SHA256 = "f1badcb2f9d3e117e5a1298e3340503ba6d063f770818dfe24ee5be83572e7b1"
FROZEN_DEC7_COEFS_PATH = REPO_ROOT / "models" / "v6-champion-2026-12-07.coefs.json"
FROZEN_DEC7_COEFS_SHA256 = "7b1fd0133a5131ed297b2621e021b9c043fe6aea2c8ba3616d7ff930c8645f06"

SHOP_SOURCE_TYPE: dict[str, tuple[str, int]] = {
    "Kyaw Mobile Mawlamyine": ("website_api", 8),
    "Win Mobile World": ("website_api", 8),
    "Mobile King": ("website_api", 8),
    "Innwa": ("website_api", 8),
    "MDrive": ("website_api", 8),
    "mStudio": ("website_api", 8),
    "Phone Bar": ("facebook", 10),
    "Mobile Image": ("facebook", 10),
    "Anycall Mobile": ("facebook", 10),
    "Snowy Mobile": ("facebook", 10),
    "Myayati Mobile": ("facebook", 10),
    "ACT Mobile & Computer Center": ("facebook", 10),
}

SILVER_TABLES = [
    "dim_shop",
    "dim_model",
    "dim_sku",
    "dim_spec_history",
    "fact_price_observation",
    "fact_collection_run",
    "fact_rejected_record",
    "model_registry",
]


def _norm_int(val: Any) -> int | None:
    s = str(val or "").strip()
    if not s or s.lower() in ("na", "nan", "null", "none"):
        return None
    try:
        v = int(round(float(s)))
        return v if v > 0 else None
    except ValueError:
        return None


def _norm_float(val: Any) -> float | None:
    s = str(val or "").strip()
    if not s or s.lower() in ("na", "nan", "null", "none"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def _is_truthy(val: Any) -> bool:
    return str(val or "").strip().lower() in ("true", "1", "yes")


def _norm_stock(val: Any) -> str:
    s = str(val or "").strip()
    if not s:
        return "Unknown"
    low = s.lower()
    if "in stock" in low or low == "instock":
        return "In Stock"
    if "pre" in low:
        return "Preorder"
    if "out" in low or "oos" in low:
        return "Out of Stock"
    return "Unknown"


def _write_parquet(rows: list[dict[str, Any]], schema: pa.Schema, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if rows:
        cols = {field.name: [r.get(field.name) for r in rows] for field in schema}
        table = pa.table(cols, schema=schema)
    else:
        table = pa.table({field.name: pa.array([], type=field.type) for field in schema}, schema=schema)
    pq.write_table(table, path)


def _read_parquet_rows(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return pq.read_table(path).to_pylist()


# Explicit Arrow schemas for all 8 Silver tables
SCHEMAS: dict[str, pa.Schema] = {
    "dim_shop": pa.schema([
        ("shop_id", pa.string()),
        ("shop_name", pa.string()),
        ("city", pa.string()),
        ("channel_tier", pa.string()),
        ("source_type", pa.string()),
        ("sla_days", pa.int32()),
    ]),
    "dim_model": pa.schema([
        ("model_key", pa.string()),
        ("canonical_name", pa.string()),
        ("brand", pa.string()),
        ("soc_name", pa.string()),
        ("panel_type", pa.string()),
        ("refresh_hz", pa.int32()),
        ("battery_mah", pa.int32()),
        ("has_ois", pa.int32()),
        ("has_telephoto", pa.int32()),
        ("is_foldable", pa.int32()),
    ]),
    "dim_sku": pa.schema([
        ("sku_id", pa.string()),
        ("model_key", pa.string()),
        ("ram_gb", pa.int32()),
        ("storage_gb", pa.int32()),
        ("rom_subtype", pa.string()),
    ]),
    "dim_spec_history": pa.schema([
        ("model_key", pa.string()),
        ("effective_from", pa.string()),
        ("soc_name", pa.string()),
        ("gb6_multi", pa.int32()),
        ("battery_mah", pa.int32()),
        ("panel_type", pa.string()),
        ("refresh_hz", pa.int32()),
        ("spec_source_sha256", pa.string()),
    ]),
    "fact_price_observation": pa.schema([
        ("obs_id", pa.string()),
        ("canonical_row_id", pa.int32()),
        ("run_id", pa.string()),
        ("shop_id", pa.string()),
        ("shop_name", pa.string()),
        ("model_key", pa.string()),
        ("ram_gb", pa.int32()),
        ("storage_gb", pa.int32()),
        ("rom_subtype", pa.string()),
        ("stock_status", pa.string()),
        ("ceir_registered", pa.string()),
        ("price_mmk", pa.int64()),
        ("capacity_source", pa.string()),
        ("exclude_from_regression", pa.bool_()),
        ("is_baseline_seed", pa.bool_()),
        ("observed_at", pa.string()),
        ("collected_at", pa.string()),
        ("source_url", pa.string()),
    ]),
    "fact_collection_run": pa.schema([
        ("run_id", pa.string()),
        ("run_date", pa.string()),
        ("shop_id", pa.string()),
        ("shop_name", pa.string()),
        ("source_type", pa.string()),
        ("status", pa.string()),
        ("raw_count", pa.int32()),
        ("accepted_count", pa.int32()),
        ("rejected_count", pa.int32()),
        ("error_code", pa.string()),
        ("collected_at", pa.string()),
    ]),
    "fact_rejected_record": pa.schema([
        ("run_id", pa.string()),
        ("run_date", pa.string()),
        ("shop_id", pa.string()),
        ("shop_name", pa.string()),
        ("model_raw", pa.string()),
        ("price_mmk_raw", pa.string()),
        ("reject_reason", pa.string()),
        ("collected_at", pa.string()),
    ]),
    "model_registry": pa.schema([
        ("model_id", pa.string()),
        ("status", pa.string()),
        ("trained_on_date", pa.string()),
        ("input_csv", pa.string()),
        ("input_csv_sha256", pa.string()),
        ("coefs_sha256", pa.string()),
        ("regression_n", pa.int32()),
        ("regression_models", pa.int32()),
        ("regression_brands", pa.int32()),
        ("adj_r2", pa.float64()),
        ("wcb_bootstrap_reps", pa.int32()),
        ("registered_at", pa.string()),
    ]),
}


class SilverWarehouse:
    """Manages Parquet Silver partitions and rebuildable DuckDB warehouse."""

    def __init__(self, data_root: Path):
        self.data_root = Path(data_root)
        self.bronze_root = self.data_root / "bronze"
        self.silver_root = self.data_root / "silver"
        self.duckdb_path = self.silver_root / "warehouse.duckdb"
        self.silver_root.mkdir(parents=True, exist_ok=True)

    def parquet_path(self, table: str) -> Path:
        return self.silver_root / f"{table}.parquet"

    def seed_from_baseline(
        self,
        baseline_csv: Path,
        *,
        baseline_date: str = "2026-12-07",
        register_champion: bool = True,
        champion_meta: dict[str, Any] | None = None,
        champion_coefs_json: Path | None = None,
    ) -> dict[str, Any]:
        """Seed Silver dims, baseline fact_price_observation, and model_registry from frozen baseline CSV."""
        src = Path(baseline_csv)
        base_sha = sha256_file(src)
        now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
        run_id = f"baseline_{baseline_date.replace('-', '')}"

        # Record immutable Bronze copy for baseline if not yet stored
        bronze_dir = self.bronze_root / f"run_date={baseline_date}"
        if not list(bronze_dir.glob("run_id=*/shop_id=all_shops_baseline/metadata.json")):
            ingest_file(
                self.bronze_root,
                baseline_date,
                "all_shops_baseline",
                src,
                "canonical_baseline",
                run_id=make_run_id(),
            )

        with src.open(newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))

        shops_map: dict[str, dict[str, Any]] = {}
        models_map: dict[str, dict[str, Any]] = {}
        skus_map: dict[str, dict[str, Any]] = {}
        spec_hist: dict[str, dict[str, Any]] = {}
        obs_rows: list[dict[str, Any]] = []
        per_shop_counts: dict[str, int] = defaultdict(int)

        for idx, r in enumerate(rows, start=1):
            shop_name = (r.get("shop") or "").strip()
            shop_id = slugify_shop(shop_name)
            src_type, sla_days = SHOP_SOURCE_TYPE.get(shop_name, ("manual_baseline", 14))
            if shop_id not in shops_map:
                shops_map[shop_id] = {
                    "shop_id": shop_id,
                    "shop_name": shop_name,
                    "city": (r.get("city") or "").strip(),
                    "channel_tier": (r.get("channel_tier") or "").strip(),
                    "source_type": src_type,
                    "sla_days": sla_days,
                }

            mk = (r.get("model_key") or "").strip().lower()
            ram = _norm_int(r.get("ram_gb"))
            sto = _norm_int(r.get("storage_gb"))
            ch = (r.get("rom_subtype") or "Unknown").strip() or "Unknown"
            price = _norm_int(r.get("price_mmk"))
            obs_date = (r.get("date") or baseline_date).strip() or baseline_date

            if mk and mk not in models_map:
                models_map[mk] = {
                    "model_key": mk,
                    "canonical_name": (r.get("canonical_name") or mk).strip(),
                    "brand": (r.get("brand") or "Unknown").strip(),
                    "soc_name": (r.get("soc_name") or "").strip(),
                    "panel_type": (r.get("panel_type") or "").strip(),
                    "refresh_hz": _norm_int(r.get("refresh_hz")),
                    "battery_mah": _norm_int(r.get("battery_mah")),
                    "has_ois": _norm_int(r.get("has_ois")) or 0,
                    "has_telephoto": _norm_int(r.get("has_telephoto")) or 0,
                    "is_foldable": _norm_int(r.get("is_foldable")) or 0,
                }
                spec_hist[mk] = {
                    "model_key": mk,
                    "effective_from": baseline_date,
                    "soc_name": (r.get("soc_name") or "").strip(),
                    "gb6_multi": _norm_int(r.get("gb6_multi")),
                    "battery_mah": _norm_int(r.get("battery_mah")),
                    "panel_type": (r.get("panel_type") or "").strip(),
                    "refresh_hz": _norm_int(r.get("refresh_hz")),
                    "spec_source_sha256": base_sha,
                }

            sku_id = f"{mk}|{ram or ''}|{sto or ''}|{ch}"
            if sku_id not in skus_map:
                skus_map[sku_id] = {
                    "sku_id": sku_id,
                    "model_key": mk,
                    "ram_gb": ram,
                    "storage_gb": sto,
                    "rom_subtype": ch,
                }

            obs_id = f"base:{idx}:{obs_date}"
            obs_rows.append({
                "obs_id": obs_id,
                "canonical_row_id": idx,
                "run_id": run_id,
                "shop_id": shop_id,
                "shop_name": shop_name,
                "model_key": mk,
                "ram_gb": ram,
                "storage_gb": sto,
                "rom_subtype": ch,
                "stock_status": _norm_stock(r.get("stock_status")),
                "ceir_registered": (r.get("ceir_registered") or "Unknown").strip() or "Unknown",
                "price_mmk": price,
                "capacity_source": "baseline_audited" if (ram and sto) else "missing",
                "exclude_from_regression": False,
                "is_baseline_seed": True,
                "observed_at": obs_date,
                "collected_at": now_iso,
                "source_url": (r.get("source_url") or "").strip(),
            })
            per_shop_counts[shop_id] += 1

        # Idempotent merge into existing Silver tables (preserves any later snapshots)
        existing_obs = _read_parquet_rows(self.parquet_path("fact_price_observation"))
        non_base_obs = [o for o in existing_obs if not o.get("is_baseline_seed")]
        all_obs = obs_rows + non_base_obs

        run_rows = _read_parquet_rows(self.parquet_path("fact_collection_run"))
        run_rows = [rr for rr in run_rows if rr["run_id"] != run_id]
        for sid, cnt in sorted(per_shop_counts.items()):
            smeta = shops_map[sid]
            run_rows.append({
                "run_id": run_id,
                "run_date": baseline_date,
                "shop_id": sid,
                "shop_name": smeta["shop_name"],
                "source_type": smeta["source_type"],
                "status": "ok",
                "raw_count": cnt,
                "accepted_count": cnt,
                "rejected_count": 0,
                "error_code": "",
                "collected_at": now_iso,
            })

        reg_rows = _read_parquet_rows(self.parquet_path("model_registry"))
        if register_champion:
            coefs_file = Path(champion_coefs_json) if champion_coefs_json else (
                FROZEN_DEC7_COEFS_PATH if FROZEN_DEC7_COEFS_PATH.exists() else None
            )
            coefs_sha = sha256_file(coefs_file) if (coefs_file and coefs_file.exists()) else FROZEN_DEC7_COEFS_SHA256
            cm = champion_meta or {
                "model_id": "v6-champion-2026-12-07",
                "status": "champion_frozen",
                "trained_on_date": baseline_date,
                "input_csv": src.name,
                "input_csv_sha256": base_sha,
                "coefs_sha256": coefs_sha,
                "regression_n": 766,
                "regression_models": 177,
                "regression_brands": 19,
                "adj_r2": 0.9485,
                "wcb_bootstrap_reps": 4999,
                "registered_at": now_iso,
            }
            if "coefs_sha256" not in cm or not cm["coefs_sha256"]:
                cm["coefs_sha256"] = coefs_sha
            reg_rows = [m for m in reg_rows if m["model_id"] != cm["model_id"]] + [cm]

        rej_rows = _read_parquet_rows(self.parquet_path("fact_rejected_record"))

        _write_parquet(list(shops_map.values()), SCHEMAS["dim_shop"], self.parquet_path("dim_shop"))
        _write_parquet(list(models_map.values()), SCHEMAS["dim_model"], self.parquet_path("dim_model"))
        _write_parquet(list(skus_map.values()), SCHEMAS["dim_sku"], self.parquet_path("dim_sku"))
        _write_parquet(list(spec_hist.values()), SCHEMAS["dim_spec_history"], self.parquet_path("dim_spec_history"))
        _write_parquet(all_obs, SCHEMAS["fact_price_observation"], self.parquet_path("fact_price_observation"))
        _write_parquet(run_rows, SCHEMAS["fact_collection_run"], self.parquet_path("fact_collection_run"))
        _write_parquet(rej_rows, SCHEMAS["fact_rejected_record"], self.parquet_path("fact_rejected_record"))
        _write_parquet(reg_rows, SCHEMAS["model_registry"], self.parquet_path("model_registry"))

        self.rebuild_duckdb_from_parquet()
        return {
            "baseline_sha256": base_sha,
            "baseline_rows": len(obs_rows),
            "shops": len(shops_map),
            "models": len(models_map),
            "skus": len(skus_map),
        }

    def ingest_validated_snapshot(
        self,
        snapshot_csv: Path,
        run_date: str,
        *,
        report_json: Path | None = None,
        failed_shops: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Ingest a dated validated snapshot CSV into Bronze + Silver idempotently.

        Matches eligible rows against baseline canonical_row_id using exact 5-tuple
        or unique-4-tuple (when channel is Unknown) and excludes price_matched rows
        (exclude_from_regression=True) from overwriting canonical baseline prices.
        """
        src = Path(snapshot_csv)
        now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
        bronze_run_id = make_run_id()
        silver_run_id = f"snap_{run_date.replace('-', '')}"

        # Always write an immutable Bronze partition (new run_id on every call)
        ingest_file(
            self.bronze_root,
            run_date,
            "validated_snapshot",
            src,
            "validated_snapshot_csv",
            run_id=bronze_run_id,
        )

        # Load existing Silver tables
        existing_obs = _read_parquet_rows(self.parquet_path("fact_price_observation"))
        base_obs = [o for o in existing_obs if o.get("is_baseline_seed")]
        existing_runs = _read_parquet_rows(self.parquet_path("fact_collection_run"))
        existing_rej = _read_parquet_rows(self.parquet_path("fact_rejected_record"))
        existing_shops = {r["shop_id"]: r for r in _read_parquet_rows(self.parquet_path("dim_shop"))}

        # Index baseline canonical rows for exact reconciliation
        base_5: dict[tuple[str, str, int, int, str], list[int]] = defaultdict(list)
        base_4: dict[tuple[str, str, int, int], list[int]] = defaultdict(list)
        base_4_channels: dict[tuple[str, str, int, int], set[str]] = defaultdict(set)
        for bo in base_obs:
            if bo["ram_gb"] and bo["storage_gb"]:
                k5 = (bo["shop_name"], bo["model_key"], bo["ram_gb"], bo["storage_gb"], bo["rom_subtype"])
                k4 = (bo["shop_name"], bo["model_key"], bo["ram_gb"], bo["storage_gb"])
                base_5[k5].append(bo["canonical_row_id"])
                base_4[k4].append(bo["canonical_row_id"])
                base_4_channels[k4].add(bo["rom_subtype"])

        # Parse snapshot CSV
        with src.open(newline="", encoding="utf-8") as f:
            snap_rows = list(csv.DictReader(f))

        # Group eligible snapshot rows by key for median aggregation (matching canonical merge)
        eligible_5: dict[tuple[str, str, int, int, str], list[dict[str, Any]]] = defaultdict(list)
        eligible_4_unk: dict[tuple[str, str, int, int], list[dict[str, Any]]] = defaultdict(list)
        new_obs: list[dict[str, Any]] = []
        new_rej: list[dict[str, Any]] = []
        shop_stats: dict[str, dict[str, Any]] = {}

        def _ensure_shop_stat(sname: str) -> dict[str, Any]:
            sid = slugify_shop(sname)
            if sid not in shop_stats:
                stype, _ = SHOP_SOURCE_TYPE.get(sname, ("unknown", 14))
                shop_stats[sid] = {
                    "shop_id": sid,
                    "shop_name": sname,
                    "source_type": stype,
                    "raw_count": 0,
                    "accepted_count": 0,
                    "rejected_count": 0,
                    "status": "ok",
                    "error_code": "",
                }
            return shop_stats[sid]

        price_matched_count = 0
        for idx, r in enumerate(snap_rows, start=1):
            shop_name = (r.get("shop") or "").strip()
            shop_id = slugify_shop(shop_name)
            st = _ensure_shop_stat(shop_name)
            st["raw_count"] += 1

            mk = (r.get("model_key") or "").strip().lower()
            price = _norm_int(r.get("price_mmk"))
            if not mk or price is None or price <= 0:
                st["rejected_count"] += 1
                new_rej.append({
                    "run_id": silver_run_id,
                    "run_date": run_date,
                    "shop_id": shop_id,
                    "shop_name": shop_name,
                    "model_raw": (r.get("model_raw") or "").strip(),
                    "price_mmk_raw": str(r.get("price_mmk") or ""),
                    "reject_reason": "missing_model_or_invalid_price",
                    "collected_at": now_iso,
                })
                continue

            ram = _norm_int(r.get("ram_gb"))
            sto = _norm_int(r.get("storage_gb"))
            ch = (r.get("rom_subtype") or "Unknown").strip() or "Unknown"
            cap_src = (r.get("capacity_source") or ("extracted" if (ram and sto) else "missing")).strip()
            excl_reg = _is_truthy(r.get("exclude_from_regression")) or (cap_src == "price_matched")
            obs_date = (r.get("date") or run_date).strip() or run_date
            stock_status = _norm_stock(r.get("stock_status"))
            ceir = (r.get("ceir_registered") or "Unknown").strip() or "Unknown"
            url = (r.get("source_url") or "").strip()

            st["accepted_count"] += 1

            if excl_reg:
                price_matched_count += 1
                # Store auditably in Silver with exclude_from_regression=TRUE and canonical_row_id=None
                new_obs.append({
                    "obs_id": f"{silver_run_id}:pm:{shop_id}:{mk}:{ram or 0}:{sto or 0}:{idx}",
                    "canonical_row_id": None,
                    "run_id": silver_run_id,
                    "shop_id": shop_id,
                    "shop_name": shop_name,
                    "model_key": mk,
                    "ram_gb": ram,
                    "storage_gb": sto,
                    "rom_subtype": ch,
                    "stock_status": stock_status,
                    "ceir_registered": ceir,
                    "price_mmk": price,
                    "capacity_source": cap_src,
                    "exclude_from_regression": True,
                    "is_baseline_seed": False,
                    "observed_at": obs_date,
                    "collected_at": now_iso,
                    "source_url": url,
                })
                continue

            if ram and sto:
                rec = {
                    "shop_id": shop_id,
                    "shop_name": shop_name,
                    "model_key": mk,
                    "ram_gb": ram,
                    "storage_gb": sto,
                    "rom_subtype": ch,
                    "stock_status": stock_status,
                    "ceir_registered": ceir,
                    "price_mmk": price,
                    "capacity_source": cap_src,
                    "observed_at": obs_date,
                    "source_url": url,
                }
                if ch.lower() != "unknown":
                    eligible_5[(shop_name, mk, ram, sto, ch)].append(rec)
                else:
                    eligible_4_unk[(shop_name, mk, ram, sto)].append(rec)
            else:
                # Incomplete capacity row: stored as non-canonical observation (never overwrites baseline)
                new_obs.append({
                    "obs_id": f"{silver_run_id}:inc:{shop_id}:{mk}:{ch}:{idx}",
                    "canonical_row_id": None,
                    "run_id": silver_run_id,
                    "shop_id": shop_id,
                    "shop_name": shop_name,
                    "model_key": mk,
                    "ram_gb": ram,
                    "storage_gb": sto,
                    "rom_subtype": ch,
                    "stock_status": stock_status,
                    "ceir_registered": ceir,
                    "price_mmk": price,
                    "capacity_source": cap_src,
                    "exclude_from_regression": False,
                    "is_baseline_seed": False,
                    "observed_at": obs_date,
                    "collected_at": now_iso,
                    "source_url": url,
                })

        # Match baseline canonical rows using exact 5-tuple or unique-4-tuple rule
        matched_canonical_ids: set[int] = set()
        consumed_5: set[tuple[str, str, int, int, str]] = set()
        consumed_4: set[tuple[str, str, int, int]] = set()

        for bo in base_obs:
            if not (bo["ram_gb"] and bo["storage_gb"]):
                continue
            k5 = (bo["shop_name"], bo["model_key"], bo["ram_gb"], bo["storage_gb"], bo["rom_subtype"])
            k4 = (bo["shop_name"], bo["model_key"], bo["ram_gb"], bo["storage_gb"])
            cands = None
            if k5 in eligible_5:
                cands = eligible_5[k5]
                consumed_5.add(k5)
            elif k4 in eligible_4_unk and len(base_4_channels[k4]) == 1:
                cands = eligible_4_unk[k4]
                consumed_4.add(k4)

            if cands:
                med_price = int(round(statistics.median(c["price_mmk"] for c in cands)))
                first_url = next((c["source_url"] for c in cands if c["source_url"]), bo["source_url"])
                obs_dt = cands[0]["observed_at"]
                cap_src = cands[0]["capacity_source"]
                cid = bo["canonical_row_id"]
                matched_canonical_ids.add(cid)
                new_obs.append({
                    "obs_id": f"{silver_run_id}:cid:{cid}",
                    "canonical_row_id": cid,
                    "run_id": silver_run_id,
                    "shop_id": bo["shop_id"],
                    "shop_name": bo["shop_name"],
                    "model_key": bo["model_key"],
                    "ram_gb": bo["ram_gb"],
                    "storage_gb": bo["storage_gb"],
                    "rom_subtype": bo["rom_subtype"],
                    "stock_status": bo["stock_status"],
                    "ceir_registered": bo["ceir_registered"],
                    "price_mmk": med_price,
                    "capacity_source": cap_src,
                    "exclude_from_regression": False,
                    "is_baseline_seed": False,
                    "observed_at": obs_dt,
                    "collected_at": now_iso,
                    "source_url": first_url,
                })

        # Append unmatched eligible new-SKU observations (canonical_row_id=None)
        unmatched_idx = 0
        for k5, cands in eligible_5.items():
            if k5 in consumed_5:
                continue
            unmatched_idx += 1
            c0 = cands[0]
            med_price = int(round(statistics.median(c["price_mmk"] for c in cands)))
            new_obs.append({
                "obs_id": f"{silver_run_id}:new5:{unmatched_idx}",
                "canonical_row_id": None,
                "run_id": silver_run_id,
                "shop_id": c0["shop_id"],
                "shop_name": c0["shop_name"],
                "model_key": c0["model_key"],
                "ram_gb": c0["ram_gb"],
                "storage_gb": c0["storage_gb"],
                "rom_subtype": c0["rom_subtype"],
                "stock_status": c0["stock_status"],
                "ceir_registered": c0["ceir_registered"],
                "price_mmk": med_price,
                "capacity_source": c0["capacity_source"],
                "exclude_from_regression": False,
                "is_baseline_seed": False,
                "observed_at": c0["observed_at"],
                "collected_at": now_iso,
                "source_url": c0["source_url"],
            })
        for k4, cands in eligible_4_unk.items():
            if k4 in consumed_4:
                continue
            unmatched_idx += 1
            c0 = cands[0]
            med_price = int(round(statistics.median(c["price_mmk"] for c in cands)))
            new_obs.append({
                "obs_id": f"{silver_run_id}:new4:{unmatched_idx}",
                "canonical_row_id": None,
                "run_id": silver_run_id,
                "shop_id": c0["shop_id"],
                "shop_name": c0["shop_name"],
                "model_key": c0["model_key"],
                "ram_gb": c0["ram_gb"],
                "storage_gb": c0["storage_gb"],
                "rom_subtype": c0["rom_subtype"],
                "stock_status": c0["stock_status"],
                "ceir_registered": c0["ceir_registered"],
                "price_mmk": med_price,
                "capacity_source": c0["capacity_source"],
                "exclude_from_regression": False,
                "is_baseline_seed": False,
                "observed_at": c0["observed_at"],
                "collected_at": now_iso,
                "source_url": c0["source_url"],
            })

        # Add any explicitly failed shops (e.g., FB login failure simulation) to run ledger
        for fs in failed_shops or []:
            sname = fs["shop_name"]
            sid = slugify_shop(sname)
            stype, _ = SHOP_SOURCE_TYPE.get(sname, (fs.get("source_type", "facebook"), 10))
            shop_stats[sid] = {
                "shop_id": sid,
                "shop_name": sname,
                "source_type": fs.get("source_type", stype),
                "raw_count": 0,
                "accepted_count": 0,
                "rejected_count": 0,
                "status": fs.get("status", "failed"),
                "error_code": fs.get("error_code", "COLLECTOR_ERROR"),
            }

        # Idempotent replace for this silver_run_id (re-running same snapshot yields 0 duplicates)
        kept_obs = [o for o in existing_obs if o["run_id"] != silver_run_id]
        kept_runs = [rr for rr in existing_runs if rr["run_id"] != silver_run_id]
        kept_rej = [rj for rj in existing_rej if rj["run_id"] != silver_run_id]

        new_run_rows = [
            {
                "run_id": silver_run_id,
                "run_date": run_date,
                "shop_id": s["shop_id"],
                "shop_name": s["shop_name"],
                "source_type": s["source_type"],
                "status": s["status"],
                "raw_count": s["raw_count"],
                "accepted_count": s["accepted_count"],
                "rejected_count": s["rejected_count"],
                "error_code": s["error_code"],
                "collected_at": now_iso,
            }
            for s in sorted(shop_stats.values(), key=lambda x: x["shop_id"])
        ]

        _write_parquet(kept_obs + new_obs, SCHEMAS["fact_price_observation"], self.parquet_path("fact_price_observation"))
        _write_parquet(kept_runs + new_run_rows, SCHEMAS["fact_collection_run"], self.parquet_path("fact_collection_run"))
        _write_parquet(kept_rej + new_rej, SCHEMAS["fact_rejected_record"], self.parquet_path("fact_rejected_record"))

        # Ensure any new shop appears in dim_shop
        for sid, s in shop_stats.items():
            if sid not in existing_shops:
                _, sla = SHOP_SOURCE_TYPE.get(s["shop_name"], ("unknown", 14))
                existing_shops[sid] = {
                    "shop_id": sid,
                    "shop_name": s["shop_name"],
                    "city": "Unknown",
                    "channel_tier": "Unknown",
                    "source_type": s["source_type"],
                    "sla_days": sla,
                }
        _write_parquet(list(existing_shops.values()), SCHEMAS["dim_shop"], self.parquet_path("dim_shop"))

        self.rebuild_duckdb_from_parquet()
        return {
            "bronze_run_id": bronze_run_id,
            "silver_run_id": silver_run_id,
            "snapshot_rows": len(snap_rows),
            "shops_in_ledger": len(new_run_rows),
            "canonical_refreshed": len(matched_canonical_ids),
            "price_matched_flagged": price_matched_count,
            "rejected_count": len(new_rej),
        }

    def rebuild_duckdb_from_parquet(self) -> Path:
        """Rebuild warehouse.duckdb cleanly from Silver Parquet files + SQL views."""
        if self.duckdb_path.exists():
            self.duckdb_path.unlink()
        con = duckdb.connect(str(self.duckdb_path))
        try:
            for tbl in SILVER_TABLES:
                pq_path = self.parquet_path(tbl)
                if pq_path.exists():
                    con.execute(f"CREATE TABLE {tbl} AS SELECT * FROM read_parquet('{pq_path.as_posix()}')")
            if SQL_RECONCILE.exists():
                con.execute(SQL_RECONCILE.read_text(encoding="utf-8"))
        finally:
            con.close()
        return self.duckdb_path

    def reconciliation_summary(self, refresh_date: str = "2026-12-13") -> dict[str, Any]:
        """Query DuckDB Silver views and return exact reconciliation & quality assertion metrics."""
        con = duckdb.connect(str(self.duckdb_path), read_only=True)
        try:
            total_latest = con.execute("SELECT COUNT(*) FROM v_latest_catalog_reconcile").fetchone()[0]
            refreshed = con.execute(
                "SELECT COUNT(*) FROM v_latest_catalog_reconcile WHERE observed_at = ?", [refresh_date]
            ).fetchone()[0]
            carried = con.execute(
                "SELECT COUNT(*) FROM v_latest_catalog_reconcile WHERE observed_at < ?", [refresh_date]
            ).fetchone()[0]
            excl_fact = con.execute(
                "SELECT COUNT(*) FROM fact_price_observation WHERE exclude_from_regression = TRUE"
            ).fetchone()[0]
            excl_in_reg = con.execute(
                "SELECT COUNT(*) FROM v_regression_eligible_observations WHERE exclude_from_regression = TRUE"
            ).fetchone()[0]
            wow_changed = con.execute(
                "SELECT COUNT(*) FROM v_wow_price_changes WHERE current_price_mmk != base_price_mmk"
            ).fetchone()[0]
            wow_med = con.execute(
                "SELECT MEDIAN(pct_change) FROM v_wow_price_changes WHERE current_price_mmk != base_price_mmk"
            ).fetchone()[0]
            fact_total = con.execute("SELECT COUNT(*) FROM fact_price_observation").fetchone()[0]
            shops_cnt = con.execute("SELECT COUNT(*) FROM dim_shop").fetchone()[0]

            # Run SQL assertions
            assertions = {}
            if SQL_ASSERTIONS.exists():
                raw_sql = SQL_ASSERTIONS.read_text(encoding="utf-8")
                for stmt in [s.strip() for s in raw_sql.split(";") if s.strip()]:
                    lines = [ln for ln in stmt.splitlines() if not ln.strip().startswith("--")]
                    if not "\n".join(lines).strip():
                        continue
                    row = con.execute(stmt).fetchone()
                    if row:
                        assertions[str(row[0])] = int(row[1])

            return {
                "active_catalog_total": int(total_latest),
                "refreshed_count": int(refreshed),
                "carried_forward_count": int(carried),
                "price_imputed_flagged_in_fact": int(excl_fact),
                "price_imputed_in_regression_view": int(excl_in_reg),
                "wow_price_changed_count": int(wow_changed),
                "wow_median_pct_change": round(float(wow_med), 2) if wow_med is not None else 0.0,
                "fact_price_observation_total": int(fact_total),
                "dim_shop_count": int(shops_cnt),
                "sql_assertions": assertions,
            }
        finally:
            con.close()
