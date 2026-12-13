"""Immutable Bronze ingestion layer.

Partitions raw payloads under:
  <bronze_root>/run_date=YYYY-MM-DD/run_id=YYYYMMDDTHHMMSS_<short>/shop_id=<shop_slug>/
      raw.<ext>
      metadata.json

Same-day reruns always mint a fresh run_id and NEVER overwrite existing raw files.
"""
from __future__ import annotations

import datetime
import hashlib
import json
import re
import secrets
import shutil
from pathlib import Path
from typing import Any


PARSER_VERSION = "phase1-v1.0.0"


def slugify_shop(shop_name: str) -> str:
    s = re.sub(r"[^a-z0-9]+", "_", (shop_name or "unknown").strip().lower()).strip("_")
    return s or "unknown"


def make_run_id(now_utc: datetime.datetime | None = None) -> str:
    ts = (now_utc or datetime.datetime.now(datetime.timezone.utc)).strftime("%Y%m%dT%H%M%S")
    return f"{ts}_{secrets.token_hex(3)}"


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def ingest_file(
    bronze_root: Path,
    run_date: str,
    shop_name: str,
    source_path: Path,
    source_type: str,
    *,
    run_id: str | None = None,
    row_count: int | None = None,
    status: str = "ok",
    error_code: str = "",
    parser_version: str = PARSER_VERSION,
) -> dict[str, Any]:
    """Copy a raw source file into an immutable Bronze partition with metadata.json."""
    src = Path(source_path)
    if not src.exists():
        raise FileNotFoundError(f"Bronze source file not found: {src}")

    rid = run_id or make_run_id()
    shop_id = slugify_shop(shop_name)
    ext = src.suffix.lstrip(".") or "dat"
    part_dir = Path(bronze_root) / f"run_date={run_date}" / f"run_id={rid}" / f"shop_id={shop_id}"
    raw_dest = part_dir / f"raw.{ext}"
    meta_dest = part_dir / "metadata.json"

    if raw_dest.exists() or meta_dest.exists():
        raise FileExistsError(f"Immutable Bronze partition already exists: {part_dir}")

    part_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, raw_dest)

    content_hash = sha256_file(raw_dest)
    meta = {
        "run_date": run_date,
        "run_id": rid,
        "shop_id": shop_id,
        "shop_name": shop_name,
        "source_type": source_type,
        "parser_version": parser_version,
        "collected_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "source_origin": str(src),
        "raw_filename": raw_dest.name,
        "content_sha256": content_hash,
        "byte_size": raw_dest.stat().st_size,
        "row_count": row_count,
        "status": status,
        "error_code": error_code,
    }
    meta_dest.write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    return meta


def ingest_bytes(
    bronze_root: Path,
    run_date: str,
    shop_name: str,
    payload: bytes,
    ext: str,
    source_type: str,
    *,
    run_id: str | None = None,
    row_count: int | None = None,
    status: str = "ok",
    error_code: str = "",
    parser_version: str = PARSER_VERSION,
) -> dict[str, Any]:
    """Write raw bytes into an immutable Bronze partition with metadata.json."""
    rid = run_id or make_run_id()
    shop_id = slugify_shop(shop_name)
    clean_ext = ext.lstrip(".") or "dat"
    part_dir = Path(bronze_root) / f"run_date={run_date}" / f"run_id={rid}" / f"shop_id={shop_id}"
    raw_dest = part_dir / f"raw.{clean_ext}"
    meta_dest = part_dir / "metadata.json"

    if raw_dest.exists() or meta_dest.exists():
        raise FileExistsError(f"Immutable Bronze partition already exists: {part_dir}")

    part_dir.mkdir(parents=True, exist_ok=True)
    raw_dest.write_bytes(payload)

    meta = {
        "run_date": run_date,
        "run_id": rid,
        "shop_id": shop_id,
        "shop_name": shop_name,
        "source_type": source_type,
        "parser_version": parser_version,
        "collected_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "raw_filename": raw_dest.name,
        "content_sha256": sha256_bytes(payload),
        "byte_size": len(payload),
        "row_count": row_count,
        "status": status,
        "error_code": error_code,
    }
    meta_dest.write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    return meta


def list_bronze_partitions(bronze_root: Path, run_date: str | None = None) -> list[dict[str, Any]]:
    """Return all Bronze metadata records sorted by (run_date, run_id, shop_id)."""
    root = Path(bronze_root)
    if not root.exists():
        return []
    pattern = f"run_date={run_date}/run_id=*/shop_id=*/metadata.json" if run_date else "run_date=*/run_id=*/shop_id=*/metadata.json"
    out = []
    for p in sorted(root.glob(pattern)):
        out.append(json.loads(p.read_text(encoding="utf-8")))
    return out
