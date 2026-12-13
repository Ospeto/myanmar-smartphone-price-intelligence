#!/usr/bin/env bash
# Unified Gated Weekly Data Platform Orchestrator
# Sequence: Bronze -> Silver -> SQL Assertions -> 6 Gold Marts -> Frozen Champion Scoring
#           -> Release Mode Gate (blocks STALE / INVALID) -> optional --prod gated deploy + SHA verify.
set -euo pipefail

export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
PYTHON="${PYTHON:-$REPO_ROOT/.venv/bin/python}"
LIVE_URL="${LIVE_URL:-https://vercel-deploy-three-gold.vercel.app}"
ARCHIVE_DIR="${ARCHIVE_DIR:-$REPO_ROOT/data/releases}"

MODE="demo"
DO_PROD=0
DRY_RUN=0
RUN_DATE="$(date +%F)"

for arg in "$@"; do
  case "$arg" in
    --demo) MODE="demo" ;;
    --replay) MODE="replay" ;;
    --prod) DO_PROD=1 ;;
    --dry-run) DRY_RUN=1 ;;
    --date=*) RUN_DATE="${arg#--date=}" ;;
    *) echo "Unknown argument: $arg (allowed: --demo, --replay, --prod, --dry-run, --date=YYYY-MM-DD)" >&2; exit 1 ;;
  esac
done

# Strict mutex guard: --dry-run and --prod are mutually exclusive
if [[ "$DRY_RUN" -eq 1 && "$DO_PROD" -eq 1 ]]; then
  echo "[run_weekly_platform] ABORT: --dry-run and --prod are mutually exclusive." >&2
  exit 1
fi

if [[ "$MODE" == "demo" && "$DO_PROD" -eq 1 ]]; then
  echo "[run_weekly_platform] ABORT: --demo cannot be combined with --prod." >&2
  exit 1
fi

echo "=== Myanmar Smartphone Price Intelligence Platform ($RUN_DATE · mode=$MODE) ==="

if [[ "$MODE" == "demo" ]]; then
  echo "[Stage 1-4] Running synthetic Bronze -> Silver -> SQL Assertions -> 6 Gold Marts..."
  PYTHONPATH="$REPO_ROOT/src" "$PYTHON" -m warehouse.cli demo
  MANIFEST_PATH="$REPO_ROOT/data/demo/gold/release_manifest.json"
else
  echo "[Stage 1-2] Running Bronze -> Silver historical replay & SQL assertions..."
  PYTHONPATH="$REPO_ROOT/src" "$PYTHON" -m warehouse.cli replay
  echo "[Stage 3-4] Building 6 Gold Marts + Frozen Champion Scoring & Drift Check..."
  PYTHONPATH="$REPO_ROOT/src" "$PYTHON" -m warehouse.cli gold
  MANIFEST_PATH="$REPO_ROOT/data/gold/release_manifest.json"
fi

if [[ ! -f "$MANIFEST_PATH" ]]; then
  echo "[run_weekly_platform] ABORT: release_manifest.json not found at $MANIFEST_PATH" >&2
  exit 2
fi

# Stage 5: Release Mode Gate (blocks STALE and INVALID unconditionally)
GATE_RESULT="$(
  "$PYTHON" -c "
import json, sys
m = json.load(open('$MANIFEST_PATH', encoding='utf-8'))
mode = m.get('release_mode', 'INVALID')
ok = m.get('assertions_ok', False)
cf = m.get('catalog_freshness', {})
cs = m.get('champion_scoring', {})
print(f'{mode}|{ok}|{cf.get(\"refreshed_count\", 0)}|{cf.get(\"total_active_catalog\", 0)}|{cs.get(\"overall_log_rmse\", \"NA\")}')
"
)"
IFS='|' read -r RELEASE_MODE ASSERTIONS_OK REFRESHED_CNT TOTAL_CNT DRIFT_RMSE <<< "$GATE_RESULT"
echo "[Stage 5] Gate Summary: release_mode=$RELEASE_MODE assertions_ok=$ASSERTIONS_OK refreshed=$REFRESHED_CNT/$TOTAL_CNT drift_rmse=$DRIFT_RMSE"

if [[ "$ASSERTIONS_OK" != "True" || "$RELEASE_MODE" == "INVALID" ]]; then
  echo "[run_weekly_platform] BLOCKED: Release mode is INVALID or SQL assertions failed." >&2
  exit 2
fi

if [[ "$RELEASE_MODE" == "STALE" ]]; then
  echo "[run_weekly_platform] HALT: Release mode is STALE (<6 shops or <20% catalog refreshed). Keeping previous verified release." >&2
  exit 3
fi

# Archive verified release manifest for rollback lineage
RELEASE_ID="${RUN_DATE}_$(date -u +%H%M%S)"
mkdir -p "$ARCHIVE_DIR/$RELEASE_ID"
cp "$MANIFEST_PATH" "$ARCHIVE_DIR/$RELEASE_ID/release_manifest.json"
if [[ -f "$ARCHIVE_DIR/latest_release_id.txt" ]]; then
  cp "$ARCHIVE_DIR/latest_release_id.txt" "$ARCHIVE_DIR/previous_release_id.txt"
fi
printf '%s\n' "$RELEASE_ID" > "$ARCHIVE_DIR/latest_release_id.txt"
echo "[Stage 6] Archived verified release artifact: $RELEASE_ID"

# Stage 7: Optional --prod gated deploy (requires explicit PROD_BUILD_DIR and verifies SHA-256)
if [[ "$DO_PROD" -eq 1 ]]; then
  PROD_BUILD_DIR="${PROD_BUILD_DIR:-}"
  if [[ -z "$PROD_BUILD_DIR" || ! -f "$PROD_BUILD_DIR/index.html" ]]; then
    echo "[run_weekly_platform] ABORT --prod: Set PROD_BUILD_DIR to verified static deploy directory containing index.html." >&2
    exit 1
  fi

  cp "$PROD_BUILD_DIR/index.html" "$ARCHIVE_DIR/$RELEASE_ID/index.html"
  STAGE="$(mktemp -d /tmp/mspi-prod-deploy.XXXXXX)"
  LIVE_SNAP="$(mktemp /tmp/mspi-live-snap.XXXXXX.html)"
  trap 'rm -rf "$STAGE" "$LIVE_SNAP"' EXIT

  cp -R "$PROD_BUILD_DIR"/. "$STAGE"/
  rm -rf "$STAGE/.git"

  (cd "$STAGE" && vercel --prod --yes)

  LOCAL_SHA="$(shasum -a 256 "$PROD_BUILD_DIR/index.html" | awk '{print $1}')"
  curl -fsSL "$LIVE_URL" -o "$LIVE_SNAP"
  LIVE_SHA="$(shasum -a 256 "$LIVE_SNAP" | awk '{print $1}')"
  if [[ "$LOCAL_SHA" != "$LIVE_SHA" ]]; then
    echo "[run_weekly_platform] FAIL: Live SHA-256 mismatch! local=$LOCAL_SHA live=$LIVE_SHA" >&2
    echo "[run_weekly_platform] Run src/orchestration/rollback.sh to restore previous verified release." >&2
    exit 1
  fi
  echo "[Stage 7] Live verified: $LIVE_URL (SHA-256 exact match=${LOCAL_SHA:0:12})"
else
  echo "[run_weekly_platform] Shadow build & gates PASSED (release_mode=$RELEASE_MODE). Pass --prod with PROD_BUILD_DIR to deploy."
fi

echo "=== Platform run complete ($RELEASE_ID) ==="
