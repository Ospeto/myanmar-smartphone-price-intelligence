#!/usr/bin/env bash
# Rollback helper: restores the previous verified release artifact from data/releases/
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
ARCHIVE_DIR="${ARCHIVE_DIR:-$REPO_ROOT/data/releases}"
TARGET_RELEASE_ID="${1:-}"
DO_DEPLOY=0

for arg in "$@"; do
  case "$arg" in
    --deploy) DO_DEPLOY=1 ;;
    --*) echo "Unknown flag: $arg (usage: rollback.sh [RELEASE_ID] [--deploy])" >&2; exit 1 ;;
    *) TARGET_RELEASE_ID="$arg" ;;
  esac
done

if [[ -z "$TARGET_RELEASE_ID" ]]; then
  if [[ ! -f "$ARCHIVE_DIR/previous_release_id.txt" ]]; then
    echo "[rollback] ABORT: No previous_release_id.txt found in $ARCHIVE_DIR and no RELEASE_ID provided." >&2
    exit 1
  fi
  TARGET_RELEASE_ID="$(cat "$ARCHIVE_DIR/previous_release_id.txt" | tr -d '[:space:]')"
fi

TARGET_DIR="$ARCHIVE_DIR/$TARGET_RELEASE_ID"
if [[ ! -d "$TARGET_DIR" || ! -f "$TARGET_DIR/release_manifest.json" ]]; then
  echo "[rollback] ABORT: Archived release not found or missing manifest: $TARGET_DIR" >&2
  exit 1
fi

echo "[rollback] Verified archived release: $TARGET_RELEASE_ID ($TARGET_DIR)"
if [[ -f "$TARGET_DIR/index.html" ]]; then
  ARCH_SHA="$(shasum -a 256 "$TARGET_DIR/index.html" | awk '{print $1}')"
  echo "[rollback] Archived index.html SHA-256: $ARCH_SHA"
fi

if [[ "$DO_DEPLOY" -eq 1 ]]; then
  PROD_BUILD_DIR="${PROD_BUILD_DIR:-}"
  if [[ -z "$PROD_BUILD_DIR" || ! -f "$TARGET_DIR/index.html" ]]; then
    echo "[rollback] ABORT --deploy: PROD_BUILD_DIR must be set and archived index.html must exist." >&2
    exit 1
  fi
  cp -f "$TARGET_DIR/index.html" "$PROD_BUILD_DIR/index.html"
  printf '%s\n' "$TARGET_RELEASE_ID" > "$ARCHIVE_DIR/latest_release_id.txt"
  echo "[rollback] Restored $TARGET_RELEASE_ID/index.html into $PROD_BUILD_DIR (re-run vercel --prod to publish)."
else
  echo "[rollback] Dry-run verified. Pass --deploy with PROD_BUILD_DIR to restore archived index.html."
fi
