"""Phase 3 Acceptance Tests — Unified Orchestrator, Rollback, and Privacy Hygiene."""
from __future__ import annotations

import subprocess
from pathlib import Path

from warehouse.silver import REPO_ROOT

ORCH_SCRIPT = REPO_ROOT / "src" / "orchestration" / "run_weekly_platform.sh"
ROLLBACK_SCRIPT = REPO_ROOT / "src" / "orchestration" / "rollback.sh"


def test_p3_1_orchestrator_and_rollback_bash_syntax() -> None:
    for script in (ORCH_SCRIPT, ROLLBACK_SCRIPT):
        assert script.exists(), f"Missing script: {script}"
        proc = subprocess.run(["bash", "-n", str(script)], capture_output=True, text=True, check=False)
        assert proc.returncode == 0, f"bash -n failed for {script.name}: {proc.stderr}"


def test_p3_2_orchestrator_mutex_guards() -> None:
    # --dry-run and --prod are mutually exclusive
    p1 = subprocess.run(
        ["bash", str(ORCH_SCRIPT), "--dry-run", "--prod"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert p1.returncode != 0
    assert "mutually exclusive" in p1.stderr

    # --demo and --prod cannot be combined
    p2 = subprocess.run(
        ["bash", str(ORCH_SCRIPT), "--demo", "--prod"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert p2.returncode != 0


def test_p3_3_rollback_dry_run_and_missing_guard(tmp_path: Path) -> None:
    # Missing archive must abort cleanly with non-zero exit
    p_miss = subprocess.run(
        ["bash", str(ROLLBACK_SCRIPT)],
        cwd=str(REPO_ROOT),
        env={"ARCHIVE_DIR": str(tmp_path / "empty_releases"), "PATH": "/usr/bin:/bin:/opt/homebrew/bin:/usr/local/bin"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert p_miss.returncode != 0

    # Valid archived release passes dry-run check
    rel_dir = tmp_path / "releases" / "2026-12-07_000000"
    rel_dir.mkdir(parents=True)
    (rel_dir / "release_manifest.json").write_text('{"release_mode":"FULL"}', encoding="utf-8")
    (rel_dir / "index.html").write_text("<html>ok</html>", encoding="utf-8")
    (tmp_path / "releases" / "previous_release_id.txt").write_text("2026-12-07_000000\n", encoding="utf-8")

    p_ok = subprocess.run(
        ["bash", str(ROLLBACK_SCRIPT)],
        cwd=str(REPO_ROOT),
        env={"ARCHIVE_DIR": str(tmp_path / "releases"), "PATH": "/usr/bin:/bin:/opt/homebrew/bin:/usr/local/bin"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert p_ok.returncode == 0, p_ok.stderr
    assert "Verified archived release: 2026-12-07_000000" in p_ok.stdout


def test_p3_4_portfolio_docs_and_ci_present() -> None:
    required = [
        REPO_ROOT / "README.md",
        REPO_ROOT / ".github" / "workflows" / "ci.yml",
        REPO_ROOT / "docs" / "architecture.md",
        REPO_ROOT / "docs" / "data_dictionary.md",
        REPO_ROOT / "docs" / "model_card.md",
        REPO_ROOT / "docs" / "incident_postmortem.md",
    ]
    for p in required:
        assert p.exists() and p.stat().st_size > 200, f"Missing or empty doc: {p}"
