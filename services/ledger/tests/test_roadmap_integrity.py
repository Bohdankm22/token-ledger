from __future__ import annotations

import json
import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
MILESTONE_RE = re.compile(r"^- \[(?P<done>[ xX])\] \*\*Day (?P<day>\d+) — (?P<title>.+?)\*\*")


def test_roadmap_has_30_sequential_daily_milestones_and_day_1_checked() -> None:
    roadmap_path = REPO_ROOT / "docs" / "ROADMAP.md"
    assert roadmap_path.is_file(), f"Missing {roadmap_path}"
    lines = roadmap_path.read_text(encoding="utf-8").splitlines()

    milestones: list[tuple[int, bool, str]] = []
    for line in lines:
        match = MILESTONE_RE.match(line.strip())
        if match:
            day_num = int(match.group("day"))
            is_done = match.group("done").lower() == "x"
            title = match.group("title").strip()
            milestones.append((day_num, is_done, title))

    assert [m[0] for m in milestones] == list(range(1, 31)), (
        "docs/ROADMAP.md must define all 30 sequential milestones (Day 1 through Day 30)."
    )
    # Days 1–9 are completed; every title must be non-empty
    assert milestones[0][1] is True, "Day 1 milestone must be marked [x] in docs/ROADMAP.md"
    assert milestones[1][1] is True, "Day 2 milestone must be marked [x] in docs/ROADMAP.md"
    assert milestones[2][1] is True, "Day 3 milestone must be marked [x] in docs/ROADMAP.md"
    assert milestones[3][1] is True, "Day 4 milestone must be marked [x] in docs/ROADMAP.md"
    assert milestones[4][1] is True, "Day 5 milestone must be marked [x] in docs/ROADMAP.md"
    assert milestones[5][1] is True, "Day 6 milestone must be marked [x] in docs/ROADMAP.md"
    assert milestones[6][1] is True, "Day 7 milestone must be marked [x] in docs/ROADMAP.md"
    assert milestones[7][1] is True, "Day 8 milestone must be marked [x] in docs/ROADMAP.md"
    assert milestones[8][1] is True, "Day 9 milestone must be marked [x] in docs/ROADMAP.md"
    assert all(len(m[2]) >= 10 for m in milestones)

    # Verify open scalability issues #8 and #11 are explicitly tracked in Phase 3
    full_text = "\n".join(lines)
    assert "issues/8" in full_text
    assert "issues/11" in full_text


def test_contributing_and_github_templates_present() -> None:
    required_files = [
        REPO_ROOT / "CONTRIBUTING.md",
        REPO_ROOT / ".github" / "PULL_REQUEST_TEMPLATE.md",
        REPO_ROOT / ".github" / "ISSUE_TEMPLATE" / "roadmap_milestone.yml",
        REPO_ROOT / ".github" / "ISSUE_TEMPLATE" / "bug_report.yml",
    ]
    for path in required_files:
        assert path.is_file(), f"Expected governance file missing: {path}"
        assert len(path.read_text(encoding="utf-8").strip()) >= 200

    ts_pkg_path = REPO_ROOT / "sdk" / "typescript" / "package.json"
    assert ts_pkg_path.is_file(), f"Missing TypeScript SDK package.json: {ts_pkg_path}"
    ts_pkg = json.loads(ts_pkg_path.read_text(encoding="utf-8"))
    assert ts_pkg["name"] == "@token-ledger/sdk"
    assert ts_pkg.get("dependencies") == {}, "@token-ledger/sdk must have zero runtime dependencies"
