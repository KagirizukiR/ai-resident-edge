"""CI入口。テスト・走査を一括実行する。

境界検査（循環import・依存方向・横断import）はテストスイート内に
AST検査として含まれているため、スイート実行で一緒に回る。
固定argvのみでshellを使わず、ネットワークへは出ない。
"""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _dep(name: str) -> Path | None:
    for cand in (ROOT / "_deps" / name, ROOT.parent / name):
        if cand.is_dir():
            return cand
    return None


def _env() -> dict[str, str]:
    parts = [str(ROOT)]
    for name in ("ai-resident-shared", "ai-resident-edge"):
        dep = _dep(name)
        if dep is not None:
            parts.append(str(dep))
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(parts)
    return env


def build_steps(root: Path = ROOT) -> list[tuple[str, list[str], Path]]:
    """(名前, argv, cwd) の一覧。CIとローカルで同じ手順を使う。

    Edge配布物検査（私的マーカー等の走査表を含む）は、走査表自体を
    公開しないためcore repo側で依存ツリー越しに実施する。
    """
    py = sys.executable
    return [
        ("egress-scan", [py, "-m", "checks.egress_scan"], root),
        ("edge-tests", [py, "-m", "unittest", "discover", "-s", "edge/tests"], root),
        ("checks-tests", [py, "-m", "unittest", "discover",
                          "-s", "checks/tests", "-t", "."], root),
    ]


def main() -> int:
    failures: list[str] = []
    for name, argv, cwd in build_steps():
        print(f"=== {name} ===", flush=True)
        result = subprocess.run(argv, cwd=cwd, env=_env())
        if result.returncode != 0:
            failures.append(name)
    if failures:
        print(f"FAILED: {', '.join(failures)}")
        return 1
    print("ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
