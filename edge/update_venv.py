"""edge.update_venv: lock変更版のvenv再導入実行経路（第323波）。

edge.update_lock の判定で ``reinstall_required``（lock変更＋
オフライン束整合）となった更新だけがここへ来る。実行は
「旧venv・設置ファイルを一切触らずに staging venv をオフライン
束から構築 → rename で swap → 設置ファイル置換 → health確認」
の順序で行い、health不成立・構築失敗・途中killのいずれでも
旧venv＋旧版へ戻せることを不変条件とする:

- staging は venv の兄弟dir（``<venv>.update-staging``）に
  ``python -m venv`` で作り、``pip install --no-index
  --find-links <wheelhouse> --require-hashes`` で新lock全件を
  入れる。ネットワーク取得は --no-index で構造的に起きない。
  構築中は旧venvがそのまま現行であり、失敗しても旧版は無傷。
- swap は同一ファイルシステム内の rename 2回
  （``.venv`` → ``.venv.update-prev``、staging → ``.venv``）。
  旧venvは health 確定まで prev に残し、ロールバックは逆rename。
- staging 構築完了時に marker（版＋新lock sha256）を staging 内へ
  書き、どのdirが新venvかをジャーナル状態と独立に実物で判定
  できるようにする。確定後に marker と prev/staging を掃除する。
- 途中kill回復（tools.update_restart）はジャーナルの venv 状態
  （prepared/staged/swapped/rollback_started）と marker の実位置
  から ensure_old / ensure_new のどちらか一方へ確定させる。

subprocess は固定argv（shellなし）だけを行い、ネットワーク送信
能力は持たない（checks/egress_scan.py の許可リストに理由付きで
明示する）。venv の置き場は引数 > 環境変数
AI_RESIDENT_UPDATE_VENV_DIR > 設置先直下 ``.venv``。
symlink の venv/staging/prev はたどらず拒否する（差し替え防止）。
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

ENV_VENV_DIR = "AI_RESIDENT_UPDATE_VENV_DIR"
ENV_TIMEOUT_SECONDS = "AI_RESIDENT_UPDATE_VENV_TIMEOUT_SECONDS"
DEFAULT_VENV_DIRNAME = ".venv"
STAGING_SUFFIX = ".update-staging"
PREV_SUFFIX = ".update-prev"
MARKER_FILENAME = ".update-venv-marker.json"
# 71 wheel・約466MBのオフライン導入は遅いVMで分単位かかる。
# health確認（120秒）とは別枠で、構築全体に30分を上限とする。
DEFAULT_TIMEOUT_SECONDS = 1800.0

VENV_STATES = frozenset({
    "prepared", "staged", "swapped", "rollback_started",
    "confirmed_new", "rolled_back_old",
})


class VenvError(ValueError):
    """venv再導入の失敗。reasonは機械判定用、detailは末尾抜粋。"""

    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(reason)
        self.reason = reason
        self.detail = str(detail)[-500:]


@dataclass(frozen=True)
class VenvPlan:
    """1回の再導入で使うdir一式と新lockの同一性。"""

    venv_dir: Path
    staging_dir: Path
    prev_dir: Path
    wheelhouse_dir: str = ""
    new_lock_sha256: str = ""
    to_version: str = ""

    def journal_record(self, state: str) -> dict:
        if state not in VENV_STATES:
            raise VenvError(f"venv_state_unknown:{state}")
        return {
            "required": True,
            "state": state,
            "venv_dir": str(self.venv_dir),
            "staging_dir": str(self.staging_dir),
            "prev_dir": str(self.prev_dir),
            "wheelhouse_dir": self.wheelhouse_dir,
            "new_lock_sha256": self.new_lock_sha256,
            "to_version": self.to_version,
        }


def make_plan(install_dir: str, *, venv_dir: str = "",
              wheelhouse_dir: str = "", new_lock: bytes = b"",
              to_version: str = "",
              environ: Mapping[str, str] | None = None) -> VenvPlan:
    """設置先と設定から再導入計画を作る（副作用なし）。"""
    env = os.environ if environ is None else environ
    raw = str(venv_dir or env.get(ENV_VENV_DIR, "") or "").strip()
    venv = (Path(raw).expanduser() if raw
            else Path(install_dir).expanduser() / DEFAULT_VENV_DIRNAME)
    if not venv.is_absolute():
        venv = (Path(install_dir).expanduser() / venv)
    venv = Path(os.path.normpath(str(venv)))
    if str(venv) in ("", "/", ".") or not venv.name:
        raise VenvError("venv_dir_invalid")
    return VenvPlan(
        venv_dir=venv,
        staging_dir=venv.parent / (venv.name + STAGING_SUFFIX),
        prev_dir=venv.parent / (venv.name + PREV_SUFFIX),
        wheelhouse_dir=str(wheelhouse_dir or ""),
        new_lock_sha256=(hashlib.sha256(bytes(new_lock)).hexdigest()
                         if new_lock else ""),
        to_version=str(to_version or ""))


def plan_from_journal(journal: dict) -> VenvPlan | None:
    """ジャーナルの venv 記録から計画を復元する。無ければNone。

    記録が壊れている場合は VenvError（呼び出し側は
    manual_required として設置物へ触れない）。
    """
    record = journal.get("venv")
    if record is None:
        return None
    if not isinstance(record, dict) or not record.get("required"):
        raise VenvError("venv_journal_record_invalid")
    if record.get("state") not in VENV_STATES:
        raise VenvError("venv_journal_state_unknown")
    paths = {}
    for key in ("venv_dir", "staging_dir", "prev_dir"):
        value = str(record.get(key, "") or "")
        if not value or not Path(value).is_absolute():
            raise VenvError(f"venv_journal_path_invalid:{key}")
        paths[key] = Path(os.path.normpath(value))
    venv = paths["venv_dir"]
    # staging/prev は venv の兄弟でなければならない（ジャーナル
    # 改変で任意dirを削除・rename対象にしないため）。
    if paths["staging_dir"] != venv.parent / (venv.name
                                               + STAGING_SUFFIX) \
            or paths["prev_dir"] != venv.parent / (venv.name
                                                   + PREV_SUFFIX):
        raise VenvError("venv_journal_path_mismatch")
    digest = str(record.get("new_lock_sha256", "") or "")
    if len(digest) != 64 or any(
            c not in "0123456789abcdef" for c in digest):
        raise VenvError("venv_journal_lock_hash_invalid")
    return VenvPlan(
        venv_dir=venv, staging_dir=paths["staging_dir"],
        prev_dir=paths["prev_dir"],
        wheelhouse_dir=str(record.get("wheelhouse_dir", "") or ""),
        new_lock_sha256=digest,
        to_version=str(record.get("to_version", "") or ""))


def marker_of(venv_path: Path) -> dict | None:
    """dir内の再導入markerを読む。無ければNone（旧venv）。"""
    marker = Path(venv_path) / MARKER_FILENAME
    if marker.is_symlink() or not marker.is_file():
        return None
    try:
        payload = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return payload if isinstance(payload, dict) else None


def _is_new(plan: VenvPlan, path: Path) -> bool:
    marker = marker_of(path)
    return bool(marker
                and marker.get("new_lock_sha256")
                == plan.new_lock_sha256
                and str(marker.get("to_version", ""))
                == plan.to_version)


def venv_state(plan: VenvPlan) -> dict:
    """venv/staging/prev の実位置を読み取り専用で分類する。"""
    def classify(path: Path) -> str:
        if path.is_symlink():
            return "symlink"
        if not path.is_dir():
            return "absent"
        return "new" if _is_new(plan, path) else "old"
    return {"current": classify(plan.venv_dir),
            "staging": classify(plan.staging_dir),
            "prev": classify(plan.prev_dir)}


def validate_current_venv(plan: VenvPlan) -> None:
    """再導入開始前の前提を判定する（副作用なし）。

    現行venvが実在し、staging/prev の残骸が無いことだけを許す。
    残骸がある場合は前回更新が未確定であり、起動時回復で
    確定させてから再試行する（回復材料を潰さない）。
    """
    if plan.venv_dir.is_symlink() or not plan.venv_dir.is_dir():
        raise VenvError("lock_changed_venv_missing")
    if not (plan.venv_dir / "bin" / "python").exists():
        raise VenvError("lock_changed_venv_python_missing")
    for path, reason in (
            (plan.staging_dir, "lock_changed_venv_staging_exists"),
            (plan.prev_dir, "lock_changed_venv_prev_exists")):
        if path.is_symlink() or path.exists():
            raise VenvError(reason)
    if _is_new(plan, plan.venv_dir):
        raise VenvError("lock_changed_venv_marker_stale")


def _remove_tree(path: Path, *, allowed_suffixes: tuple) -> None:
    """staging/prev だけを消す。symlink・想定外名は拒否する。"""
    if not path.exists() and not path.is_symlink():
        return
    if path.is_symlink() or not path.is_dir() \
            or not path.name.endswith(allowed_suffixes):
        raise VenvError(f"venv_remove_refused:{path.name}")
    shutil.rmtree(path)


def _run(argv: list[str], *, timeout: float, reason: str,
         runner=None) -> str:
    env = {k: v for k, v in os.environ.items()
           if k not in ("PYTHONPATH", "PYTHONHOME")}
    env["PIP_DISABLE_PIP_VERSION_CHECK"] = "1"
    env["PIP_NO_INPUT"] = "1"
    run = runner or subprocess.run
    try:
        result = run(argv, capture_output=True, text=True,
                     timeout=timeout, env=env)
    except subprocess.TimeoutExpired as exc:
        raise VenvError(f"{reason}_timeout") from exc
    except OSError as exc:
        raise VenvError(reason, type(exc).__name__) from exc
    if result.returncode != 0:
        tail = (result.stdout or "") + (result.stderr or "")
        raise VenvError(reason, tail.strip().splitlines()[-1]
                        if tail.strip() else f"rc={result.returncode}")
    return result.stdout or ""


def build_staging(plan: VenvPlan, new_lock: bytes, *,
                  timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
                  base_python: str = "", runner=None) -> dict:
    """staging venv をオフライン束から構築する。

    旧venv・設置ファイルへは触れない。失敗時は VenvError を
    投げ、staging の掃除は呼び出し側が行う（証拠を残すため
    ここでは消さない）。
    """
    if not plan.wheelhouse_dir:
        raise VenvError("lock_changed_offline_bundle_missing")
    wheelhouse = Path(plan.wheelhouse_dir).expanduser()
    if wheelhouse.is_symlink() or not wheelhouse.is_dir():
        raise VenvError("lock_changed_offline_bundle_missing")
    if hashlib.sha256(bytes(new_lock)).hexdigest() \
            != plan.new_lock_sha256:
        raise VenvError("venv_lock_hash_mismatch")
    _remove_tree(plan.staging_dir, allowed_suffixes=(STAGING_SUFFIX,))
    base = base_python or getattr(sys, "_base_executable", "") \
        or sys.executable
    deadline = time.monotonic() + float(timeout_seconds)

    def remaining() -> float:
        left = deadline - time.monotonic()
        if left <= 0:
            raise VenvError("venv_build_timeout")
        return left

    _run([base, "-m", "venv", str(plan.staging_dir)],
         timeout=remaining(), reason="venv_create_failed",
         runner=runner)
    pip = plan.staging_dir / "bin" / "pip"
    python = plan.staging_dir / "bin" / "python"
    if not pip.exists() or not python.exists():
        raise VenvError("venv_create_incomplete")
    lock_file = plan.staging_dir / ".update-lock.txt"
    lock_file.write_bytes(bytes(new_lock))
    try:
        _run([str(pip), "install", "--no-index",
              "--find-links", str(wheelhouse),
              "--require-hashes", "--no-cache-dir",
              "-r", str(lock_file)],
             timeout=remaining(), reason="venv_pip_install_failed",
             runner=runner)
    finally:
        lock_file.unlink(missing_ok=True)
    _run([str(python), "-m", "pip", "check"],
         timeout=remaining(), reason="venv_pip_check_failed",
         runner=runner)
    marker = {"to_version": plan.to_version,
              "new_lock_sha256": plan.new_lock_sha256,
              "built_at": time.time()}
    (plan.staging_dir / MARKER_FILENAME).write_text(
        json.dumps(marker, ensure_ascii=False, sort_keys=True) + "\n",
        encoding="utf-8")
    return {"staging_dir": str(plan.staging_dir),
            "wheelhouse_dir": str(wheelhouse)}


def swap_to_new(plan: VenvPlan) -> None:
    """旧venvをprevへ退避し、stagingを現行venvにする。"""
    if not _is_new(plan, plan.staging_dir):
        raise VenvError("venv_new_not_staged")
    if plan.prev_dir.exists() or plan.prev_dir.is_symlink():
        raise VenvError("lock_changed_venv_prev_exists")
    if plan.venv_dir.is_symlink():
        raise VenvError("lock_changed_venv_missing")
    moved_old = False
    if plan.venv_dir.is_dir():
        os.replace(plan.venv_dir, plan.prev_dir)
        moved_old = True
    try:
        os.replace(plan.staging_dir, plan.venv_dir)
    except OSError as exc:
        if moved_old and not plan.venv_dir.exists():
            os.replace(plan.prev_dir, plan.venv_dir)
        raise VenvError("venv_swap_failed",
                        type(exc).__name__) from exc


def ensure_old(plan: VenvPlan) -> dict:
    """現行venvを旧venvへ確定させる（冪等）。

    prev があればそれが旧venvであり、現行が新venvなら退けて
    prev を戻す。現行が旧venvで prev が無い通常状態では
    staging 残骸の掃除だけを行う。旧venvが失われている状態
    （現行が新venvで prev 無し）は触らず VenvError。
    """
    state = venv_state(plan)
    if "symlink" in state.values():
        raise VenvError("venv_state_symlink")
    if state["prev"] != "absent":
        if state["current"] == "new":
            _remove_tree(plan.staging_dir,
                         allowed_suffixes=(STAGING_SUFFIX,))
            os.replace(plan.venv_dir, plan.staging_dir)
            os.replace(plan.prev_dir, plan.venv_dir)
        elif state["current"] == "absent":
            os.replace(plan.prev_dir, plan.venv_dir)
        else:
            raise VenvError("venv_state_ambiguous")
    elif state["current"] == "new":
        raise VenvError("venv_old_missing")
    elif state["current"] == "absent":
        raise VenvError("venv_missing")
    _remove_tree(plan.staging_dir, allowed_suffixes=(STAGING_SUFFIX,))
    marker = plan.venv_dir / MARKER_FILENAME
    if marker.is_file() and not marker.is_symlink():
        marker.unlink()
    return venv_state(plan)


def ensure_new(plan: VenvPlan) -> dict:
    """現行venvを新venvへ確定させる（冪等、prevは残す）。

    health確認前に呼ぶ。prev（旧venv）は確定まで消さないため、
    health不成立時は ensure_old で戻せる。
    """
    state = venv_state(plan)
    if "symlink" in state.values():
        raise VenvError("venv_state_symlink")
    if state["current"] == "new":
        return state
    if state["staging"] != "new":
        raise VenvError("venv_new_not_staged")
    if state["current"] == "old":
        if state["prev"] != "absent":
            raise VenvError("venv_state_ambiguous")
        os.replace(plan.venv_dir, plan.prev_dir)
    os.replace(plan.staging_dir, plan.venv_dir)
    return venv_state(plan)


def cleanup_after_confirm_new(plan: VenvPlan) -> dict:
    """新版確定後の掃除: prev/staging/marker を消す（冪等）。"""
    _remove_tree(plan.prev_dir, allowed_suffixes=(PREV_SUFFIX,))
    _remove_tree(plan.staging_dir, allowed_suffixes=(STAGING_SUFFIX,))
    marker = plan.venv_dir / MARKER_FILENAME
    if marker.is_file() and not marker.is_symlink():
        marker.unlink()
    return venv_state(plan)


def timeout_from_env(
        environ: Mapping[str, str] | None = None) -> float:
    env = os.environ if environ is None else environ
    raw = str(env.get(ENV_TIMEOUT_SECONDS, "") or "").strip()
    if not raw:
        return DEFAULT_TIMEOUT_SECONDS
    try:
        value = float(raw)
    except ValueError:
        return DEFAULT_TIMEOUT_SECONDS
    return value if value > 0 else DEFAULT_TIMEOUT_SECONDS


__all__ = [
    "DEFAULT_TIMEOUT_SECONDS", "ENV_TIMEOUT_SECONDS", "ENV_VENV_DIR",
    "MARKER_FILENAME", "PREV_SUFFIX", "STAGING_SUFFIX",
    "VENV_STATES", "VenvError", "VenvPlan", "build_staging",
    "cleanup_after_confirm_new", "ensure_new", "ensure_old",
    "make_plan", "marker_of", "plan_from_journal", "swap_to_new",
    "timeout_from_env", "validate_current_venv", "venv_state",
]
