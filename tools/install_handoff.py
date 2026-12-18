"""顧客VM側: 受け渡し（handoff）ファイルの設置。

Core側で発行された受け渡しファイルを検証して、顧客トークンと
検証公開鍵をEdge用envファイルへ設置する。

- 帯域外で伝えられた公開鍵指紋（--expect-fingerprint）と
  同梱公開鍵が一致しない場合は設置しない。
- 署名・用途・tenant・有効期限の検証は shared.handoff が行う。
- envファイルは権限600で原子的に置き換え、既存の他項目
  （Discordトークン等）は保持する。
- 設置に成功したら受け渡しファイルは上書き消去して削除する
  （平文トークンの複製を残さない）。--keep-bundle は検証用の
  明示指定でのみ残す。
- 受け渡しファイル自体の権限が600より緩い場合は、経路で
  他者に読まれた可能性があるため設置を拒否する。
- 標準出力へ出すのは秘密値を含まない要約だけである。
"""
from __future__ import annotations

import argparse
import json
import os
import stat
import tempfile
from pathlib import Path

from shared.handoff import HandoffError, handoff_metadata, verify_handoff

_ENV_KEYS = ("AI_RESIDENT_TENANT_TOKEN", "AI_RESIDENT_VERIFY_PUBLIC_KEY")


def _read_bundle(path: Path) -> dict:
    mode = stat.S_IMODE(path.stat().st_mode)
    if mode & 0o077:
        raise HandoffError(
            "bundle_permissions_too_open",
            f"handoff bundle permissions are {mode:03o}; "
            "refusing to install a plaintext token that may have "
            "been readable by others (expected 600)")
    try:
        bundle = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise HandoffError("bundle_unreadable",
                           "handoff bundle is not valid JSON") from exc
    if not isinstance(bundle, dict):
        raise HandoffError("not_a_table",
                           "handoff bundle must be a table")
    return bundle


def _render_env(existing: str, values: dict[str, str]) -> str:
    lines: list[str] = []
    seen: set[str] = set()
    for line in existing.splitlines():
        key = line.split("=", 1)[0].strip() if "=" in line else ""
        if key in values:
            if key not in seen:
                lines.append(f"{key}={values[key]}")
                seen.add(key)
            continue
        lines.append(line)
    for key in _ENV_KEYS:
        if key not in seen:
            lines.append(f"{key}={values[key]}")
    return "\n".join(lines) + "\n"


def _write_env_atomic(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent),
                                    prefix=".edge-env-")
    try:
        os.fchmod(fd, 0o600)
        os.write(fd, text.encode("utf-8"))
        os.fsync(fd)
        os.close(fd)
        fd = -1
        os.replace(tmp_name, path)
        os.chmod(path, 0o600)
    finally:
        if fd >= 0:
            os.close(fd)
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)


def _erase_bundle(path: Path) -> None:
    try:
        size = path.stat().st_size
        with open(path, "r+b") as handle:
            handle.write(b"\x00" * size)
            handle.flush()
            os.fsync(handle.fileno())
    except OSError:
        pass
    path.unlink()


def install_handoff(bundle_path: str, *, env_out: str,
                    expected_fingerprint: str,
                    expected_tenant_id: str | None = None,
                    keep_bundle: bool = False,
                    now: float | None = None) -> dict:
    """検証して設置し、秘密値を含まない要約を返す。"""
    bundle_file = Path(bundle_path).expanduser()
    payload = verify_handoff(
        _read_bundle(bundle_file),
        expected_fingerprint=expected_fingerprint,
        expected_tenant_id=expected_tenant_id,
        now=now)
    env_file = Path(env_out).expanduser()
    existing = ""
    if env_file.exists():
        existing = env_file.read_text(encoding="utf-8")
    values = {
        "AI_RESIDENT_TENANT_TOKEN": str(payload["customer_token"]),
        "AI_RESIDENT_VERIFY_PUBLIC_KEY":
            str(payload["verify_public_key"]),
    }
    _write_env_atomic(env_file, _render_env(existing, values))
    if not keep_bundle:
        _erase_bundle(bundle_file)
    result = handoff_metadata(payload)
    result["env_out"] = str(env_file)
    result["env_mode"] = "600"
    result["bundle_deleted"] = not keep_bundle
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="受け渡しファイルを検証してEdge envへ設置する")
    parser.add_argument("bundle", help="受け渡しファイル（権限600）")
    parser.add_argument(
        "--env-out", required=True,
        help="設置先envファイル（例: /etc/ai-resident/edge.env）")
    parser.add_argument(
        "--expect-fingerprint", required=True,
        help="帯域外で伝えられた検証公開鍵の指紋（sha256 hex）")
    parser.add_argument("--expect-tenant",
                        help="期待するtenant_id（不一致は拒否）")
    parser.add_argument(
        "--keep-bundle", action="store_true",
        help="設置後も受け渡しファイルを残す（通常は指定しない）")
    args = parser.parse_args(argv)
    try:
        result = install_handoff(
            args.bundle, env_out=args.env_out,
            expected_fingerprint=args.expect_fingerprint,
            expected_tenant_id=args.expect_tenant,
            keep_bundle=args.keep_bundle)
    except HandoffError as exc:
        print(json.dumps({"installed": False, "error": exc.code,
                          "message": str(exc)}, ensure_ascii=False))
        return 1
    print(json.dumps({"installed": True, **result},
                     ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
