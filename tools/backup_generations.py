"""バックアップ世代管理（保管先・世代上限・暗号化・任意世代復元）。

責務: DBバックアップを世代として保管し、上限超過で最古世代を
削除し、任意世代から復元することだけを持つ。SQLiteの一貫複製と
復元前整合性検証は shared.storage.backup_db / restore_db に委ねる。

保管形式（保管先ディレクトリ配下、labelごとに分離）:

    <root>/<label>/gen-000001-20261217T120000/backup.db.enc
    <root>/<label>/gen-000001-20261217T120000/manifest.json

- 世代IDは label 内で単調増加する連番＋取得時刻。並び順は連番で
  決まるため、同一秒に複数取得しても順序が崩れない。
- manifest.json は平文で、世代ID・取得時刻・平文/暗号文の
  sha256とバイト数・nonce・形式版だけを持つ（鍵・本文は持たない）。
- backup.db.enc は ChaCha20-Poly1305（RFC 8439）AEAD暗号文＋
  16バイト認証タグ。AADに label と世代IDを束ね、世代の差し替え・
  改竄・鍵違いは復号時に必ず検出して復元を拒否する。
- 暗号鍵は env:NAME 参照（またはCLIの --key-env NAME）からだけ
  読む。値は 64桁hex または base64 の32バイト。実値はログ・
  manifest・例外メッセージへ出さない。
- 平文バックアップは一時ファイル（権限600）で作り、暗号化後に
  必ず削除する。保管ディレクトリは700、ファイルは600で置く。
- 復元は復号・sha256照合・整合性検証を通った場合だけ既存DBを
  原子的に差し替える。失敗時に既存DBは上書きされない。

暗号実装について: 実行時依存を増やさないため（全部無料・配布物
最小化）、RFC 8439 の ChaCha20-Poly1305 を標準ライブラリだけで
実装する。テストベクタ（RFC 8439 §2.3.2 / §2.5.2）で検証する。
純Pythonのため大きなDBでは暗号化が律速になりうる。その場合は
鍵・形式を保ったまま実装だけ差し替えること。
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import os
import re
import shutil
import struct
import tempfile
import time
from collections.abc import Mapping
from pathlib import Path

from shared.storage import backup_db, restore_db

FORMAT_VERSION = 1
DEFAULT_MAX_GENERATIONS = 7
_LABEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_GEN_RE = re.compile(r"^gen-(\d{6})-(\d{8}T\d{6})$")


# ---------------------------------------------------------------- AEAD
def _rotl32(value: int, bits: int) -> int:
    return ((value << bits) | (value >> (32 - bits))) & 0xFFFFFFFF


def _quarter_round(x: list[int], a: int, b: int, c: int, d: int) -> None:
    x[a] = (x[a] + x[b]) & 0xFFFFFFFF
    x[d] = _rotl32(x[d] ^ x[a], 16)
    x[c] = (x[c] + x[d]) & 0xFFFFFFFF
    x[b] = _rotl32(x[b] ^ x[c], 12)
    x[a] = (x[a] + x[b]) & 0xFFFFFFFF
    x[d] = _rotl32(x[d] ^ x[a], 8)
    x[c] = (x[c] + x[d]) & 0xFFFFFFFF
    x[b] = _rotl32(x[b] ^ x[c], 7)


def _chacha20_block(key: bytes, counter: int, nonce: bytes) -> bytes:
    constants = b"expand 32-byte k"
    state = list(struct.unpack("<4I", constants)
                 + struct.unpack("<8I", key)
                 + (counter,)
                 + struct.unpack("<3I", nonce))
    working = list(state)
    for _ in range(10):
        _quarter_round(working, 0, 4, 8, 12)
        _quarter_round(working, 1, 5, 9, 13)
        _quarter_round(working, 2, 6, 10, 14)
        _quarter_round(working, 3, 7, 11, 15)
        _quarter_round(working, 0, 5, 10, 15)
        _quarter_round(working, 1, 6, 11, 12)
        _quarter_round(working, 2, 7, 8, 13)
        _quarter_round(working, 3, 4, 9, 14)
    return struct.pack(
        "<16I", *[((w + s) & 0xFFFFFFFF)
                  for w, s in zip(working, state)])


def _chacha20_xor(key: bytes, nonce: bytes, initial_counter: int,
                  data: bytes) -> bytes:
    out = bytearray(len(data))
    counter = initial_counter
    for offset in range(0, len(data), 64):
        block = _chacha20_block(key, counter, nonce)
        chunk = data[offset:offset + 64]
        for i, byte in enumerate(chunk):
            out[offset + i] = byte ^ block[i]
        counter += 1
    return bytes(out)


def _poly1305_mac(key32: bytes, data: bytes) -> bytes:
    r = int.from_bytes(key32[:16], "little") & 0x0ffffffc0ffffffc0ffffffc0fffffff
    s = int.from_bytes(key32[16:], "little")
    prime = (1 << 130) - 5
    acc = 0
    for offset in range(0, len(data), 16):
        chunk = data[offset:offset + 16]
        n = int.from_bytes(chunk, "little") + (1 << (8 * len(chunk)))
        acc = ((acc + n) * r) % prime
    return ((acc + s) % (1 << 128)).to_bytes(16, "little")


def _pad16(data: bytes) -> bytes:
    remainder = len(data) % 16
    return b"" if remainder == 0 else b"\x00" * (16 - remainder)


def aead_encrypt(key: bytes, nonce: bytes, plaintext: bytes,
                 aad: bytes) -> bytes:
    """ChaCha20-Poly1305暗号化。戻り値は暗号文＋16バイトタグ。"""
    if len(key) != 32 or len(nonce) != 12:
        raise ValueError("key must be 32 bytes and nonce 12 bytes")
    one_time_key = _chacha20_block(key, 0, nonce)[:32]
    ciphertext = _chacha20_xor(key, nonce, 1, plaintext)
    mac_data = (aad + _pad16(aad) + ciphertext + _pad16(ciphertext)
                + struct.pack("<Q", len(aad))
                + struct.pack("<Q", len(ciphertext)))
    return ciphertext + _poly1305_mac(one_time_key, mac_data)


def aead_decrypt(key: bytes, nonce: bytes, sealed: bytes,
                 aad: bytes) -> bytes:
    """タグ検証を通った場合だけ平文を返す。失敗はValueError。"""
    if len(key) != 32 or len(nonce) != 12:
        raise ValueError("key must be 32 bytes and nonce 12 bytes")
    if len(sealed) < 16:
        raise ValueError("sealed data too short")
    ciphertext, tag = sealed[:-16], sealed[-16:]
    one_time_key = _chacha20_block(key, 0, nonce)[:32]
    mac_data = (aad + _pad16(aad) + ciphertext + _pad16(ciphertext)
                + struct.pack("<Q", len(aad))
                + struct.pack("<Q", len(ciphertext)))
    expected = _poly1305_mac(one_time_key, mac_data)
    if not hmac.compare_digest(expected, tag):
        raise ValueError(
            "backup authentication failed (wrong key or tampered data)")
    return _chacha20_xor(key, nonce, 1, ciphertext)


# ------------------------------------------------------------------ 鍵
def decode_key(value: str) -> bytes:
    """64桁hex / base64 の32バイト鍵を復号する。値は例外へ出さない。"""
    text = str(value or "").strip()
    key = b""
    if re.fullmatch(r"[0-9a-fA-F]{64}", text):
        key = bytes.fromhex(text)
    else:
        try:
            key = base64.b64decode(text, validate=True)
        except Exception:
            key = b""
    if len(key) != 32:
        raise ValueError(
            "backup encryption key must be 32 bytes "
            "(64 hex chars or base64)")
    return key


def key_from_env_ref(ref: str,
                     environ: Mapping[str, str] | None = None) -> bytes:
    """env:NAME 参照から鍵を読む。未設定・形式不正は値なしで拒否。"""
    if not isinstance(ref, str) or not ref.startswith("env:"):
        raise ValueError("key reference must look like env:NAME")
    name = ref[4:].strip()
    env = os.environ if environ is None else environ
    value = str(env.get(name, "") or "")
    if not value.strip():
        raise ValueError(f"environment variable is not set: {name}")
    return decode_key(value)


# -------------------------------------------------------------- 世代管理
def _check_label(label: str) -> str:
    if not _LABEL_RE.fullmatch(str(label)) or ".." in str(label):
        raise ValueError(f"unsafe backup label: {label!r}")
    return str(label)


def _aad(label: str, generation_id: str) -> bytes:
    return f"ai-resident-backup:v{FORMAT_VERSION}:{label}:{generation_id}" \
        .encode("utf-8")


def _write_private(path: Path, data: bytes) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
    except Exception:
        path.unlink(missing_ok=True)
        raise


class BackupGenerations:
    """保管先root配下の世代管理。stateはファイルシステムだけが持つ。"""

    def __init__(self, root: str, *, key: bytes,
                 max_generations: int = DEFAULT_MAX_GENERATIONS) -> None:
        if len(key) != 32:
            raise ValueError("key must be 32 bytes")
        if int(max_generations) < 1:
            raise ValueError("max_generations must be >= 1")
        self.root = Path(root).expanduser()
        self._key = bytes(key)
        self.max_generations = int(max_generations)

    @classmethod
    def from_env_ref(cls, root: str, key_ref: str, *,
                     max_generations: int = DEFAULT_MAX_GENERATIONS,
                     environ: Mapping[str, str] | None = None
                     ) -> "BackupGenerations":
        return cls(root, key=key_from_env_ref(key_ref, environ),
                   max_generations=max_generations)

    # -- 参照 ------------------------------------------------------
    def _label_dir(self, label: str) -> Path:
        return self.root / _check_label(label)

    def list_generations(self, label: str) -> list[dict]:
        """世代を古い順に返す（manifest内容＋generation_id）。"""
        label_dir = self._label_dir(label)
        generations = []
        if label_dir.is_dir():
            for entry in label_dir.iterdir():
                match = _GEN_RE.fullmatch(entry.name)
                if not match or not entry.is_dir():
                    continue
                manifest_path = entry / "manifest.json"
                try:
                    manifest = json.loads(
                        manifest_path.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    manifest = {}
                generations.append({
                    "generation_id": entry.name,
                    "sequence": int(match.group(1)),
                    **{k: manifest.get(k) for k in (
                        "label", "created_at", "plaintext_sha256",
                        "plaintext_bytes", "ciphertext_sha256",
                        "ciphertext_bytes", "format_version")},
                })
        generations.sort(key=lambda g: g["sequence"])
        return generations

    # -- 取得・剪定 --------------------------------------------------
    def create(self, db_path: str, label: str,
               now: float | None = None) -> dict:
        """暗号化世代を1つ取得し、上限超過分を剪定して結果を返す。"""
        label = _check_label(label)
        created_at = float(time.time() if now is None else now)
        label_dir = self._label_dir(label)
        label_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(label_dir, 0o700)
        existing = self.list_generations(label)
        sequence = (existing[-1]["sequence"] + 1) if existing else 1
        stamp = time.strftime("%Y%m%dT%H%M%S",
                              time.gmtime(created_at))
        generation_id = f"gen-{sequence:06d}-{stamp}"

        fd, plain_tmp = tempfile.mkstemp(
            dir=str(label_dir), suffix=".plain.tmp")
        os.close(fd)
        os.chmod(plain_tmp, 0o600)
        staging = Path(tempfile.mkdtemp(
            dir=str(label_dir), prefix=".staging-"))
        try:
            backup_db(db_path, plain_tmp)
            plaintext = Path(plain_tmp).read_bytes()
            nonce = os.urandom(12)
            sealed = aead_encrypt(
                self._key, nonce, plaintext,
                _aad(label, generation_id))
            manifest = {
                "format_version": FORMAT_VERSION,
                "label": label,
                "generation_id": generation_id,
                "sequence": sequence,
                "created_at": created_at,
                "cipher": "chacha20-poly1305",
                "nonce_hex": nonce.hex(),
                "plaintext_sha256":
                    hashlib.sha256(plaintext).hexdigest(),
                "plaintext_bytes": len(plaintext),
                "ciphertext_sha256":
                    hashlib.sha256(sealed).hexdigest(),
                "ciphertext_bytes": len(sealed),
            }
            os.chmod(staging, 0o700)
            _write_private(staging / "backup.db.enc", sealed)
            _write_private(
                staging / "manifest.json",
                (json.dumps(manifest, ensure_ascii=False, indent=2,
                            sort_keys=True) + "\n").encode("utf-8"))
            os.replace(staging, label_dir / generation_id)
        finally:
            Path(plain_tmp).unlink(missing_ok=True)
            for suffix in ("-wal", "-shm"):
                Path(plain_tmp + suffix).unlink(missing_ok=True)
            if staging.exists():
                shutil.rmtree(staging, ignore_errors=True)
        pruned = self.prune(label)
        return {**manifest, "pruned_generation_ids": pruned,
                "generations_kept":
                    [g["generation_id"]
                     for g in self.list_generations(label)]}

    def prune(self, label: str) -> list[str]:
        """上限を超えた最古世代を削除し、削除した世代IDを返す。"""
        label_dir = self._label_dir(label)
        generations = self.list_generations(label)
        excess = generations[:-self.max_generations] \
            if len(generations) > self.max_generations else []
        removed = []
        for generation in excess:
            shutil.rmtree(label_dir / generation["generation_id"])
            removed.append(generation["generation_id"])
        return removed

    # -- 復元 --------------------------------------------------------
    def restore(self, label: str, generation_id: str,
                db_path: str) -> dict:
        """任意世代（"latest"可）を復号・検証してDBへ復元する。

        鍵違い・改竄・sha256不一致・整合性不良では例外を出し、
        既存DBには触らない。
        """
        label = _check_label(label)
        generations = self.list_generations(label)
        if not generations:
            raise ValueError(f"no backup generations for label: {label}")
        if generation_id == "latest":
            generation_id = generations[-1]["generation_id"]
        if generation_id not in {g["generation_id"]
                                 for g in generations}:
            raise ValueError(f"unknown generation: {generation_id}")
        gen_dir = self._label_dir(label) / generation_id
        manifest = json.loads(
            (gen_dir / "manifest.json").read_text(encoding="utf-8"))
        sealed = (gen_dir / "backup.db.enc").read_bytes()
        if hashlib.sha256(sealed).hexdigest() \
                != manifest.get("ciphertext_sha256"):
            raise ValueError(
                "backup ciphertext sha256 mismatch (tampered data)")
        plaintext = aead_decrypt(
            self._key, bytes.fromhex(str(manifest["nonce_hex"])),
            sealed, _aad(label, generation_id))
        if hashlib.sha256(plaintext).hexdigest() \
                != manifest.get("plaintext_sha256"):
            raise ValueError("backup plaintext sha256 mismatch")
        target = Path(db_path).expanduser()
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, plain_tmp = tempfile.mkstemp(
            dir=str(target.parent), suffix=".restore.tmp")
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(plaintext)
            os.chmod(plain_tmp, 0o600)
            restore_db(plain_tmp, str(target))
        finally:
            Path(plain_tmp).unlink(missing_ok=True)
            for suffix in ("-wal", "-shm"):
                Path(plain_tmp + suffix).unlink(missing_ok=True)
        return {"label": label, "generation_id": generation_id,
                "restored_to": str(target),
                "plaintext_sha256": manifest["plaintext_sha256"],
                "plaintext_bytes": manifest["plaintext_bytes"]}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="バックアップ世代管理（暗号化・世代上限・任意世代復元）")
    parser.add_argument("--root", required=True, help="保管先ディレクトリ")
    parser.add_argument("--key-env", required=True,
                        help="暗号鍵を持つ環境変数名（値は出さない）")
    parser.add_argument("--max-generations", type=int,
                        default=DEFAULT_MAX_GENERATIONS)
    sub = parser.add_subparsers(dest="command", required=True)
    create = sub.add_parser("create", help="世代を1つ取得する")
    create.add_argument("--db", required=True)
    create.add_argument("--label", required=True)
    listing = sub.add_parser("list", help="世代一覧を出す")
    listing.add_argument("--label", required=True)
    restore = sub.add_parser("restore", help="任意世代から復元する")
    restore.add_argument("--label", required=True)
    restore.add_argument("--generation", default="latest")
    restore.add_argument("--db", required=True)
    prune = sub.add_parser("prune", help="上限超過の最古世代を削除する")
    prune.add_argument("--label", required=True)
    args = parser.parse_args(argv)
    try:
        store = BackupGenerations.from_env_ref(
            args.root, f"env:{args.key_env}",
            max_generations=args.max_generations)
        if args.command == "create":
            result = store.create(args.db, args.label)
        elif args.command == "list":
            result = {"label": args.label,
                      "generations": store.list_generations(args.label)}
        elif args.command == "restore":
            result = store.restore(args.label, args.generation, args.db)
        else:
            result = {"label": args.label,
                      "pruned_generation_ids": store.prune(args.label)}
    except (OSError, ValueError) as exc:
        print(json.dumps({"ok": False, "error": type(exc).__name__,
                          "detail": str(exc)}, ensure_ascii=False))
        return 1
    print(json.dumps({"ok": True, **result},
                     ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
