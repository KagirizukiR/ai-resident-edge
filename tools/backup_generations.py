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
- 暗号化・復号は STREAM_CHUNK_BYTES 単位のストリーミングで、
  平文・暗号文・MAC入力を全量メモリ保持しない（ピークはDBサイズ
  に比例せず、チャンク数個分に収まる）。認証はチャンクごとの
  タグではなく、従来どおり全体に対する単一Poly1305タグを
  ストリーミング計算する。タグはAAD・暗号文全体（順序込み）・
  両長を束ねるため、改竄・入替・切断・末尾追加の検知強度は
  全量保持時と同一である。復元は先に暗号文全体のタグと
  sha256をストリーミング検証し、通った場合だけ復号する
  （未認証平文をファイルへ書かない）。
- 保管形式は版1のまま不変である（manifestの format_version=1、
  暗号文レイアウト・AAD・タグ位置すべて従来同一）。したがって
  旧版で取得した世代を本版で復元でき、本版で取得した世代も
  旧版で復元できる（更新失敗時のロールバック復元を壊さない）。
  未知の format_version は推測復号せず明示的に拒否する。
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
ChaCha20のバルク生成は、128ブロック分の状態ワードを32ビット
レーンとして大きな整数へ詰め、レーン間へ桁上がり・回転が漏れない
マスク付き演算で一括処理する（SWAR方式）。キーストリームは
スカラー実装とバイト単位で同一であり、鍵・形式・タグは不変。
小さい入力とカウンタ上限近傍では従来のスカラー実装へ落とす。
Poly1305は従来どおり16バイトブロック単位の増分MACである。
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
# ストリーミング暗号化/復号のチャンク幅。メモリピークはこの数倍に
# 収まりDBサイズに比例しない。64の倍数にしてChaCha20ブロック境界と
# 揃える（末尾チャンクだけが短くなりうる）。
STREAM_CHUNK_BYTES = 256 * 1024
# ChaCha20バルク生成の並列幅（ブロック数）。128ブロック分の状態
# ワードを32ビットレーンとして1つの大きな整数へ詰めて一括処理
# する。保持するのは4096ビット整数数十個＋8KiBのキーストリーム
# だけで、メモリピークはDBサイズに比例しない。これ未満の残量は
# スカラー生成する（小さい入力で一括生成の固定費を払わない）。
_SWAR_BLOCKS = 128
_SWAR_BATCH_BYTES = _SWAR_BLOCKS * 64
_SWAR_MIN_BYTES = 512
# レーン複製単位: word * _SWAR_REP_UNIT でwordを全レーンへ複製する。
_SWAR_REP_UNIT = ((1 << (32 * _SWAR_BLOCKS)) - 1) // 0xFFFFFFFF
# レーン内加算用マスク（下位31ビット／最上位ビットを全レーンへ複製）。
_SWAR_LO_MASK = 0x7FFFFFFF * _SWAR_REP_UNIT
_SWAR_HI_MASK = 0x80000000 * _SWAR_REP_UNIT
# レーン内回転用マスク: (回転量, 左シフト側マスク, 右シフト側マスク)。
# シフトで隣レーンへ漏れたビットを落とし、レーン内回転と等価にする。
_SWAR_ROT_MASKS = {
    bits: (((0xFFFFFFFF << bits) & 0xFFFFFFFF) * _SWAR_REP_UNIT,
           ((1 << bits) - 1) * _SWAR_REP_UNIT)
    for bits in (16, 12, 8, 7)
}
# カウンタレーンの初期並び（レーンiに値i）。複製した開始カウンタと
# レーン内加算して counter..counter+127 の並びを作る。
_SWAR_COUNTER_PATTERN = sum(
    lane << (32 * lane) for lane in range(_SWAR_BLOCKS))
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


class _ChaCha20Stream:
    """ChaCha20キーストリームをチャンク単位で供給するXOR器。

    チャンク境界が64バイトブロック境界と一致しなくても、余った
    キーストリームを持ち越して従来の一括XORと同一結果を返す。
    保持するのは最大1チャンク＋1バッチ分だけである。

    バルク生成はSWAR方式: 128ブロック分の状態ワード16個を、
    各ワード位置ごとに32ビットレーン128個を詰めた大きな整数で
    持ち、quarter roundを全ブロック分まとめて演算する。レーン内
    加算は最上位ビットへの桁上がりを分離して隣レーンへの漏れを
    防ぎ、回転はマスクで隣レーンへ漏れたビットを落とすため、
    結果はスカラー実装（_chacha20_blockを128回）と同一である。
    残量が小さい場合と、カウンタが32ビット上限を跨ぐ場合は
    スカラー生成へ落とし、従来の境界挙動をそのまま保つ。
    """

    def __init__(self, key: bytes, nonce: bytes,
                 initial_counter: int) -> None:
        self._key = key
        self._nonce = nonce
        self._counter = initial_counter
        self._leftover = b""
        # SWAR用の複製済み初期状態（カウンタ位置は0）。バルク生成が
        # 初めて必要になった時だけ組み立てる。
        self._swar_init: list[int] | None = None

    def _swar_batch(self) -> bytes:
        """次の128ブロック分（8KiB）のキーストリームを一括生成する。

        呼び出し側で counter + 128 <= 2**32 を保証すること
        （レーン内のカウンタが32ビットへ収まる条件）。
        """
        if self._swar_init is None:
            words = list(struct.unpack("<4I", b"expand 32-byte k")) \
                + list(struct.unpack("<8I", self._key)) + [0] \
                + list(struct.unpack("<3I", self._nonce))
            self._swar_init = [word * _SWAR_REP_UNIT for word in words]
        lo, hi = _SWAR_LO_MASK, _SWAR_HI_MASK
        (lm16, rm16), (lm12, rm12), (lm8, rm8), (lm7, rm7) = (
            _SWAR_ROT_MASKS[16], _SWAR_ROT_MASKS[12],
            _SWAR_ROT_MASKS[8], _SWAR_ROT_MASKS[7])
        x = list(self._swar_init)
        # カウンタレーン: 複製した開始値と 0..127 の並びをレーン内
        # 加算する（上限保証により桁上がりはレーンを跨がない）。
        start = self._counter * _SWAR_REP_UNIT
        pattern = _SWAR_COUNTER_PATTERN
        x[12] = ((start & lo) + (pattern & lo)) \
            ^ ((start ^ pattern) & hi)
        initial = list(x)

        def quarter_round(a: int, b: int, c: int, d: int) -> None:
            # レーン内加算: 下位31ビット同士の和と最上位ビットの
            # XORを合成する。桁上がりは最上位ビットで止まり、
            # 隣レーンへ漏れない。
            value = ((x[a] & lo) + (x[b] & lo)) ^ ((x[a] ^ x[b]) & hi)
            x[a] = value
            value = x[d] ^ value
            x[d] = ((value << 16) & lm16) | ((value >> 16) & rm16)
            value = ((x[c] & lo) + (x[d] & lo)) ^ ((x[c] ^ x[d]) & hi)
            x[c] = value
            value = x[b] ^ value
            x[b] = ((value << 12) & lm12) | ((value >> 20) & rm12)
            value = ((x[a] & lo) + (x[b] & lo)) ^ ((x[a] ^ x[b]) & hi)
            x[a] = value
            value = x[d] ^ value
            x[d] = ((value << 8) & lm8) | ((value >> 24) & rm8)
            value = ((x[c] & lo) + (x[d] & lo)) ^ ((x[c] ^ x[d]) & hi)
            x[c] = value
            value = x[b] ^ value
            x[b] = ((value << 7) & lm7) | ((value >> 25) & rm7)

        for _ in range(10):
            quarter_round(0, 4, 8, 12)
            quarter_round(1, 5, 9, 13)
            quarter_round(2, 6, 10, 14)
            quarter_round(3, 7, 11, 15)
            quarter_round(0, 5, 10, 15)
            quarter_round(1, 6, 11, 12)
            quarter_round(2, 7, 8, 13)
            quarter_round(3, 4, 9, 14)
        # 初期状態とのレーン内加算で各ブロックの出力ワードを得る。
        words = [((x[i] & lo) + (initial[i] & lo))
                 ^ ((x[i] ^ initial[i]) & hi) for i in range(16)]
        self._counter += _SWAR_BLOCKS
        # 転置: words[j]は「全ブロックの第jワード」並びなので、
        # ブロック優先のバイト列へ並べ替える。拡張スライス代入は
        # C側で処理される。
        out = bytearray(_SWAR_BATCH_BYTES)
        for j in range(16):
            packed = words[j].to_bytes(4 * _SWAR_BLOCKS, "little")
            base = 4 * j
            out[base::64] = packed[0::4]
            out[base + 1::64] = packed[1::4]
            out[base + 2::64] = packed[2::4]
            out[base + 3::64] = packed[3::4]
        return bytes(out)

    def _generate(self, need: int) -> bytes:
        """needバイト以上のキーストリームを生成する（余りは持ち越し）。"""
        parts = []
        remaining = need
        while remaining >= _SWAR_MIN_BYTES \
                and 0 <= self._counter \
                and self._counter + _SWAR_BLOCKS <= 1 << 32:
            parts.append(self._swar_batch())
            remaining -= _SWAR_BATCH_BYTES
        if remaining > 0:
            blocks = (remaining + 63) // 64
            parts.append(b"".join(
                _chacha20_block(self._key, self._counter + i,
                                self._nonce)
                for i in range(blocks)))
            self._counter += blocks
        return b"".join(parts)

    def xor(self, data: bytes) -> bytes:
        if not data:
            return b""
        if len(data) <= len(self._leftover):
            keystream = self._leftover[:len(data)]
            self._leftover = self._leftover[len(data):]
        else:
            need = len(data) - len(self._leftover)
            generated = self._generate(need)
            keystream = self._leftover + generated[:need]
            self._leftover = generated[need:]
        # バイト単位ループではなく大きな整数のXORで処理する。
        return (int.from_bytes(data, "little")
                ^ int.from_bytes(keystream, "little")) \
            .to_bytes(len(data), "little")


def _chacha20_xor(key: bytes, nonce: bytes, initial_counter: int,
                  data: bytes) -> bytes:
    return _ChaCha20Stream(key, nonce, initial_counter).xor(data)


class _Poly1305Mac:
    """Poly1305を任意のチャンク分割で更新できる増分MAC。

    16バイト未満の端数だけを持ち越し、全量入力に対する一括計算と
    同一タグを返す（末尾の短いブロックの扱いも従来どおり）。
    """

    def __init__(self, key32: bytes) -> None:
        self._r = int.from_bytes(key32[:16], "little") \
            & 0x0ffffffc0ffffffc0ffffffc0fffffff
        self._s = int.from_bytes(key32[16:], "little")
        self._acc = 0
        self._tail = b""
        self._finalized = False

    def update(self, data: bytes) -> None:
        if self._finalized:
            raise ValueError("poly1305 already finalized")
        if not data:
            return
        buf = self._tail + data if self._tail else data
        full = len(buf) - (len(buf) % 16)
        acc, r = self._acc, self._r
        prime = (1 << 130) - 5
        for offset in range(0, full, 16):
            n = int.from_bytes(buf[offset:offset + 16], "little") \
                + (1 << 128)
            acc = ((acc + n) * r) % prime
        self._acc = acc
        self._tail = bytes(buf[full:])

    def final(self) -> bytes:
        if self._finalized:
            raise ValueError("poly1305 already finalized")
        self._finalized = True
        acc = self._acc
        if self._tail:
            n = int.from_bytes(self._tail, "little") \
                + (1 << (8 * len(self._tail)))
            acc = ((acc + n) * self._r) % ((1 << 130) - 5)
            self._tail = b""
        return ((acc + self._s) % (1 << 128)).to_bytes(16, "little")


def _poly1305_mac(key32: bytes, data: bytes) -> bytes:
    mac = _Poly1305Mac(key32)
    mac.update(data)
    return mac.final()


def _pad16_len(length: int) -> bytes:
    remainder = length % 16
    return b"" if remainder == 0 else b"\x00" * (16 - remainder)


def _pad16(data: bytes) -> bytes:
    return _pad16_len(len(data))


def _check_key_nonce(key: bytes, nonce: bytes) -> None:
    if len(key) != 32 or len(nonce) != 12:
        raise ValueError("key must be 32 bytes and nonce 12 bytes")


def _mac_start(key: bytes, nonce: bytes, aad: bytes) -> _Poly1305Mac:
    """RFC 8439のMAC入力先頭（AAD＋パディング）まで進めたMACを返す。

    以降は暗号文を順に update し、_mac_finish で暗号文パディングと
    両長を束ねる。入力バイト列は一括計算時と完全に同一である。
    """
    one_time_key = _chacha20_block(key, 0, nonce)[:32]
    mac = _Poly1305Mac(one_time_key)
    mac.update(aad)
    mac.update(_pad16(aad))
    return mac


def _mac_finish(mac: _Poly1305Mac, aad_len: int,
                ciphertext_len: int) -> bytes:
    mac.update(_pad16_len(ciphertext_len))
    mac.update(struct.pack("<Q", aad_len))
    mac.update(struct.pack("<Q", ciphertext_len))
    return mac.final()


def aead_encrypt(key: bytes, nonce: bytes, plaintext: bytes,
                 aad: bytes) -> bytes:
    """ChaCha20-Poly1305暗号化。戻り値は暗号文＋16バイトタグ。

    一括APIは互換・小データ用に残す。バックアップ経路は下の
    ファイルストリーミング関数を使い、全量を保持しない。
    """
    _check_key_nonce(key, nonce)
    ciphertext = _chacha20_xor(key, nonce, 1, plaintext)
    mac = _mac_start(key, nonce, aad)
    mac.update(ciphertext)
    return ciphertext + _mac_finish(mac, len(aad), len(ciphertext))


def aead_decrypt(key: bytes, nonce: bytes, sealed: bytes,
                 aad: bytes) -> bytes:
    """タグ検証を通った場合だけ平文を返す。失敗はValueError。"""
    _check_key_nonce(key, nonce)
    if len(sealed) < 16:
        raise ValueError("sealed data too short")
    ciphertext, tag = sealed[:-16], sealed[-16:]
    mac = _mac_start(key, nonce, aad)
    mac.update(ciphertext)
    expected = _mac_finish(mac, len(aad), len(ciphertext))
    if not hmac.compare_digest(expected, tag):
        raise ValueError(
            "backup authentication failed (wrong key or tampered data)")
    return _chacha20_xor(key, nonce, 1, ciphertext)


# ------------------------------------------------- ファイルストリーミング
def _encrypt_file(key: bytes, nonce: bytes, aad: bytes,
                  src_path: Path, dst_path: Path) -> dict:
    """平文ファイルをチャンク単位で暗号化し、hashとバイト数を返す。

    出力は暗号文＋16バイトタグで従来形式と同一。平文・暗号文とも
    1チャンク分しか保持しない。
    """
    _check_key_nonce(key, nonce)
    stream = _ChaCha20Stream(key, nonce, 1)
    mac = _mac_start(key, nonce, aad)
    plain_sha = hashlib.sha256()
    cipher_sha = hashlib.sha256()
    plain_bytes = 0
    fd = os.open(dst_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb") as dst, open(src_path, "rb") as src:
            while True:
                chunk = src.read(STREAM_CHUNK_BYTES)
                if not chunk:
                    break
                plain_sha.update(chunk)
                plain_bytes += len(chunk)
                ciphertext = stream.xor(chunk)
                mac.update(ciphertext)
                cipher_sha.update(ciphertext)
                dst.write(ciphertext)
            tag = _mac_finish(mac, len(aad), plain_bytes)
            cipher_sha.update(tag)
            dst.write(tag)
    except Exception:
        dst_path.unlink(missing_ok=True)
        raise
    return {"plaintext_sha256": plain_sha.hexdigest(),
            "plaintext_bytes": plain_bytes,
            "ciphertext_sha256": cipher_sha.hexdigest(),
            "ciphertext_bytes": plain_bytes + 16}


def _verify_sealed_file(key: bytes, nonce: bytes, aad: bytes,
                        sealed_path: Path,
                        expected_ciphertext_sha256: str | None) -> int:
    """暗号文全体のsha256と全体MACタグをストリーミング検証する。

    復号より先に呼ぶこと。検証を通るまで平文は一切生成しない。
    戻り値はタグを除く暗号文バイト数。
    """
    _check_key_nonce(key, nonce)
    sealed_bytes = sealed_path.stat().st_size
    if sealed_bytes < 16:
        raise ValueError("sealed data too short")
    ciphertext_bytes = sealed_bytes - 16
    mac = _mac_start(key, nonce, aad)
    cipher_sha = hashlib.sha256()
    remaining = ciphertext_bytes
    with open(sealed_path, "rb") as src:
        while remaining > 0:
            chunk = src.read(min(STREAM_CHUNK_BYTES, remaining))
            if not chunk:
                raise ValueError("sealed data truncated")
            mac.update(chunk)
            cipher_sha.update(chunk)
            remaining -= len(chunk)
        tag = src.read(16)
        if len(tag) != 16:
            raise ValueError("sealed data truncated")
        cipher_sha.update(tag)
    if expected_ciphertext_sha256 is not None \
            and cipher_sha.hexdigest() != expected_ciphertext_sha256:
        raise ValueError(
            "backup ciphertext sha256 mismatch (tampered data)")
    expected_tag = _mac_finish(mac, len(aad), ciphertext_bytes)
    if not hmac.compare_digest(expected_tag, tag):
        raise ValueError(
            "backup authentication failed (wrong key or tampered data)")
    return ciphertext_bytes


def _decrypt_file(key: bytes, nonce: bytes, aad: bytes,
                  sealed_path: Path, dst_path: Path,
                  ciphertext_bytes: int) -> dict:
    """検証済み暗号文（タグ除く先頭 ciphertext_bytes）を復号する。

    _verify_sealed_file を通った後にだけ呼ぶこと。平文は
    チャンク単位で書き、hashとバイト数を返す。
    """
    _check_key_nonce(key, nonce)
    stream = _ChaCha20Stream(key, nonce, 1)
    plain_sha = hashlib.sha256()
    plain_bytes = 0
    remaining = ciphertext_bytes
    fd = os.open(dst_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "wb") as dst, open(sealed_path, "rb") as src:
            while remaining > 0:
                chunk = src.read(min(STREAM_CHUNK_BYTES, remaining))
                if not chunk:
                    raise ValueError("sealed data truncated")
                plaintext = stream.xor(chunk)
                plain_sha.update(plaintext)
                plain_bytes += len(plaintext)
                dst.write(plaintext)
                remaining -= len(chunk)
    except Exception:
        dst_path.unlink(missing_ok=True)
        raise
    return {"plaintext_sha256": plain_sha.hexdigest(),
            "plaintext_bytes": plain_bytes}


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
            nonce = os.urandom(12)
            os.chmod(staging, 0o700)
            sealed_info = _encrypt_file(
                self._key, nonce, _aad(label, generation_id),
                Path(plain_tmp), staging / "backup.db.enc")
            manifest = {
                "format_version": FORMAT_VERSION,
                "label": label,
                "generation_id": generation_id,
                "sequence": sequence,
                "created_at": created_at,
                "cipher": "chacha20-poly1305",
                "nonce_hex": nonce.hex(),
                **sealed_info,
            }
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
        if manifest.get("format_version") != FORMAT_VERSION:
            raise ValueError(
                "unsupported backup format_version: "
                f"{manifest.get('format_version')!r}")
        nonce = bytes.fromhex(str(manifest["nonce_hex"]))
        aad = _aad(label, generation_id)
        sealed_path = gen_dir / "backup.db.enc"
        # まず全体MAC＋暗号文sha256を検証し、通った場合だけ復号する。
        # 未認証平文をファイルへ書かず、失敗時は既存DBに触らない。
        ciphertext_bytes = _verify_sealed_file(
            self._key, nonce, aad, sealed_path,
            manifest.get("ciphertext_sha256"))
        target = Path(db_path).expanduser()
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, plain_tmp = tempfile.mkstemp(
            dir=str(target.parent), suffix=".restore.tmp")
        os.close(fd)
        try:
            os.chmod(plain_tmp, 0o600)
            plain_info = _decrypt_file(
                self._key, nonce, aad, sealed_path, Path(plain_tmp),
                ciphertext_bytes)
            if plain_info["plaintext_sha256"] \
                    != manifest.get("plaintext_sha256") \
                    or plain_info["plaintext_bytes"] \
                    != manifest.get("plaintext_bytes"):
                raise ValueError("backup plaintext sha256 mismatch")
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
