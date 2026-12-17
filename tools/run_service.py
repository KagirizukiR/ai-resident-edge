"""Customer Edge常駐入口（配布対象・実配線）。

systemd unitから呼ばれる1コマンド入口。設定ファイル（JSON/TOML）を
読み、部品を組み立てて常駐し、SIGTERM/SIGINTで安全停止する:

    python3 -m tools.run_service --config /etc/ai-resident/edge-config.toml

組み立て（全部この入口が所有し、各部品のstateは部品側が持つ）:
候補抽出（CandidateExtractor）/ SQL記憶（MemoryStore）/ 同意
（ConsentStore）/ guard（Guard）/ 単一egress（Egress）/ 統合
アダプタ（IntegrationAdapter）/ ack outbox（AckOutbox）/ pending
ワーカー（PendingWorker）/ 常駐ワーカー（ResidentWorker）/ Core
HTTPクライアント（HttpCoreClient）/ 検知・生成分離パイプライン
（EventPipeline）/ heartbeat送信（HeartbeatSender）。

egress送信先は設定 ``edge.egress.mode`` で切り替える:

- ``discord``（既定）: Discord実接続（DiscordLiveAdapterのtransport）
  を単一egressへ注入し、Gateway受信イベントをパイプラインへ流す。
  Botトークンは ``edge.discord.discord_token`` の env:NAME 参照から
  読む。**トークンが未設定ならモック送信で起動し、その旨を明示
  ログに出す**（投稿は一切行われない）。トークンがあるのに
  discord.py が未導入なら、黙ってモックへ落とさず起動を拒否する。
- ``mock``: 送信先はローカルのモックsink（JSONL、本文は持たず
  文字数とsha256だけ）。入力は ``edge.egress.mock_inbox_path`` の
  JSONL（1行1イベント、候補抽出の入力形）を常駐ワーカーが読む。
  合成イベントでの1周実測・導入前確認用であり、外部へは何も出ない。

kill switchは ``edge.kill_switch_file``（既定: DBと同じディレクトリの
``KILL_SWITCH``）の有無を1秒間隔でguardへ反映する。ファイルを作れば
投稿は止まり、消せば再開する。

Edgeが持つ秘密は顧客トークンとBotトークンだけであり、署名秘密鍵は
持たない。秘密は設定へ直書きさせず env:NAME 参照だけを許可し
（shared.configが機械拒否する）、実値はログ・heartbeat・モックsinkへ
出さない。ログはJSON行で、本文・トークンを含めない。

Core側の入口は tools.run_core_service に分離してあり、Edge配布物
には入らない。
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import signal
import sqlite3
import threading
import time
from pathlib import Path
from typing import Callable, Mapping

from client.http_client import HttpCoreClient
from edge.candidate import CandidateExtractor
from edge.consent import ConsentStore
from edge.discord_adapter import make_sender
from edge.discord_live import (HAS_DISCORD, DiscordLiveAdapter,
                               DiscordLiveConfig)
from edge.egress import Egress
from edge.guard import Guard
from edge.memory import MemoryStore
from edge.observe import HeartbeatSender
from integration.adapter import IntegrationAdapter
from integration.event_pipeline import EventPipeline
from integration.resident_worker import ResidentWorker
from integration.worker import AckOutbox, PendingWorker
from shared.config import ConfigError, load_config, require
from shared.signing import key_fingerprint, normalize_public_keys

LogFn = Callable[[dict], None]

EGRESS_MODES = ("discord", "mock")
DEFAULT_CORE_HOST = "127.0.0.1"
DEFAULT_CORE_PORT = 8443


def _stdout_log(payload: dict) -> None:
    print(json.dumps(payload, ensure_ascii=False), flush=True)


def _env_value(ref: str, environ: Mapping[str, str]) -> str:
    """env:NAME参照を解決する。未設定は空文字（呼び出し側が判定する）。"""
    if not isinstance(ref, str) or not ref.startswith("env:"):
        raise ConfigError("secret reference must look like env:NAME")
    return str(environ.get(ref[4:].strip(), "") or "")


def _require_env_value(ref: str, environ: Mapping[str, str]) -> str:
    value = _env_value(ref, environ)
    if not value:
        raise ConfigError(
            f"environment variable is not set: {ref[4:].strip()}")
    return value


def check_database(db_path: str) -> dict:
    """DBの存在・整合性・テーブル数を確認する（Edge/Core共通部品）。

    DBが無いのは初回起動前であり、入口が組み立て時に作るため
    okとして扱う（systemdのExecStartPre --checkで初回導入が
    止まらないようにする）。壊れているDBだけを不合格にする。
    """
    result = {
        "db_path": db_path,
        "db_exists": Path(db_path).expanduser().exists(),
        "integrity": "missing",
        "tables": 0,
    }
    if result["db_exists"]:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            row = conn.execute("PRAGMA integrity_check").fetchone()
            result["integrity"] = str(row[0]) if row else "unknown"
            result["tables"] = int(conn.execute(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table'"
            ).fetchone()[0])
        finally:
            conn.close()
    result["ok"] = result["integrity"] in ("ok", "missing")
    return result


def _public_keys(config: dict, environ: Mapping[str, str]) -> list[bytes]:
    edge_config = config.get("edge") or {}
    for forbidden in ("signing_private_key", "signing_key"):
        if forbidden in edge_config:
            raise ValueError(
                "edge config must not contain a signing secret key; "
                "Edge holds the verify public key only")
    ref = str(require(config, "edge.verify_public_key"))
    value = _require_env_value(ref, environ) \
        if ref.startswith("env:") else ref
    return normalize_public_keys(
        [part.strip() for part in value.split(",") if part.strip()])


def verify_public_key_fingerprints(
        config: dict,
        environ: Mapping[str, str] | None = None) -> list[str]:
    """Edge設定の検証用公開鍵を検証し、指紋だけを返す。

    公開鍵は env:NAME 参照または64hex直書き、カンマ区切りで複数可
    （ローテーション重複期間）。Edge設定に署名秘密鍵の項目が
    混ざっていたら、配布境界違反として拒否する。
    """
    keys = _public_keys(config, os.environ if environ is None else environ)
    return [key_fingerprint(key) for key in keys]


def _text_channels(config: dict) -> list[str]:
    channels = (config.get("edge") or {}).get("channels") or []
    text = [str(c["channel_id"]) for c in channels
            if isinstance(c, dict) and c.get("channel_id")
            and str(c.get("kind", "text")) == "text"]
    if not text:
        raise ConfigError(
            "edge.channels must contain at least one text channel")
    return text


def _egress_settings(config: dict,
                     environ: Mapping[str, str]) -> dict:
    """egress送信先の決定。秘密の実値は結果へ含めない。

    戻り値の mode は実際に使う送信先（discord|mock）。設定が
    discordでもトークン未設定なら mock へ倒し、fallback理由を持つ。
    """
    edge = config.get("edge") or {}
    egress_cfg = edge.get("egress") or {}
    requested = str(egress_cfg.get("mode", "discord")).strip().lower()
    if requested not in EGRESS_MODES:
        raise ConfigError(
            f"edge.egress.mode must be one of {EGRESS_MODES}: "
            f"{requested!r}")
    discord_cfg = edge.get("discord") or {}
    token_ref = str(discord_cfg.get("discord_token", "") or "")
    token_env = token_ref[4:].strip() if token_ref.startswith("env:") \
        else ""
    token_present = bool(token_env and environ.get(token_env, "").strip())
    mode, fallback_reason = requested, ""
    if requested == "discord" and not token_present:
        mode = "mock"
        fallback_reason = "discord_token_unset"
    return {
        "requested_mode": requested,
        "mode": mode,
        "fallback_reason": fallback_reason,
        "discord_token_env": token_env,
        "discord_token_present": token_present,
        "mock_sink_path": str(egress_cfg.get("mock_sink_path", "") or ""),
        "mock_inbox_path": str(egress_cfg.get("mock_inbox_path", "") or ""),
    }


def check_service(role: str, config: dict,
                  environ: Mapping[str, str] | None = None) -> dict:
    """Edge起動前チェック。秘密の実値は結果へ含めない。"""
    if role != "edge":
        raise ValueError(
            f"unknown role for Edge entry point: {role} "
            "(Core uses tools.run_core_service)")
    env = os.environ if environ is None else environ
    tenant_id = str(require(config, "tenant_id"))
    db_path = str(require(config, "edge.db_path"))
    secret_ref = str(require(config, "edge.tenant_token"))
    _require_env_value(secret_ref, env)  # 実値は捨てる。解決可否だけ確認。
    egress = _egress_settings(config, env)
    result = {
        "role": "edge",
        "tenant_id": tenant_id,
        "secret_env": secret_ref[4:],
        "signing_public_key_fingerprints":
            verify_public_key_fingerprints(config, env),
        "text_channels": _text_channels(config),
        "egress_mode": egress["mode"],
        "egress_requested_mode": egress["requested_mode"],
        "egress_fallback_reason": egress["fallback_reason"],
        "discord_token_env": egress["discord_token_env"],
        "discord_token_present": egress["discord_token_present"],
        **check_database(db_path),
    }
    return result


def write_heartbeat(path: str, payload: dict) -> None:
    target = Path(path).expanduser()
    target.parent.mkdir(parents=True, exist_ok=True)
    # 常駐ワーカーと入口が同時に書いても衝突しないよう一意化する。
    tmp = target.with_suffix(
        target.suffix + f".{os.getpid()}.{threading.get_ident()}.tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False) + "\n",
                   encoding="utf-8")
    os.replace(tmp, target)


class _MockSink:
    """モック送信先。JSONLへメタデータだけを残し、本文は持たない。"""

    def __init__(self, path: str) -> None:
        self.path = Path(path).expanduser()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self.sent = 0

    def __call__(self, instruction) -> None:
        record = {
            "channel_id": instruction.channel_id,
            "action": instruction.action,
            "idempotency_key": instruction.idempotency_key,
            "text_chars": len(instruction.text),
            "text_sha256": hashlib.sha256(
                instruction.text.encode("utf-8")).hexdigest(),
            "model": instruction.model,
            "at": time.time(),
        }
        with self._lock:
            with self.path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(record, ensure_ascii=False) + "\n")
            self.sent += 1


class EdgeService:
    """組み立て済みEdge常駐。start/stopと状態参照だけを公開する。"""

    def __init__(self, config: dict, *,
                 environ: Mapping[str, str] | None = None,
                 log: LogFn | None = None,
                 heartbeat_file: str = "",
                 interval_seconds: float = 10.0) -> None:
        self._log = log or _stdout_log
        env = dict(os.environ if environ is None else environ)
        self._environ = env
        edge = config.get("edge") or {}
        self.tenant_id = str(require(config, "tenant_id"))
        self.db_path = str(require(config, "edge.db_path"))
        db_dir = Path(self.db_path).expanduser().parent
        tenant_token = _require_env_value(
            str(require(config, "edge.tenant_token")), env)
        public_keys = _public_keys(config, env)
        self.public_key_fingerprints = [
            key_fingerprint(key) for key in public_keys]
        text_channels = _text_channels(config)
        self.text_channels = text_channels
        self.egress_settings = _egress_settings(config, env)
        self.egress_mode = self.egress_settings["mode"]
        self.kill_switch_file = str(
            edge.get("kill_switch_file", "") or db_dir / "KILL_SWITCH")
        self._heartbeat_file = heartbeat_file or str(
            db_dir / "edge-heartbeat.json")
        self._interval = float(interval_seconds)
        worker_cfg = edge.get("worker") or {}
        self._pending_interval = float(
            worker_cfg.get("pending_interval_seconds", 30.0))
        self._heartbeat_interval = float(
            worker_cfg.get("heartbeat_interval_seconds", 60.0))
        self._tick = float(worker_cfg.get("tick_seconds", 0.5))
        self._version = str(edge.get("version", "") or "edge-service")

        # Core接続（平文はloopback限定・TLSは証明書検証付きを
        # HttpCoreClientが強制する）。
        conn_cfg = edge.get("core_connection") or {}
        self.core_client = HttpCoreClient(
            tenant_id=self.tenant_id, token=tenant_token,
            host=str(conn_cfg.get("host", DEFAULT_CORE_HOST)),
            port=int(conn_cfg.get("port", DEFAULT_CORE_PORT)),
            timeout_seconds=float(conn_cfg.get("timeout_seconds", 10.0)),
            use_tls=bool(conn_cfg.get("use_tls", False)),
            ca_file=conn_cfg.get("ca_file") or None,
            client_cert_file=conn_cfg.get("client_cert_file") or None,
            client_key_file=conn_cfg.get("client_key_file") or None)

        # egress送信先。discord実接続はlive adapterのtransportだけを
        # 単一egressへ注入する。mockはローカルsinkだけへ書く。
        self._live_adapter: DiscordLiveAdapter | None = None
        self._mock_sink: _MockSink | None = None
        self._pipeline: EventPipeline | None = None
        if self.egress_mode == "discord":
            if not HAS_DISCORD:
                raise RuntimeError(
                    "discord.py is not installed; install "
                    "requirements.txt or set edge.egress.mode=mock")
            discord_cfg = edge.get("discord") or {}
            self._live_adapter = DiscordLiveAdapter(
                config=DiscordLiveConfig(
                    guild_id=str(discord_cfg.get("guild_id", "") or ""),
                    text_channel_ids=tuple(text_channels),
                    voice_channel_id=str(
                        discord_cfg.get("voice_channel_id", "") or ""),
                    consent_role_id=str(
                        edge.get("consent_role_id", "") or ""),
                    adult_role_id=str(
                        discord_cfg.get("adult_role_id", "") or ""),
                    token_env=self.egress_settings["discord_token_env"]),
                on_event=self._on_discord_event)
            sender = make_sender(self._live_adapter.transport())
        else:
            sink_path = self.egress_settings["mock_sink_path"] or str(
                db_dir / "mock-egress.jsonl")
            self._mock_sink = _MockSink(sink_path)
            sender = self._mock_sink
        self.mock_sink_path = str(self._mock_sink.path) \
            if self._mock_sink else ""
        self.mock_inbox_path = self.egress_settings["mock_inbox_path"] \
            or str(db_dir / "mock-inbox.jsonl")
        self._inbox_offset = 0

        # 部品組立。stateの所有は各部品（同一DBファイルの別テーブル）。
        self.extractor = CandidateExtractor(
            set(text_channels),
            self_author_id=str(edge.get("self_author_id", "") or ""),
            db_path=self.db_path)
        self.memory = MemoryStore(self.db_path)
        self.consent = ConsentStore(self.db_path)
        guard_cfg = edge.get("guard") or {}
        self.guard = Guard(
            set(text_channels),
            max_posts_per_hour=int(
                guard_cfg.get("max_posts_per_hour", 20)),
            max_consecutive=int(guard_cfg.get("max_consecutive", 2)),
            max_text_chars=int(guard_cfg.get("max_text_chars", 2000)))
        self.egress = Egress(public_keys, sender=sender,
                             db_path=self.db_path)
        self.ack_outbox = AckOutbox(self.db_path)
        self.adapter = IntegrationAdapter(
            extractor=self.extractor, memory=self.memory,
            consent=self.consent, guard=self.guard, egress=self.egress,
            core=self.core_client, verify_public_key=public_keys,
            tenant_id=self.tenant_id, token=tenant_token,
            self_author_id=str(edge.get("self_author_id", "") or "self"),
            ack_sink=self.ack_outbox.enqueue)
        self.pipeline = EventPipeline(
            self.adapter, on_result=self._on_result)
        self._pipeline = self.pipeline
        self.pending_worker = PendingWorker(
            adapter=self.adapter, egress=self.egress,
            ack_outbox=self.ack_outbox, ack_transport=self.core_client)
        self.heartbeat_sender = HeartbeatSender(
            self.tenant_id, sender=self.core_client.send_heartbeat,
            interval_seconds=self._heartbeat_interval,
            version=self._version, metrics=self._metrics)
        self.worker = ResidentWorker(tick_seconds=self._tick)
        self.worker.add_task("pending", self._pending_interval,
                             self.pending_worker.run_once)
        self.worker.add_task("heartbeat", min(self._interval, 5.0),
                             self._heartbeat_tick)
        self.worker.add_task("kill_switch", 1.0, self._sync_kill_switch)
        if self.egress_mode == "mock":
            self.worker.add_task("mock_inbox", 0.5, self._poll_mock_inbox)
        self._kill_by_file = False
        self._discord_thread: threading.Thread | None = None
        self._discord_loop: asyncio.AbstractEventLoop | None = None
        self._started = False
        self._stopped = False

    # -- 観測 ----------------------------------------------------------
    def _metrics(self) -> dict:
        return {
            "adapter_pending": self.adapter.pending_count,
            "ack_pending": self.ack_outbox.pending_count(),
            "egress_pending": len(self.egress.pending_outbox()),
            "kill_switch": self.guard.is_stopped(),
            "egress_mock": self.egress_mode == "mock",
        }

    def status(self) -> dict:
        return {
            "role": "edge", "tenant_id": self.tenant_id,
            "egress_mode": self.egress_mode,
            "egress_requested_mode":
                self.egress_settings["requested_mode"],
            "egress_fallback_reason":
                self.egress_settings["fallback_reason"],
            "core_health": self.core_client.health(),
            "kill_switch": self.guard.is_stopped(),
            "adapter_pending": self.adapter.pending_count,
            "ack_pending": self.ack_outbox.pending_count(),
            "mock_sent": self._mock_sink.sent if self._mock_sink else 0,
            "worker": self.worker.stats(),
            "pipeline": self.pipeline.stats(),
        }

    def _on_result(self, event: dict, detected_at: float, result) -> None:
        self._log({
            "event": "edge.event.result",
            "event_id": str(event.get("event_id", "")),
            "status": result.status, "reason": result.reason,
            "core_action": result.core_action,
            "ack_status": result.ack.status if result.ack else "",
            "ack_ok": bool(result.ack.ok) if result.ack else False,
            "at": time.time()})

    def _on_discord_event(self, event: dict) -> None:
        if self._pipeline is not None:
            self._pipeline.submit(event)

    # -- 常駐タスク ------------------------------------------------------
    def _heartbeat_tick(self, now: float) -> dict:
        self.heartbeat_sender.tick(now)
        payload = {
            "role": "edge", "tenant_id": self.tenant_id,
            "pid": os.getpid(), "at": now, "ok": True,
            "egress_mode": self.egress_mode,
            "kill_switch": self.guard.is_stopped(),
            "adapter_pending": self.adapter.pending_count,
            "ack_pending": self.ack_outbox.pending_count(),
        }
        write_heartbeat(self._heartbeat_file, payload)
        return payload

    def _sync_kill_switch(self, now: float) -> bool:
        present = Path(self.kill_switch_file).expanduser().exists()
        if present != self._kill_by_file:
            self._kill_by_file = present
            self.guard.set_kill_switch(present)
            self._log({"event": "edge.kill_switch", "stopped": present,
                       "at": now})
        return present

    def _poll_mock_inbox(self, now: float) -> dict:
        """モック入力JSONLの新規行をパイプラインへ流す（mock時のみ）。"""
        path = Path(self.mock_inbox_path).expanduser()
        if not path.exists():
            return {"submitted": 0}
        size = path.stat().st_size
        if size < self._inbox_offset:  # 差し替えられたら先頭から
            self._inbox_offset = 0
        submitted = 0
        with path.open("rb") as fh:
            fh.seek(self._inbox_offset)
            chunk = fh.read()
        # 末尾の未完成行は次回へ回す。
        if chunk and not chunk.endswith(b"\n"):
            cut = chunk.rfind(b"\n")
            chunk = chunk[:cut + 1] if cut >= 0 else b""
        self._inbox_offset += len(chunk)
        for line in chunk.decode("utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
            except ValueError:
                self._log({"event": "edge.mock_inbox.bad_line",
                           "at": now})
                continue
            if isinstance(event, dict):
                self.pipeline.submit(event, now=now)
                submitted += 1
        return {"submitted": submitted}

    # -- 開始・停止 ------------------------------------------------------
    def start(self) -> None:
        if self._started:
            return
        self._started = True
        if self.egress_settings["fallback_reason"]:
            self._log({
                "event": "edge.egress.fallback_mock",
                "reason": self.egress_settings["fallback_reason"],
                "detail": "Discordトークンが未設定のためモック送信で"
                          "起動する。Discordへの投稿は行われない。",
                "discord_token_env":
                    self.egress_settings["discord_token_env"],
                "at": time.time()})
        self._sync_kill_switch(time.time())
        self.pipeline.start()
        self.worker.start()
        if self._live_adapter is not None:
            self._discord_thread = threading.Thread(
                target=self._run_discord, name="edge-discord",
                daemon=True)
            self._discord_thread.start()
        self._log({
            "event": "edge.start", "tenant_id": self.tenant_id,
            "egress_mode": self.egress_mode,
            "core_health": self.core_client.health(),
            "signing_public_key_fingerprints":
                self.public_key_fingerprints,
            "text_channels": self.text_channels,
            "kill_switch": self.guard.is_stopped(),
            "mock_sink_path": self.mock_sink_path,
            "mock_inbox_path": self.mock_inbox_path
            if self.egress_mode == "mock" else "",
            "at": time.time()})

    def _run_discord(self) -> None:
        assert self._live_adapter is not None
        loop = asyncio.new_event_loop()
        self._discord_loop = loop
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(
                self._live_adapter.start(self._environ))
        except Exception as exc:  # 接続失敗は可視化して常駐は続ける
            self._log({"event": "edge.discord.error",
                       "error": type(exc).__name__, "at": time.time()})
        finally:
            loop.close()

    def stop(self) -> dict:
        if self._stopped:
            return self.status()
        self._stopped = True
        if self._live_adapter is not None and self._discord_loop is not None \
                and self._discord_loop.is_running():
            try:
                future = asyncio.run_coroutine_threadsafe(
                    self._live_adapter.close(), self._discord_loop)
                future.result(timeout=10.0)
            except Exception as exc:
                self._log({"event": "edge.discord.close_error",
                           "error": type(exc).__name__,
                           "at": time.time()})
        worker_stopped = self.worker.stop(timeout=10.0)
        pipeline_stopped = self.pipeline.stop(timeout=10.0)
        status = self.status()
        status["worker_stopped"] = worker_stopped
        status["pipeline_stopped"] = pipeline_stopped
        for closer in (self.extractor.close, self.memory.close,
                       self.consent.close, self.egress.close,
                       self.ack_outbox.close):
            try:
                closer()
            except Exception:
                pass
        self._log({"event": "edge.stopping", **{
            k: status[k] for k in (
                "egress_mode", "kill_switch", "adapter_pending",
                "ack_pending", "mock_sent", "worker_stopped",
                "pipeline_stopped")}, "at": time.time()})
        return status

    def run(self, once: bool = False) -> int:
        """常駐し、SIGTERM/SIGINTで安全停止して0を返す。"""
        stopped = threading.Event()

        def _stop(signum, frame):  # noqa: ARG001
            stopped.set()

        signal.signal(signal.SIGTERM, _stop)
        signal.signal(signal.SIGINT, _stop)
        self.start()
        try:
            if once:
                self._heartbeat_tick(time.time())
            else:
                while not stopped.wait(0.2):
                    pass
        finally:
            self.stop()
        print(json.dumps({"ok": True, "role": "edge", "stopped": True,
                          "egress_mode": self.egress_mode},
                         ensure_ascii=False), flush=True)
        return 0


def build_edge_service(config: dict, **kwargs) -> EdgeService:
    return EdgeService(config, **kwargs)


def run_loop(role: str, status: dict, heartbeat_file: str,
             interval_seconds: float, once: bool) -> int:
    """heartbeatだけを回す旧経路（run_fn未指定時の互換用）。"""
    heartbeat = heartbeat_file or f"data/{role}-heartbeat.json"
    stopped = False

    def _stop(signum, frame):  # noqa: ARG001
        nonlocal stopped
        stopped = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    while not stopped:
        write_heartbeat(heartbeat, {
            "role": role, "tenant_id": status["tenant_id"],
            "pid": os.getpid(), "at": time.time(), "ok": True})
        if once:
            break
        deadline = time.time() + interval_seconds
        while not stopped and time.time() < deadline:
            time.sleep(min(0.2, max(0.0, deadline - time.time())))
    print(json.dumps({"ok": True, "role": role,
                      "stopped": True}, ensure_ascii=False))
    return 0


def service_main(role: str, check_fn, argv: list[str] | None = None,
                 run_fn=None) -> int:
    """Edge/Core共通のCLI骨格。check_fn/run_fnだけが役割ごとに異なる。

    --check: 起動前チェックだけ。--once: 組み立てて1回heartbeatを
    書いて安全停止（訓練用）。どちらも無ければ常駐する。
    """
    parser = argparse.ArgumentParser(
        description="AI住人システム常駐入口（設定→部品組立→常駐→安全停止）")
    parser.add_argument("--role", choices=[role], default=role)
    parser.add_argument("--config", required=True)
    parser.add_argument("--heartbeat-file", default="")
    parser.add_argument("--interval-seconds", type=float, default=10.0)
    parser.add_argument("--check", action="store_true",
                        help="起動前チェックだけ行って終了する")
    parser.add_argument("--once", action="store_true",
                        help="組み立ててheartbeatを1回書いて終了する（訓練用）")
    args = parser.parse_args(argv)
    if args.interval_seconds <= 0:
        parser.error("--interval-seconds must be positive")
    try:
        config = load_config(args.config)
        status = check_fn(config)
    except (ConfigError, ValueError, OSError, sqlite3.Error) as exc:
        print(json.dumps({"ok": False, "error": type(exc).__name__,
                          "detail": str(exc)}, ensure_ascii=False))
        return 1
    if args.check:
        print(json.dumps(status, ensure_ascii=False))
        return 0 if status["ok"] else 1
    if not status["ok"]:
        print(json.dumps(status, ensure_ascii=False))
        return 1
    if run_fn is not None:
        try:
            return run_fn(config, args)
        except (ConfigError, ValueError, OSError, RuntimeError,
                sqlite3.Error) as exc:
            print(json.dumps({"ok": False, "error": type(exc).__name__,
                              "detail": str(exc)}, ensure_ascii=False))
            return 1
    return run_loop(role, status, args.heartbeat_file,
                    args.interval_seconds, args.once)


def main(argv: list[str] | None = None) -> int:
    def _run(config: dict, args) -> int:
        service = build_edge_service(
            config, heartbeat_file=args.heartbeat_file,
            interval_seconds=args.interval_seconds)
        return service.run(once=args.once)

    return service_main(
        "edge", lambda config: check_service("edge", config), argv,
        run_fn=_run)


if __name__ == "__main__":
    raise SystemExit(main())
