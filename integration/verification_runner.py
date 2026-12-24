"""integration.verification_runner: 検証用runnerの配線（配布対象）。

トークン取得後に実証6点を即実行できるよう、既存部品を束ねるだけの
組み立て層である。判断・生成・同意・配送の正本は各モジュールの所有
であり、ここは公開API同士を接続し、証拠（台帳・metrics・通知outbox）
をメタデータだけで残す。外部送信能力は持たない: Discord RESTは
edge.discord_live.check_bot_session、Gateway送信は単一egress経由の
DiscordLiveTransport、Core到達は client.http_client の向こう側だけ。

実証6点との対応:
1. preflight: セッション確認→Gateway接続→DiscordLiveAdapter.preflight()
   ＋observe.PermissionPreflight（機能別有効/無効）を台帳へ記録する。
2. text応答: on_message→EventPipeline（検知同期・生成直列）→egress。
   判断は decision / event_at / detected_at 付きで台帳へ残る。
3. 権限不足検出: 定期preflightで不足を検出したら通知outboxへ出し、
   対象チャンネルへの投入を止める（投稿は増えない）。回復も記録する。
4. heartbeat/metrics: 60秒間隔（設定可）で metrics.jsonl へ追記する。
   heartbeat_age_s（Gateway最終heartbeatからの経過）と資源計測
   cpu_percent/rss_mb（edge.resource_metrics）を含む。
5. kill switch: state_dir/KILL_SWITCH ファイルの有無を1秒間隔で
   guardへ反映する。停止中は候補が kill_switch で落ち、投稿は増えない。
   状態は status() と metrics で可視になる。
6. 同意付与/撤回＋VCローカル文字起こし: ConsentStore（grant/revoke）
   ＋ConsentVoiceBuffer（同意外PCMはバッファへ入れず破棄）＋
   VoicePipeline（区間全体の同意を再照会）＋LocalTranscriber。
   Discord形式PCM（48kHz stereo）を16kHz monoへ変換するのはここ。
   文字起こしモデル未配置ならVC拝聴自体を無効にし、合格扱いにしない。
   撤回時は溜まった音声に加え、過去の transcripts.jsonl 記録も
   対象者分だけ消す。メンバー削除請求・保持期間削除は
   edge.retention.RetentionSweeper（記憶＋同意＋transcripts注入）
   の既存経路をそのまま使う。

秘密情報: Botトークン・顧客トークンは環境変数名だけを保持し、実値は
開始時に環境から読む。台帳・metrics・通知へ本文・トークンを書かない
（文字起こし結果だけは検証証拠として transcripts.jsonl へ書く。
実証入力は合成のみという前提を崩さないこと）。
"""
from __future__ import annotations

import asyncio
import json
import os
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Mapping

from client.ack import MockAckTransport
from client.http_client import HttpCoreClient
from edge.activity_state import ActivityStateStore
from edge.candidate import CandidateExtractor
from edge.consent import ConsentStore
from edge.discord_adapter import make_sender
from edge.discord_live import (BotSessionHealth, ConsentVoiceBuffer,
                               DiscordLiveAdapter, DiscordLiveConfig,
                               check_bot_session)
from edge.egress import Egress
from edge.guard import Guard
from edge.memory import MEMORY_KIND_VOICE_TRANSCRIPT, MemoryStore
from edge.observe import HeartbeatSender, PermissionPreflight
from edge.retention import RetentionSweeper
from edge.resource_metrics import ResourceSampler
from edge.transcribe_local import (FasterWhisperBackend, LocalTranscriber,
                                   SileroVadOnnxBackend,
                                   pcm16_stereo_48k_to_mono_16k)
from edge.voice import VOICE_CONSENT_SCOPE, VoicePipeline, VoiceSegment
from shared.config import require

from .adapter import IntegrationAdapter, Result
from .dead_letter import DeadLetterStore
from .event_pipeline import EventPipeline
from .resident_worker import ResidentWorker
from .worker import AckOutbox, EdgeEscalationReporter, PendingWorker

KILL_SWITCH_FILENAME = "KILL_SWITCH"
LEDGER_FILENAME = "verification-ledger.jsonl"
METRICS_FILENAME = "metrics.jsonl"
NOTIFICATIONS_FILENAME = "notifications.jsonl"
TRANSCRIPTS_FILENAME = "transcripts.jsonl"


def _env_name(ref: object, default: str) -> str:
    """設定の 'env:NAME' 参照から変数名だけを取り出す。"""
    text = str(ref or "")
    return text[4:].strip() if text.startswith("env:") and text[4:].strip() \
        else default


@dataclass(frozen=True)
class VerificationConfig:
    """検証runner設定。秘密の実値は持たず環境変数名だけを持つ。"""

    tenant_id: str
    db_path: str
    state_dir: str
    guild_id: str = ""
    text_channel_ids: tuple[str, ...] = ()
    voice_channel_id: str = ""
    consent_role_id: str = ""
    adult_role_id: str = ""
    # Application（Botユーザー）IDのピン留めと同意案内チャンネル。
    # run_service経路は既に渡していたが検証runner経路で欠落しており、
    # セッション確認の別Bot検知と同意案内面の分離が効かなかった
    # （レーンC第271波で受け渡しを統一）。
    application_id: str = ""
    consent_guide_channel_id: str = ""
    verify_public_key: str = ""
    tenant_token_env: str = "AI_RESIDENT_TENANT_TOKEN"
    discord_token_env: str = "AI_RESIDENT_DISCORD_TOKEN"
    core_host: str = "127.0.0.1"
    core_port: int = 0
    core_use_tls: bool = False
    metrics_interval_seconds: float = 60.0
    preflight_interval_seconds: float = 30.0
    vad_model_env: str = "AI_RESIDENT_SILERO_VAD_MODEL"
    whisper_model_env: str = "AI_RESIDENT_WHISPER_MODEL"

    @classmethod
    def from_config_dict(cls, config: dict,
                         environ: Mapping[str, str] | None = None
                         ) -> "VerificationConfig":
        env = os.environ if environ is None else environ
        edge = config.get("edge") or {}
        discord = edge.get("discord") or {}
        core = edge.get("core_connection") or {}
        verification = edge.get("verification") or {}
        voice = edge.get("voice") or {}
        text_ids: list[str] = []
        voice_id = str(discord.get("voice_channel_id") or "")
        for channel in edge.get("channels") or []:
            if not isinstance(channel, dict):
                continue
            channel_id = str(channel.get("channel_id") or "")
            if not channel_id:
                continue
            if channel.get("kind") == "voice":
                voice_id = voice_id or channel_id
            else:
                text_ids.append(channel_id)
        for channel_id in discord.get("text_channel_ids") or []:
            if str(channel_id) not in text_ids:
                text_ids.append(str(channel_id))
        public_key_ref = str(edge.get("verify_public_key") or "")
        public_key = env.get(_env_name(public_key_ref, ""), "") \
            if public_key_ref.startswith("env:") else public_key_ref
        db_path = str(require(config, "edge.db_path"))
        return cls(
            tenant_id=str(require(config, "tenant_id")),
            db_path=db_path,
            state_dir=str(verification.get("state_dir")
                          or str(Path(db_path).expanduser().parent
                                 / "verification")),
            guild_id=str(discord.get("guild_id") or ""),
            text_channel_ids=tuple(text_ids),
            voice_channel_id=voice_id,
            consent_role_id=str(edge.get("consent_role_id") or ""),
            # 成人ロールは edge.voice 優先・edge.discord 次点。
            # run_service._voice_settings と同じ優先順位に揃える
            # （voice側だけに書いた設定が検証経路で無視され、
            # 設定済みなのに未設定扱いでfail-closedになる穴を閉じる）。
            adult_role_id=str(voice.get("adult_role_id") or
                              discord.get("adult_role_id") or "").strip(),
            application_id=str(discord.get("application_id") or ""),
            consent_guide_channel_id=str(
                (edge.get("consent_guide") or {}).get("channel_id")
                or ""),
            verify_public_key=public_key.strip(),
            tenant_token_env=_env_name(edge.get("tenant_token"),
                                       "AI_RESIDENT_TENANT_TOKEN"),
            discord_token_env=_env_name(discord.get("discord_token"),
                                        "AI_RESIDENT_DISCORD_TOKEN"),
            core_host=str(core.get("host") or "127.0.0.1"),
            core_port=int(core.get("port") or 0),
            core_use_tls=bool(core.get("use_tls", False)),
            metrics_interval_seconds=float(
                verification.get("metrics_interval_seconds") or 60.0),
            preflight_interval_seconds=float(
                verification.get("preflight_interval_seconds") or 30.0),
        )

    def missing_fields(self) -> list[str]:
        """実証開始に必須の設定不足。空なら開始可能。"""
        missing = []
        if not self.guild_id:
            missing.append("edge.discord.guild_id")
        if not self.text_channel_ids:
            missing.append("edge.channels[text]")
        if not self.voice_channel_id:
            missing.append("edge.channels[voice]")
        if not self.consent_role_id:
            missing.append("edge.consent_role_id")
        if not self.adult_role_id:
            # edge.voice.adult_role_id でも可（from_config_dict参照）。
            missing.append("edge.discord.adult_role_id")
        if not self.verify_public_key:
            missing.append("edge.verify_public_key")
        if not self.core_port:
            missing.append("edge.core_connection.port")
        return missing

    def discord_live_config(self) -> DiscordLiveConfig:
        return DiscordLiveConfig(
            guild_id=self.guild_id,
            text_channel_ids=self.text_channel_ids,
            voice_channel_id=self.voice_channel_id,
            consent_role_id=self.consent_role_id,
            adult_role_id=self.adult_role_id,
            consent_guide_channel_id=self.consent_guide_channel_id,
            application_id=self.application_id,
            token_env=self.discord_token_env)


class JsonlSink:
    """証拠JSONLへの追記。スレッド安全・1行1件・本文は呼び出し側責任。"""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._lock = threading.Lock()
        path.parent.mkdir(parents=True, exist_ok=True)

    @property
    def path(self) -> Path:
        return self._path

    def append(self, record: dict) -> None:
        line = json.dumps(record, ensure_ascii=False, sort_keys=True)
        with self._lock:
            with self._path.open("a", encoding="utf-8") as fh:
                fh.write(line + "\n")

    def count(self) -> int:
        with self._lock:
            if not self._path.exists():
                return 0
            return sum(1 for line in
                       self._path.read_text(encoding="utf-8").splitlines()
                       if line.strip())


class TranscriptSink(JsonlSink):
    """transcripts.jsonl の所有者。追記に加え対象者分だけの削除を持つ。

    削除は残す行を生バイトのまま一時ファイルへ書き、fsync後に
    os.replace で原子的に差し替える。削除対象行の本文は差し替え後の
    ファイル生バイトに残らない。他者行は再直列化せず不変。削除対象が
    無ければファイルへ触らない。JSONとして読めない行は主体を特定
    できないため残す（他者分の誤削除を避ける側に倒す）。
    RetentionSweeper の transcripts 注入面（delete_user / count_user /
    purge_expired）と同型で、保持期間は呼び出し側ポリシーが決める。
    """

    def _rewrite(self, drop) -> int:
        """drop(record)->bool の行を消し、削除件数を返す。"""
        with self._lock:
            if not self._path.exists():
                return 0
            raw_lines = self._path.read_bytes().splitlines(keepends=True)
            kept: list[bytes] = []
            deleted = 0
            for raw in raw_lines:
                record = None
                if raw.strip():
                    try:
                        record = json.loads(raw.decode("utf-8"))
                    except (ValueError, UnicodeDecodeError):
                        record = None
                if isinstance(record, dict) and drop(record):
                    deleted += 1
                else:
                    kept.append(raw)
            if not deleted:
                return 0
            tmp = self._path.with_name(self._path.name + ".tmp")
            with tmp.open("wb") as fh:
                fh.writelines(kept)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, self._path)
            return deleted

    def delete_user(self, speaker_id: str) -> int:
        """対象者の過去文字起こし記録だけを消し、件数を返す。"""
        target = str(speaker_id)
        return self._rewrite(
            lambda record: str(record.get("speaker_id", "")) == target)

    def count_user(self, speaker_id: str) -> int:
        target = str(speaker_id)
        with self._lock:
            if not self._path.exists():
                return 0
            count = 0
            for line in self._path.read_text(
                    encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                try:
                    record = json.loads(line)
                except ValueError:
                    continue
                if isinstance(record, dict) and \
                        str(record.get("speaker_id", "")) == target:
                    count += 1
            return count

    def purge_expired(self, now: float,
                      retention_seconds: float) -> int:
        """保持期間を過ぎた記録を消す。境界ちょうどは保持（記憶と同型）。"""
        cutoff = float(now) - float(retention_seconds)

        def expired(record: dict) -> bool:
            at = record.get("at")
            return isinstance(at, (int, float)) and float(at) < cutoff

        return self._rewrite(expired)


@dataclass
class VerificationRunner:
    """部品を束ねた検証runner。start系は非同期、部品操作は同期面を持つ。

    注入面（テスト・合成実証用）:
    - core: handle_decide を持つゲートウェイ代役。未指定なら
      HttpCoreClient（設定のcore_connection）を組み立てる。
    - transport: egress sender の先。未指定なら DiscordLiveAdapter の
      実transport（単一egress経由でのみ送信される）。
    - live_adapter: DiscordLiveAdapter 代役（preflight/health/transport/
      start/close/connect_voice/client を持つもの）。
    - transcriber: LocalTranscriber 代役。未指定ならモデル環境変数が
      両方そろった時だけ実物を組み立て、無ければVC拝聴を無効にする。
    - session_checker: check_bot_session 代役。
    - member_info: (user_id)->(ロールID集合, 18歳以上確認済みか)。
      未指定なら接続済みclientのギルドメンバーから読む。
    """

    config: VerificationConfig
    environ: Mapping[str, str] | None = None
    core: object | None = None
    transport: object | None = None
    live_adapter: object | None = None
    transcriber: object | None = None
    session_checker: Callable[..., BotSessionHealth] = check_bot_session
    member_info: Callable[[str], tuple[frozenset[str], bool]] | None = None
    now_fn: Callable[[], float] = time.time

    _env: Mapping[str, str] = field(init=False, repr=False)
    _state_dir: Path = field(init=False, repr=False)
    _ledger: JsonlSink = field(init=False, repr=False)
    _metrics_sink: JsonlSink = field(init=False, repr=False)
    _notifications: JsonlSink = field(init=False, repr=False)
    _transcripts: TranscriptSink = field(init=False, repr=False)
    _memory: MemoryStore | None = field(init=False, default=None,
                                        repr=False)
    _retention: RetentionSweeper | None = field(
        init=False, default=None, repr=False)
    _lock: threading.Lock = field(init=False, repr=False)
    _assembled: bool = field(init=False, default=False, repr=False)
    _bot_id: str = field(init=False, default="", repr=False)
    _consent: ConsentStore | None = field(init=False, default=None,
                                          repr=False)
    _guard: Guard | None = field(init=False, default=None, repr=False)
    _egress: Egress | None = field(init=False, default=None, repr=False)
    _pipeline: EventPipeline | None = field(init=False, default=None,
                                            repr=False)
    _voice_buffer: ConsentVoiceBuffer | None = field(
        init=False, default=None, repr=False)
    _voice_pipeline: VoicePipeline | None = field(
        init=False, default=None, repr=False)
    _heartbeat: HeartbeatSender | None = field(init=False, default=None,
                                               repr=False)
    _worker: ResidentWorker | None = field(init=False, default=None,
                                           repr=False)
    _last_preflight: dict | None = field(init=False, default=None,
                                         repr=False)
    _blocked_channels: set[str] = field(init=False, default_factory=set,
                                         repr=False)
    _kill_by_file: bool = field(init=False, default=False, repr=False)
    _voice_connected: bool = field(init=False, default=False, repr=False)
    _counts: dict = field(init=False, default_factory=dict, repr=False)
    _resources: ResourceSampler = field(
        init=False, default_factory=ResourceSampler, repr=False)

    def __post_init__(self) -> None:
        self._env = os.environ if self.environ is None else self.environ
        self._state_dir = Path(self.config.state_dir).expanduser()
        self._ledger = JsonlSink(self._state_dir / LEDGER_FILENAME)
        self._metrics_sink = JsonlSink(self._state_dir / METRICS_FILENAME)
        self._notifications = JsonlSink(
            self._state_dir / NOTIFICATIONS_FILENAME)
        self._transcripts = TranscriptSink(
            self._state_dir / TRANSCRIPTS_FILENAME)
        self._lock = threading.Lock()
        self._counts = {"detected": 0, "posted": 0, "results": {},
                        "transcribed": 0, "quarantined": 0}

    # -- 組み立て -------------------------------------------------------
    @property
    def kill_switch_path(self) -> Path:
        return self._state_dir / KILL_SWITCH_FILENAME

    @property
    def ledger_path(self) -> Path:
        return self._ledger.path

    @property
    def metrics_path(self) -> Path:
        return self._metrics_sink.path

    def _record(self, kind: str, now: float, **fields) -> None:
        self._ledger.append({"type": kind, "at": float(now), **fields})

    def _build_transcriber(self):
        if self.transcriber is not None:
            return self.transcriber
        vad_model = self._env.get(self.config.vad_model_env, "").strip()
        whisper_model = self._env.get(
            self.config.whisper_model_env, "").strip()
        if not vad_model or not whisper_model:
            return None  # モデル未配置: VC拝聴は無効（合格扱いにしない）
        return LocalTranscriber(SileroVadOnnxBackend(vad_model),
                                FasterWhisperBackend(whisper_model))

    def _build_core(self):
        if self.core is not None:
            return self.core
        token = self._env.get(self.config.tenant_token_env, "").strip()
        if not token:
            raise RuntimeError(
                f"tenant token env {self.config.tenant_token_env} "
                "is not set")
        return HttpCoreClient(
            tenant_id=self.config.tenant_id, token=token,
            host=self.config.core_host, port=self.config.core_port,
            use_tls=self.config.core_use_tls)

    def assemble(self, bot_id: str = "") -> None:
        """部品を束ねる。セッション確認後（bot_id確定後）に1回だけ。"""
        with self._lock:
            if self._assembled:
                return
            self._bot_id = str(bot_id or "")
            cfg = self.config
            self._consent = ConsentStore(cfg.db_path)
            self._guard = Guard(set(cfg.text_channel_ids))
            if self.live_adapter is None:
                self.live_adapter = DiscordLiveAdapter(
                    config=cfg.discord_live_config(),
                    on_event=self._on_event)
            transport = self.transport or self.live_adapter.transport()
            self._egress = Egress(
                cfg.verify_public_key,
                sender=make_sender(transport), db_path=cfg.db_path)
            core = self._build_core()
            self.core = core
            ack_outbox = AckOutbox(cfg.db_path)
            # Edge側事象escalation報告（第273波）。run_serviceと
            # 同じ単一reporter契約で、記録可否はCore側設定が決める。
            self._escalation_reporter = EdgeEscalationReporter(
                ack_outbox.enqueue_edge_escalation)
            self._memory = MemoryStore(cfg.db_path)
            self._retention = RetentionSweeper(
                self._memory, self._consent, db_path=cfg.db_path,
                transcripts=self._transcripts)
            adapter = IntegrationAdapter(
                extractor=CandidateExtractor(
                    set(cfg.text_channel_ids),
                    self_author_id=self._bot_id, db_path=cfg.db_path),
                memory=self._memory,
                consent=self._consent,
                guard=self._guard,
                egress=self._egress,
                core=core,
                verify_public_key=cfg.verify_public_key,
                tenant_id=cfg.tenant_id,
                token=self._env.get(cfg.tenant_token_env, ""),
                self_author_id=self._bot_id or "self",
                ack_sink=ack_outbox.enqueue,
                activity_store=ActivityStateStore(cfg.db_path),
                decision_report_sink=ack_outbox.enqueue_shadow_decision,
                escalation_reporter=self._escalation_reporter,
                dead_letter_store=DeadLetterStore(cfg.db_path))
            self._integration = adapter
            self._ack_outbox = ack_outbox
            self._pipeline = EventPipeline(
                adapter, on_detected=self._on_detected,
                on_result=self._on_result, now_fn=self.now_fn)
            self._pending_worker = PendingWorker(
                adapter=adapter, egress=self._egress,
                ack_outbox=ack_outbox,
                ack_transport=core if hasattr(core, "send_ack")
                else MockAckTransport(),
                on_pending_result=self._on_pending_result,
                escalation_reporter=self._escalation_reporter)
            transcriber = self._build_transcriber()
            self.transcriber = transcriber
            if cfg.consent_role_id and cfg.voice_channel_id:
                self._voice_pipeline = VoicePipeline(
                    self._consent.is_consented,
                    consent_role_id=cfg.consent_role_id,
                    allowed_channels={cfg.voice_channel_id})
                self._voice_buffer = ConsentVoiceBuffer(
                    channel_id=cfg.voice_channel_id,
                    consent_role_id=cfg.consent_role_id,
                    consent_checker=self._consent.is_consented,
                    member_info=self.member_info or self._member_info,
                    on_segment=self._on_voice_segment)
                # 実アダプタへ受信境界を渡す（代役は属性があれば受ける）。
                try:
                    self.live_adapter.voice_buffer = self._voice_buffer
                except Exception:
                    pass
            self._heartbeat = HeartbeatSender(
                cfg.tenant_id, sender=self._write_metrics,
                interval_seconds=cfg.metrics_interval_seconds,
                metrics=lambda: self._metrics_payload(self.now_fn()))
            self._assembled = True

    # -- 1. セッション確認＋preflight -----------------------------------
    def check_session(self, now: float | None = None) -> BotSessionHealth:
        now = float(self.now_fn() if now is None else now)
        result = self.session_checker(
            self.config.discord_live_config(), self._env)
        self._record("session_check", now,
                     status=result.payload.get("status"),
                     exit_code=result.exit_code,
                     bot_id=result.payload.get("bot_id"),
                     bot_username=result.payload.get("bot_username"))
        return result

    def run_preflight(self, now: float | None = None) -> dict:
        """権限preflightを実行し、不足・回復を台帳と通知outboxへ残す。"""
        now = float(self.now_fn() if now is None else now)
        self.assemble(self._bot_id)
        live = self.live_adapter.preflight()
        checks = dict(live.get("checks") or {})
        checks.setdefault("sql_writable", True)
        checks["transcription_quota"] = self.transcriber is not None
        checks["tenant_token_valid"] = bool(
            self._env.get(self.config.tenant_token_env, "").strip()) \
            or self.core is not None
        health = getattr(self.core, "health", None)
        checks["core_reachable"] = bool(health()) if callable(health) \
            else self.core is not None
        features = PermissionPreflight(
            {name: (lambda value=ok: value)
             for name, ok in checks.items()}).run()
        blocked = {channel_id for channel_id, lacking
                   in (live.get("missing_by_channel") or {}).items()
                   if lacking}
        if not checks.get("send_messages", False) and not blocked:
            blocked = set(self.config.text_channel_ids)
        with self._lock:
            previous = self._last_preflight
            newly_blocked = blocked - self._blocked_channels
            recovered = self._blocked_channels - blocked
            self._blocked_channels = blocked
            result = {"ok": bool(live.get("ok")) and features["ok"],
                      "checks": checks,
                      "missing_by_channel":
                          live.get("missing_by_channel") or {},
                      "voice_missing": live.get("voice_missing") or [],
                      "enabled_features": features["enabled_features"],
                      "disabled_features": features["disabled_features"],
                      "blocked_channels": sorted(blocked)}
            self._last_preflight = result
        self._record("preflight", now, **result)
        if newly_blocked or (previous is None and blocked):
            self._notifications.append({
                "type": "permission_missing", "at": now,
                "channels": sorted(newly_blocked or blocked),
                "missing_by_channel": result["missing_by_channel"]})
        # 権限不足・回復をEdge側事象としてescalation報告する
        # （第273波。チャンネルID・不足項目は報告へ含めない）。
        reporter = getattr(self, "_escalation_reporter", None)
        if reporter is not None:
            reporter.observe("permission_missing", bool(blocked),
                             "permission_missing", now)
        if recovered:
            self._notifications.append({
                "type": "permission_recovered", "at": now,
                "channels": sorted(recovered)})
            self._record("permission_recovered", now,
                         channels=sorted(recovered))
        return result

    # -- 2. text応答 -----------------------------------------------------
    def _on_event(self, event: dict) -> None:
        now = float(self.now_fn())
        channel_id = str(event.get("channel_id") or "")
        with self._lock:
            blocked = channel_id in self._blocked_channels
        if blocked:
            # 権限不足チャンネルへは投入しない。投稿は増えず、
            # 判断だけが台帳へ残る（実証3の機械判定）。影武者判断
            # 報告も同じ内容でack outboxへ預け、Edge/Core台帳の
            # 判断件数を一致させる。
            event_at = float(event.get("created_at") or 0.0) or now
            kind = str(event.get("kind") or (
                "mention" if event.get("mentions_self") else
                "reply" if event.get("reply_to_self") else "message"))
            event_id = str(event.get("event_id") or "")
            self._record("decision", event_at, decision="rejected",
                         reason="permission_missing",
                         event_id=event_id,
                         channel_id=channel_id,
                         event_at=event_at,
                         detected_at=now)
            if event_id:
                try:
                    self._ack_outbox.enqueue_shadow_decision(
                        event_id, {
                            "kind": kind, "status": "rejected",
                            "reason_code": "permission_missing",
                            "event_at": event_at, "detected_at": now,
                            "guard_passed": False}, now)
                except Exception:
                    pass  # 報告失敗で閉じ方を変えない
            return
        # queue_full のdefer判断は pipeline が on_result へ出し、
        # _on_result が台帳へ1回だけ記録する（ここでは記録しない）。
        self._pipeline.submit(event, now)

    def _on_detected(self, event: dict, detected_at: float) -> None:
        with self._lock:
            self._counts["detected"] += 1

    def _on_result(self, event: dict, detected_at: float,
                   result: Result) -> None:
        with self._lock:
            results = self._counts["results"]
            results[result.status] = results.get(result.status, 0) + 1
            if result.status == "delivered":
                self._counts["posted"] += 1
        if result.status in ("ignored", "core_unavailable"):
            # ignoredは候補なし、core_unavailableはpending再試行で
            # 最終判断が後から確定する。どちらも判断台帳へは
            # 書かない（Core影武者台帳への報告と同じ契約）。
            return
        event_at = float(event.get("created_at") or 0.0)
        # 台帳の at は判断の帰属日（event_at）とする。Core台帳の
        # event_at 日集計とEdge台帳の at 日集計を一致させるためで、
        # 結果確定時刻は detected_at 以降の情報として別に残る。
        self._record(
            "decision", event_at or float(self.now_fn()),
            decision=result.status,
            reason=result.reason, core_action=result.core_action,
            event_id=str(event.get("event_id") or ""),
            channel_id=str(event.get("channel_id") or ""),
            author_id=str(event.get("author_id") or ""),
            event_at=event_at,
            detected_at=float(detected_at),
            ack_status=result.ack.status if result.ack else None)

    def _on_pending_result(self, result: Result, now: float) -> None:
        """pending再試行で確定した最終判断をEdge台帳へ残す。"""
        with self._lock:
            results = self._counts["results"]
            results[result.status] = results.get(result.status, 0) + 1
            if result.status == "delivered":
                self._counts["posted"] += 1
        if result.status in ("ignored", "core_unavailable"):
            return
        self._record(
            "decision", result.event_at or float(now),
            decision=result.status, reason=result.reason,
            core_action=result.core_action,
            event_id=result.event_id, channel_id="", author_id="",
            event_at=result.event_at,
            detected_at=result.detected_at or float(now),
            ack_status=result.ack.status if result.ack else None)

    def submit_event(self, event: dict, now: float | None = None) -> None:
        """合成入力の投入口（実Gatewayでは on_message が同じ経路を通る）。"""
        self.assemble(self._bot_id)
        self._on_event(event)

    # -- 4. heartbeat/metrics -------------------------------------------
    def _metrics_payload(self, now: float) -> dict:
        health = self.live_adapter.health if self.live_adapter else None
        gateway = health.status(now) if health is not None else {}
        last = gateway.get("last_heartbeat_at")
        with self._lock:
            counts = {"detected": self._counts["detected"],
                      "posted": self._counts["posted"],
                      "results": dict(self._counts["results"]),
                      "transcribed": self._counts["transcribed"],
                      "quarantined": self._counts["quarantined"]}
            blocked = sorted(self._blocked_channels)
        return {
            "heartbeat_age_s": (float(now) - float(last))
            if last is not None else None,
            "gateway_connected": gateway.get("connected", False),
            "discord_latency_seconds": gateway.get("latency_seconds"),
            "discord_disconnects": gateway.get("disconnects", 0),
            "kill_switch": bool(self._guard and self._guard.is_stopped()),
            "blocked_channels": blocked,
            "pipeline": self._pipeline.stats() if self._pipeline else {},
            "egress_pending": len(self._egress.pending_outbox())
            if self._egress else 0,
            "egress_dead_letters": len(self._egress.dead_letters())
            if self._egress else 0,
            "voice_connected": self._voice_connected,
            "vc_transcription_enabled": self.transcriber is not None,
            **counts,
            # 資源計測（cpu_percent/rss_mb）。計測失敗時は欄自体が
            # 無い＝欠落として読める。0では埋めない。
            **self._resources.sample(),
        }

    def _write_metrics(self, payload: dict) -> None:
        self._metrics_sink.append(payload)

    def tick_metrics(self, now: float | None = None) -> bool:
        """間隔が来ていればmetricsを1行追記する（実証4）。"""
        now = float(self.now_fn() if now is None else now)
        self.assemble(self._bot_id)
        self._observe_edge_escalations(now)
        return self._heartbeat.tick(now)

    def _observe_edge_escalations(self, now: float) -> None:
        """Gateway切断・候補抽出停止の遷移を報告する（第273波）。

        Gatewayは一度接続した後の切断・heartbeat途絶だけを
        数え、起動直後の未接続は障害として数えない。候補抽出は
        pipeline起動後のワーカー停止だけを数える。
        """
        reporter = getattr(self, "_escalation_reporter", None)
        if reporter is None:
            return
        try:
            health = self.live_adapter.health \
                if self.live_adapter else None
            gateway = health.status(now) if health is not None else {}
            if gateway.get("connected"):
                self._gateway_ever_connected = True
                reporter.observe("gateway_disconnected", False,
                                 "recovered", now)
            elif getattr(self, "_gateway_ever_connected", False):
                reporter.observe(
                    "gateway_disconnected", True,
                    "gateway_heartbeat_stale"
                    if gateway.get("stale")
                    and gateway.get("ready_at") is not None
                    else "gateway_disconnected", now)
            if self._pipeline is not None:
                stats = self._pipeline.stats()
                if stats.get("ever_started"):
                    reporter.observe(
                        "candidate_extraction_stopped",
                        not stats.get("running"),
                        "pipeline_worker_stopped", now)
        except Exception:
            pass  # 観測・報告失敗でmetrics周期を止めない

    # -- 5. kill switch --------------------------------------------------
    def sync_kill_switch(self, now: float | None = None) -> bool:
        """KILL_SWITCHファイルの有無をguardへ反映し、現在状態を返す。"""
        now = float(self.now_fn() if now is None else now)
        self.assemble(self._bot_id)
        present = self.kill_switch_path.exists()
        with self._lock:
            changed = present != self._kill_by_file
            self._kill_by_file = present
        if changed:
            self._guard.set_kill_switch(present)
            self._record("kill_switch", now, stopped=present,
                         source="file")
        return self._guard.is_stopped()

    def set_kill_switch(self, on: bool,
                        now: float | None = None) -> None:
        now = float(self.now_fn() if now is None else now)
        self.assemble(self._bot_id)
        self._guard.set_kill_switch(bool(on))
        self._record("kill_switch", now, stopped=bool(on),
                     source="api")

    # -- 6. 同意付与/撤回＋VCローカル文字起こし --------------------------
    def grant_consent(self, user_id: str,
                      now: float | None = None) -> None:
        now = float(self.now_fn() if now is None else now)
        self.assemble(self._bot_id)
        self._consent.grant(str(user_id), VOICE_CONSENT_SCOPE, now)
        self._record("consent_grant", now, user_id=str(user_id),
                     scope=VOICE_CONSENT_SCOPE)

    def revoke_consent(self, user_id: str,
                       now: float | None = None) -> int:
        """撤回を記録し、溜まった音声と過去文字起こし記録を消す。

        過去分はtranscripts.jsonlと記憶内kind=voice_transcriptの
        両方を消す（記憶のtext分・kind不明の旧行は不変）。戻り値は
        消した過去文字起こし件数の合計。同意記録自体は証明として
        保持期間（契約期間中＋終了後90日）まで残る。
        """
        now = float(self.now_fn() if now is None else now)
        self.assemble(self._bot_id)
        self._consent.revoke(str(user_id), VOICE_CONSENT_SCOPE, now)
        if self._voice_buffer is not None:
            # 溜まっている分も即座に消す（次のパケットを待たない）。
            self._voice_buffer.drop_user(str(user_id))
        transcripts_deleted = self._transcripts.delete_user(str(user_id))
        memory_voice_deleted = self._memory.delete_user_kind(
            str(user_id), MEMORY_KIND_VOICE_TRANSCRIPT)
        self._record("consent_revoke", now, user_id=str(user_id),
                     scope=VOICE_CONSENT_SCOPE,
                     transcripts_deleted=transcripts_deleted,
                     memory_voice_deleted=memory_voice_deleted)
        return transcripts_deleted + memory_voice_deleted

    def request_member_deletion(self, user_id: str,
                                now: float | None = None) -> dict:
        """メンバー削除請求を受け付け、既存経路で即時実行する。

        RetentionSweeper が記憶＋過去文字起こしを消し、同意を撤回し、
        消し残し0を確認してから完了にする。溜まった音声も消す。
        """
        now = float(self.now_fn() if now is None else now)
        self.assemble(self._bot_id)
        if self._voice_buffer is not None:
            self._voice_buffer.drop_user(str(user_id))
        self._retention.request_deletion(str(user_id), now)
        completed = self._retention.process_deletion_requests(now)
        mine = [r for r in completed if r.user_id == str(user_id)]
        result = {
            "user_id": str(user_id),
            "status": mine[-1].status if mine else "pending",
            "deleted_count": mine[-1].deleted_count if mine else 0,
            "due_at": mine[-1].due_at if mine else None,
        }
        self._record("member_deletion", now, **result)
        return result

    def run_retention_sweep(self, now: float | None = None, *,
                            contract_ended_at: float | None = None,
                            backup_dir: str | None = None) -> dict:
        """保持期間削除を1回実行する（記憶・文字起こし180日等）。"""
        now = float(self.now_fn() if now is None else now)
        self.assemble(self._bot_id)
        report = self._retention.run_sweep(
            now, contract_ended_at=contract_ended_at,
            backup_dir=backup_dir)
        result = {
            "memory_deleted": report.memory_deleted,
            "memory_deleted_by_kind": dict(report.memory_deleted_by_kind),
            "transcripts_deleted": report.transcripts_deleted,
            "consent_deleted": report.consent_deleted,
            "backups_deleted": report.backups_deleted,
            "deletion_requests_completed":
                report.deletion_requests_completed,
        }
        self._record("retention_sweep", now, **result)
        return result

    def is_consented(self, user_id: str) -> bool:
        self.assemble(self._bot_id)
        return self._consent.is_consented(str(user_id),
                                          VOICE_CONSENT_SCOPE)

    def _member_info(self, user_id: str) -> tuple[frozenset[str], bool]:
        """接続済みclientからロールと18歳以上確認（成人ロール）を読む。

        成人ロール未設定・メンバー不明は確認なしとして落とす
        （fail-closed。同意外・未確認の音声は対象にしない）。
        """
        client = getattr(self.live_adapter, "client", None)
        if client is None or not self.config.guild_id:
            return frozenset(), False
        guild = client.get_guild(int(self.config.guild_id))
        member = guild.get_member(int(user_id)) if guild else None
        if member is None:
            return frozenset(), False
        roles = frozenset(str(role.id)
                          for role in getattr(member, "roles", []) or [])
        adult = bool(self.config.adult_role_id) and \
            self.config.adult_role_id in roles
        return roles, adult

    def _on_voice_segment(self, segment: VoiceSegment) -> None:
        now = float(self.now_fn())
        try:
            converted = pcm16_stereo_48k_to_mono_16k(bytes(segment.audio))
        except ValueError:
            segment.wipe_audio()
            with self._lock:
                self._counts["quarantined"] += 1
            self._record("voice_quarantined", now,
                         segment_id=segment.segment_id,
                         speaker_id=segment.speaker_id,
                         reason="invalid_pcm")
            return
        segment.wipe_audio()
        segment.audio = bytearray(converted)
        result = self._voice_pipeline.process(segment, now)
        if result.status != "accepted" or result.request is None:
            with self._lock:
                self._counts["quarantined"] += 1
            self._record("voice_quarantined", now,
                         segment_id=segment.segment_id,
                         speaker_id=segment.speaker_id,
                         reason=result.reason)
            return
        if self.transcriber is None:
            result.request.discard()
            with self._lock:
                self._counts["quarantined"] += 1
            self._record("voice_quarantined", now,
                         segment_id=segment.segment_id,
                         speaker_id=segment.speaker_id,
                         reason="transcriber_unavailable")
            return
        transcript = self.transcriber.transcribe_request(result.request)
        # 文字起こし中に同意撤回・同意ロール剥奪・成人ロール剥奪が
        # あったら、結果を保存せず破棄する（常駐経路と同じ再照会）。
        member_info = self.member_info or self._member_info
        roles, adult = member_info(segment.speaker_id)
        if not self._consent.is_consented(segment.speaker_id,
                                           VOICE_CONSENT_SCOPE) or \
                self.config.consent_role_id not in frozenset(roles) or \
                not adult:
            reason = (
                "adult_role_removed_during_transcription"
                if not adult
                and self.config.consent_role_id in frozenset(roles)
                and self._consent.is_consented(
                    segment.speaker_id, VOICE_CONSENT_SCOPE)
                else "consent_revoked_during_transcription")
            with self._lock:
                self._counts["quarantined"] += 1
            self._record("voice_quarantined", now,
                         segment_id=segment.segment_id,
                         speaker_id=segment.speaker_id,
                         reason=reason)
            return
        with self._lock:
            self._counts["transcribed"] += 1
        self._transcripts.append({
            "at": now, "request_id": transcript.request_id,
            "speaker_id": transcript.speaker_id,
            "channel_id": transcript.channel_id,
            "text": transcript.text,
            "speech_seconds": transcript.speech_seconds})
        self._record("voice_transcribed", now,
                     segment_id=segment.segment_id,
                     speaker_id=segment.speaker_id,
                     text_chars=len(transcript.text),
                     speech_seconds=transcript.speech_seconds)

    def flush_voice(self, now: float | None = None) -> int:
        now = float(self.now_fn() if now is None else now)
        self.assemble(self._bot_id)
        if self._voice_buffer is None:
            return 0
        return self._voice_buffer.flush_expired(now)

    # -- 状態・常駐 -------------------------------------------------------
    def status(self, now: float | None = None) -> dict:
        now = float(self.now_fn() if now is None else now)
        return {
            "tenant_id": self.config.tenant_id,
            "bot_id": self._bot_id or None,
            "assembled": self._assembled,
            "missing_config": self.config.missing_fields(),
            "kill_switch": bool(self._guard and self._guard.is_stopped()),
            "kill_switch_file": self.kill_switch_path.exists(),
            "preflight": self._last_preflight,
            "metrics": self._metrics_payload(now)
            if self._assembled else {},
            "ledger_lines": self._ledger.count(),
            "metrics_lines": self._metrics_sink.count(),
            "notification_lines": self._notifications.count(),
            "transcript_lines": self._transcripts.count(),
        }

    def _periodic_tasks(self) -> ResidentWorker:
        worker = ResidentWorker(tick_seconds=0.5, now_fn=self.now_fn)
        worker.add_task("kill_switch", 1.0,
                        lambda now: self.sync_kill_switch(now))
        worker.add_task("metrics", 1.0,
                        lambda now: self.tick_metrics(now))
        worker.add_task(
            "preflight", self.config.preflight_interval_seconds,
            lambda now: self.run_preflight(now))
        worker.add_task("voice_flush", 1.0,
                        lambda now: self.flush_voice(now))
        worker.add_task(
            "pending", 30.0,
            lambda now: self._pending_worker.run_once(now))
        return worker

    async def _connect_voice_when_ready(self) -> None:
        """ready＋preflight後にVCへ接続する。モデル未配置なら接続しない。"""
        for _ in range(120):
            health = self.live_adapter.health.status(self.now_fn())
            if health.get("connected"):
                break
            await asyncio.sleep(0.5)
        else:
            self._record("voice_connect_skipped", self.now_fn(),
                         reason="gateway_not_ready")
            return
        self.run_preflight()
        if self.transcriber is None:
            self._record("voice_connect_skipped", self.now_fn(),
                         reason="transcriber_unavailable")
            return
        if not self.config.voice_channel_id:
            self._record("voice_connect_skipped", self.now_fn(),
                         reason="voice_channel_missing")
            return
        await self.live_adapter.connect_voice()
        self._voice_connected = True
        self._record("voice_connected", self.now_fn(),
                     channel_id=self.config.voice_channel_id)

    async def run(self, duration_seconds: float | None = None) -> int:
        """セッション確認→組み立て→Gateway常駐。終了コードを返す。

        0=正常停止、2=設定/トークン不足、3=セッション確認失敗。
        preflight不足では止めず、検出・通知・投入停止で可視化する
        （実証3で権限を外して検出を見るため）。
        """
        missing = self.config.missing_fields()
        if missing:
            self._record("config_missing", self.now_fn(),
                         missing=missing)
            return 2
        session = self.check_session()
        if session.exit_code != 0:
            return session.exit_code
        self.assemble(str(session.payload.get("bot_id") or ""))
        self.sync_kill_switch()
        self._pipeline.start()
        self._worker = self._periodic_tasks()
        self._worker.start()
        self.tick_metrics()
        voice_task = asyncio.ensure_future(
            self._connect_voice_when_ready())
        self._record("runner_started", self.now_fn(),
                     bot_id=self._bot_id)
        try:
            if duration_seconds is None:
                await self.live_adapter.start(self._env)
            else:
                try:
                    await asyncio.wait_for(
                        self.live_adapter.start(self._env),
                        timeout=float(duration_seconds))
                except asyncio.TimeoutError:
                    pass
        finally:
            voice_task.cancel()
            self._record("runner_stopping", self.now_fn())
            if self._worker is not None:
                self._worker.stop(timeout=5.0)
            if self._pipeline is not None:
                self._pipeline.stop(timeout=10.0)
            close = getattr(self.live_adapter, "close", None)
            if close is not None:
                await close()
            self._voice_connected = False
            self.tick_metrics()
            self._record("runner_stopped", self.now_fn())
        return 0


__all__ = ["JsonlSink", "KILL_SWITCH_FILENAME", "VerificationConfig",
           "VerificationRunner"]
