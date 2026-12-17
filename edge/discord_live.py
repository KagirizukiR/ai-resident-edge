"""edge.discord_live: discord.pyによるDiscord実接続アダプタ。

責務: Gateway接続、メッセージ受信の正規化、単一egressから注入される
送信transport、権限preflight用の実測、heartbeat状態、VC接続と
同意者限定の音声受信境界だけを持つ。候補抽出・同意記録・guard・
配送台帳は既存モジュールの所有であり、ここはその公開APIへ渡す形へ
写すだけである。送信はegress経由でしか呼ばれない前提を崩さない。
このモジュール単体では投稿判断をしない。

依存: discord.py（MIT）と discord-ext-voice-recv（MIT、VC受信）。
どちらも任意依存として扱い、未導入でもimportと純粋ロジックの
単体テストは通る。実接続の開始時だけ導入を必須とする。
Botトークンは環境変数名だけを保持し、実値は開始時に環境から読んで
その場で使う。ファイル・コード・ログへ実値を書かない。

VC受信の選定（2026-12-17実測）: discord.py 2.7.1 +
discord-ext-voice-recv 0.5.2a179 は VoiceRecvClient.listen(sink) で
話者別PCMを逐次受け取れる。Pycord 2.8.1 の録音sinkもimportと
start_recording の存在を確認したが、録音ファイル単位の受け渡しは
同意撤回時の即時破棄と合わないため採用しない。逐次PCMなら
同意外話者の音声をバッファへ入れずに捨てられる。
"""
from __future__ import annotations

import asyncio
import json
import os
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Callable, Mapping

from .discord_adapter import (DiscordSendRequest, DiscordSendResult,
                              DiscordTransportError)
from .voice import VOICE_CONSENT_SCOPE, VoiceSegment

try:  # 任意依存。未導入でもこのモジュールはimportできる。
    import discord as _discord
except ImportError:  # pragma: no cover - 環境依存
    _discord = None

try:
    from discord.ext import voice_recv as _voice_recv
except ImportError:  # pragma: no cover - 環境依存
    _voice_recv = None

HAS_DISCORD = _discord is not None
HAS_VOICE_RECV = _voice_recv is not None

# Discord VCのPCM形式: 48kHz / 16bit / stereo。
PCM_BYTES_PER_SECOND = 48000 * 2 * 2

TEXT_REQUIRED_PERMISSIONS = ("view_channel", "send_messages",
                             "read_message_history")
VOICE_REQUIRED_PERMISSIONS = ("view_channel", "connect")

# Gateway Intentsの仕様。Developer Portal側でServer Membersと
# Message Contentを有効化しておく前提（未有効だと接続時に弾かれる）。
INTENT_SPEC: dict[str, bool] = {
    "guilds": True,
    "guild_messages": True,
    "message_content": True,
    "voice_states": True,
    "members": True,
    "presences": False,
    "dm_messages": False,
}


def require_discord() -> None:
    if _discord is None:
        raise RuntimeError(
            "discord.py is not installed; "
            "install requirements.txt before live connection")


def require_voice_recv() -> None:
    require_discord()
    if _voice_recv is None:
        raise RuntimeError(
            "discord-ext-voice-recv is not installed; "
            "VC listening is unavailable")


@dataclass(frozen=True)
class DiscordLiveConfig:
    """実接続設定。トークン実値は持たず、環境変数名だけを持つ。"""

    guild_id: str = ""
    text_channel_ids: tuple[str, ...] = ()
    voice_channel_id: str = ""
    consent_role_id: str = ""
    adult_role_id: str = ""
    token_env: str = "AI_RESIDENT_DISCORD_TOKEN"
    send_timeout_seconds: float = 10.0

    def read_token(self, environ: Mapping[str, str] | None = None) -> str:
        env = os.environ if environ is None else environ
        value = env.get(self.token_env, "").strip()
        if not value:
            raise RuntimeError(
                f"Discord bot token env {self.token_env} is not set")
        return value


# Botセッション確認の宛先は固定する。設定で差し替え可能にすると、
# トークンを任意ホストへ送る経路になるため、引数でも受け取らない。
DISCORD_CURRENT_USER_URL = "https://discord.com/api/v10/users/@me"


@dataclass(frozen=True)
class BotSessionHealth:
    """セッション確認の結果。payloadにトークン実値は含めない。"""

    payload: dict
    exit_code: int


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """リダイレクトを追わない（Authorizationの転送先漏洩防止）。"""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def check_bot_session(
        config: DiscordLiveConfig | None = None,
        environ: Mapping[str, str] | None = None,
        *, timeout_seconds: float = 15.0, opener=None) -> BotSessionHealth:
    """PortalログインなしでBotトークンの有効性だけを確認する。

    Discord RESTへの送信はこの接続境界だけが行う。呼び出し側
    （tools等）はネットワーク能力を持たず、結果の表示だけを担う。
    openerはテスト注入用で、宛先URLの差し替えには使えない。
    終了コード: 0=healthy、2=トークン未設定、3=API/ネットワークエラー。
    """
    cfg = config or DiscordLiveConfig()
    env = os.environ if environ is None else environ
    token = env.get(cfg.token_env, "").strip()
    if not token:
        return BotSessionHealth(
            {"status": "no_token", "portal_login_needed": True,
             "next": "one_time_portal_setup_then_store_token_in_vault"}, 2)
    request = urllib.request.Request(
        DISCORD_CURRENT_USER_URL,
        headers={"Authorization": f"Bot {token}",
                 "User-Agent": "ai-resident-health/1.0"})
    open_request = opener or urllib.request.build_opener(
        _NoRedirectHandler()).open
    try:
        with open_request(request, timeout=timeout_seconds) as response:
            data = json.load(response)
    except urllib.error.HTTPError as exc:
        return BotSessionHealth(
            {"status": "api_error", "http": exc.code,
             "portal_login_needed": exc.code in (401, 403)}, 3)
    except Exception as exc:  # 接続失敗・timeout・応答形式不正
        return BotSessionHealth(
            {"status": "network_error", "error": type(exc).__name__}, 3)
    if not isinstance(data, dict):
        return BotSessionHealth(
            {"status": "network_error", "error": "InvalidResponse"}, 3)
    return BotSessionHealth(
        {"status": "healthy", "bot_id": data.get("id"),
         "bot_username": data.get("username"),
         "portal_login_needed": False}, 0)


def build_intents():
    """INTENT_SPECからdiscord.Intentsを作る。未導入時は仕様辞書を返す。"""
    if _discord is None:
        return dict(INTENT_SPEC)
    intents = _discord.Intents.none()
    for name, enabled in INTENT_SPEC.items():
        setattr(intents, name, enabled)
    return intents


def _attr_id(obj) -> str:
    value = getattr(obj, "id", "")
    return str(value) if value else ""


def normalize_message(message, *, self_author_id: str = "") -> dict:
    """discord.Message相当を候補抽出の入力形へ写す。

    実オブジェクトでも、同じ属性を持つ偽物でも同じ結果になる。
    """
    author = getattr(message, "author", None)
    channel = getattr(message, "channel", None)
    created = getattr(message, "created_at", None)
    created_at = created.timestamp() if hasattr(created, "timestamp") \
        else float(created or 0.0)
    mentions = getattr(message, "mentions", None) or []
    reference = getattr(message, "reference", None)
    resolved = getattr(reference, "resolved", None) if reference else None
    resolved_author = getattr(resolved, "author", None) if resolved else None
    return {
        "event_id": _attr_id(message),
        "channel_id": _attr_id(channel),
        "author_id": _attr_id(author),
        "text": str(getattr(message, "content", "") or ""),
        "created_at": float(created_at),
        "is_bot": bool(getattr(author, "bot", False)),
        "mentions_self": bool(self_author_id) and any(
            _attr_id(m) == self_author_id for m in mentions),
        "reply_to_self": bool(self_author_id) and
        _attr_id(resolved_author) == self_author_id,
        "reply_to": _attr_id(resolved) or None,
    }


def evaluate_permissions(
        text_permissions: Mapping[str, set[str]],
        voice_permissions: set[str] | None = None,
        *, consent_role_exists: bool = False,
        token_valid: bool = False) -> dict:
    """権限preflightの判定。403を踏む前に不足を可視化する。

    text_permissions はチャンネルID→許可権限名集合。対象チャンネルが
    1つも無い場合は不足として扱う（登録漏れを成功にしない）。
    """
    missing: dict[str, list[str]] = {}
    for channel_id, granted in text_permissions.items():
        lacking = [name for name in TEXT_REQUIRED_PERMISSIONS
                   if name not in granted]
        if lacking:
            missing[str(channel_id)] = lacking
    voice_missing: list[str] = []
    if voice_permissions is not None:
        voice_missing = [name for name in VOICE_REQUIRED_PERMISSIONS
                         if name not in voice_permissions]
    checks = {
        "bot_token_valid": bool(token_valid),
        "send_messages": bool(text_permissions) and not missing,
        "target_channels_registered": bool(text_permissions),
        "vc_connect": voice_permissions is not None and not voice_missing,
        "consent_role_exists": bool(consent_role_exists),
    }
    return {"ok": all(checks.values()), "checks": checks,
            "missing_by_channel": missing,
            "voice_missing": voice_missing}


def permissions_from_discord(perms) -> set[str]:
    """discord.Permissions相当から許可済み権限名の集合を作る。"""
    granted = set()
    for name in TEXT_REQUIRED_PERMISSIONS + VOICE_REQUIRED_PERMISSIONS:
        if getattr(perms, name, False):
            granted.add(name)
    return granted


class GatewayHealth:
    """Gateway接続とheartbeatの状態。observe側のmetricsへ渡す形を持つ。"""

    def __init__(self, stale_after_seconds: float = 90.0) -> None:
        self._stale_after = float(stale_after_seconds)
        self._ready_at: float | None = None
        self._last_heartbeat_at: float | None = None
        self._latency_seconds: float | None = None
        self._disconnects = 0
        self._lock = threading.Lock()

    def record_ready(self, now: float) -> None:
        with self._lock:
            self._ready_at = float(now)
            self._last_heartbeat_at = float(now)

    def record_heartbeat(self, now: float,
                         latency_seconds: float | None = None) -> None:
        with self._lock:
            self._last_heartbeat_at = float(now)
            if latency_seconds is not None:
                self._latency_seconds = float(latency_seconds)

    def record_disconnect(self) -> None:
        with self._lock:
            self._disconnects += 1
            self._ready_at = None

    def status(self, now: float) -> dict:
        with self._lock:
            last = self._last_heartbeat_at
            stale = last is None or float(now) - last > self._stale_after
            return {
                "connected": self._ready_at is not None and not stale,
                "ready_at": self._ready_at,
                "last_heartbeat_at": last,
                "latency_seconds": self._latency_seconds,
                "disconnects": self._disconnects,
                "stale": stale,
            }

    def metrics(self, now: float) -> dict:
        status = self.status(now)
        return {"discord_connected": status["connected"],
                "discord_latency_seconds": status["latency_seconds"],
                "discord_disconnects": status["disconnects"]}


# (user_id) -> (ロールID集合, 18歳以上確認済みか)
MemberInfo = Callable[[str], "tuple[frozenset[str], bool]"]
ConsentChecker = Callable[[str, str, "float | None", "float | None"], bool]


class ConsentVoiceBuffer:
    """同意者だけのPCMを発話区間へまとめる受信境界。

    同意ロール・同意記録・18歳以上確認のいずれかが欠ける話者の
    音声は、バッファへ入れずにその場で捨てる。区間が確定したら
    VoiceSegmentとして渡し、最終判定はedge.voiceの管轄に残す
    （ここで受理を決めない。二重の門にする）。
    """

    def __init__(self, *, channel_id: str, consent_role_id: str,
                 consent_checker: ConsentChecker,
                 member_info: MemberInfo,
                 on_segment: Callable[[VoiceSegment], None],
                 silence_gap_seconds: float = 1.2,
                 max_segment_seconds: float = 60.0,
                 scope: str = VOICE_CONSENT_SCOPE) -> None:
        if not consent_role_id:
            raise ValueError("consent_role_id is required")
        self._channel_id = str(channel_id)
        self._consent_role_id = consent_role_id
        self._consent_checker = consent_checker
        self._member_info = member_info
        self._on_segment = on_segment
        self._silence_gap = float(silence_gap_seconds)
        self._max_segment = float(max_segment_seconds)
        self._scope = scope
        self._buffers: dict[str, dict] = {}
        self._dropped_packets = 0
        self._lock = threading.Lock()

    def _eligible(self, user_id: str) -> tuple[bool, frozenset[str], bool]:
        roles, adult = self._member_info(user_id)
        roles = frozenset(roles)
        if self._consent_role_id not in roles or not adult:
            return False, roles, adult
        if not self._consent_checker(user_id, self._scope, None, None):
            return False, roles, adult
        return True, roles, adult

    def write_pcm(self, user_id: str, pcm: bytes, now: float) -> None:
        user_id = str(user_id)
        if not user_id or not pcm:
            return
        eligible, roles, adult = self._eligible(user_id)
        segments: list[VoiceSegment] = []
        with self._lock:
            if not eligible:
                # 同意が切れた話者の溜まっている分も即座に消す。
                dropped = self._buffers.pop(user_id, None)
                if dropped is not None:
                    _wipe(dropped["audio"])
                self._dropped_packets += 1
                return
            buf = self._buffers.get(user_id)
            if buf is not None and \
                    float(now) - buf["last_at"] >= self._silence_gap:
                segments.append(self._flush_locked(user_id))
                buf = None
            if buf is None:
                buf = {"audio": bytearray(), "started_at": float(now),
                       "last_at": float(now), "roles": roles,
                       "adult": adult}
                self._buffers[user_id] = buf
            buf["audio"].extend(pcm)
            buf["last_at"] = float(now)
            buf["roles"] = roles
            buf["adult"] = adult
            if len(buf["audio"]) >= \
                    self._max_segment * PCM_BYTES_PER_SECOND:
                segments.append(self._flush_locked(user_id))
        for segment in segments:
            self._on_segment(segment)

    def _flush_locked(self, user_id: str) -> VoiceSegment:
        buf = self._buffers.pop(user_id)
        duration = len(buf["audio"]) / PCM_BYTES_PER_SECOND
        return VoiceSegment(
            segment_id=f"vc-{self._channel_id}-{user_id}-"
                       f"{int(buf['started_at'] * 1000)}",
            channel_id=self._channel_id,
            speaker_id=user_id,
            started_at=buf["started_at"],
            duration_seconds=duration,
            audio=buf["audio"],
            speaker_roles=buf["roles"],
            adult_confirmed=buf["adult"],
        )

    def drop_user(self, user_id: str) -> bool:
        """同意撤回時に溜まっている分を即座に消す。消したらTrue。"""
        with self._lock:
            dropped = self._buffers.pop(str(user_id), None)
            if dropped is None:
                return False
            _wipe(dropped["audio"])
            self._dropped_packets += 1
            return True

    def flush_expired(self, now: float) -> int:
        segments: list[VoiceSegment] = []
        with self._lock:
            for user_id in list(self._buffers):
                if float(now) - self._buffers[user_id]["last_at"] \
                        >= self._silence_gap:
                    segments.append(self._flush_locked(user_id))
        for segment in segments:
            self._on_segment(segment)
        return len(segments)

    def flush_all(self) -> int:
        with self._lock:
            segments = [self._flush_locked(user_id)
                        for user_id in list(self._buffers)]
        for segment in segments:
            self._on_segment(segment)
        return len(segments)

    def stats(self) -> dict:
        with self._lock:
            return {"buffered_speakers": len(self._buffers),
                    "dropped_packets": self._dropped_packets}


def _wipe(buffer: bytearray) -> None:
    for i in range(len(buffer)):
        buffer[i] = 0


def make_voice_sink(buffer: ConsentVoiceBuffer,
                    clock: Callable[[], float] = time.time):
    """voice_recvのAudioSinkとして使える受け口を作る。

    未導入環境では同じwrite(user, data)面を持つ素のオブジェクトを
    返し、単体テストで配線だけ検証できるようにする。
    """
    def _write(user, data) -> None:
        pcm = getattr(data, "pcm", b"") or b""
        buffer.write_pcm(_attr_id(user), bytes(pcm), clock())

    if _voice_recv is not None:
        class _Sink(_voice_recv.AudioSink):
            def wants_opus(self) -> bool:
                return False

            def write(self, user, data) -> None:
                _write(user, data)

            def cleanup(self) -> None:
                buffer.flush_all()

        return _Sink()

    class _PlainSink:
        def write(self, user, data) -> None:
            _write(user, data)

        def cleanup(self) -> None:
            buffer.flush_all()

    return _PlainSink()


def _map_send_error(exc: Exception) -> DiscordTransportError:
    status = getattr(exc, "status", None)
    retry_after = float(getattr(exc, "retry_after", 0.0) or 0.0)
    if status == 429:
        return DiscordTransportError(
            "discord rate limited", retryable=True,
            retry_after_seconds=retry_after)
    if status in (401, 403, 404):
        return DiscordTransportError(
            f"discord send rejected status={status}", retryable=False)
    if isinstance(status, int) and status >= 500:
        return DiscordTransportError(
            f"discord server error status={status}", retryable=True,
            retry_after_seconds=retry_after)
    return DiscordTransportError(
        f"discord send failed: {type(exc).__name__}", retryable=True)


class DiscordLiveTransport:
    """egressへ注入する実送信transport。送信経路はここだけ。

    egressのsenderは同期呼び出しのため、Gatewayのイベントループへ
    run_coroutine_threadsafeで渡し、結果を待つ。ループが無い状態
    （未接続）では送信せず、再試行可能な失敗として返す。
    """

    def __init__(self, client_getter: Callable[[], object | None],
                 loop_getter: Callable[[], asyncio.AbstractEventLoop | None]
                 ) -> None:
        self._client_getter = client_getter
        self._loop_getter = loop_getter

    async def send_message_async(
            self, request: DiscordSendRequest) -> DiscordSendResult:
        client = self._client_getter()
        if client is None:
            raise DiscordTransportError("discord client not connected",
                                        retryable=True)
        channel = client.get_channel(int(request.channel_id))
        if channel is None:
            channel = await client.fetch_channel(int(request.channel_id))
        kwargs: dict = {}
        if request.nonce:
            # Discordのnonceは最大25文字。冪等キーを切り詰めて渡す。
            kwargs["nonce"] = request.nonce[:25]
        if request.reply_to_message_id:
            if _discord is not None:
                kwargs["reference"] = _discord.MessageReference(
                    message_id=int(request.reply_to_message_id),
                    channel_id=int(request.channel_id),
                    fail_if_not_exists=False)
            else:
                kwargs["reference"] = {
                    "message_id": request.reply_to_message_id,
                    "channel_id": request.channel_id}
        try:
            sent = await channel.send(request.content, **kwargs)
        except Exception as exc:
            raise _map_send_error(exc) from exc
        return DiscordSendResult(message_id=_attr_id(sent),
                                 channel_id=request.channel_id)

    def send_message(self, request: DiscordSendRequest) -> DiscordSendResult:
        loop = self._loop_getter()
        if loop is None or not loop.is_running():
            raise DiscordTransportError("discord gateway loop not running",
                                        retryable=True)
        future = asyncio.run_coroutine_threadsafe(
            self.send_message_async(request), loop)
        try:
            return future.result(timeout=request.timeout_seconds)
        except TimeoutError as exc:
            future.cancel()
            raise DiscordTransportError(
                "discord send timed out", retryable=True) from exc


@dataclass
class DiscordLiveAdapter:
    """Gateway常駐の組み立て。開始・停止・VC接続の入口を持つ。"""

    config: DiscordLiveConfig
    on_event: Callable[[dict], None]
    voice_buffer: ConsentVoiceBuffer | None = None
    health: GatewayHealth = field(default_factory=GatewayHealth)
    _client: object | None = field(default=None, repr=False)
    _voice_client: object | None = field(default=None, repr=False)

    @property
    def client(self):
        return self._client

    def transport(self) -> DiscordLiveTransport:
        return DiscordLiveTransport(
            client_getter=lambda: self._client,
            loop_getter=lambda: getattr(self._client, "loop", None))

    def self_author_id(self) -> str:
        user = getattr(self._client, "user", None)
        return _attr_id(user)

    def build_client(self):
        require_discord()
        client = _discord.Client(intents=build_intents())
        adapter = self

        @client.event
        async def on_ready() -> None:
            adapter.health.record_ready(time.time())

        @client.event
        async def on_disconnect() -> None:
            adapter.health.record_disconnect()

        @client.event
        async def on_message(message) -> None:
            adapter.health.record_heartbeat(
                time.time(), getattr(client, "latency", None))
            event = normalize_message(
                message, self_author_id=adapter.self_author_id())
            adapter.on_event(event)

        self._client = client
        return client

    async def start(self, environ: Mapping[str, str] | None = None) -> None:
        """Gatewayへ接続する。トークンは環境から読むだけ。"""
        client = self._client or self.build_client()
        await client.start(self.config.read_token(environ))

    async def close(self) -> None:
        if self.voice_buffer is not None:
            self.voice_buffer.flush_all()
        if self._voice_client is not None:
            await self._voice_client.disconnect(force=True)
            self._voice_client = None
        if self._client is not None:
            await self._client.close()
            self._client = None

    async def connect_voice(self):
        """VCへ接続し、同意限定sinkで受信を始める。発話はしない。"""
        require_voice_recv()
        if self.voice_buffer is None:
            raise RuntimeError("voice_buffer is not configured")
        if not self.config.voice_channel_id:
            raise RuntimeError("voice_channel_id is not configured")
        client = self._client
        if client is None:
            raise RuntimeError("discord client not connected")
        channel = client.get_channel(int(self.config.voice_channel_id))
        if channel is None:
            channel = await client.fetch_channel(
                int(self.config.voice_channel_id))
        voice_client = await channel.connect(
            cls=_voice_recv.VoiceRecvClient,
            self_mute=True, self_deaf=False)
        voice_client.listen(make_voice_sink(self.voice_buffer))
        self._voice_client = voice_client
        return voice_client

    def preflight(self) -> dict:
        """接続済みclientから権限を実測してpreflight判定を返す。"""
        client = self._client
        if client is None or getattr(client, "user", None) is None:
            return evaluate_permissions({}, None)
        text_permissions: dict[str, set[str]] = {}
        for channel_id in self.config.text_channel_ids:
            channel = client.get_channel(int(channel_id))
            if channel is None:
                text_permissions[str(channel_id)] = set()
                continue
            guild = getattr(channel, "guild", None)
            me = getattr(guild, "me", None) if guild else None
            perms = channel.permissions_for(me) if me else None
            text_permissions[str(channel_id)] = \
                permissions_from_discord(perms) if perms else set()
        voice_permissions: set[str] | None = None
        if self.config.voice_channel_id:
            channel = client.get_channel(int(self.config.voice_channel_id))
            guild = getattr(channel, "guild", None) if channel else None
            me = getattr(guild, "me", None) if guild else None
            perms = channel.permissions_for(me) if channel and me else None
            voice_permissions = permissions_from_discord(perms) \
                if perms else set()
        consent_role_exists = False
        if self.config.guild_id and self.config.consent_role_id:
            guild = client.get_guild(int(self.config.guild_id))
            if guild is not None:
                consent_role_exists = guild.get_role(
                    int(self.config.consent_role_id)) is not None
        return evaluate_permissions(
            text_permissions, voice_permissions,
            consent_role_exists=consent_role_exists, token_valid=True)
