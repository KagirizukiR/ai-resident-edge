"""edge.discord_live: discord.pyによるDiscord実接続アダプタ。

責務: Gateway接続、メッセージ受信の正規化、単一egressから注入される
送信transport、権限preflight用の実測、heartbeat状態、VC接続と
同意者限定の音声受信境界、REST polling取り込み＋REST送信egress
（edge.rest_polling、暫定実装・判断10未承認）向けのREST送受信境界
だけを持つ。REST送信は単一egressのsender（RestEgressTransport）
経由でのみ呼ばれ、ここから直接投稿判断はしない。
候補抽出・同意記録・guard・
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
import hashlib
import json
import math
import os
import socket
import sqlite3
import ssl
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Mapping

from .discord_adapter import (DiscordSendRequest, DiscordSendResult,
                              DiscordTransportError)
from .rest_polling import RestResponse, RestTransportError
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
    # 同意案内チャンネル。設定時はボタン/リアクション操作をこの
    # チャンネル分だけ同意導線へ流す（他チャンネルの操作は拾わない）。
    consent_guide_channel_id: str = ""
    # 影武者（shadow）: Gateway受信・生成・記録は通常どおり行うが、
    # Discordへの書き込み（投稿・DM・ロール付与/剥奪・同意確認の
    # ephemeral返信・VC接続）を接続境界自体で構造的に止める。
    # transport()/role_request() は実clientへ触れず記録だけを返し、
    # connect_voice() は拒否する。入口側のsink注入と二重に閉じる。
    shadow_mode: bool = False
    # 影武者sink永続化（レーンC第253波）。db_path は既存edge.dbを
    # 指し、ShadowSinkTransport が shadow_sink_records テーブルへ
    # 時刻付きで記録して再起動時に復元する（records_total単調）。
    # snapshot_path へは影武者日次入口の契約
    # {schema:shadow-sink-snapshot/1, records_total, captured_at}
    # を原子的に書出す。空なら従来どおり揮発（単体・合成用）。
    # 破損・巻き戻し検知時は黙ってリセットせず起動を拒否する。
    shadow_sink_db_path: str = ""
    shadow_sink_snapshot_path: str = ""
    # Application（Botユーザー）IDのピン留め。設定時はセッション
    # 確認で /users/@me の id 一致を必須にし、別Botのトークンを
    # 掴んだまま影武者観測を始めない。
    application_id: str = ""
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
    if cfg.application_id and str(data.get("id") or "") != cfg.application_id:
        return BotSessionHealth(
            {"status": "application_mismatch", "bot_id": data.get("id"),
             "expected_application_id": cfg.application_id,
             "portal_login_needed": False}, 3)
    return BotSessionHealth(
        {"status": "healthy", "bot_id": data.get("id"),
         "bot_username": data.get("username"),
         "portal_login_needed": False}, 0)


# REST polling取り込み＋REST送信egress（edge.rest_polling、暫定実装・
# 判断10未承認）の実REST送受信もこの接続境界だけが行う。宛先は
# check_bot_sessionと同じ理由で固定し、設定・引数で差し替え可能にしない（トークンを任意
# ホストへ送る経路を作らない）。openerはテスト注入用であり、宛先
# URLの差し替えには使えない。
DISCORD_API_BASE = "https://discord.com/api/v10"


def _rest_transport_reason(exc: BaseException) -> str:
    """通信失敗を理由コードへ分類する（第286波、本文・宛先なし）。

    接続拒否・タイムアウト・DNS失敗・TLS失敗・接続リセットを
    区別し、それ以外は transport_error に倒す。polling層は
    理由コードによらず同じ指数バックオフを適用する。
    """
    reason = exc.reason if isinstance(
        exc, urllib.error.URLError) else exc
    if isinstance(reason, socket.gaierror):
        return "dns_failure"
    if isinstance(reason, ssl.SSLError):
        return "tls_error"
    if isinstance(reason, (TimeoutError, socket.timeout)):
        return "timeout"
    if isinstance(reason, ConnectionRefusedError):
        return "connection_refused"
    if isinstance(reason, ConnectionResetError):
        return "connection_reset"
    if isinstance(reason, ConnectionAbortedError):
        return "connection_aborted"
    return "transport_error"


class DiscordRestClient:
    """REST履歴取得とREST送信egressの実transport（暫定実装）。

    投稿は単一egressへ注入されたRestEgressTransportからだけ呼ばれ、
    本クラス単体では投稿判断をしない。トークンは環境変数名だけを
    保持し、実値は送受信のたびに環境から読んでその場で使う。
    ファイル・コード・ログへ実値を書かない。チャンネルID・
    カーソルID・ユーザーIDは数値snowflakeだけを受け付け、検証を
    通らない入力ではリクエスト自体を行わない。
    """

    def __init__(self, token_env: str = "AI_RESIDENT_DISCORD_TOKEN",
                 environ: Mapping[str, str] | None = None,
                 *, timeout_seconds: float = 15.0, opener=None) -> None:
        self._token_env = token_env
        self._environ = environ
        self._timeout = float(timeout_seconds)
        self._opener = opener

    def _read_token(self) -> str:
        env = os.environ if self._environ is None else self._environ
        value = str(env.get(self._token_env, "") or "").strip()
        if not value:
            raise RestTransportError("discord_token_unset")
        return value

    @staticmethod
    def _numeric_id(value: str, label: str) -> str:
        text = str(value or "")
        if not text.isdigit() or len(text) > 25:
            raise ValueError(f"{label} must be a numeric Discord id")
        return text

    def _request(self, method: str, path: str,
                 payload: dict | None = None) -> RestResponse:
        data = None
        headers = {"Authorization": f"Bot {self._read_token()}",
                   "User-Agent": "ai-resident-edge/1.0"}
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode(
                "utf-8")
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(
            DISCORD_API_BASE + path, data=data,
            headers=headers, method=method)
        open_request = self._opener or urllib.request.build_opener(
            _NoRedirectHandler()).open
        try:
            with open_request(request,
                              timeout=self._timeout) as response:
                body = response.read()
                status = int(response.status)
                headers = {str(k).lower(): str(v) for k, v in
                           response.headers.items()}
        except urllib.error.HTTPError as exc:
            try:
                body = exc.read()
            except Exception as read_exc:
                raise RestTransportError(
                    _rest_transport_reason(read_exc)) from read_exc
            status = int(exc.code)
            headers = {str(k).lower(): str(v) for k, v in
                       (exc.headers.items() if exc.headers else [])}
        except Exception as exc:  # 接続失敗・timeout・リダイレクト拒否
            raise RestTransportError(
                _rest_transport_reason(exc)) from exc
        try:
            payload = json.loads(body.decode("utf-8")) if body else None
        except (ValueError, UnicodeDecodeError):
            payload = None
        return RestResponse(status=status, payload=payload,
                            headers=headers)

    def get_current_user(self) -> RestResponse:
        return self._request("GET", "/users/@me")

    def get_channel_messages(self, channel_id: str, *, after_id: str,
                             limit: int) -> RestResponse:
        channel = self._numeric_id(channel_id, "channel_id")
        after = self._numeric_id(after_id, "after_id")
        bounded = max(1, min(100, int(limit)))
        return self._request(
            "GET",
            f"/channels/{channel}/messages"
            f"?limit={bounded}&after={after}")

    def post_channel_message(self, channel_id: str,
                             payload: dict) -> RestResponse:
        """POST /channels/{id}/messages（単一egress経由でのみ）。"""
        channel = self._numeric_id(channel_id, "channel_id")
        if not isinstance(payload, dict) \
                or not isinstance(payload.get("content"), str):
            raise ValueError(
                "post_channel_message payload must carry content")
        return self._request(
            "POST", f"/channels/{channel}/messages", payload)

    def create_dm_channel(self, user_id: str) -> RestResponse:
        """本人DM宛先の解決（POST /users/@me/channels）。"""
        user = self._numeric_id(user_id, "user_id")
        return self._request(
            "POST", "/users/@me/channels", {"recipient_id": user})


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
    # DM判定: discord.py の ChannelType.private / DMChannel。
    channel_type = getattr(channel, "type", None)
    is_dm = str(getattr(channel_type, "name", channel_type)) == "private" \
        or type(channel).__name__ in ("DMChannel", "PartialMessageable") \
        and getattr(channel, "guild", None) is None
    guild = getattr(message, "guild", None) or getattr(
        channel, "guild", None)
    return {
        "event_id": _attr_id(message),
        "guild_id": _attr_id(guild),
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
        # メンション先の主体ID一覧。第三者申告の主体は自由文の
        # 名前推測ではなく、この機械的なメンションでだけ決める。
        "mention_ids": [mid for mid in
                        (_attr_id(m) for m in mentions) if mid],
        "is_dm": bool(is_dm),
    }


def normalize_interaction(interaction) -> dict:
    """discord.Interaction相当（ボタン等）を同意導線の入力形へ写す。

    本文は持たない。custom_id・チャンネル・操作者・時刻だけを渡し、
    付与/撤回の判定は edge.consent_flow の候補抽出が行う。
    """
    data = getattr(interaction, "data", None) or {}
    custom_id = ""
    if isinstance(data, dict):
        custom_id = str(data.get("custom_id", "") or "")
    if not custom_id:
        custom_id = str(getattr(interaction, "custom_id", "") or "")
    user = getattr(interaction, "user", None)
    channel = getattr(interaction, "channel", None)
    created = getattr(interaction, "created_at", None)
    created_at = created.timestamp() if hasattr(created, "timestamp") \
        else float(created or 0.0)
    return {
        "event_id": _attr_id(interaction),
        "guild_id": _attr_id(getattr(interaction, "guild", None))
        or str(getattr(interaction, "guild_id", "") or ""),
        "channel_id": _attr_id(channel) or str(
            getattr(interaction, "channel_id", "") or ""),
        "author_id": _attr_id(user),
        "kind": "button",
        "custom_id": custom_id,
        "text": "",
        "created_at": float(created_at),
        "is_bot": bool(getattr(user, "bot", False)),
    }


def normalize_reaction(payload, *, removed: bool = False) -> dict:
    """RawReactionActionEvent相当を同意導線の入力形へ写す。

    event_id は message_id + user_id + emoji + add/remove で一意化し、
    同じ操作の再配送を同意導線側で冪等に落とせるようにする。
    """
    emoji = getattr(payload, "emoji", None)
    emoji_text = str(getattr(emoji, "name", "") or emoji or "")
    user_id = str(getattr(payload, "user_id", "") or "")
    channel_id = str(getattr(payload, "channel_id", "") or "")
    message_id = str(getattr(payload, "message_id", "") or "")
    kind = "reaction_remove" if removed else "reaction_add"
    return {
        "event_id": f"reaction:{message_id}:{user_id}:{emoji_text}:{kind}",
        "guild_id": str(getattr(payload, "guild_id", "") or ""),
        "channel_id": channel_id,
        "author_id": user_id,
        "kind": kind,
        "emoji": emoji_text,
        "text": "",
        # RawReactionには操作時刻が無い。処理時刻を同意時刻とするため
        # 0を渡し、同意導線側で now へ倒す。
        "created_at": 0.0,
        "is_bot": False,
    }


def evaluate_permissions(
        text_permissions: Mapping[str, set[str]],
        voice_permissions: set[str] | None = None,
        *, consent_role_exists: bool = False,
        adult_role_exists: bool | None = None,
        token_valid: bool = False,
        guild_permissions: set[str] | None = None) -> dict:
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
    if adult_role_exists is not None:
        # 成人ロール実在（設定時のみ判定）。サーバーに無いIDは
        # Falseでpreflight不合格（無言fail-closedを可視化）。
        checks["adult_role_exists"] = bool(adult_role_exists)
    if guild_permissions is not None:
        # 同意ロールの付与/剥奪には Manage Roles が要る。未指定の
        # 旧呼び出しでは判定に含めない（後方互換）。
        checks["manage_roles"] = "manage_roles" in guild_permissions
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
    """送信失敗をREST経路（rest_polling）と同じ意味論へ分類する。

    429はRetry-After待ちが要るため即時再試行しない
    （retryable=Falseでegressが1回でdead letterへ確定させ、
    再送はdead letter整理経路を通す。第286波でREST経路と統一。
    従来はretryable=Trueでegressが上限まで即時再試行し、
    rate limitを叩き続けていた）。理由コードは列挙のみで、
    dead letter台帳へそのまま残る。
    """
    status = getattr(exc, "status", None)
    retry_after = float(getattr(exc, "retry_after", 0.0) or 0.0)
    if status == 429:
        return DiscordTransportError(
            "discord rate limited", retryable=False,
            retry_after_seconds=retry_after,
            reason_code="rate_limited")
    if status in (401, 403, 404):
        reason = {401: "unauthorized",
                  403: "missing_permissions",
                  404: "unknown_channel"}[status]
        return DiscordTransportError(
            f"discord send rejected status={status}",
            retryable=False, reason_code=reason)
    if isinstance(status, int) and status >= 500:
        return DiscordTransportError(
            f"discord server error status={status}", retryable=True,
            retry_after_seconds=retry_after,
            reason_code=f"http_{status}")
    return DiscordTransportError(
        f"discord send failed: {type(exc).__name__}", retryable=True,
        reason_code="transport_error")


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
            raise DiscordTransportError(
                "discord client not connected", retryable=True,
                reason_code="discord_disconnected")
        if str(request.channel_id).startswith("dm:"):
            # 本人DM宛て（第三者申告の確認質問等）。dm:<user_id> を
            # ユーザーのDMチャンネルへ解決する。公開チャンネルへは
            # 出さない宛先契約を実送信でも守る。
            user_id = int(str(request.channel_id)[3:])
            user = None
            get_user = getattr(client, "get_user", None)
            if get_user is not None:
                user = get_user(user_id)
            if user is None:
                user = await client.fetch_user(user_id)
            channel = await user.create_dm()
        else:
            channel = client.get_channel(int(request.channel_id))
            if channel is None:
                channel = await client.fetch_channel(
                    int(request.channel_id))
        kwargs: dict = {}
        # メンション通知抑制（REST経路と共通のMentionPolicy）。
        # 生成文中の @everyone/@here/ロール/ユーザーメンションで
        # 通知が飛ばないよう allowed_mentions を必ず明示する。
        # 本文自体は書き換えない。replied_user既定Falseは従来の
        # 未指定時（Discord API既定false）と同挙動。
        policy = request.mention_policy
        if _discord is not None:
            kwargs["allowed_mentions"] = _discord.AllowedMentions(
                everyone=policy.everyone, roles=policy.roles,
                users=policy.users,
                replied_user=policy.replied_user)
        else:
            kwargs["allowed_mentions"] = policy.payload()
        if request.nonce:
            # Discordのnonceは最大25文字。冪等キーを切り詰めて渡す。
            kwargs["nonce"] = request.nonce[:25]
        if request.reply_to_message_id:
            if _discord is not None:
                kwargs["reference"] = _discord.MessageReference(
                    message_id=int(request.reply_to_message_id),
                    channel_id=int(_attr_id(channel)
                                   or request.channel_id),
                    fail_if_not_exists=False)
            else:
                kwargs["reference"] = {
                    "message_id": request.reply_to_message_id,
                    "channel_id": _attr_id(channel)
                    or request.channel_id}
        try:
            sent = await channel.send(request.content, **kwargs)
        except Exception as exc:
            raise _map_send_error(exc) from exc
        return DiscordSendResult(
            message_id=_attr_id(sent),
            channel_id=_attr_id(channel) or request.channel_id)

    def send_message(self, request: DiscordSendRequest) -> DiscordSendResult:
        loop = self._loop_getter()
        if loop is None or not loop.is_running():
            raise DiscordTransportError(
                "discord gateway loop not running", retryable=True,
                reason_code="discord_disconnected")
        future = asyncio.run_coroutine_threadsafe(
            self.send_message_async(request), loop)
        try:
            return future.result(timeout=request.timeout_seconds)
        except TimeoutError as exc:
            future.cancel()
            raise DiscordTransportError(
                "discord send timed out", retryable=True,
                reason_code="send_timeout") from exc


def consent_reply_text(result: dict | None) -> str:
    """ボタン操作への本人だけに見える確認文。個人情報は含めない。"""
    status = str((result or {}).get("status", ""))
    if status in ("granted", "already_consented"):
        return "VC拝聴への同意を受け付けました。撤回はいつでもできます。"
    if status == "granted_role_failed":
        return ("同意を記録しましたが、ロール付与に失敗しました。"
                "管理者へ連絡してください。")
    if status in ("revoked", "already_revoked", "revoked_role_failed"):
        return "同意を撤回しました。以後の音声は対象になりません。"
    if status == "rejected_adult_not_confirmed":
        return "VC拝聴は18歳以上確認済みの方のみ対象です。"
    if status == "duplicate_event":
        return "この操作は既に受け付け済みです。"
    return "操作を受け付けました。"


SHADOW_SINK_SNAPSHOT_SCHEMA = "shadow-sink-snapshot/1"


class ShadowSinkPersistenceError(RuntimeError):
    """sink永続化の破損・巻き戻し。fail-closedで起動を止める。

    reason_code は列挙的な理由だけを持ち、本文・秘密を含めない。
    黙って0へリセット・切り捨て・上書きはしない（総数が減ると
    影武者日次入口が拒否する契約を、Edge側でも先に閉じる）。
    """

    def __init__(self, reason_code: str, detail: str = "") -> None:
        self.reason_code = reason_code
        super().__init__(
            f"shadow sink persistence refused: {reason_code}"
            + (f" ({detail})" if detail else ""))


def _shadow_sink_records_from_rows(rows) -> list[dict]:
    """DB行を検証してrecordsへ写す。不正はfail-closedで拒否する。"""
    records: list[dict] = []
    for expected, row in enumerate(rows, start=1):
        seq, channel_id, text_chars, text_sha256, recorded_at = row
        if seq != expected or not isinstance(channel_id, str) \
                or not channel_id \
                or not isinstance(text_chars, int) \
                or isinstance(text_chars, bool) or text_chars < 0 \
                or not isinstance(text_sha256, str) \
                or len(text_sha256) != 64 \
                or any(c not in "0123456789abcdef"
                       for c in text_sha256) \
                or not isinstance(recorded_at, (int, float)) \
                or isinstance(recorded_at, bool) \
                or not math.isfinite(float(recorded_at)) \
                or float(recorded_at) <= 0:
            raise ShadowSinkPersistenceError(
                "shadow_sink_record_invalid", f"seq={seq!r}")
        records.append({
            "seq": int(seq),
            "channel_id": channel_id,
            "text_chars": int(text_chars),
            "text_sha256": text_sha256,
            "recorded_at": float(recorded_at),
        })
    return records


def _shadow_sink_snapshot_total(snapshot_path: str) -> int | None:
    """既存snapshotのrecords_total。無ければNone、破損は拒否。"""
    path = Path(snapshot_path).expanduser()
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ShadowSinkPersistenceError(
            "shadow_sink_snapshot_corrupt", type(exc).__name__) from exc
    if not isinstance(data, dict) \
            or data.get("schema") != SHADOW_SINK_SNAPSHOT_SCHEMA \
            or not isinstance(data.get("records_total"), int) \
            or isinstance(data.get("records_total"), bool) \
            or data["records_total"] < 0 \
            or not isinstance(data.get("captured_at"), (int, float)) \
            or isinstance(data.get("captured_at"), bool) \
            or not math.isfinite(float(data["captured_at"])):
        raise ShadowSinkPersistenceError("shadow_sink_snapshot_invalid")
    return int(data["records_total"])


def validate_shadow_sink_persistence(db_path: str,
                                     snapshot_path: str) -> dict:
    """起動前チェック用の読取り専用検証（書込みは一切しない）。

    DB/テーブル/snapshotがまだ無いのは初回起動前としてok。
    破損・不正行・snapshotよりDB総数が小さい巻き戻しは
    ShadowSinkPersistenceErrorで拒否する。
    """
    total = 0
    db = Path(db_path).expanduser() if db_path else None
    if db is not None and db.exists():
        try:
            conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
            try:
                integrity = conn.execute(
                    "PRAGMA integrity_check").fetchone()
                if not integrity or integrity[0] != "ok":
                    raise ShadowSinkPersistenceError(
                        "shadow_sink_db_corrupt",
                        str(integrity[0]) if integrity else "unknown")
                table = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table'"
                    " AND name='shadow_sink_records'").fetchone()
                if table:
                    rows = conn.execute(
                        "SELECT seq, channel_id, text_chars,"
                        " text_sha256, recorded_at"
                        " FROM shadow_sink_records ORDER BY seq"
                    ).fetchall()
                    total = len(_shadow_sink_records_from_rows(rows))
            finally:
                conn.close()
        except ShadowSinkPersistenceError:
            raise
        except sqlite3.Error as exc:
            raise ShadowSinkPersistenceError(
                "shadow_sink_db_corrupt", type(exc).__name__) from exc
    snapshot_total = _shadow_sink_snapshot_total(snapshot_path) \
        if snapshot_path else None
    if snapshot_total is not None and snapshot_total > total:
        raise ShadowSinkPersistenceError(
            "shadow_sink_total_rollback",
            f"snapshot={snapshot_total} restored={total}")
    return {"records_total": total,
            "snapshot_records_total": snapshot_total,
            "persistent": bool(db_path)}



class ShadowSinkTransport:
    """影武者用transport。実clientへ触れず記録だけを返す。

    DiscordSendRequest の本文は保持せず、宛先・文字数・sha256・
    記録時刻だけをメタデータとして数える。send_message /
    send_message_async のどちらから呼ばれても外部送信能力を持たない。

    永続化（レーンC第253波）: db_path 指定時は既存edge.dbの
    shadow_sink_records テーブルへ1件ずつcommitし、再起動時に
    全件を復元して seq（=records_total）を単調に保つ。
    snapshot_path 指定時は日次入口契約
    {schema:shadow-sink-snapshot/1, records_total, captured_at}
    を tmp+replace+fsync で原子的に書出す（起動時・記録時・
    export_snapshot() 周期呼出し時）。既存snapshotが復元総数より
    大きい（DB巻き戻し/消失）・snapshot/DBが破損している場合は
    ShadowSinkPersistenceError で拒否し、ファイルは書き換えない。
    snapshotが復元総数より小さい場合は「DB commit後・snapshot
    書出し前の落下」とみなし、起動時に総数へ追いつかせる
    （単調性は保たれる）。snapshot書出し失敗は記録自体を
    巻き戻さず snapshot_error として可視化し、次回周期で再試行
    する（古いsnapshotは日次入口側で不一致として落ちる）。
    """

    def __init__(self, *, db_path: str = "", snapshot_path: str = "",
                 clock: Callable[[], float] = time.time) -> None:
        self._lock = threading.Lock()
        self._clock = clock
        self.db_path = str(db_path or "")
        self.snapshot_path = str(snapshot_path or "")
        self.records: list[dict] = []
        self.snapshot_captured_at: float | None = None
        self.snapshot_error: str = ""
        self._conn: sqlite3.Connection | None = None
        try:
            if self.db_path:
                self._open_and_restore()
            if self.snapshot_path:
                self._validate_existing_snapshot()
                # 起動時書出し: 送信開始前にbaselineとして読める形にし、
                # commit済みだがsnapshot未反映の分へ追いつかせる。
                self.export_snapshot()
        except BaseException:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
            raise

    # -- 永続化 ---------------------------------------------------
    def _open_and_restore(self) -> None:
        path = Path(self.db_path).expanduser()
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            conn = sqlite3.connect(str(path), check_same_thread=False)
        except sqlite3.Error as exc:
            raise ShadowSinkPersistenceError(
                "shadow_sink_db_unopenable", type(exc).__name__) from exc
        self._conn = conn
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=FULL")
            integrity = conn.execute(
                "PRAGMA integrity_check").fetchone()
            if not integrity or integrity[0] != "ok":
                raise ShadowSinkPersistenceError(
                    "shadow_sink_db_corrupt",
                    str(integrity[0]) if integrity else "unknown")
            conn.execute(
                "CREATE TABLE IF NOT EXISTS shadow_sink_records ("
                " seq INTEGER PRIMARY KEY,"
                " channel_id TEXT NOT NULL,"
                " text_chars INTEGER NOT NULL,"
                " text_sha256 TEXT NOT NULL,"
                " recorded_at REAL NOT NULL)")
            conn.commit()
            rows = conn.execute(
                "SELECT seq, channel_id, text_chars, text_sha256,"
                " recorded_at FROM shadow_sink_records ORDER BY seq"
            ).fetchall()
        except ShadowSinkPersistenceError:
            conn.close()
            self._conn = None
            raise
        except sqlite3.Error as exc:
            conn.close()
            self._conn = None
            raise ShadowSinkPersistenceError(
                "shadow_sink_db_corrupt", type(exc).__name__) from exc
        try:
            self.records = _shadow_sink_records_from_rows(rows)
        except ShadowSinkPersistenceError:
            conn.close()
            self._conn = None
            raise

    def _validate_existing_snapshot(self) -> None:
        snapshot_total = _shadow_sink_snapshot_total(self.snapshot_path)
        if snapshot_total is not None \
                and snapshot_total > len(self.records):
            # snapshotの方が進んでいる = DB側が巻き戻った/消えた。
            # 総数を黙って減らさず停止する（期間リセットはしない）。
            raise ShadowSinkPersistenceError(
                "shadow_sink_total_rollback",
                f"snapshot={snapshot_total} "
                f"restored={len(self.records)}")

    def export_snapshot(self, now: float | None = None) -> dict:
        """snapshotを原子的に書出す。周期tickからも呼ぶ。

        失敗は snapshot_error に理由コードを残して送出する
        （呼出し側が可視化する）。成功時は理由を消す。
        """
        captured_at = float(self._clock() if now is None else now)
        payload = {"schema": SHADOW_SINK_SNAPSHOT_SCHEMA,
                   "records_total": len(self.records),
                   "captured_at": captured_at}
        if not self.snapshot_path:
            return payload
        path = Path(self.snapshot_path).expanduser()
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(
                path.suffix
                + f".{os.getpid()}.{threading.get_ident()}.tmp")
            with tmp.open("w", encoding="utf-8") as fh:
                fh.write(json.dumps(payload, ensure_ascii=False) + "\n")
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, path)
            dir_fd = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError as exc:
            self.snapshot_error = (
                f"shadow_sink_snapshot_write_failed:"
                f"{type(exc).__name__}")
            raise ShadowSinkPersistenceError(
                "shadow_sink_snapshot_write_failed",
                type(exc).__name__) from exc
        self.snapshot_captured_at = captured_at
        self.snapshot_error = ""
        return payload

    def status(self) -> dict:
        """件数・時刻・失敗理由だけ。本文・宛先は含めない。"""
        return {
            "persistent": self._conn is not None,
            "records_total": len(self.records),
            "last_recorded_at": (self.records[-1]["recorded_at"]
                                 if self.records else None),
            "snapshot_captured_at": self.snapshot_captured_at,
            "snapshot_error": self.snapshot_error,
        }

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    def send_message(self, request: DiscordSendRequest) -> DiscordSendResult:
        with self._lock:
            if self.db_path and self._conn is None:
                # close後に揮発記録へ倒れない（永続化なし成功禁止）。
                raise DiscordTransportError(
                    "shadow sink is closed",
                    retryable=False, reason_code="shadow_sink_closed")
            seq = len(self.records) + 1
            record = {
                "seq": seq,
                "channel_id": str(request.channel_id),
                "text_chars": len(request.content),
                "text_sha256": hashlib.sha256(
                    request.content.encode("utf-8")).hexdigest(),
                "recorded_at": float(self._clock()),
            }
            if self._conn is not None:
                try:
                    self._conn.execute(
                        "INSERT INTO shadow_sink_records"
                        " (seq, channel_id, text_chars, text_sha256,"
                        "  recorded_at) VALUES (?, ?, ?, ?, ?)",
                        (seq, record["channel_id"],
                         record["text_chars"], record["text_sha256"],
                         record["recorded_at"]))
                    self._conn.commit()
                except sqlite3.Error as exc:
                    # 記録できていないのに成功を返さない。
                    # egress側でdead letter化され可視化される。
                    raise DiscordTransportError(
                        "shadow sink record could not be persisted",
                        retryable=False,
                        reason_code="shadow_sink_persist_failed",
                    ) from exc
            self.records.append(record)
            if self.snapshot_path:
                try:
                    self.export_snapshot()
                except ShadowSinkPersistenceError:
                    # 記録はcommit済み。ここで失敗を返すと再送で
                    # 二重記録になるため、snapshot_error可視化と
                    # 周期export_snapshot再試行に委ねる。
                    pass
        return DiscordSendResult(
            message_id=f"shadow-{seq}",
            channel_id=str(request.channel_id))

    async def send_message_async(
            self, request: DiscordSendRequest) -> DiscordSendResult:
        return self.send_message(request)


@dataclass
class DiscordLiveAdapter:
    """Gateway常駐の組み立て。開始・停止・VC接続の入口を持つ。"""

    config: DiscordLiveConfig
    on_event: Callable[[dict], None]
    # 同意案内チャンネルの明示操作（ボタン/リアクション）の受け口。
    # 未設定なら操作イベントは拾わない。判定は同意導線側が行う。
    on_consent_event: Callable[[dict], dict | None] | None = None
    voice_buffer: ConsentVoiceBuffer | None = None
    health: GatewayHealth = field(default_factory=GatewayHealth)
    _client: object | None = field(default=None, repr=False)
    _voice_client: object | None = field(default=None, repr=False)
    _shadow_sink: ShadowSinkTransport | None = field(
        default=None, repr=False)
    shadow_role_requests: int = field(default=0, repr=False)
    shadow_dropped_other_guild: int = field(default=0, repr=False)

    @property
    def client(self):
        return self._client

    def transport(self):
        if self.config.shadow_mode:
            # 影武者: 実transport自体を渡さない。呼び出し側が誤って
            # 注入しても投稿経路が存在しない形にする。
            if self._shadow_sink is None:
                # 永続化先が設定されていれば起動時（初回transport
                # 取得時）に復元し、破損・巻き戻しはここで拒否する。
                self._shadow_sink = ShadowSinkTransport(
                    db_path=self.config.shadow_sink_db_path,
                    snapshot_path=self.config.shadow_sink_snapshot_path)
            return self._shadow_sink
        return DiscordLiveTransport(
            client_getter=lambda: self._client,
            loop_getter=lambda: getattr(self._client, "loop", None))

    def shadow_sink_status(self) -> dict:
        """影武者sinkの状態（件数・時刻・失敗理由のみ）。"""
        if not self.config.shadow_mode:
            return {"enabled": False}
        sink = self.transport()
        return {"enabled": True, **sink.status(),
                "role_requests": self.shadow_role_requests}

    def self_author_id(self) -> str:
        user = getattr(self._client, "user", None)
        return _attr_id(user)

    def _other_guild(self, event: dict) -> bool:
        """設定guild外のイベントか。guild不明（DM等）は対象外。"""
        pinned = self.config.guild_id
        seen = str(event.get("guild_id") or "")
        if pinned and seen and seen != pinned:
            self.shadow_dropped_other_guild += 1
            return True
        return False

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
            if adapter._other_guild(event):
                return
            guide = adapter.config.consent_guide_channel_id
            if guide and event["channel_id"] == guide:
                # 同意コマンドはロール要求の同期待ちを含むため、
                # Gatewayループを止めないようスレッドへ逃がす。
                await asyncio.to_thread(adapter.on_event, event)
            else:
                adapter.on_event(event)

        @client.event
        async def on_interaction(interaction) -> None:
            adapter.health.record_heartbeat(
                time.time(), getattr(client, "latency", None))
            if adapter.on_consent_event is None:
                return
            event = normalize_interaction(interaction)
            if adapter._other_guild(event):
                return
            guide = adapter.config.consent_guide_channel_id
            if guide and event["channel_id"] != guide:
                return
            # ロール要求は同期待ち（ループへ投げて待つ）を含むため、
            # ループ上から直接呼ぶと詰まる。必ずスレッドへ逃がす。
            result = await asyncio.to_thread(
                adapter.on_consent_event, event)
            if adapter.config.shadow_mode:
                # ephemeral確認返信もDiscordへの書き込みであり、
                # 影武者では送らない（同意記録自体は導線側で済む）。
                return
            response = getattr(interaction, "response", None)
            if response is not None and not response.is_done():
                try:
                    await response.send_message(
                        consent_reply_text(result), ephemeral=True,
                        allowed_mentions=_discord.AllowedMentions(
                            everyone=False, roles=False, users=False,
                            replied_user=False))
                except Exception:
                    pass  # 確認文の失敗で同意記録は巻き戻さない

        @client.event
        async def on_raw_reaction_add(payload) -> None:
            if adapter.on_consent_event is None:
                return
            event = normalize_reaction(payload, removed=False)
            if adapter._other_guild(event):
                return
            guide = adapter.config.consent_guide_channel_id
            if guide and event["channel_id"] != guide:
                return
            await asyncio.to_thread(adapter.on_consent_event, event)

        @client.event
        async def on_raw_reaction_remove(payload) -> None:
            if adapter.on_consent_event is None:
                return
            event = normalize_reaction(payload, removed=True)
            if adapter._other_guild(event):
                return
            guide = adapter.config.consent_guide_channel_id
            if guide and event["channel_id"] != guide:
                return
            await asyncio.to_thread(adapter.on_consent_event, event)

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
        if self.config.shadow_mode:
            raise RuntimeError(
                "voice connect is disabled in shadow mode")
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

    async def role_request_async(self, request: dict) -> dict:
        """同意ロールの付与/剥奪。Discordへの書き込みはこの境界だけ。

        request: action=grant_role|revoke_role, user_id, role_id。
        本文・理由文に個人情報は入れない。失敗は種別だけを例外にする。
        """
        if self.config.shadow_mode:
            self.shadow_role_requests += 1
            return {"ok": True, "status": "shadow_recorded",
                    "mock": True}
        client = self._client
        if client is None:
            raise DiscordTransportError(
                "discord client not connected", retryable=True,
                reason_code="discord_disconnected")
        if not self.config.guild_id:
            raise DiscordTransportError("guild_id is not configured",
                                        retryable=False)
        guild = client.get_guild(int(self.config.guild_id))
        if guild is None:
            raise DiscordTransportError("guild not found",
                                        retryable=True)
        role = guild.get_role(int(request["role_id"]))
        if role is None:
            raise DiscordTransportError("consent role not found",
                                        retryable=False)
        member = guild.get_member(int(request["user_id"]))
        if member is None:
            member = await guild.fetch_member(int(request["user_id"]))
        try:
            if request.get("action") == "grant_role":
                await member.add_roles(role, reason="voice consent grant")
            elif request.get("action") == "revoke_role":
                await member.remove_roles(
                    role, reason="voice consent revoke")
            else:
                raise DiscordTransportError(
                    "unknown role action", retryable=False)
        except DiscordTransportError:
            raise
        except Exception as exc:
            raise _map_send_error(exc) from exc
        return {"ok": True, "status": "requested", "mock": False}

    def role_request(self, request: dict) -> dict:
        """同期面。Gatewayループへ渡して結果を待つ（送信transportと同型）。

        ループスレッド上から呼んではならない（待ち先が同じループで
        詰まる）。同意操作ハンドラは asyncio.to_thread で逃がす。
        """
        if self.config.shadow_mode:
            self.shadow_role_requests += 1
            return {"ok": True, "status": "shadow_recorded",
                    "mock": True}
        client = self._client
        loop = getattr(client, "loop", None) if client is not None else None
        if loop is None or not loop.is_running():
            raise DiscordTransportError(
                "discord gateway loop not running", retryable=True)
        future = asyncio.run_coroutine_threadsafe(
            self.role_request_async(request), loop)
        try:
            return future.result(timeout=10.0)
        except TimeoutError as exc:
            future.cancel()
            raise DiscordTransportError(
                "discord role request timed out", retryable=True) from exc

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
        # 未設定時は判定に含めない（必須化はoffline_preflightと
        # VerificationConfig.missing_fieldsが所有。text専用常駐を
        # permission_missingにしない）。設定済みで実在しないIDは
        # Falseで不合格にする。
        adult_role_exists: bool | None = \
            False if self.config.adult_role_id else None
        guild_permissions: set[str] | None = None
        if self.config.guild_id:
            guild = client.get_guild(int(self.config.guild_id))
            if guild is not None:
                if self.config.consent_role_id:
                    consent_role_exists = guild.get_role(
                        int(self.config.consent_role_id)) is not None
                if self.config.adult_role_id:
                    try:
                        adult_role_exists = guild.get_role(
                            int(self.config.adult_role_id)) is not None
                    except (TypeError, ValueError):
                        adult_role_exists = False
                me = getattr(guild, "me", None)
                perms = getattr(me, "guild_permissions", None) \
                    if me else None
                if perms is not None:
                    guild_permissions = {
                        "manage_roles"} if getattr(
                            perms, "manage_roles", False) else set()
        return evaluate_permissions(
            text_permissions, voice_permissions,
            consent_role_exists=consent_role_exists,
            adult_role_exists=adult_role_exists, token_valid=True,
            guild_permissions=guild_permissions)
