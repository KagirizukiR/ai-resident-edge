"""integration.live_preflight: 実接続1周の開始前preflight（配布対象）。

トークン格納後すぐ「Gateway接続→同意ロール確認→text受信正規化→
単一egress送信→VC同意外破棄」の1周を回せるよう、その手前で
止まるべき不足を機械判定する組み立て層。既存部品の公開APIだけを
束ね、判断・送信・同意の正本は各モジュールの所有のままにする。

- offline（既定）: ネットワークへ一切出ない。設定のID形式・重複・
  チャンネル役割の分離、トークン環境変数の有無（実値は読んでも
  結果へ出さない）、discord.py / voice-recv 導入有無、REST polling
  （判断10未承認・暫定）の無効、特権intentの要否を判定する。
- online（明示時のみ）: check_bot_session（REST @me、投稿なし）→
  Gatewayへ1回接続→ready待ち→DiscordLiveAdapter.preflight()
  （同意ロール実在・チャンネル権限の実測）→切断。メッセージ送信も
  VC参加もしない。送信は常駐入口の単一egress経由だけであり、
  ここに送信経路は無い。

終了コード対応（tools/run_verification.py preflight）:
0=次段へ進める、2=設定/トークン/依存不足、3=セッション/Gateway/
権限preflight不合格。
"""
from __future__ import annotations

import asyncio
import hashlib
import os
import re
import time
import uuid
from typing import Callable, Mapping

from edge.discord_adapter import DiscordSendRequest
from edge.discord_live import (HAS_DISCORD, HAS_VOICE_RECV, INTENT_SPEC,
                               ConsentVoiceBuffer, DiscordLiveAdapter,
                               check_bot_session)

from .verification_runner import VerificationConfig

# Developer Portal側で有効化が要る特権intent（未有効だと接続時に弾かれる）。
PRIVILEGED_INTENTS = ("members", "message_content")

_SNOWFLAKE = re.compile(r"^[0-9]{17,20}$")


def _is_snowflake(value: object) -> bool:
    text = str(value or "")
    return bool(_SNOWFLAKE.match(text)) and int(text) > 0


def privileged_intents_required() -> list[str]:
    """Developer Portalで有効化が要る特権intent（INTENT_SPEC由来）。"""
    return [name for name in PRIVILEGED_INTENTS if INTENT_SPEC.get(name)]


def classify_gateway_error(exc: BaseException | None) -> str:
    """Gateway接続失敗を運用者が直せる理由コードへ分類する。

    特権intent未有効は discord.py が PrivilegedIntentsRequired
    （close code 4014）で弾く。型名・codeだけで判定し、例外文
    （トークン等を含みうる）は結果へ出さない。分類不能は
    gateway_connect_failed として安全停止のままにする。
    """
    if exc is None:
        return "gateway_connect_failed"
    if type(exc).__name__ == "PrivilegedIntentsRequired" \
            or getattr(exc, "code", None) == 4014:
        return "privileged_intents_not_enabled"
    if type(exc).__name__ == "LoginFailure":
        return "discord_login_failed"
    return "gateway_connect_failed"


def _gateway_task_error(task) -> BaseException | None:
    """完了済みGatewayタスクの例外を取り出す（未完了/取消はNone）。"""
    if not task.done() or task.cancelled():
        return None
    return task.exception()


def offline_preflight(config: dict,
                      environ: Mapping[str, str] | None = None,
                      *, has_discord: bool = HAS_DISCORD,
                      has_voice_recv: bool = HAS_VOICE_RECV) -> dict:
    """設定だけのpreflight。秘密の実値は結果へ含めない。"""
    env = os.environ if environ is None else environ
    edge = config.get("edge") or {}
    discord_cfg = edge.get("discord") or {}
    egress_cfg = edge.get("egress") or {}
    polling_cfg = edge.get("rest_polling") or {}
    guide_cfg = edge.get("consent_guide") or {}
    notes_cfg = edge.get("notes") or {}
    voice_cfg = edge.get("voice") or {}

    try:
        vconfig = VerificationConfig.from_config_dict(config, env)
        config_error = ""
    except Exception as exc:  # require不足等。種別だけ残す。
        vconfig = None
        config_error = type(exc).__name__

    text_ids = list(vconfig.text_channel_ids) if vconfig else []
    voice_id = vconfig.voice_channel_id if vconfig else ""
    guild_id = vconfig.guild_id if vconfig else ""
    consent_role_id = vconfig.consent_role_id if vconfig else ""
    adult_role_id = vconfig.adult_role_id if vconfig else ""
    guide_id = str(guide_cfg.get("channel_id") or "")
    token_ref = str(discord_cfg.get("discord_token") or "")
    token_env = token_ref[4:].strip() if token_ref.startswith("env:") \
        else ""
    token_present = bool(token_env and env.get(token_env, "").strip())
    all_channel_ids = text_ids + ([voice_id] if voice_id else []) \
        + ([guide_id] if guide_id else [])

    checks = {
        "config_loadable": vconfig is not None,
        "guild_id_snowflake": _is_snowflake(guild_id),
        "text_channels_snowflake": bool(text_ids) and all(
            _is_snowflake(c) for c in text_ids),
        "voice_channel_snowflake": _is_snowflake(voice_id),
        "consent_role_snowflake": _is_snowflake(consent_role_id),
        # 成人ロールは必須。未設定・不正IDのままreadyにすると、
        # VC拝聴が全員fail-closedで無言破棄になる状態を「開始可能」
        # と誤表示する。検証サーバーに成人ロールが無い間は
        # ready_for_live=False のまま止める（ロール作成は運用者作業）。
        "adult_role_snowflake": _is_snowflake(adult_role_id),
        "channel_ids_unique": len(all_channel_ids)
        == len(set(all_channel_ids)),
        # 同意案内は明示操作だけを受ける面であり、通常text応答の
        # 対象へ混ぜない（混ぜると案内面で自由応答が起きうる）。
        "consent_guide_separate_from_text": not guide_id
        or guide_id not in text_ids,
        "voice_separate_from_text": not voice_id
        or voice_id not in text_ids,
        "discord_token_env_ref": bool(token_env),
        # 判断10未承認の暫定経路。Gateway 1周では必ず無効にする
        # （有効だとGateway text取り込みが止まり二重化防止が働く）。
        "rest_polling_disabled": not bool(polling_cfg.get("enabled")),
        # shadowは影武者入口（integration.shadow_round）の正規mode。
        # 既知modeとして認めるが、ready_for_liveは下のとおり
        # discordの時だけであり、影武者設定で実投稿1周は開かない。
        "egress_mode_known": str(
            egress_cfg.get("mode", "discord")).strip().lower()
        in ("discord", "mock", "shadow"),
    }
    warnings = []
    if not adult_role_id:
        warnings.append("adult_role_missing: 成人ロール未設定のため"
                        "ready_for_live=False（VC同意者の拝聴は"
                        "fail-closedで全員破棄。サーバーに成人確認"
                        "ロールを作成しadult_role_idへ設定すること）")
    elif not _is_snowflake(adult_role_id):
        warnings.append("adult_role_id_not_snowflake: "
                        "ready_for_live=False")
    if not has_voice_recv:
        warnings.append("discord_ext_voice_recv_not_installed: "
                        "VC参加は不可（text経路は可）")
    if guide_id and not _is_snowflake(guide_id):
        warnings.append("consent_guide_channel_not_snowflake")
    for key in ("summary_channel_id", "long_note_channel_id"):
        dest = str(notes_cfg.get(key) or "")
        if dest and dest not in text_ids:
            warnings.append(f"notes_{key}_not_in_text_channels")
    response_id = str(voice_cfg.get("response_channel_id") or "")
    if response_id and response_id not in text_ids:
        warnings.append("voice_response_channel_not_in_text_channels")

    intents_required = privileged_intents_required()
    if intents_required:
        # Portal側の有効化は無接続では確認できない。「確認済み」と
        # 誤表示せず未確認として明示し、未有効ならGateway接続時に
        # privileged_intents_not_enabled で安全停止する（送信・VC前）。
        warnings.append(
            "privileged_intents_unconfirmed: Developer Portalで "
            + "/".join(intents_required)
            + " intentの有効化は無接続では未確認"
            "（未有効だとGateway接続時に弾かれ安全停止する）")
    structural_ok = all(checks.values())
    egress_mode = str(egress_cfg.get("mode", "discord")).strip().lower()
    ready_for_live = bool(structural_ok and token_present
                          and has_discord and egress_mode == "discord")
    # 開始を止めている前提を機械可読な理由コードで列挙する。
    # warnings（人間向け）と違い、入口・監視がそのまま判定に使える。
    blockers = [f"check_failed:{name}"
                for name, ok in checks.items() if not ok]
    if not token_present:
        blockers.append("discord_token_missing")
    if not has_discord:
        blockers.append("discord_py_missing")
    if egress_mode != "discord":
        blockers.append("egress_mode_not_discord")
    return {
        "ok": ready_for_live,
        "structural_ok": structural_ok,
        "ready_for_live": ready_for_live,
        "checks": checks,
        "config_error": config_error,
        "missing_config": vconfig.missing_fields() if vconfig else [],
        "warnings": warnings,
        "guild_id": guild_id or None,
        "text_channel_ids": text_ids,
        "voice_channel_id": voice_id or None,
        "consent_role_id": consent_role_id or None,
        "adult_role_id": adult_role_id or None,
        "adult_role_configured": bool(adult_role_id),
        "consent_guide_channel_id": guide_id or None,
        "discord_token_env": token_env or None,
        "discord_token_present": token_present,
        "discord_py_installed": bool(has_discord),
        "voice_recv_installed": bool(has_voice_recv),
        "blockers": blockers,
        "privileged_intents_required": intents_required,
        "privileged_intents_status":
            "unconfirmed_until_gateway_connect"
            if intents_required else "not_required",
        "stages": ["gateway_connect", "consent_role_preflight",
                   "text_normalize", "single_egress_send",
                   "vc_nonconsent_drop"],
    }


async def online_preflight(
        config: dict, environ: Mapping[str, str] | None = None,
        *, timeout_seconds: float = 30.0,
        session_checker: Callable = check_bot_session,
        adapter_factory: Callable | None = None,
        has_discord: bool = HAS_DISCORD,
        has_voice_recv: bool = HAS_VOICE_RECV) -> dict:
    """セッション確認→Gateway 1回接続→権限preflight→切断。

    送信・VC参加はしない。adapter_factory はテスト注入用で、
    (VerificationConfig) -> start/close/preflight/health を持つ
    オブジェクトを返す。
    """
    env = os.environ if environ is None else environ
    offline = offline_preflight(config, env, has_discord=has_discord,
                                has_voice_recv=has_voice_recv)
    result = {"offline": offline, "online": None, "ok": False,
              "exit_code": 2}
    if not offline["ready_for_live"]:
        return result
    vconfig = VerificationConfig.from_config_dict(config, env)
    session = session_checker(vconfig.discord_live_config(), env)
    if session.exit_code != 0:
        result["online"] = {"session": session.payload}
        result["exit_code"] = 3
        return result
    if adapter_factory is None:
        def adapter_factory(cfg):  # noqa: F811 - 既定の実物組み立て
            return DiscordLiveAdapter(
                config=cfg.discord_live_config(),
                on_event=lambda _event: None)
    adapter = adapter_factory(vconfig)
    task = asyncio.ensure_future(adapter.start(env))
    try:
        deadline = time.monotonic() + float(timeout_seconds)
        connected = False
        while time.monotonic() < deadline:
            if task.done():
                break
            health = adapter.health.status(time.time())
            if health.get("connected"):
                connected = True
                break
            await asyncio.sleep(0.1)
        preflight = adapter.preflight() if connected else None
        gateway_error = _gateway_task_error(task) \
            if not connected else None
        result["online"] = {
            "session": session.payload,
            "gateway_connected": connected,
            "gateway_task_failed": gateway_error is not None,
            # intent未有効（4014）等を区別する。例外文は出さない。
            "gateway_error": classify_gateway_error(gateway_error)
            if gateway_error is not None else None,
            "gateway_error_type": type(gateway_error).__name__
            if gateway_error is not None else None,
            # Gateway接続成立＝特権intentはPortal側で有効だった。
            "privileged_intents_status":
                "confirmed_by_gateway_connect" if connected
                else "unconfirmed_until_gateway_connect",
            "preflight": preflight,
        }
        result["ok"] = bool(connected and preflight
                            and preflight.get("ok"))
        result["exit_code"] = 0 if result["ok"] else 3
        return result
    finally:
        close = getattr(adapter, "close", None)
        if close is not None:
            try:
                await close()
            except Exception:
                pass
        if not task.done():
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass


# 実接続1周（live_round）の固定プローブ文。生成文・利用者入力を
# 一切混ぜない。署名付き指示だけを通す単一egressはAI生成文の
# 配送境界であり、本プローブは運用者が明示確認（CLIの
# --confirm-live-probe）した検証専用の固定文を、egressへ注入される
# のと同じ DiscordLiveTransport 境界から1件だけ送る。宛先は設定済み
# textチャンネルに限定し、メンションはtransport既定で全抑制。
PROBE_TEXT = "接続確認（自動プローブ）: このメッセージは実接続1周の"
"送受信確認用です。返信は不要です。"
PROBE_NONCE_PREFIX = "live-round-"


def _drop_all_voice_buffer(vconfig: VerificationConfig) -> ConsentVoiceBuffer:
    """VC接続確認専用の受信境界。全話者を同意外として破棄する。

    接続可否の実測だけが目的であり、誰の音声もバッファ・記録へ
    入れない（同意判定は常駐経路のConsentStoreが正本）。
    """
    return ConsentVoiceBuffer(
        channel_id=vconfig.voice_channel_id,
        consent_role_id=vconfig.consent_role_id,
        consent_checker=lambda *_args: False,
        member_info=lambda _user_id: (frozenset(), False),
        on_segment=lambda _segment: None)


async def live_round(
        config: dict, environ: Mapping[str, str] | None = None,
        *, confirm_live_probe: bool = False,
        send_probe: bool = True, join_voice: bool = True,
        text_channel_id: str = "",
        timeout_seconds: float = 30.0,
        receive_timeout_seconds: float = 30.0,
        session_checker: Callable = check_bot_session,
        adapter_factory: Callable | None = None,
        has_discord: bool = HAS_DISCORD,
        has_voice_recv: bool = HAS_VOICE_RECV) -> dict:
    """トークン格納直後の実接続1周を1回のGateway接続で通す入口。

    段: offline preflight → セッション確認（application_idピン留め）
    → Gateway接続 → 権限preflight＋同意ロール実在確認 → text送信
    （固定プローブ1件）→ 自投稿のGateway受信（echo）確認 → VC接続
    （全破棄sink）→ 切断。失敗した段で止め、後段は実行しない。

    send_probe=False の場合は送信せず、運用者が対象チャンネルへ
    投稿した非Botメッセージの受信を待つ（本文・投稿者は結果へ
    出さず、長さとsha256だけを残す）。
    adapter_factory はテスト注入用で、(VerificationConfig, on_event)
    -> start/close/preflight/health/transport/connect_voice を持つ
    オブジェクトを返す。トークン実値は結果へ含めない。
    終了コード: 0=全段合格、2=設定/トークン/確認不足（無接続）、
    3=セッション/Gateway/送受信/VC不合格。
    """
    env = os.environ if environ is None else environ
    offline = offline_preflight(config, env, has_discord=has_discord,
                                has_voice_recv=has_voice_recv)
    stages: dict[str, dict] = {}
    result = {"offline": offline, "stages": stages, "ok": False,
              "exit_code": 2}
    if not confirm_live_probe:
        stages["confirm"] = {
            "ok": False,
            "reason": "confirm_live_probe_required: 固定プローブ送信と"
                      "VC接続を伴うため明示確認が要る（無接続で終了）"}
        return result
    if not offline["ready_for_live"]:
        stages["offline_preflight"] = {"ok": False,
                                       "reason": "not_ready_for_live"}
        return result
    stages["offline_preflight"] = {"ok": True}
    vconfig = VerificationConfig.from_config_dict(config, env)
    probe_channel = str(text_channel_id or "").strip() \
        or (vconfig.text_channel_ids[0]
            if vconfig.text_channel_ids else "")
    if probe_channel not in vconfig.text_channel_ids:
        stages["probe_channel"] = {
            "ok": False,
            "reason": "probe_channel_not_in_configured_text_channels"}
        return result
    session = session_checker(vconfig.discord_live_config(), env)
    stages["session"] = {"ok": session.exit_code == 0,
                         **session.payload}
    if session.exit_code != 0:
        result["exit_code"] = 3
        return result

    received: list[dict] = []
    wake = asyncio.Event()

    def on_event(event: dict) -> None:
        received.append(event)
        wake.set()

    if adapter_factory is None:
        def adapter_factory(cfg, event_sink):  # noqa: F811
            return DiscordLiveAdapter(
                config=cfg.discord_live_config(),
                on_event=event_sink,
                voice_buffer=_drop_all_voice_buffer(cfg))
    adapter = adapter_factory(vconfig, on_event)
    task = asyncio.ensure_future(adapter.start(env))
    try:
        deadline = time.monotonic() + float(timeout_seconds)
        connected = False
        while time.monotonic() < deadline:
            if task.done():
                break
            if adapter.health.status(time.time()).get("connected"):
                connected = True
                break
            await asyncio.sleep(0.05)
        if connected:
            stages["gateway"] = {
                "ok": True,
                "privileged_intents_status":
                    "confirmed_by_gateway_connect"}
        else:
            # intent未有効等は送信・VC前にここで安全停止し、
            # 運用者が直せる理由コードを残す（例外文は出さない）。
            gateway_error = _gateway_task_error(task)
            stages["gateway"] = {
                "ok": False,
                "reason": classify_gateway_error(gateway_error),
                "error_type": type(gateway_error).__name__
                if gateway_error is not None else None,
                "privileged_intents_status":
                    "unconfirmed_until_gateway_connect",
                "privileged_intents_required":
                    privileged_intents_required()}
            result["exit_code"] = 3
            return result
        preflight = adapter.preflight()
        checks = dict(preflight.get("checks") or {})
        stages["preflight"] = {"ok": bool(preflight.get("ok")),
                               "checks": checks,
                               "missing_by_channel":
                                   preflight.get("missing_by_channel")
                                   or {},
                               "voice_missing":
                                   preflight.get("voice_missing") or []}
        # 同意ロール確認はpreflightの部分判定として独立に残す
        # （実在＋Manage Roles。付与/剥奪そのものは行わない）。
        stages["consent_role"] = {
            "ok": bool(checks.get("consent_role_exists"))
            and bool(checks.get("manage_roles", True)),
            "consent_role_id": vconfig.consent_role_id,
            "exists": bool(checks.get("consent_role_exists")),
            "manage_roles": checks.get("manage_roles")}
        # 成人ロールも実在必須。設定値がサーバーに無いIDだと
        # 同意判定が全員fail-closedになるため、送信・VC前に止める。
        stages["adult_role"] = {
            "ok": bool(checks.get("adult_role_exists")),
            "adult_role_id": vconfig.adult_role_id or None,
            "exists": bool(checks.get("adult_role_exists"))}
        if not stages["preflight"]["ok"] \
                or not stages["consent_role"]["ok"] \
                or not stages["adult_role"]["ok"]:
            result["exit_code"] = 3
            return result

        sent_message_id = ""
        if send_probe:
            nonce = (PROBE_NONCE_PREFIX + uuid.uuid4().hex)[:25]
            try:
                sent = await adapter.transport().send_message_async(
                    DiscordSendRequest(
                        channel_id=probe_channel, content=PROBE_TEXT,
                        nonce=nonce,
                        timeout_seconds=float(timeout_seconds)))
            except Exception as exc:  # 種別だけ残す（本文・秘密なし）
                stages["text_send"] = {"ok": False,
                                       "error": type(exc).__name__}
                result["exit_code"] = 3
                return result
            sent_message_id = str(getattr(sent, "message_id", "") or "")
            stages["text_send"] = {
                "ok": bool(sent_message_id),
                "channel_id": probe_channel,
                "message_id": sent_message_id or None,
                "nonce": nonce}
            if not sent_message_id:
                result["exit_code"] = 3
                return result
        else:
            stages["text_send"] = {"ok": True, "skipped": True}

        echo = await _wait_received(
            received, wake, channel_id=probe_channel,
            message_id=sent_message_id,
            timeout_seconds=float(receive_timeout_seconds))
        if echo is None:
            stages["text_receive"] = {
                "ok": False,
                "reason": "echo_timeout" if send_probe
                else "operator_message_timeout",
                "channel_id": probe_channel}
            result["exit_code"] = 3
            return result
        text = str(echo.get("text") or "")
        stages["text_receive"] = {
            "ok": True, "channel_id": probe_channel,
            "message_id": str(echo.get("event_id") or "") or None,
            "is_bot": bool(echo.get("is_bot")),
            "text_length": len(text),
            "text_sha256": hashlib.sha256(
                text.encode("utf-8")).hexdigest()}

        if join_voice:
            try:
                voice_client = await adapter.connect_voice()
            except Exception as exc:
                stages["voice_connect"] = {
                    "ok": False, "error": type(exc).__name__,
                    "channel_id": vconfig.voice_channel_id}
                result["exit_code"] = 3
                return result
            is_connected = getattr(voice_client, "is_connected", None)
            voice_ok = bool(is_connected()) if callable(is_connected) \
                else voice_client is not None
            buffer = getattr(adapter, "voice_buffer", None)
            stats = buffer.stats() if buffer is not None else {}
            stages["voice_connect"] = {
                "ok": voice_ok,
                "channel_id": vconfig.voice_channel_id,
                "consent_sink": "drop_all",
                "dropped_packets": stats.get("dropped_packets")}
            if not voice_ok:
                result["exit_code"] = 3
                return result
        else:
            stages["voice_connect"] = {"ok": True, "skipped": True}
        result["ok"] = True
        result["exit_code"] = 0
        return result
    finally:
        close = getattr(adapter, "close", None)
        if close is not None:
            try:
                await close()
            except Exception:
                pass
        if not task.done():
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass


async def _wait_received(received: list[dict], wake: asyncio.Event,
                         *, channel_id: str, message_id: str,
                         timeout_seconds: float) -> dict | None:
    """対象チャンネルの受信イベントを待つ。

    message_id指定時は自投稿echoの一致だけを合格とし、未指定時は
    非Bot投稿だけを合格とする（他チャンネル・Bot投稿で誤合格しない）。
    """
    deadline = time.monotonic() + max(0.0, timeout_seconds)
    while True:
        for event in received:
            if str(event.get("channel_id") or "") != channel_id:
                continue
            if message_id:
                if str(event.get("event_id") or "") == message_id:
                    return event
            elif not event.get("is_bot"):
                return event
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        wake.clear()
        try:
            await asyncio.wait_for(wake.wait(), timeout=remaining)
        except asyncio.TimeoutError:
            return None


__all__ = ["PRIVILEGED_INTENTS", "PROBE_TEXT",
           "classify_gateway_error", "live_round",
           "offline_preflight", "online_preflight",
           "privileged_intents_required"]
