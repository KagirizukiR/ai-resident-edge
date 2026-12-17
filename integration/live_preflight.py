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
import os
import re
import time
from typing import Callable, Mapping

from edge.discord_live import (HAS_DISCORD, HAS_VOICE_RECV, INTENT_SPEC,
                               DiscordLiveAdapter, check_bot_session)

from .verification_runner import VerificationConfig

# Developer Portal側で有効化が要る特権intent（未有効だと接続時に弾かれる）。
PRIVILEGED_INTENTS = ("members", "message_content")

_SNOWFLAKE = re.compile(r"^[0-9]{17,20}$")


def _is_snowflake(value: object) -> bool:
    text = str(value or "")
    return bool(_SNOWFLAKE.match(text)) and int(text) > 0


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
        "egress_mode_known": str(
            egress_cfg.get("mode", "discord")).strip().lower()
        in ("discord", "mock"),
    }
    warnings = []
    if not adult_role_id:
        warnings.append("adult_role_missing: VC同意者の拝聴は"
                        "fail-closedで全員破棄になる（同意外破棄の"
                        "確認は可能、同意者経路は未確認）")
    elif not _is_snowflake(adult_role_id):
        warnings.append("adult_role_id_not_snowflake")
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

    structural_ok = all(checks.values())
    ready_for_live = bool(structural_ok and token_present
                          and has_discord
                          and str(egress_cfg.get(
                              "mode", "discord")).strip().lower()
                          == "discord")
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
        "consent_guide_channel_id": guide_id or None,
        "discord_token_env": token_env or None,
        "discord_token_present": token_present,
        "discord_py_installed": bool(has_discord),
        "voice_recv_installed": bool(has_voice_recv),
        "privileged_intents_required": [
            name for name in PRIVILEGED_INTENTS if INTENT_SPEC.get(name)],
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
        result["online"] = {
            "session": session.payload,
            "gateway_connected": connected,
            "gateway_task_failed": bool(task.done()
                                        and task.exception()
                                        is not None) if task.done()
            else False,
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


__all__ = ["PRIVILEGED_INTENTS", "offline_preflight", "online_preflight"]
