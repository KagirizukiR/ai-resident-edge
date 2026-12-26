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
（EventPipeline）/ heartbeat送信（HeartbeatSender）/
Edge側事象escalation報告（EdgeEscalationReporter。第273波:
Gateway切断・候補抽出停止・heartbeat送信劣化・権限不足・
Core到達不可・dead letter滞留・固定事実予算超過の状態遷移を
kind・理由コード・時刻だけでack outbox経由でCoreへ返し、
記録可否はCore側単一設定 core.shadow_probe.enabled が決める）。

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
- ``shadow``（影武者）: Gateway受信は実接続で行い候補抽出・生成・
  判断記録まで通常どおり回すが、送信先は影武者sink
  （ShadowSinkTransport）だけでありDiscordへ投稿・DM・ロール
  付与/剥奪・同意確認返信・VC接続を一切行わない。最終判断ごとの
  品質verdictは機械分類器（edge.shadow_quality、既定有効）が生成し
  append-only sink（既定はDB隣の shadow-quality-verdicts.jsonl）へ
  残す。入口が実transportを注入しないことに加え、
  DiscordLiveAdapter自体も shadow_mode で書き込み経路を持たない
  （二重の構造担保）。sink記録は既存edge.dbの shadow_sink_records
  へ時刻付きで永続化し再起動時に復元する（records_total単調。
  破損・巻き戻しは起動拒否で可視化し、期間リセット扱いにしない）。
  日次入口契約の snapshot（shadow-sink-snapshot/1、既定はDB隣の
  shadow-sink-snapshot.json、edge.egress.shadow_sink_snapshot_path
  で変更可）は起動時・記録時・heartbeat周期に原子的に書出す。
  Botトークン未設定・guild_id未設定では黙ってモックへ倒さず
  起動を拒否する（観測していない影武者を稼働中と偽らない）。
  VC経路は egress_mode_shadow で無効化する。

kill switchは ``edge.kill_switch_file``（既定: DBと同じディレクトリの
``KILL_SWITCH``）の有無を1秒間隔でguardへ反映する。ファイルを作れば
投稿は止まり、消せば再開する。

VC経路（``edge.voice``）もこの入口が組み立てる: 同意ロール必須の
ConsentVoiceBuffer（同意外PCMはバッファへ入れず破棄）→
VoicePipeline（区間全体の同意をSQL同意記録で再照会）→
LocalTranscriber（Silero VAD＋faster-whisper、ローカル実行・
音声を外部へ送らない）→ 文字起こしを ``voice_transcript`` 候補
として検知・生成パイプラインへ流す（応答先は
``edge.voice.response_channel_id``、既定は先頭テキストチャンネル）。
同意の付与/撤回は ConsentStore（同一edge.dbのconsentテーブル）へ
記録し、撤回は溜まっている音声も即座に消す。
**Botトークン未設定時はVC経路を無効化し ``edge.voice.disabled``
（reason=discord_token_unset）を明示ログに出す**（VCへ接続せず
受信sinkも付けない）。同意ロール・VCチャンネル・成人ロール・
文字起こしモデルのいずれかが欠けても同様に理由付きで無効化し、
テキスト経路だけを続ける（合格扱いにしない）。

固定事実の確認質問レーンもこの入口が組み立てる: テキストチャンネル
と本人DMの人間発言を上限付きキューへ積み、常駐ワーカーが機械判定
（integration.pinned_lane.handle_message、LLMなし）で提案・確定し、
確認質問は機械署名→guard→単一egressで提示、配送結果は ack outbox
経由でCoreへ返す。再提示（1日後・3日後）も同じ周期タスクが回す。
他人へのメンションが1人の発言は第三者申告として投入され、確認質問
は本人DMへ提示され、本人の定型回答だけで確定する。複数確認待ちでは
定型回答の返信先（reply_to）提示メッセージIDで候補を一意照合し、
reply_toなし・不一致では誤確定しない。

要約・ノート定期生成（``edge.notes``）もこの入口が組み立てる:
PeriodicGenerator を常駐ワーカーの周期タスク（既定1時間間隔・
起動直後に1回判定）として回し、宛先は種別ごとに設定できる
（既定は先頭テキストチャンネル、許可チャンネル外は起動拒否）。
頻度上限はノート1日1回・要約週2回（notes側の既定契約）で、
生成はCoreの生成上限、配送は署名検証・guard（kill switch・
頻度上限・連続制限・チャンネル許可・同意判定）・単一egressを
通常経路と同じ順で通る。配送計上は adapter と同じ
ActivityStateStore（同一edge.db）を activity_store として注入し、
periodic scope の計上マーク・投稿時刻永続化・配送直後落下の
outbox照合が通常配送と同じ正本で効く。ack/nackは通常経路と
同じ ack outbox へ預ける。``edge.notes.enabled = false`` で
無効化でき、その旨を明示ログに出す。素材が無い周期は生成せず
上限も消費しない。

同意導線（``edge.consent_guide``）もこの入口が組み立てる: 同意案内
チャンネルでの明示操作（ボタン custom_id／リアクション／コマンド）
だけを候補抽出し、18歳以上確認が取れた付与だけを同意記録SQLへ
「同意した瞬間」で保存して、同意ロール付与要求を単一egress境界
（Discord接続境界。トークン未設定時はモックsink）へ渡す。撤回は
同意記録へ保存し、溜まっている音声を即座に消してからロール剥奪を
要求する。案内チャンネル未設定時は導線を無効化し理由を明示ログに
出す（同意記録の入口API自体は残る）。同意案内文そのものと付与直後
の初回案内もこの入口が配送する（第290波）: 案内文は決定的な定型文
であり生成物ではないためCore署名指示には乗せず、同じDiscord接続
境界（mock時はモックsink、shadow時は影武者sinkで実投稿なし）へ
定型通知として渡す。案内文の配送済みマーカー（チャンネル＋本文
hash）をedge.dbへ永続化し、再起動で再投稿せず、文面・宛先が変わ
った時だけ再配送する。未接続等で失敗した場合は周期タスクが再試行
し、kill switch中は配送しない。

顧客向け状態表示（``edge.status``）は loopback 限定のローカル
HTTP/JSON（GET /status.json）で、稼働状態・使用量（生成回数／
文字起こし分、Coreの /v1/usage から取得）・上限残と接近警告・
停止状態（kill switch／Core緊急停止・契約状態）・heartbeat
（Edge送信／Core受信）・同意の現在件数を本文・秘密値・内部原価・
user_idなしで返す。Core緊急停止中も /v1/usage は本人確認のみで
停止状態を返すため、表示は degraded でなく stopped になる。文字起こしは開始前に
音声長（発話分数の上限）を推定分数として Core へ予約し、上限
超過は開始前に拒否して音声を破棄する（Core到達不可時も上限を
確認できないため隔離・破棄する fail-closed。音声を保持して
延期はしない）。完了時は実発話分数で精算し（差分返却・追加
計上）、失敗・同意撤回時は予約を解放して結果を破棄する。
予約・精算・解放は request_id 冪等であり、状態表示の
used/reserved/remaining へそのまま反映される。

Edgeが持つ秘密は顧客トークンとBotトークンだけであり、署名秘密鍵は
持たない。秘密は設定へ直書きさせず env:NAME 参照だけを許可し
（shared.configが機械拒否する）、実値はログ・heartbeat・モックsinkへ
出さない。ログはJSON行で、本文・トークンを含めない。

REST polling取り込み＋REST送信egress（``edge.rest_polling``、
**暫定実装・判断10未承認**）もこの入口が組み立てる: 既定は無効
であり、``edge.rest_polling.enabled = true`` を明示した時だけ、
対象チャンネル履歴をRESTで一定間隔取得してGateway経路と同じ
``_route_event``（候補抽出以降を共有）へ流す。有効時はGateway
on_messageのテキスト取り込みを止めて二重取り込みを防ぎ、同意
案内チャンネルの明示操作だけはGateway経路に残す。送信（egress）
も、実送信モード（``edge.egress.mode = "discord"``）では単一
egressのsenderをGateway transportからREST送信
（POST /channels/{id}/messages）へ切り替える。署名検証・冪等
キー・guard（頻度上限・連続投稿制限）・dead letter整理は既存
経路をそのまま通し、429停止・認証失敗停止は取り込みと送信で
共有ゲートが所有する。mock／shadowでは投稿しない構造保証を
崩さないためsenderはモックsinkのままであり、REST送信は注入
しない。Gateway経路への戻しは ``edge.rest_polling.enabled =
false`` の設定切替のみである。429でdead letter化した指示の
自動再送（第290波）も既定無効であり、
``edge.rest_polling.auto_resend_rate_limited_dead_letter =
true`` かつREST送信有効の時だけ、共有ゲートのRetry-After解除
後かつ指示TTL内の分をPendingWorker周期でdead letter整理経路
（冪等キー維持・再送上限3回・最小間隔60秒・自動再送監査）へ
戻す。TTL切れは自動再送せず運用者の破棄整理に残す。判断10が
承認されるまで実Discordへ接続して運用してはならない。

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
from edge.activity_state import ActivityStateStore
from edge.candidate import CandidateExtractor
from edge.consent import ConsentStore
from edge.consent_flow import (DEFAULT_GRANT_COMMAND,
                               DEFAULT_GRANT_CUSTOM_ID,
                               DEFAULT_GRANT_EMOJI,
                               DEFAULT_REVOKE_COMMAND,
                               DEFAULT_REVOKE_CUSTOM_ID,
                               DEFAULT_REVOKE_EMOJI, ConsentFlow,
                               build_consent_guide_payload,
                               build_onboarding_text)
from edge.customer_status import (LOOPBACK_HOSTS, CustomerStatusServer,
                                  build_customer_status_payload)
from edge.discord_adapter import (DiscordSendRequest, MentionPolicy,
                                  make_sender)
from edge.discord_live import (HAS_DISCORD, ConsentVoiceBuffer,
                               DiscordLiveAdapter, DiscordLiveConfig,
                               DiscordRestClient,
                               ShadowSinkPersistenceError,
                               validate_shadow_sink_persistence)
from edge.rest_polling import (PROVISIONAL, PROVISIONAL_DECISION,
                               RestEgressTransport, RestPollingConfig,
                               RestPollingIngestor, RestSessionGate)
from edge.egress import Egress
import edge.manual_notify as manual_notify
from edge.guard import Guard
from edge.memory import MEMORY_KIND_VOICE_TRANSCRIPT, MemoryStore
from edge.observe import HeartbeatSender
from edge.resource_metrics import ResourceSampler
from edge.shadow_quality import VerdictSinkWriter
from edge.pinned_delivery import ConfirmationDeliveryLane
from edge.pinned_registration import PinnedFactRegistry
from edge.transcribe_local import (FasterWhisperBackend, LocalTranscriber,
                                   SileroVadOnnxBackend,
                                   pcm16_stereo_48k_to_mono_16k)
from edge.voice import VOICE_CONSENT_SCOPE, VoicePipeline, VoiceSegment
from integration.adapter import IntegrationAdapter
from integration.dead_letter import DeadLetterOps, DeadLetterStore
from integration.event_pipeline import EventPipeline
from integration.notes import PeriodicGenerator
from integration.pinned_lane import PinnedConfirmationLane
from integration.resident_worker import ResidentWorker
from integration.worker import (AckOutbox, EdgeEscalationReporter,
                                PendingWorker)
from shared.channel import ChannelPurposeError, channel_purposes
from shared.config import ConfigError, load_config, require, load_env_file
from shared.signing import key_fingerprint, normalize_public_keys
from shared.storage import connect as _storage_connect
from shared.storage import migrate as _storage_migrate
from shared.wire import GenerationKind, QuotaExceededError

LogFn = Callable[[dict], None]

EGRESS_MODES = ("discord", "mock", "shadow")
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


def _channel_purposes(config: dict) -> dict[str, str]:
    """チャンネル用途を検証する。人格節の混入も配布境界違反として拒否。"""
    if "persona" in config:
        raise ConfigError(
            "edge config must not contain a persona section "
            "(persona lives in the core config only)")
    channels = (config.get("edge") or {}).get("channels") or []
    try:
        return channel_purposes(channels)
    except ChannelPurposeError as exc:
        raise ConfigError(str(exc)) from None


def _text_channels(config: dict) -> list[str]:
    _channel_purposes(config)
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
    # メンション通知方針。既定は全抑制（安全側）で、許可へ倒すのは
    # edge.egress.mention_* = true の明示だけ。Gateway・REST両経路へ
    # 同じMentionPolicyを単一egressのsender経由で渡す。
    mention_policy = {}
    for key in ("mention_everyone", "mention_roles", "mention_users",
                "mention_replied_user"):
        value = egress_cfg.get(key, False)
        if not isinstance(value, bool):
            raise ConfigError(f"edge.egress.{key} must be a boolean")
        mention_policy[key] = value
    shadow_quality_enabled = egress_cfg.get(
        "shadow_quality_enabled", True)
    if not isinstance(shadow_quality_enabled, bool):
        raise ConfigError(
            "edge.egress.shadow_quality_enabled must be a boolean")
    shadow_quality_sink_path = egress_cfg.get(
        "shadow_quality_sink_path", "")
    if not isinstance(shadow_quality_sink_path, str):
        raise ConfigError(
            "edge.egress.shadow_quality_sink_path must be a string")
    guild_id = str(discord_cfg.get("guild_id", "") or "")
    application_id = str(discord_cfg.get("application_id", "") or "")
    shadow_sink_snapshot_path = egress_cfg.get(
        "shadow_sink_snapshot_path", "")
    if not isinstance(shadow_sink_snapshot_path, str):
        raise ConfigError(
            "edge.egress.shadow_sink_snapshot_path must be a string")
    if requested == "shadow":
        # 影武者は実受信が前提。トークン・対象guildが無ければ
        # 観測ゼロのまま「影武者稼働中」になるため起動を拒否する。
        if not token_present:
            raise ConfigError(
                "edge.egress.mode=shadow requires the Discord bot "
                "token env to be set (no silent mock fallback)")
        if not guild_id:
            raise ConfigError(
                "edge.egress.mode=shadow requires "
                "edge.discord.guild_id (observation target pin)")
    return {
        "guild_id": guild_id,
        "application_id": application_id,
        "requested_mode": requested,
        "mode": mode,
        "fallback_reason": fallback_reason,
        "discord_token_env": token_env,
        "discord_token_present": token_present,
        **mention_policy,
        "mention_parse": MentionPolicy(
            everyone=mention_policy["mention_everyone"],
            roles=mention_policy["mention_roles"],
            users=mention_policy["mention_users"],
            replied_user=mention_policy["mention_replied_user"]
        ).payload()["parse"],
        "mock_sink_path": str(egress_cfg.get("mock_sink_path", "") or ""),
        "mock_inbox_path": str(egress_cfg.get("mock_inbox_path", "") or ""),
        "shadow_quality_enabled": shadow_quality_enabled,
        "shadow_quality_sink_path": shadow_quality_sink_path,
        "shadow_sink_snapshot_path": shadow_sink_snapshot_path,
    }


DEFAULT_VAD_MODEL_ENV = "AI_RESIDENT_SILERO_VAD_MODEL"
DEFAULT_WHISPER_MODEL_ENV = "AI_RESIDENT_WHISPER_MODEL"


def _voice_channel_id(config: dict) -> str:
    edge = config.get("edge") or {}
    voice_cfg = edge.get("voice") or {}
    discord_cfg = edge.get("discord") or {}
    channel_id = str(voice_cfg.get("channel_id", "") or
                     discord_cfg.get("voice_channel_id", "") or "")
    if not channel_id:
        for channel in edge.get("channels") or []:
            if isinstance(channel, dict) \
                    and str(channel.get("kind", "")) == "voice" \
                    and channel.get("channel_id"):
                channel_id = str(channel["channel_id"])
                break
    return channel_id


def _voice_settings(config: dict, environ: Mapping[str, str],
                    egress: dict, text_channels: list[str]) -> dict:
    """VC経路の有効/無効決定。秘密の実値は結果へ含めない。

    無効理由は最初に当たったもの1つを返す（fail-closed）:
    config_disabled / discord_token_unset / egress_mode_mock /
    egress_mode_shadow / consent_role_missing / voice_channel_missing /
    adult_role_missing / transcriber_model_unset。
    """
    edge = config.get("edge") or {}
    voice_cfg = edge.get("voice") or {}
    discord_cfg = edge.get("discord") or {}
    requested = voice_cfg.get("enabled", True)
    if not isinstance(requested, bool):
        raise ConfigError("edge.voice.enabled must be a boolean")
    consent_role_id = str(voice_cfg.get("consent_role_id", "") or
                          edge.get("consent_role_id", "") or "")
    adult_role_id = str(voice_cfg.get("adult_role_id", "") or
                        discord_cfg.get("adult_role_id", "") or "")
    voice_channel_id = _voice_channel_id(config)
    response_channel_id = str(
        voice_cfg.get("response_channel_id", "") or "")
    if response_channel_id and response_channel_id not in text_channels:
        raise ConfigError(
            "edge.voice.response_channel_id must be a text channel: "
            f"{response_channel_id!r}")
    vad_env = str(voice_cfg.get("vad_model_env", "") or
                  DEFAULT_VAD_MODEL_ENV)
    whisper_env = str(voice_cfg.get("whisper_model_env", "") or
                      DEFAULT_WHISPER_MODEL_ENV)
    vad_model = str(voice_cfg.get("vad_model_path", "") or
                    environ.get(vad_env, "") or "").strip()
    whisper_model = str(voice_cfg.get("whisper_model_path", "") or
                        environ.get(whisper_env, "") or "").strip()
    reason = ""
    if not requested:
        reason = "config_disabled"
    elif not egress["discord_token_present"]:
        reason = "discord_token_unset"
    elif egress["mode"] == "shadow":
        reason = "egress_mode_shadow"
    elif egress["mode"] != "discord":
        reason = "egress_mode_mock"
    elif not consent_role_id:
        reason = "consent_role_missing"
    elif not voice_channel_id:
        reason = "voice_channel_missing"
    elif not adult_role_id:
        reason = "adult_role_missing"
    elif not vad_model or not whisper_model:
        reason = "transcriber_model_unset"
    return {
        "requested_enabled": requested,
        "enabled": not reason,
        "disabled_reason": reason,
        "consent_role_id": consent_role_id,
        "adult_role_id": adult_role_id,
        "voice_channel_id": voice_channel_id,
        "response_channel_id": response_channel_id or
        (text_channels[0] if text_channels else ""),
        "vad_model_env": vad_env,
        "whisper_model_env": whisper_env,
        "vad_model_present": bool(vad_model),
        "whisper_model_present": bool(whisper_model),
        # 実パスは組み立て専用。check/status/ログへは出さない。
        "_vad_model": vad_model,
        "_whisper_model": whisper_model,
    }


def _consent_settings(config: dict, voice: dict) -> dict:
    """同意導線の設定決定。秘密は含まない。"""
    edge = config.get("edge") or {}
    guide_cfg = edge.get("consent_guide") or {}
    settings = {
        "guide_channel_id": str(guide_cfg.get("channel_id", "") or ""),
        "consent_role_id": voice["consent_role_id"],
        "grant_custom_id": str(guide_cfg.get(
            "grant_custom_id", "") or DEFAULT_GRANT_CUSTOM_ID),
        "revoke_custom_id": str(guide_cfg.get(
            "revoke_custom_id", "") or DEFAULT_REVOKE_CUSTOM_ID),
        "grant_emoji": str(guide_cfg.get("grant_emoji", "")
                           or DEFAULT_GRANT_EMOJI),
        "revoke_emoji": str(guide_cfg.get("revoke_emoji", "")
                            or DEFAULT_REVOKE_EMOJI),
        "grant_command": str(guide_cfg.get("grant_command", "")
                             or DEFAULT_GRANT_COMMAND),
        "revoke_command": str(guide_cfg.get("revoke_command", "")
                              or DEFAULT_REVOKE_COMMAND),
        "mock_role_sink_path": str(
            guide_cfg.get("mock_role_sink_path", "") or ""),
    }
    for grant_key, revoke_key in (
            ("grant_custom_id", "revoke_custom_id"),
            ("grant_emoji", "revoke_emoji"),
            ("grant_command", "revoke_command")):
        if settings[grant_key] == settings[revoke_key]:
            raise ConfigError(
                f"edge.consent_guide {grant_key} and {revoke_key} "
                "must differ")
    settings["enabled"] = bool(settings["guide_channel_id"]
                               and settings["consent_role_id"])
    settings["disabled_reason"] = (
        "" if settings["enabled"] else
        "consent_guide_channel_missing"
        if not settings["guide_channel_id"] else "consent_role_missing")
    return settings


def _status_settings(config: dict) -> dict:
    """顧客向け状態表示の設定決定。loopback以外は拒否する。"""
    edge = config.get("edge") or {}
    status_cfg = edge.get("status") or {}
    enabled = status_cfg.get("enabled", True)
    if not isinstance(enabled, bool):
        raise ConfigError("edge.status.enabled must be a boolean")
    host = str(status_cfg.get("host", "127.0.0.1") or "127.0.0.1")
    if host not in LOOPBACK_HOSTS:
        raise ConfigError(
            "edge.status.host must be loopback; customer status is "
            f"local-only: {host!r}")
    try:
        port = int(status_cfg.get("port", 0) or 0)
    except (TypeError, ValueError):
        raise ConfigError("edge.status.port must be an integer")
    if not 0 <= port <= 65535:
        raise ConfigError(f"edge.status.port out of range: {port}")
    return {"enabled": enabled, "host": host, "port": port}


def _notes_settings(config: dict, text_channels: list[str]) -> dict:
    """要約・ノート定期生成の設定決定。秘密は含まない。

    既定は有効（要約・ノートとも先頭テキストチャンネル宛て、
    1時間間隔で判定）。宛先が許可テキストチャンネル外なら
    起動前に拒否する（guardのチャンネル許可を入口でも重ねる）。
    種別ごとの頻度上限（ノート1日1回・要約週2回）は notes 側の
    既定契約であり、ここでは上書きしない。
    """
    edge = config.get("edge") or {}
    notes_cfg = edge.get("notes") or {}
    if not isinstance(notes_cfg, dict):
        raise ConfigError("edge.notes must be a table")

    def _bool(key: str, default: bool) -> bool:
        value = notes_cfg.get(key, default)
        if not isinstance(value, bool):
            raise ConfigError(f"edge.notes.{key} must be a boolean")
        return value

    def _positive(key: str, default: float) -> float:
        try:
            value = float(notes_cfg.get(key, default))
        except (TypeError, ValueError):
            raise ConfigError(f"edge.notes.{key} must be a number")
        if value <= 0:
            raise ConfigError(f"edge.notes.{key} must be positive")
        return value

    channels: dict[GenerationKind, str] = {}
    for kind, enabled_key, channel_key in (
            (GenerationKind.SUMMARY, "summary_enabled",
             "summary_channel_id"),
            (GenerationKind.LONG_NOTE, "long_note_enabled",
             "long_note_channel_id")):
        channel_id = str(notes_cfg.get(channel_key, "") or
                         (text_channels[0] if text_channels else ""))
        if channel_id and channel_id not in text_channels:
            raise ConfigError(
                f"edge.notes.{channel_key} must be a text channel: "
                f"{channel_id!r}")
        if _bool(enabled_key, True):
            channels[kind] = channel_id
    requested = _bool("enabled", True)
    reason = ""
    if not requested:
        reason = "config_disabled"
    elif not channels:
        reason = "no_kinds_enabled"
    return {
        "requested_enabled": requested,
        "enabled": not reason,
        "disabled_reason": reason,
        "interval_seconds": _positive("interval_seconds", 3600.0),
        "retry_cooldown_seconds":
            _positive("retry_cooldown_seconds", 3600.0),
        "channels": channels,
    }


def _rest_polling_settings(config: dict, egress: dict,
                           text_channels: list[str],
                           consent_guide_channel_id: str = "") -> dict:
    """REST polling取り込みの設定決定（暫定実装・判断10未承認）。

    既定は無効。有効化は edge.rest_polling.enabled=true の明示だけ
    であり、Botトークン未設定時は理由付きで無効化する（黙って
    Gateway取り込みへ倒さない。切替は運用者の明示判断に残す）。
    対象チャンネルは edge.rest_polling.channels で受け、省略時は
    テキストチャンネル全部。候補抽出の対象外チャンネルを指定
    すると黙って落ちるため、許可テキストチャンネルの部分集合で
    なければ起動前に拒否する。同意案内チャンネルは明示操作の
    Gateway経路と二重になるため対象に含められない。
    """
    edge = config.get("edge") or {}
    polling_cfg = edge.get("rest_polling") or {}
    if not isinstance(polling_cfg, dict):
        raise ConfigError("edge.rest_polling must be a table")
    requested = polling_cfg.get("enabled", False)
    if not isinstance(requested, bool):
        raise ConfigError("edge.rest_polling.enabled must be a boolean")
    drop_stale = polling_cfg.get("drop_stale_over_limit", True)
    if not isinstance(drop_stale, bool):
        raise ConfigError(
            "edge.rest_polling.drop_stale_over_limit must be a boolean")
    # 429 dead letter自動再送（第290波）。既定無効で、明示true
    # だけが有効化要求になる（実効はREST送信有効時だけ）。
    auto_resend = polling_cfg.get(
        "auto_resend_rate_limited_dead_letter", False)
    if not isinstance(auto_resend, bool):
        raise ConfigError(
            "edge.rest_polling."
            "auto_resend_rate_limited_dead_letter must be a boolean")
    raw_channels = polling_cfg.get("channels")
    if raw_channels is None:
        channels = list(text_channels)
    else:
        if not isinstance(raw_channels, (list, tuple)):
            raise ConfigError(
                "edge.rest_polling.channels must be a list")
        channels = [str(c) for c in raw_channels if str(c)]
    if requested and not channels:
        raise ConfigError(
            "edge.rest_polling.channels must not be empty when enabled")
    for channel_id in channels:
        if channel_id not in text_channels:
            raise ConfigError(
                "edge.rest_polling.channels must be text channels: "
                f"{channel_id!r}")
        if consent_guide_channel_id \
                and channel_id == consent_guide_channel_id:
            raise ConfigError(
                "edge.rest_polling.channels must not contain the "
                "consent guide channel (gateway consent path owns it)")

    def _number(key: str, default: float) -> float:
        try:
            return float(polling_cfg.get(key, default))
        except (TypeError, ValueError):
            raise ConfigError(f"edge.rest_polling.{key} must be a number")

    def _integer(key: str, default: int) -> int:
        try:
            return int(polling_cfg.get(key, default))
        except (TypeError, ValueError):
            raise ConfigError(
                f"edge.rest_polling.{key} must be an integer")

    settings = {
        "requested_enabled": requested,
        "channels": channels,
        "interval_seconds": _number("interval_seconds", 30.0),
        "page_limit": _integer("page_limit", 100),
        "max_pages_per_poll": _integer("max_pages_per_poll", 5),
        "detection_delay_limit_seconds": _number(
            "detection_delay_limit_seconds", 600.0),
        "permission_recheck_seconds": _number(
            "permission_recheck_seconds", 300.0),
        # 5xx・通信失敗の指数バックオフ（第286波）。初期30秒・
        # 上限600秒・ジッタ±25%が既定で、値域はpolling層が検証。
        "error_backoff_base_seconds": _number(
            "error_backoff_base_seconds", 30.0),
        "error_backoff_max_seconds": _number(
            "error_backoff_max_seconds", 600.0),
        "error_backoff_jitter_ratio": _number(
            "error_backoff_jitter_ratio", 0.25),
        "drop_stale_over_limit": drop_stale,
        "auto_resend_rate_limited_dead_letter": auto_resend,
        "provisional": PROVISIONAL,
        "provisional_decision": PROVISIONAL_DECISION,
    }
    # 値域はpolling層の契約で検証する（入口と層で二重定義しない）。
    try:
        RestPollingConfig(
            channel_ids=tuple(channels or text_channels),
            interval_seconds=settings["interval_seconds"],
            page_limit=settings["page_limit"],
            max_pages_per_poll=settings["max_pages_per_poll"],
            detection_delay_limit_seconds=settings[
                "detection_delay_limit_seconds"],
            permission_recheck_seconds=settings[
                "permission_recheck_seconds"],
            error_backoff_base_seconds=settings[
                "error_backoff_base_seconds"],
            error_backoff_max_seconds=settings[
                "error_backoff_max_seconds"],
            error_backoff_jitter_ratio=settings[
                "error_backoff_jitter_ratio"],
            drop_stale_over_limit=drop_stale)
    except ValueError as exc:
        raise ConfigError(str(exc)) from exc
    reason = ""
    if not requested:
        reason = "config_disabled"
    elif not egress["discord_token_present"]:
        reason = "discord_token_unset"
    settings["enabled"] = not reason
    settings["disabled_reason"] = reason
    return settings


def _rest_egress_decision(rest_polling: dict, egress: dict) -> dict:
    """REST送信egressを使うかの決定（暫定実装・判断10未承認）。

    polling有効かつ実送信モード（egress.mode=discord）の時だけ
    単一egressのsenderをRESTへ切り替える。mock／shadowでは
    投稿しない構造保証を優先し、モックsinkのままにする。
    """
    enabled = bool(rest_polling["enabled"]
                   and egress["mode"] == "discord")
    if enabled:
        reason = ""
    elif not rest_polling["requested_enabled"]:
        reason = "config_disabled"
    elif rest_polling["disabled_reason"]:
        reason = rest_polling["disabled_reason"]
    else:
        reason = f"egress_mode_{egress['mode']}"
    auto_requested = bool(rest_polling.get(
        "auto_resend_rate_limited_dead_letter", False))
    return {"enabled": enabled, "disabled_reason": reason,
            "transport": "rest" if enabled else
            "gateway" if egress["mode"] == "discord" else "mock_sink",
            # 429 dead letter自動再送の実効値。要求があっても
            # REST送信が無効（mock/shadow/Gateway）なら効かない。
            "auto_resend_rate_limited_dead_letter":
                bool(enabled and auto_requested),
            "auto_resend_rate_limited_dead_letter_requested":
                auto_requested}


def _shadow_sink_snapshot_path(config: dict, egress: dict) -> str:
    """影武者snapshotの配置。既定はedge.db隣、設定で変更可。"""
    if egress.get("shadow_sink_snapshot_path"):
        return str(egress["shadow_sink_snapshot_path"])
    db_dir = Path(str(require(config, "edge.db_path"))).expanduser().parent
    return str(db_dir / "shadow-sink-snapshot.json")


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
    voice = _voice_settings(config, env, egress, _text_channels(config))
    consent_guide = _consent_settings(config, voice)
    status_cfg = _status_settings(config)
    notes = _notes_settings(config, _text_channels(config))
    rest_polling = _rest_polling_settings(
        config, egress, _text_channels(config),
        consent_guide["guide_channel_id"])
    conn_cfg = (config.get("edge") or {}).get("core_connection") or {}
    # 影武者sink永続化の起動前検証（読取り専用）。破損・巻き戻しは
    # 起動前に拒否し、総数を黙ってリセットしない。
    shadow_sink = {"enabled": egress["mode"] == "shadow",
                   "persistent": egress["mode"] == "shadow",
                   "snapshot_path": _shadow_sink_snapshot_path(
                       config, egress)
                   if egress["mode"] == "shadow" else "",
                   "records_total": 0, "snapshot_records_total": None}
    if egress["mode"] == "shadow":
        try:
            shadow_sink.update(validate_shadow_sink_persistence(
                db_path, shadow_sink["snapshot_path"]))
        except ShadowSinkPersistenceError as exc:
            raise ConfigError(str(exc)) from exc
    result = {
        "core_host": str(conn_cfg.get("host", DEFAULT_CORE_HOST)),
        "core_port": int(conn_cfg.get("port", DEFAULT_CORE_PORT)),
        "core_use_tls": bool(conn_cfg.get("use_tls", False)),
        "core_tls_ca_file_set": bool(conn_cfg.get("ca_file")),
        "core_tls_pin_set": bool(conn_cfg.get("pinned_cert_sha256")),
        "role": "edge",
        "tenant_id": tenant_id,
        "secret_env": secret_ref[4:],
        "signing_public_key_fingerprints":
            verify_public_key_fingerprints(config, env),
        "text_channels": _text_channels(config),
        "channel_purposes": _channel_purposes(config),
        "egress_mode": egress["mode"],
        "egress_requested_mode": egress["requested_mode"],
        "egress_fallback_reason": egress["fallback_reason"],
        "discord_token_env": egress["discord_token_env"],
        "discord_token_present": egress["discord_token_present"],
        "discord_guild_id": egress["guild_id"],
        "discord_application_id": egress["application_id"],
        "egress_shadow": egress["mode"] == "shadow",
        # 影武者品質verdict機械分類器（shadow時のみ実効）。
        "shadow_quality_enabled": (
            egress["mode"] == "shadow"
            and egress["shadow_quality_enabled"]),
        "shadow_quality_sink_path": (
            egress["shadow_quality_sink_path"]
            if egress["mode"] == "shadow" else ""),
        "shadow_sink_enabled": shadow_sink["enabled"],
        "shadow_sink_persistent": shadow_sink["persistent"],
        "shadow_sink_snapshot_path": shadow_sink["snapshot_path"],
        "shadow_sink_records_total": shadow_sink["records_total"],
        "shadow_sink_snapshot_records_total":
            shadow_sink["snapshot_records_total"],
        # メンション通知方針（既定全抑制。両経路共通）。
        "egress_mention_everyone": egress["mention_everyone"],
        "egress_mention_roles": egress["mention_roles"],
        "egress_mention_users": egress["mention_users"],
        "egress_mention_replied_user":
            egress["mention_replied_user"],
        "egress_mention_parse": egress["mention_parse"],
        "voice_enabled": voice["enabled"],
        "voice_requested_enabled": voice["requested_enabled"],
        "voice_disabled_reason": voice["disabled_reason"],
        "voice_channel_id": voice["voice_channel_id"],
        "voice_consent_role_id": voice["consent_role_id"],
        "voice_response_channel_id": voice["response_channel_id"],
        "voice_vad_model_present": voice["vad_model_present"],
        "voice_whisper_model_present": voice["whisper_model_present"],
        "consent_guide_enabled": consent_guide["enabled"],
        "consent_guide_disabled_reason":
            consent_guide["disabled_reason"],
        "consent_guide_channel_id": consent_guide["guide_channel_id"],
        "status_enabled": status_cfg["enabled"],
        "status_host": status_cfg["host"],
        "status_port": status_cfg["port"],
        "notes_enabled": notes["enabled"],
        "notes_requested_enabled": notes["requested_enabled"],
        "notes_disabled_reason": notes["disabled_reason"],
        "notes_interval_seconds": notes["interval_seconds"],
        "notes_channels": {kind.value: channel_id
                           for kind, channel_id in
                           notes["channels"].items()},
        # REST polling取り込み（暫定実装・判断10未承認、既定無効）。
        "rest_polling_enabled": rest_polling["enabled"],
        "rest_polling_requested_enabled":
            rest_polling["requested_enabled"],
        "rest_polling_disabled_reason":
            rest_polling["disabled_reason"],
        "rest_polling_channels": rest_polling["channels"],
        "rest_polling_interval_seconds":
            rest_polling["interval_seconds"],
        "rest_polling_detection_delay_limit_seconds":
            rest_polling["detection_delay_limit_seconds"],
        "rest_polling_error_backoff_base_seconds":
            rest_polling["error_backoff_base_seconds"],
        "rest_polling_error_backoff_max_seconds":
            rest_polling["error_backoff_max_seconds"],
        "rest_polling_error_backoff_jitter_ratio":
            rest_polling["error_backoff_jitter_ratio"],
        "rest_polling_provisional": rest_polling["provisional"],
        "rest_polling_provisional_decision":
            rest_polling["provisional_decision"],
        # REST送信egress（暫定実装）。polling有効かつ実送信
        # モードの時だけ単一egressのsenderがRESTへ切り替わる。
        **{f"rest_egress_{key}": value for key, value in
           _rest_egress_decision(rest_polling, egress).items()},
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

    def __call__(self, instruction) -> str:
        # モックでも配送先メッセージIDを採番して返す。確認質問への
        # 返信照合（reply_to）を合成実測で通すためであり、本文は
        # 従来どおり持たない。
        with self._lock:
            self.sent += 1
            message_id = f"mock-{self.sent}"
        record = {
            "message_id": message_id,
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
        return message_id

    def send_notice(self, *, channel_id: str, text: str, action: str,
                    idempotency_key: str) -> str:
        """定型通知（同意案内・初回案内）のモック配送。メタデータのみ。"""
        with self._lock:
            self.sent += 1
            message_id = f"mock-{self.sent}"
        record = {
            "message_id": message_id,
            "channel_id": channel_id,
            "action": action,
            "idempotency_key": idempotency_key,
            "text_chars": len(text),
            "text_sha256": hashlib.sha256(
                text.encode("utf-8")).hexdigest(),
            "model": "system-notice",
            "at": time.time(),
        }
        with self._lock:
            with self.path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(record, ensure_ascii=False) + "\n")
        return message_id


class _ConsentGuideNoticeStore:
    """同意案内文の配送済みマーカー（再起動で再投稿しない）。

    所有stateはこの表だけ（チャンネル・本文hash・配送先ID・時刻）。
    本文そのものは保持しない。
    """

    _MIGRATIONS = [(1, [
        "CREATE TABLE IF NOT EXISTS consent_guide_notice ("
        " id INTEGER PRIMARY KEY CHECK (id = 1),"
        " channel_id TEXT NOT NULL,"
        " content_sha256 TEXT NOT NULL,"
        " message_id TEXT NOT NULL DEFAULT '',"
        " delivered_at REAL NOT NULL DEFAULT 0)",
    ])]

    def __init__(self, db_path: str) -> None:
        self._conn = _storage_connect(db_path)
        self._lock = threading.Lock()
        with self._lock:
            _storage_migrate(self._conn, self._MIGRATIONS,
                             namespace="edge.consent_guide_notice")

    def delivered(self, channel_id: str, content_sha256: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT channel_id, content_sha256"
                " FROM consent_guide_notice WHERE id = 1").fetchone()
        return bool(row) and row[0] == channel_id \
            and row[1] == content_sha256

    def record(self, channel_id: str, content_sha256: str,
               message_id: str, at: float) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO consent_guide_notice VALUES (1, ?, ?, ?, ?)"
                " ON CONFLICT(id) DO UPDATE SET"
                " channel_id=excluded.channel_id,"
                " content_sha256=excluded.content_sha256,"
                " message_id=excluded.message_id,"
                " delivered_at=excluded.delivered_at",
                (channel_id, content_sha256, message_id, float(at)))
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()


class _MockRoleEgress:
    """トークン未設定時の同意ロール要求先（モック）。

    要求をJSONLへメタデータだけ残し、Discord側ロール状態の写しを
    メモリに持つ（付与済みロール・成人確認済み）。実Discordへの
    要求は一切行われない。合成イベントでの同意1周確認用。
    """

    def __init__(self, path: str) -> None:
        self.path = Path(path).expanduser()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self.requests = 0
        self._roles: dict[str, set[str]] = {}
        self._adult: set[str] = set()

    def __call__(self, request: dict) -> dict:
        record = {
            "action": str(request.get("action", "")),
            "user_id": str(request.get("user_id", "")),
            "role_id": str(request.get("role_id", "")),
            "source_kind": str(request.get("source_kind", "")),
            "idempotency_key": str(request.get("idempotency_key", "")),
            "consent_at": float(request.get("consent_at", 0.0)),
            "at": time.time(),
        }
        with self._lock:
            with self.path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(record, ensure_ascii=False) + "\n")
            self.requests += 1
            roles = self._roles.setdefault(record["user_id"], set())
            if record["action"] == "grant_role":
                roles.add(record["role_id"])
                # 付与は成人確認済みの時だけ要求される（同意導線の門）。
                self._adult.add(record["user_id"])
            elif record["action"] == "revoke_role":
                roles.discard(record["role_id"])
        return {"ok": True, "status": "mock_requested", "mock": True}

    def member_state(self, user_id: str) -> tuple[frozenset[str], bool]:
        with self._lock:
            return (frozenset(self._roles.get(str(user_id), set())),
                    str(user_id) in self._adult)


class EdgeService:
    """組み立て済みEdge常駐。start/stopと状態参照だけを公開する。"""

    def __init__(self, config: dict, *,
                 environ: Mapping[str, str] | None = None,
                 log: LogFn | None = None,
                 heartbeat_file: str = "",
                 interval_seconds: float = 10.0,
                 transcriber=None,
                 member_info=None,
                 core_client=None,
                 rest_transport=None) -> None:
        # transcriber / member_info / core_client / rest_transport は
        # テスト注入用（偽transport・合成メンバー・偽Core・モック
        # REST）。実運用ではモデル
        # 配置から LocalTranscriber を作り、メンバー情報は接続済み
        # Discord clientから読み、CoreはHTTPクライアントで繋ぐ。
        self._log = log or _stdout_log
        env = dict(os.environ if environ is None else environ)
        self._environ = env
        self._injected_transcriber = transcriber
        self._injected_member_info = member_info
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
        self.mention_policy = MentionPolicy(
            everyone=self.egress_settings["mention_everyone"],
            roles=self.egress_settings["mention_roles"],
            users=self.egress_settings["mention_users"],
            replied_user=self.egress_settings["mention_replied_user"])
        self.voice_settings = _voice_settings(
            config, env, self.egress_settings, text_channels)
        if transcriber is not None and \
                self.voice_settings["disabled_reason"] == \
                "transcriber_model_unset":
            # 注入された文字起こし器がある場合はモデル配置不足を
            # 理由にしない（テスト・差し替え接続点）。
            self.voice_settings["disabled_reason"] = ""
            self.voice_settings["enabled"] = True
        self.voice_enabled = bool(self.voice_settings["enabled"])
        self.consent_settings = _consent_settings(
            config, self.voice_settings)
        self.status_settings = _status_settings(config)
        self.notes_settings = _notes_settings(config, text_channels)
        self.notes_enabled = bool(self.notes_settings["enabled"])
        # REST polling取り込み（暫定実装・判断10未承認、既定無効）。
        self.rest_polling_settings = _rest_polling_settings(
            config, self.egress_settings, text_channels,
            self.consent_settings["guide_channel_id"])
        self.rest_polling_enabled = bool(
            self.rest_polling_settings["enabled"])
        self.rest_poller: RestPollingIngestor | None = None
        # polling異常escalationの初回状態同期済みkind（第285波）。
        self._rest_polling_escalation_primed: set[str] = set()
        self._injected_rest_transport = rest_transport
        # REST送信egress（暫定実装・判断10未承認、第288波）。
        # polling有効かつ実送信モードの時だけ単一egressのsenderを
        # RESTへ切り替える。取り込みと送信は同じ実transportと
        # 停止ゲート（429・認証失敗）を共有する。mock／shadowでは
        # REST送信transport自体を組み立てず、senderはsinkのまま。
        self.rest_egress_decision = _rest_egress_decision(
            self.rest_polling_settings, self.egress_settings)
        self.rest_egress_enabled = bool(
            self.rest_egress_decision["enabled"])
        self.auto_resend_rate_limited_dead_letter = bool(
            self.rest_egress_decision[
                "auto_resend_rate_limited_dead_letter"])
        self._rest_transport = None
        self._rest_gate: RestSessionGate | None = None
        self.rest_egress: RestEgressTransport | None = None
        if self.rest_polling_enabled:
            self._rest_transport = rest_transport \
                if rest_transport is not None else DiscordRestClient(
                    token_env=self.egress_settings[
                        "discord_token_env"],
                    environ=env)
            self._rest_gate = RestSessionGate(self.db_path)
            if self.rest_egress_enabled:
                self.rest_egress = RestEgressTransport(
                    self._rest_transport, gate=self._rest_gate,
                    log=self._log)
        self._gateway_ingest_suppressed = 0
        self.periodic_generator: PeriodicGenerator | None = None
        self._notes_counts = {"ticks": 0, "delivered": 0,
                              "rejected": 0, "skipped": 0}
        self.consent_flow: ConsentFlow | None = None
        self._mock_role_egress: _MockRoleEgress | None = None
        self._status_server: CustomerStatusServer | None = None
        self._usage_cache: tuple[float, dict | None, str] | None = None
        self._usage_cache_lock = threading.Lock()
        self.kill_switch_file = str(
            edge.get("kill_switch_file", "") or db_dir / "KILL_SWITCH")
        self._heartbeat_file = heartbeat_file or str(
            db_dir / "edge-heartbeat.json")
        # Edge判断台帳（第266波）。verification_runner と同じ
        # verification-ledger.jsonl 形式で decision 行だけを残し、
        # supplement生成器の沈黙理由集計・Edge/Core判断件数突合の
        # 入力にする。本文・宛先・回答者は書かない。
        self.decision_ledger_path = str(
            db_dir / "verification-ledger.jsonl")
        self._decision_ledger_lock = threading.Lock()
        self.decision_ledger_failures = 0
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
        self.core_client = core_client if core_client is not None \
            else HttpCoreClient(
            tenant_id=self.tenant_id, token=tenant_token,
            host=str(conn_cfg.get("host", DEFAULT_CORE_HOST)),
            port=int(conn_cfg.get("port", DEFAULT_CORE_PORT)),
            timeout_seconds=float(conn_cfg.get("timeout_seconds", 10.0)),
            use_tls=bool(conn_cfg.get("use_tls", False)),
            ca_file=conn_cfg.get("ca_file") or None,
            pinned_cert_sha256=(
                conn_cfg.get("pinned_cert_sha256") or None),
            client_cert_file=conn_cfg.get("client_cert_file") or None,
            client_key_file=conn_cfg.get("client_key_file") or None)

        # egress送信先。discord実接続はlive adapterのtransportだけを
        # 単一egressへ注入する。REST polling有効時は同じ単一egressの
        # senderをREST送信へ切り替える（暫定実装）。mockはローカル
        # sinkだけへ書く。
        self._live_adapter: DiscordLiveAdapter | None = None
        self._mock_sink: _MockSink | None = None
        self._shadow_sink = None
        self.shadow_sink_snapshot_path = (
            _shadow_sink_snapshot_path(config, self.egress_settings)
            if self.egress_mode == "shadow" else "")
        self._pipeline: EventPipeline | None = None
        if self.egress_mode in ("discord", "shadow"):
            if self.egress_mode == "discord" and not HAS_DISCORD:
                raise RuntimeError(
                    "discord.py is not installed; install "
                    "requirements.txt or set edge.egress.mode=mock")
            # shadowは組み立て（設定検証・合成注入）だけなら
            # discord.py無しでも行えるが、start()で導入必須を
            # 強制し、受信できないまま常駐しない。
            discord_cfg = edge.get("discord") or {}
            self._live_adapter = DiscordLiveAdapter(
                config=DiscordLiveConfig(
                    guild_id=str(discord_cfg.get("guild_id", "") or ""),
                    text_channel_ids=tuple(text_channels),
                    voice_channel_id=self.voice_settings[
                        "voice_channel_id"],
                    consent_role_id=self.voice_settings[
                        "consent_role_id"],
                    adult_role_id=self.voice_settings["adult_role_id"],
                    consent_guide_channel_id=self.consent_settings[
                        "guide_channel_id"],
                    shadow_mode=self.egress_mode == "shadow",
                    shadow_sink_db_path=(
                        self.db_path
                        if self.egress_mode == "shadow" else ""),
                    shadow_sink_snapshot_path=(
                        self.shadow_sink_snapshot_path),
                    application_id=self.egress_settings[
                        "application_id"],
                    token_env=self.egress_settings["discord_token_env"]),
                on_event=self._on_discord_event,
                on_consent_event=self._on_consent_event)
            self._notice_transport = None
            if self.egress_mode == "shadow":
                # 実transportを注入しない。生成結果は永続化sink
                # （edge.db shadow_sink_records＋snapshot書出し）
                # への記録だけ。REST polling有効でもREST送信は
                # 注入しない。transport()取得時点で復元と破損・
                # 巻き戻し検証が走り、異常なら組み立てを拒否する。
                self._shadow_sink = self._live_adapter.transport()
                self._notice_transport = self._shadow_sink
                sender = make_sender(
                    self._shadow_sink,
                    mention_policy=self.mention_policy)
            elif self.rest_egress is not None:
                self._notice_transport = self.rest_egress
                # REST送信egress（暫定実装）。単一egress・guard・
                # 冪等キー・dead letter整理は既存経路のまま。
                sender = make_sender(self.rest_egress,
                                 mention_policy=self.mention_policy)
            else:
                self._notice_transport = self._live_adapter.transport()
                sender = make_sender(
                    self._notice_transport,
                    mention_policy=self.mention_policy)
        else:
            sink_path = self.egress_settings["mock_sink_path"] or str(
                db_dir / "mock-egress.jsonl")
            self._mock_sink = _MockSink(sink_path)
            self._notice_transport = None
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
        # Edge側事象escalation報告（第273波）。全検知点で共有する
        # 単一reporterであり、kindごとの状態遷移だけをack outbox
        # へ預ける。記録可否はCore側単一設定が決める。
        self.escalation_reporter = EdgeEscalationReporter(
            self.ack_outbox.enqueue_edge_escalation)
        # manual_required通知保留（第319波）。監督・回復入口が
        # 残した最小payload保留を、起動・稼働時に既存Edge事象
        # 報告へ預ける。置き場は監督がenvで明示し、無ければ
        # ジャーナルenv／cwd基準の既定を使う。
        self._manual_notify_path = manual_notify.notification_path(
            ".")
        self._manual_notify_flush_failures = 0
        self._manual_notify_flushed = 0
        # dead letter整理経路（第274波）。pending墓標・整理監査は
        # 同一DBの専用テーブル、整理操作はdead_letter_ops経由
        # （運用者明示操作は整理CLI tools.dead_letter_ops）。
        # 整理で滞留が0になればreporter経由でresolved報告が預け
        # られ、CLI整理分はPendingWorker観測が拾う。
        self.dead_letter_store = DeadLetterStore(self.db_path)
        self.dead_letter_ops = DeadLetterOps(
            self.egress, self.ack_outbox, self.dead_letter_store,
            reporter=self.escalation_reporter)
        self._gateway_ever_connected = False
        self._started_at: float | None = None
        # 活動時刻・連続投稿数の永続化（同一edge.dbの別テーブル）。
        # adapter起動時に写しとguard連続数を復元し、破損・欠落は
        # 初期値＋ログ明示へ倒れる。
        self.activity_state = ActivityStateStore(self.db_path)
        # 影武者品質verdict機械分類器入口（第254波）。shadow時のみ
        # 実効し、最終判断ごとにverdictをappend-only sinkへ残す。
        # 無効化は edge.egress.shadow_quality_enabled=false の明示
        # のみ（その場合日次品質入力は欠落として下流で落ちる）。
        self.shadow_quality_sink = None
        self.shadow_quality_sink_path = ""
        if self.egress_mode == "shadow" and self.egress_settings[
                "shadow_quality_enabled"]:
            self.shadow_quality_sink_path = (
                self.egress_settings["shadow_quality_sink_path"]
                or str(db_dir / "shadow-quality-verdicts.jsonl"))
            self.shadow_quality_sink = VerdictSinkWriter(
                self.shadow_quality_sink_path)
        self.adapter = IntegrationAdapter(
            extractor=self.extractor, memory=self.memory,
            consent=self.consent, guard=self.guard, egress=self.egress,
            core=self.core_client, verify_public_key=public_keys,
            tenant_id=self.tenant_id, token=tenant_token,
            self_author_id=str(edge.get("self_author_id", "") or "self"),
            ack_sink=self.ack_outbox.enqueue,
            activity_store=self.activity_state,
            activity_log=self._log,
            decision_report_sink=self.ack_outbox.enqueue_shadow_decision,
            quality_sink=self.shadow_quality_sink,
            escalation_reporter=self.escalation_reporter,
            dead_letter_store=self.dead_letter_store)
        self.pipeline = EventPipeline(
            self.adapter, on_result=self._on_result)
        self._pipeline = self.pipeline
        # 要約・ノート定期生成。adapter組み立て後（活動状態・投稿
        # 時刻の復元と計上マーク照合が済んだ後）に組み立てる。
        # activity_storeはadapterと同じ正本を注入し、periodic
        # scopeの計上・投稿時刻永続化・落下照合を通常配送と
        # 同じedge.dbで効かせる。ack/nackは同じack outboxへ。
        if self.notes_enabled:
            self.periodic_generator = PeriodicGenerator(
                memory=self.memory, guard=self.guard,
                egress=self.egress, core=self.core_client,
                verify_public_key=public_keys,
                tenant_id=self.tenant_id, token=tenant_token,
                channels=self.notes_settings["channels"],
                retry_cooldown_seconds=self.notes_settings[
                    "retry_cooldown_seconds"],
                ack_sink=self.ack_outbox.enqueue,
                decision_report_sink=(
                    self.ack_outbox.enqueue_shadow_decision),
                quality_sink=self.shadow_quality_sink,
                escalation_reporter=self.escalation_reporter,
                activity_store=self.activity_state,
                consent_checker=self._notes_consent_ok,
                self_author_id=str(
                    edge.get("self_author_id", "") or "self"),
                db_path=self.db_path)
        # 固定事実の確認質問レーン。候補・配送台帳は同一DBの別
        # テーブルで各部品が所有し、配送結果は通常経路と同じ
        # ack outbox へ預けてCoreへ返す。発言の機械判定はGateway
        # 受信を塞がないよう上限付きキュー＋常駐ワーカーで行う。
        self.pinned_registry = PinnedFactRegistry(
            self.memory, db_path=self.db_path)
        self.pinned_delivery = ConfirmationDeliveryLane(
            db_path=self.db_path)
        self.pinned_lane = PinnedConfirmationLane(
            registry=self.pinned_registry,
            delivery=self.pinned_delivery,
            core=self.core_client, egress=self.egress,
            guard=self.guard, verify_public_key=public_keys,
            tenant_id=self.tenant_id, token=tenant_token,
            ack_sink=self.ack_outbox.enqueue,
            escalation_reporter=self.escalation_reporter)
        self._pinned_queue: list[dict] = []
        self._pinned_seen: dict[str, None] = {}
        self._pinned_lock = threading.Lock()
        self._pinned_counts = {"queued": 0, "handled": 0,
                               "confirmed": 0, "presented": 0,
                               "dropped": 0}
        self._self_author_id = str(edge.get("self_author_id", "") or "")
        # VC経路の組み立て。無効時（トークン未設定等）も同意記録・
        # 同意判定・文字起こし接続点は組み立て、Discord VCへの
        # 接続と受信sink取り付けだけを行わない。
        self._resources = ResourceSampler()
        self._voice_counts = {"transcribed": 0, "quarantined": 0,
                              "submitted": 0, "metering_reported": 0,
                              "metering_failed": 0,
                              "metering_reserved": 0,
                              "metering_settled": 0,
                              "metering_released": 0,
                              "metering_rejected": 0}
        # 予約済みで文字起こし中の区間 (request_id -> speaker_id)。
        # 同意撤回時にこの話者の予約を即解放するための台帳であり、
        # 音声・本文は持たない。
        self._transcription_inflight: dict[str, str] = {}
        self._transcription_inflight_lock = threading.Lock()
        self.transcriber = self._build_transcriber()
        self.voice_pipeline: VoicePipeline | None = None
        self.voice_buffer: ConsentVoiceBuffer | None = None
        if self.voice_settings["consent_role_id"] and \
                self.voice_settings["voice_channel_id"]:
            self.voice_pipeline = VoicePipeline(
                self.consent.is_consented,
                consent_role_id=self.voice_settings["consent_role_id"],
                allowed_channels={
                    self.voice_settings["voice_channel_id"]})
            self.voice_buffer = ConsentVoiceBuffer(
                channel_id=self.voice_settings["voice_channel_id"],
                consent_role_id=self.voice_settings["consent_role_id"],
                consent_checker=self.consent.is_consented,
                member_info=self._member_info,
                on_segment=self._on_voice_segment)
            if self.voice_enabled and self._live_adapter is not None:
                self._live_adapter.voice_buffer = self.voice_buffer
        # 同意導線の組み立て。ロール要求は単一egress境界
        # （Discord接続境界）へ、トークン未設定時はモックsinkへ。
        if self._live_adapter is not None \
                and self.egress_mode == "discord":
            role_egress = self._live_adapter.role_request
        else:
            role_sink_path = self.consent_settings[
                "mock_role_sink_path"] or str(
                    db_dir / "mock-role-requests.jsonl")
            self._mock_role_egress = _MockRoleEgress(role_sink_path)
            role_egress = self._mock_role_egress
        self.mock_role_sink_path = str(self._mock_role_egress.path) \
            if self._mock_role_egress else ""
        self.consent_flow = ConsentFlow(
            guide_channel_id=self.consent_settings["guide_channel_id"],
            consent_role_id=self.consent_settings["consent_role_id"],
            consent=self.consent,
            member_info=self._member_info_for_event,
            role_egress=role_egress,
            drop_voice=self._drop_voice_and_release,
            log=self._log, db_path=self.db_path,
            self_author_id=str(edge.get("self_author_id", "") or ""),
            grant_custom_id=self.consent_settings["grant_custom_id"],
            revoke_custom_id=self.consent_settings["revoke_custom_id"],
            grant_emoji=self.consent_settings["grant_emoji"],
            revoke_emoji=self.consent_settings["revoke_emoji"],
            grant_command=self.consent_settings["grant_command"],
            revoke_command=self.consent_settings["revoke_command"])
        self._guide_notice_store = _ConsentGuideNoticeStore(self.db_path)
        self._guide_notice_counts = {"delivered": 0, "skipped": 0,
                                     "failed": 0}
        # REST polling取り込み層（暫定実装・判断10未承認）。有効時の
        # み組み立て、sinkはGateway経路と同じ _route_event へ寄せる
        # （候補抽出・機械検知・guard・egress・SQL記憶を共有し、
        # 本文はEdge SQL正本の規律どおり既存経路だけが扱う）。
        # 実REST取得はDiscord接続境界（DiscordRestClient）だけ。
        if self.rest_polling_enabled:
            polling = self.rest_polling_settings
            # 実transportと停止ゲートはREST送信egressと共有する。
            transport = self._rest_transport
            self.rest_poller = RestPollingIngestor(
                RestPollingConfig(
                    channel_ids=tuple(polling["channels"]),
                    interval_seconds=polling["interval_seconds"],
                    page_limit=polling["page_limit"],
                    max_pages_per_poll=polling["max_pages_per_poll"],
                    detection_delay_limit_seconds=polling[
                        "detection_delay_limit_seconds"],
                    permission_recheck_seconds=polling[
                        "permission_recheck_seconds"],
                    error_backoff_base_seconds=polling[
                        "error_backoff_base_seconds"],
                    error_backoff_max_seconds=polling[
                        "error_backoff_max_seconds"],
                    error_backoff_jitter_ratio=polling[
                        "error_backoff_jitter_ratio"],
                    drop_stale_over_limit=polling[
                        "drop_stale_over_limit"],
                    self_author_id=str(
                        edge.get("self_author_id", "") or "")),
                transport=transport,
                sink=self._route_event,
                db_path=self.db_path,
                log=self._log,
                gate=self._rest_gate)
        self.pending_worker = PendingWorker(
            adapter=self.adapter, egress=self.egress,
            ack_outbox=self.ack_outbox, ack_transport=self.core_client,
            on_pending_result=self._on_pending_result,
            escalation_reporter=self.escalation_reporter,
            # 429 dead letter自動再送（既定無効）。実効時のみ注入し、
            # 無効時は従来どおり運用者整理だけが再送経路になる。
            dead_letter_auto_resend=(
                self._auto_resend_rate_limited_dead_letter
                if self.auto_resend_rate_limited_dead_letter
                else None))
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
        self.worker.add_task("pinned", 1.0, self._pinned_tick)
        if self.periodic_generator is not None:
            self.worker.add_task(
                "notes", self.notes_settings["interval_seconds"],
                self._notes_tick)
        if self.egress_mode == "mock":
            self.worker.add_task("mock_inbox", 0.5, self._poll_mock_inbox)
        # 同意案内文の配送（第290波）。初回即時＋失敗時は周期再試行。
        # 配送済みマーカー一致時は送信しないため定常負荷は照会のみ。
        self.worker.add_task("consent_guide", 30.0,
                             self._consent_guide_tick)
        if self.rest_poller is not None:
            self.worker.add_task(
                "rest_polling",
                self.rest_polling_settings["interval_seconds"],
                self._rest_polling_tick)
        if self.voice_buffer is not None:
            self.worker.add_task("voice_flush", 1.0, self.flush_voice)
        self._kill_by_file = False
        self._discord_thread: threading.Thread | None = None
        self._discord_loop: asyncio.AbstractEventLoop | None = None
        self._started = False
        self._stopped = False

    # -- 観測 ----------------------------------------------------------
    def _metrics(self) -> dict:
        return {
            "adapter_pending": self.adapter.pending_count,
            "activity": self.adapter.activity_snapshot(),
            "ack_pending": self.ack_outbox.pending_count(),
            "egress_pending": len(self.egress.pending_outbox()),
            "kill_switch": self.guard.is_stopped(),
            "egress_mock": self.egress_mode == "mock",
            "egress_shadow": self.egress_mode == "shadow",
            "shadow_quality_enabled":
                self.shadow_quality_sink is not None,
            "shadow_quality_appended": (
                self.shadow_quality_sink.appended
                if self.shadow_quality_sink is not None else 0),
            "shadow_quality_failures": (
                self.shadow_quality_sink.failures
                + self.adapter.shadow_quality_failures
                if self.shadow_quality_sink is not None else 0),
            "shadow_sink_records_total": (
                len(self._shadow_sink.records)
                if self._shadow_sink is not None else 0),
            "shadow_sink_snapshot_error": bool(
                self._shadow_sink is not None
                and self._shadow_sink.snapshot_error),
            "voice_enabled": self.voice_enabled,
            "voice_transcribed": self._voice_counts["transcribed"],
            "voice_quarantined": self._voice_counts["quarantined"],
            "consent_granted": self.consent_flow.stats()["counts"][
                "granted"] if self.consent_flow is not None else 0,
            "consent_revoked": self.consent_flow.stats()["counts"][
                "revoked"] if self.consent_flow is not None else 0,
            "pinned_queued": len(self._pinned_queue),
            "pinned_confirmed": self._pinned_counts["confirmed"],
            "pinned_presented": self._pinned_counts["presented"],
            "notes_enabled": self.notes_enabled,
            "notes_delivered": self._notes_counts["delivered"],
            "notes_rejected": self._notes_counts["rejected"],
            # REST polling（暫定実装）。件数・状態のスカラーだけを
            # heartbeatへ載せ、チャンネルID・本文は含めない。
            **self._rest_polling_metrics(),
            **self._rest_egress_metrics(),
            # メンション通知方針（既定全抑制=False）。
            "egress_mention_everyone": self.mention_policy.everyone,
            "egress_mention_roles": self.mention_policy.roles,
            "egress_mention_users": self.mention_policy.users,
            "egress_mention_replied_user":
                self.mention_policy.replied_user,
            # 資源計測（cpu_percent/rss_mb、スカラー値のみ）。
            # 計測失敗時は欄自体が無い＝欠落。0では埋めない。
            **self._resources.sample(),
        }

    def _rest_polling_metrics(self) -> dict:
        if self.rest_poller is None:
            return {"rest_polling_enabled": False}
        status = self.rest_poller.status()
        channels = status["channels"]
        delays = [c["detection_delay"]["max_seconds"]
                  for c in channels
                  if c["detection_delay"]["max_seconds"] is not None]
        return {
            "rest_polling_enabled": True,
            "rest_polling_emitted_total": sum(
                c["emitted_total"] for c in channels),
            "rest_polling_stale_dropped_total": sum(
                c["stale_dropped_total"] for c in channels),
            "rest_polling_permission_missing_channels": len(
                status["permission_missing_channels"]),
            "rest_polling_rate_limited": status["rate_limited"],
            "rest_polling_auth_failed": status["auth_failed"],
            "rest_polling_error_channels": len(
                status["error_channels"]),
            "rest_polling_fetch_unavailable_channels": len(
                status["fetch_unavailable_channels"]),
            "rest_polling_max_consecutive_errors": max(
                [c["consecutive_errors"] for c in channels]
                + [status["self_fetch_backoff"]
                   ["consecutive_errors"]]),
            "rest_polling_max_detection_delay_seconds":
                max(delays) if delays else None,
        }

    def _rest_egress_metrics(self) -> dict:
        """REST送信egressのスカラーだけをheartbeatへ載せる。"""
        if self.rest_egress is None:
            return {"rest_egress_enabled": False,
                    "rest_egress_auto_resend_rate_limited_dead_letter":
                        False}
        status = self.rest_egress.status()
        return {
            "rest_egress_enabled": True,
            "rest_egress_sent_total": status["sent_total"],
            "rest_egress_failed_total": status["failed_total"],
            "rest_egress_blocked_total": status["blocked_total"],
            "rest_egress_rate_limited": status["rate_limited"],
            "rest_egress_auth_failed": status["auth_failed"],
            "rest_egress_permission_missing_channels": len(
                status["permission_missing_channels"]),
            "rest_egress_auto_resend_rate_limited_dead_letter":
                self.auto_resend_rate_limited_dead_letter,
            "rest_egress_auto_resend_total":
                self.dead_letter_ops.auto_resend_status()["total"],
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
            # shadowではmock sinkは無く、永続化sinkの総数を出す
            # （再起動を跨いでも単調。従来の件数表示互換）。
            "mock_sent": (self._mock_sink.sent if self._mock_sink
                          else len(self._shadow_sink.records)
                          if self._shadow_sink is not None else 0),
            "egress_shadow": self.egress_mode == "shadow",
            "shadow_sink": {
                **(self._live_adapter.shadow_sink_status()
                   if self._live_adapter is not None
                   else {"enabled": False}),
                "snapshot_path": self.shadow_sink_snapshot_path},
            # メンション通知方針（既定全抑制。Gateway・REST両経路
            # 共通で、実効transportも併記する）。
            "mention_policy": {
                **self.mention_policy.status(),
                "transport": self.rest_egress_decision["transport"]},
            "discord_guild_id": self.egress_settings["guild_id"],
            "discord_application_id":
                self.egress_settings["application_id"],
            "worker": self.worker.stats(),
            "pipeline": self.pipeline.stats(),
            "voice": self.voice_status(),
            "consent_flow": self.consent_flow.stats()
            if self.consent_flow is not None else {},
            "decision_ledger_failures":
                self.decision_ledger_failures,
            "edge_escalation": self.escalation_reporter.status(),
            # manual_required通知保留（第319波）。heldは未送出
            # 保留件数であり、送出済みと偽らない。
            "manual_notification": {
                **manual_notify.status(self._manual_notify_path),
                "flushed_total": self._manual_notify_flushed,
                "flush_failures":
                    self._manual_notify_flush_failures},
            # dead letter滞留要約（種別・件数・最古時刻・理由
            # コードのみ。本文・宛先・対象キーは含めない）。
            "dead_letter": self.dead_letter_ops.summary(time.time()),
            # 整理監査の要約（件数・直近hash・verify結果のみ。
            # 監査本文・運用者名は含めない。第275波）。
            "dead_letter_audit": self.dead_letter_ops.audit_summary(),
            "shadow_decision_report_failures": (
                self.adapter.shadow_decision_report_failures
                + (self.periodic_generator
                   .shadow_decision_report_failures
                   if self.periodic_generator is not None else 0)),
            "shadow_quality": (
                {**self.shadow_quality_sink.status(),
                 "failures": (
                     self.shadow_quality_sink.failures
                     + self.adapter.shadow_quality_failures
                     + (self.periodic_generator.shadow_quality_failures
                        if self.periodic_generator is not None
                        else 0))}
                if self.shadow_quality_sink is not None
                else {"enabled": False}),
            "pinned": {**self._pinned_counts,
                       "queue": len(self._pinned_queue),
                       # 照合報告ackの預け入れ失敗（確定は止めない）。
                       "probe_match_report_failures":
                           self.pinned_lane.probe_match_report_failures},
            "notes": self.notes_status(),
            # REST polling取り込み（暫定実装・判断10未承認）。
            # 権限不足チャンネル・検知遅れ集計・429停止状態を
            # 本文なしで可視化する。
            "rest_polling": self.rest_polling_status(),
            "customer_status": {
                "enabled": self.status_settings["enabled"],
                "host": self.status_settings["host"],
                "port": self._status_server.port
                if self._status_server is not None
                else self.status_settings["port"],
                "url": self._status_server.url
                if self._status_server is not None else "",
            },
        }

    # -- VC経路 ---------------------------------------------------------
    def _build_transcriber(self):
        if self._injected_transcriber is not None:
            return self._injected_transcriber
        vad_model = self.voice_settings["_vad_model"]
        whisper_model = self.voice_settings["_whisper_model"]
        if not vad_model or not whisper_model:
            return None  # モデル未配置: VC拝聴は無効（合格扱いにしない）
        return LocalTranscriber(SileroVadOnnxBackend(vad_model),
                                FasterWhisperBackend(whisper_model))

    def voice_status(self) -> dict:
        return {
            "enabled": self.voice_enabled,
            "requested_enabled":
                self.voice_settings["requested_enabled"],
            "disabled_reason": self.voice_settings["disabled_reason"],
            "voice_channel_id": self.voice_settings["voice_channel_id"],
            "consent_role_id": self.voice_settings["consent_role_id"],
            "response_channel_id":
                self.voice_settings["response_channel_id"],
            "transcriber_present": self.transcriber is not None,
            "buffer_present": self.voice_buffer is not None,
            "counts": dict(self._voice_counts),
            "buffer": self.voice_buffer.stats()
            if self.voice_buffer is not None else {},
            "pipeline": self.voice_pipeline.stats()
            if self.voice_pipeline is not None else {},
        }

    def grant_voice_consent(self, user_id: str,
                            now: float | None = None) -> None:
        """同意をSQLへ記録する。ロール付与そのものはDiscord側の操作。"""
        at = time.time() if now is None else float(now)
        self.consent.grant(str(user_id), VOICE_CONSENT_SCOPE, at)
        self._log({"event": "edge.voice.consent_grant",
                   "user_id": str(user_id), "scope": VOICE_CONSENT_SCOPE,
                   "at": at})

    def revoke_voice_consent(self, user_id: str,
                             now: float | None = None) -> None:
        """撤回をSQLへ記録し、溜まっている音声も即座に消す。"""
        at = time.time() if now is None else float(now)
        self.consent.revoke(str(user_id), VOICE_CONSENT_SCOPE, at)
        dropped = self._drop_voice_and_release(str(user_id))
        self._log({"event": "edge.voice.consent_revoke",
                   "user_id": str(user_id), "scope": VOICE_CONSENT_SCOPE,
                   "buffer_dropped": bool(dropped), "at": at})


    def _invalidate_usage_cache(self) -> None:
        with self._usage_cache_lock:
            self._usage_cache = None

    def _drop_voice_and_release(self, user_id: str) -> bool:
        """同意撤回時: 溜まった音声を消し、進行中予約も解放する。

        過去の文字起こし本文も記憶内kind=voice_transcript分だけ
        消す（text分・kind不明の旧行は不変。旧行は削除請求と
        保持期間sweepでのみ消える）。同意導線（consent_flow）の
        drop_voice と revoke_voice_consent の両方がここを通る。
        解放が先に確定すれば、文字起こし完了側の精算は解放済みと
        して返り、結果は破棄される（撤回と完了の競合は先勝ち）。
        戻り値はバッファ消去の有無（同意導線の buffer_dropped）。
        """
        dropped = self.voice_buffer.drop_user(str(user_id)) \
            if self.voice_buffer is not None else False
        memory_voice_deleted = self.memory.delete_user_kind(
            str(user_id), MEMORY_KIND_VOICE_TRANSCRIPT)
        self._log({"event": "edge.voice.memory_voice_deleted",
                   "user_id": str(user_id),
                   "memory_voice_deleted": memory_voice_deleted})
        with self._transcription_inflight_lock:
            request_ids = [rid for rid, speaker in
                           self._transcription_inflight.items()
                           if speaker == str(user_id)]
        for request_id in request_ids:
            self._release_transcription_reservation(
                request_id, reason="consent_revoked",
                speaker_id=str(user_id))
        return bool(dropped)

    def _release_transcription_reservation(self, request_id: str, *,
                                           reason: str,
                                           speaker_id: str = "") -> bool:
        """予約解放をCoreへ要求し、結果を件数・ログへ残す。"""
        now = time.time()
        try:
            result = self.core_client.release_transcription(
                request_id=request_id, reason=reason)
        except Exception as exc:
            self._voice_counts["metering_failed"] += 1
            self._log({"event": "edge.voice.metering",
                       "segment_id": request_id,
                       "speaker_id": speaker_id,
                       "status": "release_failed",
                       "reason": reason,
                       "error": type(exc).__name__, "at": now})
            return False
        status = str(result.get("status", ""))
        if status == "released" and not result.get("duplicate"):
            self._voice_counts["metering_released"] += 1
        self._invalidate_usage_cache()
        self._log({"event": "edge.voice.metering",
                   "segment_id": request_id,
                   "speaker_id": speaker_id,
                   "status": "released" if status == "released"
                   else f"release_{status or 'unknown'}",
                   "reason": reason,
                   "duplicate": bool(result.get("duplicate")),
                   "reserved_minutes": round(float(result.get(
                       "reserved_transcribe_minutes", 0.0)), 6),
                   "remaining_minutes": round(float(result.get(
                       "remaining_transcribe_minutes", 0.0)), 6),
                   "at": now})
        return status == "released"

    def is_voice_consented(self, user_id: str) -> bool:
        return self.consent.is_consented(str(user_id), VOICE_CONSENT_SCOPE)

    def _member_info(self, user_id: str) -> tuple[frozenset[str], bool]:
        """ロールと18歳以上確認を読む。取れなければ確認なし（fail-closed）。

        モックegress時は、同意導線がモックへ要求したロール付与の写し
        （Discord側状態の模擬）を重ねる。実接続時は重ねない。
        """
        roles: frozenset[str] = frozenset()
        adult = False
        if self._injected_member_info is not None:
            injected_roles, injected_adult = \
                self._injected_member_info(str(user_id))
            roles, adult = frozenset(injected_roles), bool(injected_adult)
        else:
            adapter = self._live_adapter
            client = getattr(adapter, "client", None) \
                if adapter is not None else None
            guild_id = str(getattr(
                getattr(adapter, "config", None), "guild_id", "") or "") \
                if adapter is not None else ""
            if client is not None and guild_id:
                try:
                    guild = client.get_guild(int(guild_id))
                    member = guild.get_member(int(user_id)) \
                        if guild else None
                except (TypeError, ValueError):
                    member = None
                if member is not None:
                    roles = frozenset(
                        str(role.id) for role in
                        getattr(member, "roles", []) or [])
                    adult_role = self.voice_settings["adult_role_id"]
                    adult = bool(adult_role) and adult_role in roles
        if self._mock_role_egress is not None:
            mock_roles, mock_adult = self._mock_role_egress.member_state(
                str(user_id))
            roles = roles | mock_roles
            adult = adult or mock_adult
        return roles, adult

    def _member_info_for_event(self, event: dict,
                               user_id: str) -> tuple[frozenset[str], bool]:
        """同意導線用のメンバー情報。

        実接続では接続済みclientから読む。モックegress時のみ、合成
        イベントが持つ成人確認スナップショット（adult_confirmed /
        author_role_ids、ローカルmock inboxの信頼入力）を重ねる。
        実Discordイベントの正規化形にはこの字段は入らない。
        """
        roles, adult = self._member_info(user_id)
        if self.egress_mode == "mock" and \
                event.get("adult_confirmed") is True:
            adult = True
            snapshot = event.get("author_role_ids") or []
            if isinstance(snapshot, (list, tuple, set)):
                roles = roles | frozenset(str(r) for r in snapshot)
        return roles, adult

    # -- 同意導線 --------------------------------------------------------
    def handle_consent_event(self, event: dict,
                             now: float | None = None) -> dict:
        """同意案内チャンネルの明示操作を同意導線へ渡す。

        付与が記録された直後だけ初回案内を案内チャンネルへ配送する
        （第290波）。配送失敗で同意記録は巻き戻さず、結果とログへ
        可視化する。再配送イベント（duplicate）では案内を重ねない。
        """
        if self.consent_flow is None:
            return {"handled": False, "reason": "consent_flow_missing"}
        result = self.consent_flow.handle(event, now=now)
        if result.get("status") in ("granted", "granted_role_failed"):
            text = build_onboarding_text(
                result,
                grant_emoji=self.consent_settings["grant_emoji"],
                revoke_emoji=self.consent_settings["revoke_emoji"],
                revoke_command=self.consent_settings["revoke_command"])
            if text:
                at = time.time() if now is None else float(now)
                result["onboarding_delivery"] = self._send_notice(
                    channel_id=self.consent_settings["guide_channel_id"],
                    text=text, action="onboarding",
                    idempotency_key=(
                        "onboarding:"
                        + str(event.get("event_id", "") or "")),
                    at=at)
        return result

    def _send_notice(self, *, channel_id: str, text: str, action: str,
                     idempotency_key: str, at: float) -> dict:
        """定型通知をDiscord接続境界へ渡す（生成物ではない定型文）。

        kill switch中は配送しない。mockはモックsink、shadowは影武者
        sink（実投稿なし）、discordは実transport（REST送信有効時は
        同じREST transport）へ、メンション通知全抑制で渡す。
        """
        if self.guard.is_stopped():
            self._log({"event": "edge.notice.skipped",
                       "action": action, "reason": "kill_switch",
                       "channel_id": channel_id, "at": at})
            return {"status": "skipped", "reason": "kill_switch"}
        try:
            if self._mock_sink is not None:
                message_id = self._mock_sink.send_notice(
                    channel_id=channel_id, text=text, action=action,
                    idempotency_key=idempotency_key)
            elif self._notice_transport is not None:
                result = self._notice_transport.send_message(
                    DiscordSendRequest(
                        channel_id=channel_id, content=text,
                        nonce=idempotency_key,
                        mention_policy=self.mention_policy))
                message_id = str(
                    getattr(result, "message_id", "") or "")
            else:
                return {"status": "failed",
                        "reason": "notice_transport_missing"}
        except Exception as exc:
            reason = str(getattr(exc, "reason_code", "") or
                         type(exc).__name__)
            self._log({"event": "edge.notice.failed", "action": action,
                       "reason": reason, "channel_id": channel_id,
                       "at": at})
            return {"status": "failed", "reason": reason}
        self._log({"event": "edge.notice.delivered", "action": action,
                   "channel_id": channel_id,
                   "message_id": message_id,
                   "text_chars": len(text),
                   "text_sha256": hashlib.sha256(
                       text.encode("utf-8")).hexdigest(),
                   "at": at})
        return {"status": "delivered", "message_id": message_id}

    def _consent_guide_tick(self, now: float) -> dict:
        """同意案内文を案内チャンネルへ1回だけ配送する周期判定。

        宛先・文面が配送済みマーカーと一致すれば送信しない。未接続
        等の失敗はマーカーを残さず次周期（30秒）で再試行する。
        """
        if self.consent_flow is None or not self.consent_flow.enabled:
            return {"status": "disabled"}
        settings = self.consent_settings
        payload = build_consent_guide_payload(
            settings["guide_channel_id"],
            grant_custom_id=settings["grant_custom_id"],
            revoke_custom_id=settings["revoke_custom_id"],
            grant_emoji=settings["grant_emoji"],
            revoke_emoji=settings["revoke_emoji"],
            grant_command=settings["grant_command"],
            revoke_command=settings["revoke_command"])
        content_sha256 = hashlib.sha256(
            payload["content"].encode("utf-8")).hexdigest()
        if self._guide_notice_store.delivered(
                payload["channel_id"], content_sha256):
            self._guide_notice_counts["skipped"] += 1
            return {"status": "already_delivered"}
        delivery = self._send_notice(
            channel_id=payload["channel_id"], text=payload["content"],
            action="consent_guide",
            idempotency_key=(
                f"consent-guide:{payload['channel_id']}:"
                f"{content_sha256[:16]}"),
            at=float(now))
        if delivery["status"] == "delivered":
            self._guide_notice_store.record(
                payload["channel_id"], content_sha256,
                delivery.get("message_id", ""), float(now))
            self._guide_notice_counts["delivered"] += 1
        elif delivery["status"] == "failed":
            self._guide_notice_counts["failed"] += 1
        return delivery

    def _on_consent_event(self, event: dict) -> dict:
        return self.handle_consent_event(event)

    # -- 固定事実の確認質問レーン ---------------------------------------
    def _enqueue_pinned(self, event: dict) -> None:
        """人間発言を固定事実の機械判定キューへ積む（本文は保持しない
        形では判定できないため、キュー内だけに置き処理後に捨てる）。

        対象はテキストチャンネルと本人DMの人間発言だけ。第三者申告の
        確認質問は本人DMへ提示されるため、DMでの定型回答もここで
        受け付ける。同意案内チャンネル・bot・自分・文字起こし候補は
        対象外。再配送された同一event_idは二重に提案しない（直近
        4096件の写しで判定）。メンション先IDと返信先IDは主体特定と
        回答照合の機械判定に使うためキューへ一緒に渡す。
        """
        channel_id = str(event.get("channel_id", ""))
        author_id = str(event.get("author_id", ""))
        text = str(event.get("text", "") or "").strip()
        is_dm = bool(event.get("is_dm")) \
            or channel_id.startswith("dm:")
        if (channel_id not in self.text_channels and not is_dm) \
                or not author_id or not text or event.get("is_bot") \
                or str(event.get("kind", "")) == "voice_transcript":
            return
        if self._self_author_id and author_id == self._self_author_id:
            return
        if is_dm:
            # DMの実チャンネルIDではなく本人DM宛先へ正規化する。
            # 本人申告の確認質問も同じDMへ戻り、guardの宛先契約
            # （許可チャンネルか dm:<subject_id>）を通る。
            channel_id = f"dm:{author_id}"
        mention_ids = [str(m) for m in (event.get("mention_ids") or [])
                       if str(m)]
        reply_to = str(event.get("reply_to") or "") or None
        event_id = str(event.get("event_id", ""))
        with self._pinned_lock:
            if event_id and event_id in self._pinned_seen:
                return
            if len(self._pinned_queue) >= 100:
                self._pinned_counts["dropped"] += 1
                return
            if event_id:
                self._pinned_seen[event_id] = None
                while len(self._pinned_seen) > 4096:
                    self._pinned_seen.pop(next(iter(self._pinned_seen)))
            self._pinned_queue.append({
                "channel_id": channel_id, "author_id": author_id,
                "text": text, "mention_ids": mention_ids,
                "reply_to": reply_to})
            self._pinned_counts["queued"] += 1

    def _pinned_tick(self, now: float) -> dict:
        """キュー内の発言を機械判定し、期限の来た確認質問を提示する。"""
        with self._pinned_lock:
            batch = self._pinned_queue[:50]
            del self._pinned_queue[:len(batch)]
        handled = 0
        for item in batch:
            try:
                result = self.pinned_lane.handle_message(
                    item["channel_id"], item["author_id"],
                    item["text"], now,
                    reply_to=item.get("reply_to"),
                    mention_ids=item.get("mention_ids") or ())
            except Exception as exc:  # 1件の失敗で後続を止めない
                self._log({"event": "edge.pinned.error",
                           "error": type(exc).__name__, "at": now})
                continue
            handled += 1
            if result.get("decision") == "confirmed":
                self._pinned_counts["confirmed"] += 1
            if result.get("decision") != "reject":
                delivery = result.get("delivery") or {}
                self._log({
                    "event": "edge.pinned.result",
                    "decision": str(result.get("decision", "")),
                    "category": str(result.get("category") or ""),
                    "candidate_id": result.get("candidate_id"),
                    "reason": str(result.get("reason", "")),
                    "matched_by": str(result.get("matched_by", "")),
                    "delivery_outcome": str(
                        delivery.get("outcome", "")),
                    "at": now})
        presented = self.pinned_lane.tick(now)
        self._pinned_counts["handled"] += handled
        self._pinned_counts["presented"] += len(presented)
        return {"handled": handled, "presented": len(presented),
                "queue": len(self._pinned_queue)}

    def _route_event(self, event: dict,
                     now: float | None = None) -> str:
        """同意操作なら同意導線へ、それ以外は生成パイプラインへ。"""
        guide = self.consent_settings["guide_channel_id"]
        if guide and str(event.get("channel_id", "")) == guide:
            result = self.handle_consent_event(event, now=now)
            if result.get("handled"):
                return "consent"
        self._enqueue_pinned(event)
        if self._pipeline is not None:
            try:
                self._pipeline.submit(event, now=now)
            except Exception as exc:
                # 候補抽出（prepare）の失敗は候補抽出停止として
                # escalation報告し、Gateway受信ループへ例外を
                # 伝播させない。本文はログ・報告へ含めない。
                at = float(now if now is not None else time.time())
                self.escalation_reporter.observe(
                    "candidate_extraction_stopped", True,
                    "candidate_extraction_failed", at)
                self._log({
                    "event": "edge.candidate_extraction.failed",
                    "error": type(exc).__name__, "at": at})
                return "rejected"
            return "pipeline"
        return "dropped"

    # -- 顧客向け状態表示 --------------------------------------------------
    def customer_status(self, now: float | None = None) -> dict:
        """顧客向け状態（本文・秘密・内部原価なし）を組み立てる。

        使用量はCoreの /v1/usage から取得し5秒キャッシュする。
        取得失敗時は available=False で可視化し、0使用と偽らない。
        """
        at = time.time() if now is None else float(now)
        usage: dict | None = None
        usage_error = ""
        with self._usage_cache_lock:
            cached = self._usage_cache
        if cached is not None and at - cached[0] < 5.0:
            usage, usage_error = cached[1], cached[2]
        else:
            try:
                usage = self.core_client.fetch_customer_usage()
            except Exception as exc:  # 到達不可・認証失敗等は可視化
                usage, usage_error = None, type(exc).__name__
            with self._usage_cache_lock:
                self._usage_cache = (at, usage, usage_error)
        flow_stats = self.consent_flow.stats() \
            if self.consent_flow is not None else {}
        counts = flow_stats.get("counts") or {}
        consent_current = self.consent.summary()
        return build_customer_status_payload(
            tenant_id=self.tenant_id, at=at,
            operating={
                "started": self._started,
                "egress_mode": self.egress_mode,
                "egress_fallback_reason":
                    self.egress_settings["fallback_reason"],
                "core_health": self.core_client.health(),
                "voice_enabled": self.voice_enabled,
                "voice_disabled_reason":
                    self.voice_settings["disabled_reason"],
                "voice_transcribed": self._voice_counts["transcribed"],
                "voice_quarantined": self._voice_counts["quarantined"],
                "voice_metering_reserved":
                    self._voice_counts["metering_reserved"],
                "voice_metering_settled":
                    self._voice_counts["metering_settled"],
                "voice_metering_released":
                    self._voice_counts["metering_released"],
                "voice_metering_rejected":
                    self._voice_counts["metering_rejected"],
            },
            kill_switch_stopped=self.guard.is_stopped(),
            usage=usage, usage_error=usage_error,
            consent={
                "guide_enabled": bool(flow_stats.get("enabled")),
                "guide_disabled_reason":
                    flow_stats.get("disabled_reason", ""),
                "granted": counts.get("granted", 0),
                "revoked": counts.get("revoked", 0),
                "rejected_adult": counts.get("rejected_adult", 0),
                "current_granted":
                    consent_current["current_granted"],
                "current_revoked":
                    consent_current["current_revoked"],
            },
            heartbeat_edge=self.heartbeat_sender.status(),
            delivery={
                "adapter_pending": self.adapter.pending_count,
                "ack_pending": self.ack_outbox.pending_count(),
                "egress_pending": len(self.egress.pending_outbox()),
            })

    def submit_voice_pcm(self, user_id: str, pcm: bytes,
                         now: float | None = None) -> None:
        """VC受信sinkの接続点。pcmはDiscord形式48kHz stereo PCM16。

        実接続では ConsentVoiceBuffer へ付けたsinkだけがここへ
        流す。同意ロール・同意記録・成人確認が欠ける話者の音声は
        バッファへ入らずその場で捨てられる。
        """
        if self.voice_buffer is None:
            return
        self.voice_buffer.write_pcm(
            str(user_id), bytes(pcm),
            time.time() if now is None else float(now))

    def flush_voice(self, now: float | None = None) -> int:
        if self.voice_buffer is None:
            return 0
        return self.voice_buffer.flush_expired(
            time.time() if now is None else float(now))

    def _on_voice_segment(self, segment: VoiceSegment) -> None:
        now = time.time()
        try:
            converted = pcm16_stereo_48k_to_mono_16k(bytes(segment.audio))
        except ValueError:
            segment.wipe_audio()
            self._voice_counts["quarantined"] += 1
            self._log({"event": "edge.voice.quarantined",
                       "segment_id": segment.segment_id,
                       "speaker_id": segment.speaker_id,
                       "reason": "invalid_pcm", "at": now})
            return
        segment.wipe_audio()
        segment.audio = bytearray(converted)
        assert self.voice_pipeline is not None
        result = self.voice_pipeline.process(segment, now)
        if result.status != "accepted" or result.request is None:
            self._voice_counts["quarantined"] += 1
            self._log({"event": "edge.voice.quarantined",
                       "segment_id": segment.segment_id,
                       "speaker_id": segment.speaker_id,
                       "reason": result.reason, "at": now})
            return
        if self.transcriber is None:
            result.request.discard()
            self._voice_counts["quarantined"] += 1
            self._log({"event": "edge.voice.quarantined",
                       "segment_id": segment.segment_id,
                       "speaker_id": segment.speaker_id,
                       "reason": "transcriber_unavailable", "at": now})
            return
        # 開始前予約: 推定分数は音声長そのもの（発話分数の上限）。
        # 変換後PCMは16kHz mono PCM16で32000 bytes/秒。区間メタ
        # データのdurationと実バイト長の大きい方を取り、推定が
        # 実発話分を下回らないようにする。
        estimated_minutes = max(
            float(segment.duration_seconds),
            len(converted) / 32000.0) / 60.0
        try:
            reservation = self.core_client.reserve_transcription(
                request_id=segment.segment_id,
                estimated_minutes=estimated_minutes)
        except QuotaExceededError:
            # 上限超過は開始前に拒否する。文字起こしは実行しない。
            result.request.discard()
            self._voice_counts["quarantined"] += 1
            self._voice_counts["metering_rejected"] += 1
            self._invalidate_usage_cache()
            self._log({"event": "edge.voice.quarantined",
                       "segment_id": segment.segment_id,
                       "speaker_id": segment.speaker_id,
                       "reason": "transcription_quota_exceeded",
                       "at": now})
            self._log({"event": "edge.voice.metering",
                       "segment_id": segment.segment_id,
                       "speaker_id": segment.speaker_id,
                       "status": "rejected_quota",
                       "estimated_minutes": round(estimated_minutes, 6),
                       "at": now})
            return
        except Exception as exc:
            # Core到達不可・認証失敗等は上限を確認できないため
            # fail-closedで隔離・破棄する。音声を保持して延期は
            # しない（同意・保存の契約に反するため）。
            result.request.discard()
            self._voice_counts["quarantined"] += 1
            self._voice_counts["metering_failed"] += 1
            self._log({"event": "edge.voice.quarantined",
                       "segment_id": segment.segment_id,
                       "speaker_id": segment.speaker_id,
                       "reason":
                           "transcription_reservation_unavailable",
                       "at": now})
            self._log({"event": "edge.voice.metering",
                       "segment_id": segment.segment_id,
                       "speaker_id": segment.speaker_id,
                       "status": "reserve_failed",
                       "error": type(exc).__name__,
                       "estimated_minutes": round(estimated_minutes, 6),
                       "at": now})
            return
        if not reservation.get("accepted") or \
                reservation.get("status") != "reserved":
            # 精算済み／解放済みの再配送。二重文字起こし・二重計上
            # をせず破棄する。
            result.request.discard()
            self._voice_counts["quarantined"] += 1
            self._log({"event": "edge.voice.quarantined",
                       "segment_id": segment.segment_id,
                       "speaker_id": segment.speaker_id,
                       "reason": "transcription_already_"
                       + str(reservation.get("status", "unknown")),
                       "at": now})
            self._log({"event": "edge.voice.metering",
                       "segment_id": segment.segment_id,
                       "speaker_id": segment.speaker_id,
                       "status": "duplicate",
                       "reservation_status": str(
                           reservation.get("status", "")),
                       "estimated_minutes": round(estimated_minutes, 6),
                       "at": now})
            return
        self._voice_counts["metering_reserved"] += 1
        self._invalidate_usage_cache()
        self._log({"event": "edge.voice.metering",
                   "segment_id": segment.segment_id,
                   "speaker_id": segment.speaker_id,
                   "status": "reserved",
                   "estimated_minutes": round(estimated_minutes, 6),
                   "reserved_minutes": round(float(reservation.get(
                       "reserved_transcribe_minutes", 0.0)), 6),
                   "remaining_minutes": round(float(reservation.get(
                       "remaining_transcribe_minutes", 0.0)), 6),
                   "at": now})
        with self._transcription_inflight_lock:
            self._transcription_inflight[segment.segment_id] = \
                segment.speaker_id
        try:
            try:
                transcript = self.transcriber.transcribe_request(
                    result.request)
            except Exception as exc:
                # 失敗時は予約を解放し、計上しない。
                self._release_transcription_reservation(
                    segment.segment_id, reason="transcription_failed",
                    speaker_id=segment.speaker_id)
                self._voice_counts["quarantined"] += 1
                self._log({"event": "edge.voice.quarantined",
                           "segment_id": segment.segment_id,
                           "speaker_id": segment.speaker_id,
                           "reason": "transcription_failed",
                           "error": type(exc).__name__, "at": now})
                return
            # 処理中に撤回されていたら、精算も投入もせず破棄する。
            # 撤回側が先に予約解放していれば精算でも捕まるが、
            # 同意記録・同意ロール・成人ロール（成人確認）をここでも
            # 再照会する。成人ロールだけ外れた場合も対象外であり、
            # 文字起こし結果を記憶・ノートへ流さない。
            roles, adult = self._member_info(segment.speaker_id)
            consent_role = self.voice_settings["consent_role_id"]
            if not self.is_voice_consented(segment.speaker_id) or \
                    (consent_role and consent_role not in roles) or \
                    not adult:
                reason = (
                    "adult_role_removed_during_transcription"
                    if adult is False and consent_role in roles
                    and self.is_voice_consented(segment.speaker_id)
                    else "consent_revoked_during_transcription")
                self._release_transcription_reservation(
                    segment.segment_id, reason="consent_revoked",
                    speaker_id=segment.speaker_id)
                self._voice_counts["quarantined"] += 1
                self._log({"event": "edge.voice.quarantined",
                           "segment_id": segment.segment_id,
                           "speaker_id": segment.speaker_id,
                           "reason": reason,
                           "at": now})
                return
            # 完了時に実発話分数で精算する（差分返却・追加計上）。
            try:
                settled = self.core_client.settle_transcription(
                    request_id=transcript.request_id,
                    minutes=transcript.speech_minutes)
            except Exception as exc:
                # 精算できない結果は投入しない。予約を解放して
                # 上限残を圧迫し続けないようにする。
                self._release_transcription_reservation(
                    segment.segment_id, reason="settle_failed",
                    speaker_id=segment.speaker_id)
                self._voice_counts["quarantined"] += 1
                self._voice_counts["metering_failed"] += 1
                self._log({"event": "edge.voice.quarantined",
                           "segment_id": segment.segment_id,
                           "speaker_id": segment.speaker_id,
                           "reason": "transcription_settle_failed",
                           "error": type(exc).__name__, "at": now})
                return
            if not settled.get("accepted") or \
                    settled.get("status") != "settled":
                # 撤回・期限切れで解放が先に確定した。計上されて
                # いないため結果は破棄する。
                self._voice_counts["quarantined"] += 1
                self._log({"event": "edge.voice.quarantined",
                           "segment_id": segment.segment_id,
                           "speaker_id": segment.speaker_id,
                           "reason":
                               "transcription_reservation_released",
                           "at": now})
                self._log({"event": "edge.voice.metering",
                           "segment_id": segment.segment_id,
                           "speaker_id": segment.speaker_id,
                           "status": "settle_" + str(
                               settled.get("status", "unknown")),
                           "speech_minutes": round(
                               transcript.speech_minutes, 6),
                           "at": now})
                return
            self._voice_counts["transcribed"] += 1
            self._voice_counts["metering_settled"] += 1
            self._voice_counts["metering_reported"] += 1
            self._invalidate_usage_cache()
            # 本文はログへ出さない。文字数と発話秒数だけを残す。
            self._log({"event": "edge.voice.transcribed",
                       "segment_id": segment.segment_id,
                       "speaker_id": segment.speaker_id,
                       "text_chars": len(transcript.text),
                       "speech_seconds": transcript.speech_seconds,
                       "at": now})
            self._log({"event": "edge.voice.metering",
                       "segment_id": segment.segment_id,
                       "speaker_id": segment.speaker_id,
                       "status": "settled",
                       "estimated_minutes": round(estimated_minutes, 6),
                       "speech_minutes": round(
                           transcript.speech_minutes, 6),
                       "used_minutes": round(float(settled.get(
                           "transcribe_minutes", 0.0)), 6),
                       "reserved_minutes": round(float(settled.get(
                           "reserved_transcribe_minutes", 0.0)), 6),
                       "remaining_minutes": round(float(settled.get(
                           "remaining_transcribe_minutes", 0.0)), 6),
                       "at": now})
            if not transcript.text.strip():
                return
            event = {
                "event_id": transcript.request_id,
                "channel_id": self.voice_settings[
                    "response_channel_id"],
                "author_id": transcript.speaker_id,
                "text": transcript.text,
                "created_at": segment.started_at,
                "kind": "voice_transcript",
            }
            outcome = self.pipeline.submit(event, now=now)
            self._voice_counts["submitted"] += 1
            self._log({"event": "edge.voice.submitted",
                       "segment_id": segment.segment_id,
                       "outcome": outcome, "at": now})
        finally:
            with self._transcription_inflight_lock:
                self._transcription_inflight.pop(
                    segment.segment_id, None)

    def _record_decision_ledger(self, *, status: str, reason: str,
                                core_action: str, event_id: str,
                                event_at: float, detected_at: float,
                                ack_status: str | None) -> None:
        """最終判断をEdge台帳へ1行残す（メタデータのみ）。

        ignored（候補なし）と core_unavailable（pending再試行で
        最終判断が後から確定する）は書かない。at は判断の帰属日
        （event_at）とし、Core台帳の event_at 日集計と一致させる。
        書込み失敗で判断・配送は止めず、件数で可視化する。
        """
        if status in ("ignored", "core_unavailable"):
            return
        row = {
            "type": "decision",
            "at": float(event_at or detected_at),
            "decision": status, "reason": reason,
            "core_action": core_action, "event_id": event_id,
            "channel_id": "", "author_id": "",
            "event_at": float(event_at or 0.0),
            "detected_at": float(detected_at or 0.0),
            "ack_status": ack_status,
        }
        try:
            with self._decision_ledger_lock:
                with open(self.decision_ledger_path, "a",
                          encoding="utf-8") as fh:
                    fh.write(json.dumps(
                        row, ensure_ascii=False, sort_keys=True) + "\n")
        except Exception:
            self.decision_ledger_failures += 1

    def _on_result(self, event: dict, detected_at: float, result) -> None:
        self._record_decision_ledger(
            status=result.status, reason=result.reason,
            core_action=result.core_action,
            event_id=str(event.get("event_id", "")),
            event_at=float(event.get("created_at") or 0.0)
            or result.event_at,
            detected_at=float(detected_at),
            ack_status=result.ack.status if result.ack else None)
        self._log({
            "event": "edge.event.result",
            "event_id": str(event.get("event_id", "")),
            "status": result.status, "reason": result.reason,
            "core_action": result.core_action,
            "ack_status": result.ack.status if result.ack else "",
            "ack_ok": bool(result.ack.ok) if result.ack else False,
            "at": time.time()})

    def _on_pending_result(self, result, now: float) -> None:
        self._record_decision_ledger(
            status=result.status, reason=result.reason,
            core_action=result.core_action,
            event_id=result.event_id, event_at=result.event_at,
            detected_at=result.detected_at or float(now),
            ack_status=result.ack.status if result.ack else None)
        self._log({
            "event": "edge.event.result",
            "event_id": result.event_id,
            "status": result.status, "reason": result.reason,
            "core_action": result.core_action,
            "ack_status": result.ack.status if result.ack else "",
            "ack_ok": bool(result.ack.ok) if result.ack else False,
            "pending_retry": True,
            "at": float(now)})

    def _on_discord_event(self, event: dict) -> None:
        # REST polling有効時はテキスト取り込みをpolling側へ切替え、
        # Gateway on_messageとの二重取り込みを防ぐ。同意案内
        # チャンネルの明示操作だけはGateway経路に残す（ボタン・
        # リアクションはREST履歴に現れないため）。
        if self.rest_poller is not None:
            guide = self.consent_settings["guide_channel_id"]
            if not guide or str(event.get("channel_id", "")) != guide:
                self._gateway_ingest_suppressed += 1
                return
        self._route_event(event)

    def _auto_resend_rate_limited_dead_letter(
            self, now: float) -> dict:
        """429 dead letter自動再送1回分（PendingWorker周期から）。

        実効設定が真の時だけPendingWorkerへ注入される。共有
        ゲートの解除時刻・認証失敗状態をそのまま整理経路へ渡し、
        TTL・上限・間隔・監査の強制は整理経路が所有する。実送信
        は同じ周期の retry_pending が行う。
        """
        if self._rest_gate is None:
            return {"ok": False, "succeeded": 0,
                    "gate": "rest_egress_disabled"}
        result = self.dead_letter_ops.auto_resend_rate_limited(
            now,
            rate_limited_until=self._rest_gate.rate_limited_until,
            auth_failed=self._rest_gate.auth_failed)
        if result.get("succeeded"):
            self._log({
                "event": "edge.dead_letter.auto_resend",
                "action": "auto_resend",
                "reason_code": "rate_limit_cleared",
                "succeeded": result["succeeded"],
                "refused": len(result.get("refused") or []),
                "expired_skipped": result.get("expired_skipped", 0),
                "provisional": PROVISIONAL,
                "provisional_decision": PROVISIONAL_DECISION,
                "at": float(now)})
        return result

    def _rest_polling_tick(self, now: float) -> dict:
        """polling1周期。異常の状態遷移をescalation報告へ接続する。

        対象（第285・286波）: 429即停止
        （rest_polling_rate_limited、retry_after経過後の周期で
        解消）、401/@me403停止（rest_polling_auth_failed、再開は
        トークン差し替え後の再起動だけ）、検知遅れ上限超過と
        検知遅れ上限以上続く取得失敗（rest_polling_degraded、
        理由コードで区別し、上限超も取得失敗も無い取得周期で
        解消）、権限不足（既存permission_missing再利用で二重
        追跡しない）。5xx・通信失敗自体はチャンネル単位指数
        バックオフで吸収し、長引いた場合だけdegradedへ上げる。
        報告はkind・理由コード・時刻だけであり、チャンネルID・
        本文・件数はCoreへ渡さない（既存escalation契約のまま）。
        記録可否はCore側単一設定 core.shadow_probe.enabled
        （既定false）が決める。

        初回観測は遷移でなく現在状態を1回報告する（report_state）。
        認証失敗は再起動でしか解消せず、reporterのメモリ状態も
        再起動で消えるため、遷移だけではCore側の未解消が残る。
        未追跡の解消報告はCoreがduplicateとして捨てる。
        権限不足・検知遅れは実際に取得できた周期（status=ok）
        だけを観測し、429/認証停止中の未観測を解消として
        誤報告しない。検知遅れは取得を試みたチャンネルがある
        周期だけを観測する（全チャンネル再確認待ちの周期では
        遅れを測っていない）。ただし取得失敗が上限以上続く状態
        （fetch_unavailable）はバックオフ待ちで試行の無い周期
        でも時刻の経過だけで成立するため、その周期でも観測する。
        @me取得失敗の周期（status=error/backoff）も同じく、
        長引いた場合だけdegradedへ上げる。
        """
        if self.rest_poller is None:
            return {"status": "disabled"}
        summary = self.rest_poller.poll_once(now)
        status = self.rest_poller.status(now)
        reporter = self.escalation_reporter

        def report(kind: str, active: bool, reason: str) -> None:
            if kind in self._rest_polling_escalation_primed:
                reporter.observe(kind, active, reason, now)
            elif reporter.report_state(kind, active, reason, now):
                self._rest_polling_escalation_primed.add(kind)

        report("rest_polling_rate_limited",
               bool(status["rate_limited"]), "rate_limited")
        report("rest_polling_auth_failed",
               bool(status["auth_failed"]),
               status.get("auth_failed_reason") or "unauthorized")
        fetch_unavailable = bool(
            status["fetch_unavailable_channels"]
            or status["self_fetch_backoff"]["fetch_unavailable"])
        if summary.get("status") == "ok":
            # 権限不足は取得（403/404）とREST送信（403/404）の
            # どちらで踏んでも既存permission_missingで報告する。
            # 送信側の解消は同チャンネルへの送信成功で観測する。
            egress_missing = []
            if self.rest_egress is not None:
                egress_status = self.rest_egress.status(now)
                egress_missing = (
                    egress_status["permission_missing_channels"]
                    + egress_status["channel_not_found_channels"])
            report("permission_missing",
                   bool(status["permission_missing_channels"]
                        or egress_missing),
                   "permission_missing")
            over_limit = int(summary.get("over_limit") or 0) > 0
            if int(summary.get("polled_channels") or 0) > 0 \
                    or fetch_unavailable:
                report("rest_polling_degraded",
                       over_limit or fetch_unavailable,
                       "detection_delay_over_limit" if over_limit
                       else "fetch_unavailable")
        elif summary.get("status") in ("error", "backoff") and (
                fetch_unavailable
                or "rest_polling_degraded"
                not in self._rest_polling_escalation_primed):
            # @me取得失敗が長引いた場合の捕捉と、再起動直後の
            # 現在状態同期（未解消をCoreへ残さない）。
            report("rest_polling_degraded", fetch_unavailable,
                   "fetch_unavailable")
        return summary

    def rest_polling_status(self, now: float | None = None) -> dict:
        settings = self.rest_polling_settings
        status = {
            "enabled": self.rest_polling_enabled,
            "requested_enabled": settings["requested_enabled"],
            "disabled_reason": settings["disabled_reason"],
            "provisional": settings["provisional"],
            "provisional_decision": settings["provisional_decision"],
            "channels": settings["channels"],
            "interval_seconds": settings["interval_seconds"],
            "detection_delay_limit_seconds": settings[
                "detection_delay_limit_seconds"],
            "error_backoff_base_seconds": settings[
                "error_backoff_base_seconds"],
            "error_backoff_max_seconds": settings[
                "error_backoff_max_seconds"],
            "error_backoff_jitter_ratio": settings[
                "error_backoff_jitter_ratio"],
            "gateway_ingest_suppressed_total":
                self._gateway_ingest_suppressed,
            # 429 dead letter自動再送（第290波、既定無効）。要求と
            # 実効（REST送信有効時だけ）を分けて出し、自動再送の
            # 累計は監査集計から引く（本文・対象キーは含めない）。
            "auto_resend_rate_limited_dead_letter":
                self.auto_resend_rate_limited_dead_letter,
            "auto_resend_rate_limited_dead_letter_requested":
                self.rest_egress_decision[
                    "auto_resend_rate_limited_dead_letter_requested"],
            "auto_resend": self.dead_letter_ops.auto_resend_status(),
        }
        if self.rest_poller is not None:
            status.update(self.rest_poller.status(now))
        # REST送信egress（暫定実装）。401/403・429停止・送信件数を
        # 本文なしで可視化する。無効時は理由だけを出す。
        if self.rest_egress is not None:
            status["egress"] = {
                "enabled": True, "disabled_reason": "",
                **self.rest_egress.status(now)}
        else:
            status["egress"] = {
                "enabled": False,
                "disabled_reason":
                    self.rest_egress_decision["disabled_reason"],
                "transport": self.rest_egress_decision["transport"],
                "provisional": PROVISIONAL,
                "provisional_decision": PROVISIONAL_DECISION,
            }
        return status

    # -- 常駐タスク ------------------------------------------------------
    def _observe_edge_escalations(self, now: float) -> None:
        """周期観測でEdge側事象の状態遷移を報告する（第273波）。

        - edge_heartbeat_degraded: heartbeat送信の連続失敗3回以上
          で発生、成功（失敗数0）で解消。
        - candidate_extraction_stopped: pipeline起動後に
          ワーカーが止まっていれば発生、稼働で解消。
        - gateway_disconnected: discord接続時のみ。一度接続した
          後の切断・heartbeat途絶、または起動後180秒を過ぎても
          未接続なら発生、接続で解消。起動直後の未接続は
          障害として数えない。
        - permission_missing: discord接続中のみpreflightを実測し、
          不足で発生、充足で解消。未接続時はGateway切断側で
          数え、権限不足と二重に数えない。
        観測失敗でheartbeat周期は止めない。
        """
        reporter = self.escalation_reporter
        # manual_required通知保留の送出（第319波）。失敗しても
        # 保留に残り次周期で再試行する。常駐周期は止めない。
        try:
            flushed = manual_notify.flush_pending(
                self._manual_notify_path,
                self.ack_outbox.enqueue_edge_escalation, now)
            self._manual_notify_flushed += flushed["flushed"]
            if flushed["failed"]:
                self._manual_notify_flush_failures += 1
        except Exception:
            self._manual_notify_flush_failures += 1
        try:
            failures = self.heartbeat_sender.status()[
                "consecutive_failures"]
            if failures >= 3:
                reporter.observe("edge_heartbeat_degraded", True,
                                 "heartbeat_send_failed", now)
            elif failures == 0:
                reporter.observe("edge_heartbeat_degraded", False,
                                 "recovered", now)
            stats = self.pipeline.stats()
            if stats.get("ever_started"):
                reporter.observe(
                    "candidate_extraction_stopped",
                    not stats.get("running"),
                    "pipeline_worker_stopped", now)
            if self._live_adapter is not None:
                health = self._live_adapter.health.status(now)
                if health.get("connected"):
                    self._gateway_ever_connected = True
                    reporter.observe("gateway_disconnected", False,
                                     "recovered", now)
                    # REST polling有効時は権限不足の観測をpolling
                    # 周期が所有する（同じkindを二重に観測して
                    # 解消と発生が競合しないようにする）。
                    if self.rest_poller is None:
                        try:
                            preflight = self._live_adapter.preflight()
                        except Exception:
                            preflight = None
                        if preflight is not None:
                            reporter.observe(
                                "permission_missing",
                                not preflight.get("ok", False),
                                "permission_missing", now)
                elif self._gateway_ever_connected or (
                        self._started_at is not None
                        and now - self._started_at > 180.0):
                    reporter.observe(
                        "gateway_disconnected", True,
                        "gateway_heartbeat_stale"
                        if health.get("stale")
                        and health.get("ready_at") is not None
                        else "gateway_disconnected", now)
        except Exception:
            pass  # 観測・報告失敗で常駐周期を止めない

    def _heartbeat_tick(self, now: float) -> dict:
        if self._shadow_sink is not None:
            # 周期snapshot書出し。記録時の書出し失敗もここで
            # 再試行し、失敗は理由コードで可視化する（常駐は続ける
            # が、古いsnapshotは日次入口で不一致として落ちる）。
            try:
                self._shadow_sink.export_snapshot(now)
            except ShadowSinkPersistenceError as exc:
                self._log({
                    "event": "edge.shadow_sink.snapshot_error",
                    "reason_code": exc.reason_code, "at": now})
        self.heartbeat_sender.tick(now)
        self._observe_edge_escalations(now)
        payload = {
            "role": "edge", "tenant_id": self.tenant_id,
            "pid": os.getpid(), "at": now, "ok": True,
            "egress_mode": self.egress_mode,
            "kill_switch": self.guard.is_stopped(),
            "adapter_pending": self.adapter.pending_count,
            "ack_pending": self.ack_outbox.pending_count(),
            "shadow_sink_records_total": (
                len(self._shadow_sink.records)
                if self._shadow_sink is not None else 0),
            "shadow_sink_snapshot_error": (
                self._shadow_sink.snapshot_error
                if self._shadow_sink is not None else ""),
        }
        write_heartbeat(self._heartbeat_file, payload)
        return payload

    def _notes_consent_ok(self, channel_id: str, now: float) -> bool:
        """定期生成の同意判定（notesへ注入する接続点）。

        既存契約では同意記録の照会が要るのは音声文字起こし候補
        だけであり（adapter._consent_ok）、テキスト記憶からの
        要約・ノートは同意済みとして扱う。宛先チャンネルの許可は
        設定検証とguard.verifyの両方で閉じる。将来テキスト同意
        scopeが導入されたら、ここで同意記録を照会する。
        """
        return channel_id in self.text_channels

    def _notes_tick(self, now: float) -> dict:
        """定期生成を1周期回し、結果をメタデータだけで記録する。"""
        generator = self.periodic_generator
        if generator is None:
            return {"results": []}
        # kill switchファイルの反映を生成判定より先に行う
        # （1秒周期タスクの次回を待たずに停止を効かせる）。
        self._sync_kill_switch(now)
        results = generator.tick(now)
        self._notes_counts["ticks"] += 1
        payload = []
        for result in results:
            if result.status == "delivered":
                self._notes_counts["delivered"] += 1
            elif result.status.startswith("skipped"):
                self._notes_counts["skipped"] += 1
            else:
                self._notes_counts["rejected"] += 1
            payload.append({
                "kind": result.kind, "channel_id": result.channel_id,
                "status": result.status, "reason": result.reason,
                "request_id": result.request_id})
            if not result.status.startswith("skipped"):
                # 定期生成の判断もEdge台帳へ残し、Core台帳の
                # schedule起動条件集計と件数を一致させる。
                self._record_decision_ledger(
                    status=result.status, reason=result.reason,
                    core_action={
                        "delivered": "speak", "silence": "silence",
                        "defer": "defer",
                        "core_unavailable": "defer"}.get(
                            result.status, ""),
                    event_id=result.request_id, event_at=float(now),
                    detected_at=float(now), ack_status=None)
        self._log({"event": "edge.notes.tick", "results": payload,
                   "at": now})
        return {"results": payload}

    def notes_status(self, now: float | None = None) -> dict:
        at = time.time() if now is None else float(now)
        status = {
            "enabled": self.notes_enabled,
            "requested_enabled":
                self.notes_settings["requested_enabled"],
            "disabled_reason": self.notes_settings["disabled_reason"],
            "interval_seconds": self.notes_settings["interval_seconds"],
            "channels": {kind.value: channel_id
                         for kind, channel_id in
                         self.notes_settings["channels"].items()},
            "counts": dict(self._notes_counts),
        }
        if self.periodic_generator is not None:
            status.update(self.periodic_generator.status(at))
        return status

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
            return {"submitted": 0, "consent_handled": 0}
        size = path.stat().st_size
        if size < self._inbox_offset:  # 差し替えられたら先頭から
            self._inbox_offset = 0
        submitted = 0
        consent_handled = 0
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
                routed = self._route_event(event, now=now)
                if routed == "consent":
                    consent_handled += 1
                elif routed == "pipeline":
                    submitted += 1
        return {"submitted": submitted,
                "consent_handled": consent_handled}

    # -- 開始・停止 ------------------------------------------------------
    def start(self) -> None:
        if self._started:
            return
        if self.egress_mode == "shadow" and not HAS_DISCORD:
            raise RuntimeError(
                "discord.py is not installed; shadow mode needs "
                "Gateway ingress (install requirements.txt)")
        self._started = True
        if self.egress_mode == "shadow":
            self._log({
                "event": "edge.egress.shadow",
                "detail": "影武者: Gateway受信・生成・判断記録のみ。"
                          "Discordへの投稿・DM・ロール操作・VC接続は"
                          "構造的に行われない。",
                "discord_guild_id": self.egress_settings["guild_id"],
                "discord_application_id":
                    self.egress_settings["application_id"],
                "shadow_sink_records_total": (
                    len(self._shadow_sink.records)
                    if self._shadow_sink is not None else 0),
                "shadow_sink_snapshot_path":
                    self.shadow_sink_snapshot_path,
                "at": time.time()})
        self._started_at = time.time()
        if self.egress_settings["fallback_reason"]:
            self._log({
                "event": "edge.egress.fallback_mock",
                "reason": self.egress_settings["fallback_reason"],
                "detail": "Discordトークンが未設定のためモック送信で"
                          "起動する。Discordへの投稿は行われない。",
                "discord_token_env":
                    self.egress_settings["discord_token_env"],
                "at": time.time()})
        if self.voice_enabled:
            self._log({"event": "edge.voice.enabled",
                       "voice_channel_id":
                           self.voice_settings["voice_channel_id"],
                       "consent_role_id":
                           self.voice_settings["consent_role_id"],
                       "response_channel_id":
                           self.voice_settings["response_channel_id"],
                       "at": time.time()})
        else:
            self._log({
                "event": "edge.voice.disabled",
                "reason": self.voice_settings["disabled_reason"],
                "detail": "VC経路は無効化されている。VCへの接続・"
                          "音声受信は行われない。",
                "at": time.time()})
        if self.consent_flow is not None and self.consent_flow.enabled:
            self._log({"event": "edge.consent_guide.enabled",
                       "guide_channel_id":
                           self.consent_settings["guide_channel_id"],
                       "consent_role_id":
                           self.consent_settings["consent_role_id"],
                       "role_egress": "mock"
                       if self._mock_role_egress is not None
                       else "discord",
                       "at": time.time()})
        else:
            self._log({
                "event": "edge.consent_guide.disabled",
                "reason": self.consent_settings["disabled_reason"],
                "detail": "同意案内チャンネル未設定のため同意導線は"
                          "無効。明示操作からの同意記録は行われない。",
                "at": time.time()})
        if self.notes_enabled:
            self._log({
                "event": "edge.notes.enabled",
                "channels": {kind.value: channel_id
                             for kind, channel_id in
                             self.notes_settings["channels"].items()},
                "interval_seconds":
                    self.notes_settings["interval_seconds"],
                "at": time.time()})
        else:
            self._log({
                "event": "edge.notes.disabled",
                "reason": self.notes_settings["disabled_reason"],
                "detail": "要約・ノート定期生成は無効化されている。"
                          "定期生成・定期投稿は行われない。",
                "at": time.time()})
        if self.rest_polling_enabled:
            self._log({
                "event": "edge.rest_polling.enabled",
                "detail": "REST polling取り込みは暫定実装（判断10"
                          "未承認）。Gatewayテキスト取り込みは止め、"
                          "同意案内チャンネルの明示操作だけGateway"
                          "経路に残す。実送信モードでは単一egressの"
                          "送信もRESTへ切り替える。",
                "egress_transport":
                    self.rest_egress_decision["transport"],
                "rest_egress_enabled": self.rest_egress_enabled,
                "channels": self.rest_polling_settings["channels"],
                "interval_seconds":
                    self.rest_polling_settings["interval_seconds"],
                "detection_delay_limit_seconds":
                    self.rest_polling_settings[
                        "detection_delay_limit_seconds"],
                "provisional": PROVISIONAL,
                "provisional_decision": PROVISIONAL_DECISION,
                "at": time.time()})
        else:
            self._log({
                "event": "edge.rest_polling.disabled",
                "reason": self.rest_polling_settings[
                    "disabled_reason"],
                "detail": "REST polling取り込みは無効（既定）。"
                          "取り込みはGateway経路のまま。",
                "provisional": PROVISIONAL,
                "provisional_decision": PROVISIONAL_DECISION,
                "at": time.time()})
        if self.status_settings["enabled"]:
            self._status_server = CustomerStatusServer(
                self.customer_status,
                host=self.status_settings["host"],
                port=self.status_settings["port"])
            self._status_server.start()
            self._log({"event": "edge.status.listening",
                       "url": self._status_server.url,
                       "host": self._status_server.host,
                       "port": self._status_server.port,
                       "at": time.time()})
        else:
            self._log({"event": "edge.status.disabled",
                       "reason": "config_disabled",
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
            "voice_enabled": self.voice_enabled,
            "voice_disabled_reason":
                self.voice_settings["disabled_reason"],
            "consent_guide_enabled": bool(
                self.consent_flow and self.consent_flow.enabled),
            "consent_guide_disabled_reason":
                self.consent_settings["disabled_reason"],
            "mock_role_sink_path": self.mock_role_sink_path,
            "notes_enabled": self.notes_enabled,
            "notes_disabled_reason":
                self.notes_settings["disabled_reason"],
            "status_url": self._status_server.url
            if self._status_server is not None else "",
            "at": time.time()})

    async def _connect_voice_when_ready(self) -> None:
        """Gateway ready後にVCへ接続する（voice有効時のみ呼ばれる）。"""
        assert self._live_adapter is not None
        for _ in range(120):
            health = self._live_adapter.health.status(time.time())
            if health.get("connected"):
                break
            await asyncio.sleep(0.5)
        else:
            self._log({"event": "edge.voice.connect_skipped",
                       "reason": "gateway_not_ready", "at": time.time()})
            return
        try:
            await self._live_adapter.connect_voice()
        except Exception as exc:  # 接続失敗は可視化して常駐は続ける
            self._log({"event": "edge.voice.connect_error",
                       "error": type(exc).__name__, "at": time.time()})
            return
        self._log({"event": "edge.voice.connected",
                   "voice_channel_id":
                       self.voice_settings["voice_channel_id"],
                   "at": time.time()})

    def _run_discord(self) -> None:
        assert self._live_adapter is not None
        loop = asyncio.new_event_loop()
        self._discord_loop = loop
        asyncio.set_event_loop(loop)
        if self.voice_enabled:
            loop.create_task(self._connect_voice_when_ready())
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
        if self._status_server is not None:
            try:
                self._status_server.stop()
            except Exception:
                pass
            self._status_server = None
        if self.voice_buffer is not None:
            try:
                self.voice_buffer.flush_all()
            except Exception:
                pass
        worker_stopped = self.worker.stop(timeout=10.0)
        pipeline_stopped = self.pipeline.stop(timeout=10.0)
        status = self.status()
        status["worker_stopped"] = worker_stopped
        status["pipeline_stopped"] = pipeline_stopped
        closers = [self.extractor.close, self.memory.close,
                   self.consent.close, self.egress.close,
                   self.ack_outbox.close, self.dead_letter_store.close,
                   self.pinned_registry.close,
                   self.pinned_delivery.close_db]
        if self.consent_flow is not None:
            closers.append(self.consent_flow.close)
        closers.append(self._guide_notice_store.close)
        if self.periodic_generator is not None:
            closers.append(self.periodic_generator.close)
        if self.rest_poller is not None:
            closers.append(self.rest_poller.close)
        if self._rest_gate is not None:
            closers.append(self._rest_gate.close)
        if self._shadow_sink is not None:
            closers.append(self._shadow_sink.close)
        for closer in closers:
            try:
                closer()
            except Exception:
                pass
        self._log({"event": "edge.stopping", **{
            k: status[k] for k in (
                "egress_mode", "kill_switch", "adapter_pending",
                "ack_pending", "mock_sent", "worker_stopped",
                "pipeline_stopped")},
            "voice": self.voice_status(), "at": time.time()})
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
    parser.add_argument("--env-file", default="",
                        help="systemd EnvironmentFile形式のenvファイル。"
                             "手動--check用（常駐時はunitの"
                             "EnvironmentFileが読む）")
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
        if args.env_file:
            load_env_file(args.env_file)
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
