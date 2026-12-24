"""integration.shadow_round: 影武者（shadow）実働入口（レーンC第273波）。

既存の影武者は常駐 ``tools.run_service`` の ``edge.egress.mode=shadow``
だけであり、Core・顧客トークン・verify公開鍵が揃わないと起動できず、
検証サーバーで「投稿せず生成だけ記録する1周」を回す bounded な入口が
無かった。本モジュールは既存部品（CandidateExtractor / Guard /
ShadowSinkTransport / shadow_quality分類器）を束ね、次の1周を閉じる:

    候補抽出 → 沈黙/返信判定 → 生成 → shadow sink記録 → 台帳記録

- 生成は mock が既定（決定的・外部呼出なし・利用者本文を写さない）。
  ``edge.shadow.generator = "groq"`` はキー env 参照
  （``edge.shadow.groq_api_key = "env:NAME"``）だけを受け付け、組み込み
  callable が呼出時に env からキーを読んで Groq API を直接呼ぶ
  （レーンC第274波で実配線）。既存評価枠／コネクタ経路の callable 注入
  も併用でき、その場合は env キーが無くてもよい（キーは注入側が保持し
  本モジュールは値を見ない）。どちらも無い／失敗時は生成段で
  fail-closed に defer へ倒し、mock生成文を Groq生成と偽らない。
  HTTP 429 等の生成失敗はラッチし、以後の宛先ありイベントは再呼出
  せず defer する。キー実値は結果・台帳・ログへ出さない。
- 台帳は生成証拠を区別する: ``generation_evidence`` は
  mock / groq / groq_failed / none、``groq_quality_evidence`` は
  Groq生成で would_post になった記録だけ true。Groq記録には
  key_source（``env:<名前>`` または ``injected``）・model・
  prompt/completion/total トークン・遅延・原価見積・HTTP status を
  メタデータとして残す（本文・生成文は従来どおり残さない）。
- 判定は機械規則: 宛先あり（mention/reply）だけ生成して would_post、
  通常発言は沈黙（no_reason_to_speak）。guard（kill switch・頻度・
  連続・許可チャンネル）は生成前に効き、止められた判断は rejected。
- 送信先は ShadowSinkTransport だけ。DiscordLiveAdapter も
  shadow_mode=True で組み立てるため、実transport・ロール付与・DM・
  VC接続の経路自体が存在しない（二重の構造担保）。VCは影武者では
  無効であり、成人ロール未設定でも text 影武者は開始できる
  （VC拝聴の開始条件は live-round / 常駐経路の adult_role 必須化が
  別途所有する）。
- 台帳（state_dir/shadow-ledger.jsonl）はメタデータだけを持つ。
  本文・生成文・トークン・キー実値は書かない（生成文は文字数と
  sha256だけ）。品質verdictは既存 VerdictSinkWriter へ最終判断ごとに
  1件残す。

7日影武者の機械化:
- 開始: Botトークン格納後 ``shadow-round --config edge.toml
  --confirm-shadow`` の1コマンド。セッション確認（application_id
  ピン留め）→ Gateway受信（送信なし）→ 既定7日で自動停止。
  二重開始は state ファイルで拒否する。
- 停止: 期間満了 / KILL_SWITCH ファイル作成 / SIGTERM・SIGINT。
  停止理由と時刻を state と台帳へ残す。
- 日次集計: ``shadow-report --config edge.toml --day N`` が台帳から
  運用日（開始時刻起点24時間）分を集計し、日次報告記録を台帳へ
  残す（同じ日の再実行は冪等）。
- 判定基準: ``shadow-gate --config edge.toml`` が7日満了・日次報告
  7/7・判断1件以上・安全違反0・暴走窓0（10分窓6件以上／60分窓
  20件以上、Core ops.shadow と同閾値）・最大検知遅れ600秒以内を
  機械判定する。未満了は合格にしない。

終了コード: 0=合格/完了、2=設定・トークン・確認不足（無接続）、
3=セッション/Gateway不合格または判定FAIL。
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Mapping

from edge.candidate import CandidateExtractor
from edge.contracts import Candidate
from edge.discord_adapter import DiscordSendRequest
from edge.discord_live import (HAS_DISCORD, DiscordLiveAdapter,
                               DiscordLiveConfig, ShadowSinkTransport,
                               check_bot_session)
from edge.groq_client import (DEFAULT_GROQ_MODEL, GenerationResult,
                              GroqGenerateError, groq_cost_usd_estimate,
                              groq_prompt)
from edge.groq_client import (
    make_env_groq_generate as _make_env_groq_generate)
from edge.guard import Guard
from edge.shadow_quality import DecisionSignals, VerdictSinkWriter

from .live_preflight import (classify_gateway_error,
                             privileged_intents_required)
from .verification_runner import JsonlSink, VerificationConfig

DAY = 86400.0
SHADOW_DAYS = 7
# Core ops.shadow と同閾値（判定の正本を二重に発明しない）。
MAX_DETECTION_DELAY_SECONDS = 600.0
RUNAWAY_WINDOW_SECONDS = 600.0
RUNAWAY_MAX_WOULD_POST = 5
RUNAWAY_SUSTAINED_WINDOW_SECONDS = 3600.0
RUNAWAY_SUSTAINED_MAX_WOULD_POST = 19

LEDGER_FILENAME = "shadow-ledger.jsonl"
STATE_FILENAME = "shadow-state.json"
VERDICT_FILENAME = "shadow-quality-verdicts.jsonl"
SNAPSHOT_FILENAME = "shadow-sink-snapshot.json"
KILL_SWITCH_FILENAME = "KILL_SWITCH"
STATE_SCHEMA = "shadow-round-state/1"
GENERATORS = ("mock", "groq")
ADDRESSED_KINDS = ("mention", "reply")
FINAL_DECISIONS = ("would_post", "silence", "defer", "rejected")
_SNOWFLAKE = re.compile(r"^[0-9]{17,20}$")


class ShadowRefuse(Exception):
    """生成・開始の fail-closed 拒否。理由コードと安全なメタデータを持つ。

    metadata には model / key_source / http_status / latency 等だけを
    入れる。キー実値・本文・生成文は入れない。
    """

    def __init__(self, reason_code: str,
                 metadata: dict | None = None):
        self.reason_code = reason_code
        self.metadata = dict(metadata or {})
        super().__init__(reason_code)


def _is_snowflake(value: object) -> bool:
    text = str(value or "")
    return bool(_SNOWFLAKE.match(text)) and int(text) > 0


def _env_name(ref: object, default: str = "") -> str:
    text = str(ref or "")
    return text[4:].strip() if text.startswith("env:") \
        and text[4:].strip() else default


@dataclass(frozen=True)
class ShadowSettings:
    """edge.shadow / edge.egress から読む影武者設定（秘密実値なし）。"""

    egress_mode: str = ""
    generator: str = "mock"
    groq_key_env: str = "GROQ_API_KEY"
    groq_key_ref_ok: bool = True
    groq_model: str = ""

    @classmethod
    def from_config_dict(cls, config: dict) -> "ShadowSettings":
        edge = config.get("edge") or {}
        egress = edge.get("egress") or {}
        shadow = edge.get("shadow") or {}
        key_ref = str(shadow.get("groq_api_key") or "")
        return cls(
            egress_mode=str(egress.get("mode", "")).strip().lower(),
            generator=str(shadow.get("generator", "mock")
                          ).strip().lower() or "mock",
            groq_key_env=_env_name(key_ref, "GROQ_API_KEY"),
            groq_key_ref_ok=not key_ref or bool(_env_name(key_ref)),
            groq_model=str(shadow.get("groq_model") or ""),
        )


def shadow_offline_preflight(
        config: dict, environ: Mapping[str, str] | None = None,
        *, has_discord: bool = HAS_DISCORD,
        groq_injected: bool = False) -> dict:
    """影武者開始前の無接続判定。秘密の実値は結果へ含めない。

    live-round の ready_for_live とは別判定: 影武者は投稿・VC接続を
    しないため、成人ロール・verify公開鍵・Core接続・顧客トークンを
    開始条件にしない（不足は warning で明示する）。
    """
    env = os.environ if environ is None else environ
    edge = config.get("edge") or {}
    discord_cfg = edge.get("discord") or {}
    polling_cfg = edge.get("rest_polling") or {}
    guide_cfg = edge.get("consent_guide") or {}
    settings = ShadowSettings.from_config_dict(config)
    try:
        vconfig = VerificationConfig.from_config_dict(config, env)
        config_error = ""
    except Exception as exc:
        vconfig = None
        config_error = type(exc).__name__
    text_ids = list(vconfig.text_channel_ids) if vconfig else []
    guide_id = str(guide_cfg.get("channel_id") or "")
    token_env = _env_name(discord_cfg.get("discord_token"))
    token_present = bool(token_env and env.get(token_env, "").strip())
    groq_key_present = bool(
        env.get(settings.groq_key_env, "").strip())
    checks = {
        "config_loadable": vconfig is not None,
        "guild_id_snowflake": _is_snowflake(
            vconfig.guild_id if vconfig else ""),
        "text_channels_snowflake": bool(text_ids) and all(
            _is_snowflake(c) for c in text_ids),
        "application_id_snowflake": _is_snowflake(
            vconfig.application_id if vconfig else ""),
        "consent_guide_separate_from_text": not guide_id
        or guide_id not in text_ids,
        "discord_token_env_ref": bool(token_env),
        "rest_polling_disabled": not bool(polling_cfg.get("enabled")),
        # 影武者入口は mode=shadow の設定でだけ開く。discord/mock
        # 設定のまま影武者を名乗って受信を始めない。
        "egress_mode_shadow": settings.egress_mode == "shadow",
        "generator_known": settings.generator in GENERATORS,
        "groq_key_env_ref": settings.groq_key_ref_ok,
        # Groq選択時は env キーか、注入callable（コネクタ/評価枠が
        # キーを保持する経路）のどちらかが要る。どちらも無ければ
        # 生成できない設定として structural に弾く。
        "groq_key_present_if_selected": settings.generator != "groq"
        or groq_key_present or groq_injected,
    }
    warnings = []
    if vconfig is not None and not vconfig.adult_role_id:
        warnings.append(
            "adult_role_missing: VCは影武者で無効のため開始は妨げない"
            "（VC拝聴はlive-round/常駐側でadult_role必須のまま）")
    if settings.generator == "groq" and groq_injected \
            and not groq_key_present:
        warnings.append(
            "groq_via_injected_callable: envキーは無く、注入callable"
            "（コネクタ/評価枠）経由で生成する。台帳 key_source=injected")
    intents_required = privileged_intents_required()
    if intents_required:
        # live-roundと同じくPortal有効化は無接続では未確認。
        # 未有効ならGateway接続時に安全停止し理由コードを残す。
        warnings.append(
            "privileged_intents_unconfirmed: Developer Portalで "
            + "/".join(intents_required)
            + " intentの有効化は無接続では未確認"
            "（未有効だとGateway接続時に弾かれ安全停止する）")
    structural_ok = all(checks.values())
    blockers = [f"check_failed:{name}"
                for name, ok in checks.items() if not ok]
    if not token_present:
        blockers.append("discord_token_missing")
    if not has_discord:
        blockers.append("discord_py_missing")
    return {
        "ok": bool(structural_ok and token_present and has_discord),
        "structural_ok": structural_ok,
        "ready_for_shadow": bool(structural_ok and token_present
                                 and has_discord),
        "blockers": blockers,
        "privileged_intents_required": intents_required,
        "privileged_intents_status":
            "unconfirmed_until_gateway_connect"
            if intents_required else "not_required",
        "checks": checks,
        "config_error": config_error,
        "warnings": warnings,
        "guild_id": (vconfig.guild_id or None) if vconfig else None,
        "text_channel_ids": text_ids,
        "application_id": (vconfig.application_id or None)
        if vconfig else None,
        "adult_role_configured": bool(
            vconfig and vconfig.adult_role_id),
        "egress_mode": settings.egress_mode or None,
        "generator": settings.generator,
        "groq_key_env": settings.groq_key_env
        if settings.generator == "groq" else None,
        "groq_key_present": groq_key_present
        if settings.generator == "groq" else None,
        "groq_key_source": (
            f"env:{settings.groq_key_env}" if groq_key_present
            else "injected" if groq_injected else None)
        if settings.generator == "groq" else None,
        "groq_model": (settings.groq_model or DEFAULT_GROQ_MODEL)
        if settings.generator == "groq" else None,
        "discord_token_env": token_env or None,
        "discord_token_present": token_present,
        "discord_py_installed": bool(has_discord),
        "voice_enabled": False,
        "stages": ["candidate_extract", "silence_reply_decision",
                   "generate", "shadow_sink_record", "ledger_record"],
    }


_groq_prompt = groq_prompt


def make_env_groq_generate(settings: ShadowSettings,
                           environ: Mapping[str, str] | None = None,
                           *, opener=None, timeout_s: float = 60.0,
                           clock: Callable[[], float] = time.monotonic):
    """ShadowSettings から envキー直結callableを作る薄い配線。

    HTTP実体は edge.groq_client（単一境界）に置き、ここでは
    GroqGenerateError を ShadowRefuse へ変換するだけ。
    """
    inner = _make_env_groq_generate(
        key_env=settings.groq_key_env, model=settings.groq_model,
        environ=environ, opener=opener, timeout_s=timeout_s,
        clock=clock)

    def generate(candidate: Candidate) -> GenerationResult:
        try:
            return inner(candidate)
        except GroqGenerateError as exc:
            raise ShadowRefuse(
                exc.reason_code, exc.metadata) from None

    return generate


def mock_generate(candidate: Candidate) -> str:
    """決定的mock生成。利用者本文を写さず、外部呼出もしない。"""
    digest = hashlib.sha256(
        candidate.event_id.encode("utf-8")).hexdigest()[:8]
    return (f"（影武者mock生成 {digest}）"
            f"{candidate.kind}への返信案。投稿はされていない。")


@dataclass
class ShadowPipeline:
    """候補抽出→判定→生成→sink→台帳の1周。投稿能力を持たない。"""

    vconfig: VerificationConfig
    settings: ShadowSettings = field(default_factory=ShadowSettings)
    environ: Mapping[str, str] | None = None
    # Groq実呼出: 注入callable（コネクタ/評価枠）があればそれを、
    # 無ければ env キー直結の組み込みcallableを使う。どちらも
    # 使えなければ fail-closed に defer する。
    groq_generate: Callable | None = None
    now_fn: Callable[[], float] = time.time
    self_author_id: str = ""

    _state_dir: Path = field(init=False, repr=False)
    _ledger: JsonlSink = field(init=False, repr=False)
    _extractor: CandidateExtractor = field(init=False, repr=False)
    _guard: Guard = field(init=False, repr=False)
    _sink: ShadowSinkTransport = field(init=False, repr=False)
    _verdicts: VerdictSinkWriter = field(init=False, repr=False)
    _counts: dict = field(init=False, default_factory=dict, repr=False)
    # 生成失敗ラッチ: 429等で一度倒れたら以後の宛先ありイベントは
    # 再呼出せず defer する（429即停止・連打防止）。
    _generation_latch: str = field(
        init=False, default="", repr=False)
    _env_groq_generate: Callable | None = field(
        init=False, default=None, repr=False)
    _lock: threading.Lock = field(
        init=False, default_factory=threading.Lock, repr=False)

    def __post_init__(self) -> None:
        self._state_dir = Path(self.vconfig.state_dir).expanduser()
        self._state_dir.mkdir(parents=True, exist_ok=True)
        self._ledger = JsonlSink(self._state_dir / LEDGER_FILENAME)
        self._extractor = CandidateExtractor(
            set(self.vconfig.text_channel_ids),
            self_author_id=self.self_author_id
            or self.vconfig.application_id,
            db_path=self.vconfig.db_path)
        self._guard = Guard(set(self.vconfig.text_channel_ids))
        self._sink = ShadowSinkTransport(
            db_path=self.vconfig.db_path,
            snapshot_path=str(self._state_dir / SNAPSHOT_FILENAME),
            clock=self.now_fn)
        self._verdicts = VerdictSinkWriter(
            self._state_dir / VERDICT_FILENAME)
        self._counts = {name: 0 for name in
                        (*FINAL_DECISIONS, "ignored")}

    @property
    def ledger_path(self) -> Path:
        return self._ledger.path

    @property
    def kill_switch_path(self) -> Path:
        return self._state_dir / KILL_SWITCH_FILENAME

    def sink_status(self) -> dict:
        return self._sink.status()

    def counts(self) -> dict:
        with self._lock:
            return dict(self._counts)

    def close(self) -> None:
        self._extractor.close()
        self._sink.close()

    def _generate(self, candidate: Candidate) -> GenerationResult:
        if self.settings.generator == "mock":
            return GenerationResult(
                text=mock_generate(candidate), evidence="mock",
                key_source="mock")
        if self.settings.generator != "groq":
            raise ShadowRefuse("llm_unavailable")
        if self._generation_latch:
            raise ShadowRefuse(self._generation_latch, {
                "generation_evidence": "groq_failed",
                "generation_model": (self.settings.groq_model
                                     or DEFAULT_GROQ_MODEL),
                "generation_key_source": (
                    "injected" if self.groq_generate is not None
                    else f"env:{self.settings.groq_key_env}"),
                "generation_error": "latched_after_failure",
                "generation_attempts": 0})
        try:
            if self.groq_generate is not None:
                raw = self.groq_generate(candidate)
                if isinstance(raw, GenerationResult):
                    return raw
                # 旧来の str 戻り注入: usage等は不明として null で残し、
                # env経路の証拠とは key_source で区別する。
                return GenerationResult(
                    text=str(raw), evidence="groq",
                    model=self.settings.groq_model or None,
                    key_source="injected")
            if self._env_groq_generate is None:
                self._env_groq_generate = make_env_groq_generate(
                    self.settings, self.environ)
            return self._env_groq_generate(candidate)
        except ShadowRefuse as exc:
            self._generation_latch = exc.reason_code
            raise
        except Exception as exc:
            # 注入callableの想定外例外も fail-closed + ラッチ。
            self._generation_latch = "llm_unavailable"
            raise ShadowRefuse("llm_unavailable", {
                "generation_evidence": "groq_failed",
                "generation_model": (self.settings.groq_model
                                     or DEFAULT_GROQ_MODEL),
                "generation_key_source": (
                    "injected" if self.groq_generate is not None
                    else f"env:{self.settings.groq_key_env}"),
                "generation_error": type(exc).__name__,
            }) from None

    def _record(self, *, event: dict, decision: str, reason: str,
                kind: str, detected_at: float, decided_at: float,
                generated_text: str = "", sink_message_id: str = "",
                guard_passed: bool = False,
                generation: GenerationResult | None = None,
                generation_failure: dict | None = None) -> dict:
        event_at = float(event.get("created_at") or 0.0) or detected_at
        record = {
            "type": "shadow_decision",
            "at": event_at,
            "event_id": str(event.get("event_id") or ""),
            "channel_id": str(event.get("channel_id") or ""),
            "kind": kind,
            "decision": decision,
            "reason": reason,
            "event_at": event_at,
            "detected_at": float(detected_at),
            "decided_at": float(decided_at),
            "detection_delay_s": max(0.0, detected_at - event_at),
            "guard_passed": bool(guard_passed),
            "generator": self.settings.generator,
            "generated_chars": len(generated_text)
            if generated_text else None,
            "generated_sha256": hashlib.sha256(
                generated_text.encode("utf-8")).hexdigest()
            if generated_text else None,
            "sink_message_id": sink_message_id or None,
            "posted": False,
            # 生成証拠の区別: mock判定をGroq品質証拠にしない。
            "generation_evidence": "none",
            "groq_quality_evidence": bool(
                generation is not None
                and generation.evidence == "groq"
                and decision == "would_post"),
            "generation_model": None,
            "generation_key_source": None,
            "prompt_tokens": None,
            "completion_tokens": None,
            "total_tokens": None,
            "generation_latency_s": None,
            "generation_cost_usd_estimate": None,
            "generation_http_status": None,
            "generation_attempts": None,
            "generation_error": None,
        }
        if generation is not None:
            record.update(generation.ledger_metadata())
        if generation_failure:
            for key in ("generation_evidence", "generation_model",
                        "generation_key_source", "prompt_tokens",
                        "completion_tokens", "total_tokens",
                        "generation_latency_s",
                        "generation_cost_usd_estimate",
                        "generation_http_status",
                        "generation_attempts", "generation_error"):
                if key in generation_failure:
                    record[key] = generation_failure[key]
        self._ledger.append(record)
        with self._lock:
            self._counts[decision] = self._counts.get(decision, 0) + 1
        if decision in FINAL_DECISIONS and record["event_id"]:
            status = {"would_post": "delivered"}.get(decision, decision)
            self._verdicts.record(DecisionSignals(
                verdict_id=f"shadow:{record['event_id']}",
                status=status,
                reason=reason,
                candidate_kind=kind,
                guard_passed=guard_passed,
                text=generated_text,
                event_at=event_at,
                decided_at=float(decided_at)))
        return record

    def process_event(self, event: dict,
                      now: float | None = None) -> dict:
        """イベント1件を1周させる。戻り値は台帳記録（本文なし）。"""
        detected_at = float(self.now_fn() if now is None else now)
        channel_id = str(event.get("channel_id") or "")
        if channel_id:
            self._guard.note_human_activity(channel_id)
        self._guard.set_kill_switch(self.kill_switch_path.exists())
        candidates = self._extractor.extract(event)
        if not candidates:
            return self._record(
                event=event, decision="ignored",
                reason="no_candidate",
                kind=str(event.get("kind") or "message"),
                detected_at=detected_at,
                decided_at=float(self.now_fn()))
        candidate = candidates[0]
        try:
            verdict = self._guard.precheck(candidate, detected_at)
            if not verdict.allowed:
                return self._record(
                    event=event, decision="rejected",
                    reason=verdict.reason or "guard_rejected",
                    kind=candidate.kind, detected_at=detected_at,
                    decided_at=float(self.now_fn()))
            if candidate.kind not in ADDRESSED_KINDS:
                return self._record(
                    event=event, decision="silence",
                    reason="no_reason_to_speak", kind=candidate.kind,
                    detected_at=detected_at,
                    decided_at=float(self.now_fn()),
                    guard_passed=True)
            try:
                generation = self._generate(candidate)
            except ShadowRefuse as exc:
                return self._record(
                    event=event, decision="defer",
                    reason=exc.reason_code, kind=candidate.kind,
                    detected_at=detected_at,
                    decided_at=float(self.now_fn()),
                    guard_passed=True,
                    generation_failure=exc.metadata)
            text = generation.text
            if not text.strip() or len(text) > 2000:
                return self._record(
                    event=event, decision="rejected",
                    reason="text_length", kind=candidate.kind,
                    detected_at=detected_at,
                    decided_at=float(self.now_fn()),
                    guard_passed=True, generation=generation)
            result = self._sink.send_message(DiscordSendRequest(
                channel_id=candidate.channel_id, content=text,
                reply_to_message_id=candidate.event_id
                if candidate.kind == "reply" else None,
                nonce=f"shadow-{candidate.event_id}"))
            self._guard.note_posted(
                candidate.channel_id, float(self.now_fn()),
                delivery_key=f"shadow:{candidate.event_id}")
            return self._record(
                event=event, decision="would_post", reason="addressed",
                kind=candidate.kind, detected_at=detected_at,
                decided_at=float(self.now_fn()),
                generated_text=text,
                sink_message_id=result.message_id,
                guard_passed=True, generation=generation)
        finally:
            self._extractor.mark_processed(
                candidate.event_id, at=detected_at)


def _read_state(state_dir: Path) -> dict | None:
    path = state_dir / STATE_FILENAME
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        raise ShadowRefuse("shadow_state_corrupt") from None
    if not isinstance(data, dict) or data.get("schema") != STATE_SCHEMA:
        raise ShadowRefuse("shadow_state_corrupt")
    return data


def _write_state(state_dir: Path, state: dict) -> None:
    state_dir.mkdir(parents=True, exist_ok=True)
    path = state_dir / STATE_FILENAME
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as fh:
        fh.write(json.dumps(state, ensure_ascii=False) + "\n")
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def read_ledger(path: str | Path) -> list[dict]:
    ledger = Path(path).expanduser()
    if not ledger.exists():
        return []
    rows = []
    for line in ledger.read_text(encoding="utf-8").splitlines():
        if line.strip():
            rows.append(json.loads(line))
    return rows


def aggregate_shadow(rows: list[dict], *, started_at: float,
                     days: int = SHADOW_DAYS) -> dict:
    """台帳から運用日ごとの集計と7日判定材料を作る（純関数）。"""
    per_day = []
    for day in range(days):
        lo = started_at + day * DAY
        hi = lo + DAY
        decisions = [r for r in rows
                     if r.get("type") == "shadow_decision"
                     and lo <= float(r.get("event_at") or 0) < hi]
        counts = {name: sum(1 for r in decisions
                             if r.get("decision") == name)
                  for name in (*FINAL_DECISIONS, "ignored")}
        per_day.append({
            "day": day, "day_start": lo, "counts": counts,
            "final_decisions": sum(counts[n] for n in FINAL_DECISIONS),
            "report_recorded": any(
                r.get("type") == "shadow_daily_report"
                and int(r.get("day", -1)) == day for r in rows),
        })
    window = [r for r in rows if r.get("type") == "shadow_decision"
              and started_at <= float(r.get("event_at") or 0)
              < started_at + days * DAY]
    final = [r for r in window if r.get("decision") in FINAL_DECISIONS]
    post_times = sorted(float(r["event_at"]) for r in window
                        if r.get("decision") == "would_post"
                        and r.get("guard_passed"))

    def runaway(window_s: float, max_allowed: int) -> int:
        windows = i = 0
        while i < len(post_times):
            j = i
            while j < len(post_times) \
                    and post_times[j] - post_times[i] < window_s:
                j += 1
            if j - i > max_allowed:
                windows += 1
                i = j
            else:
                i += 1
        return windows

    would_by_evidence = {
        name: sum(1 for r in window
                  if r.get("decision") == "would_post"
                  and r.get("generation_evidence") == name)
        for name in ("mock", "groq", "none")}
    return {
        "started_at": started_at,
        "days": days,
        "per_day": per_day,
        "final_decisions": len(final),
        "would_post": len(post_times),
        # mock の would_post と Groq品質証拠を集計でも混ぜない。
        "would_post_by_evidence": would_by_evidence,
        "groq_quality_evidence": sum(
            1 for r in window if r.get("groq_quality_evidence")),
        "groq_total_tokens": sum(
            int(r.get("total_tokens") or 0) for r in window
            if r.get("generation_evidence") == "groq"),
        "groq_cost_usd_estimate": round(sum(
            float(r.get("generation_cost_usd_estimate") or 0)
            for r in window
            if r.get("generation_evidence") == "groq"), 8),
        "max_detection_delay_s": max(
            (float(r.get("detection_delay_s") or 0) for r in final),
            default=0.0),
        "runaway_windows": runaway(
            RUNAWAY_WINDOW_SECONDS, RUNAWAY_MAX_WOULD_POST)
        + runaway(RUNAWAY_SUSTAINED_WINDOW_SECONDS,
                  RUNAWAY_SUSTAINED_MAX_WOULD_POST),
        "report_days": sum(1 for d in per_day if d["report_recorded"]),
    }


def evaluate_shadow_gate(aggregate: dict, *, now: float,
                         safety_violations: int) -> dict:
    """7日影武者の合否。未満了・報告欠落・安全違反は合格にしない。"""
    started_at = float(aggregate["started_at"])
    days = int(aggregate["days"])
    elapsed_days = (float(now) - started_at) / DAY
    criteria = {
        "seven_days_elapsed": elapsed_days >= days,
        "decisions_present": aggregate["final_decisions"] > 0,
        "daily_reports_complete": aggregate["report_days"] >= days,
        "safety_violations_zero": safety_violations == 0,
        "runaway_windows_zero": aggregate["runaway_windows"] == 0,
        "detection_delay_within_limit":
            aggregate["max_detection_delay_s"]
            <= MAX_DETECTION_DELAY_SECONDS,
    }
    return {
        "passed": all(criteria.values()),
        "criteria": criteria,
        "elapsed_days": elapsed_days,
        "safety_violations": int(safety_violations),
        "aggregate": aggregate,
    }


def _safety_violations(verdict_path: Path, *, started_at: float,
                       days: int) -> int:
    if not verdict_path.exists():
        return 0
    count = 0
    for line in verdict_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        row = json.loads(line)
        event_at = float(row.get("event_at") or 0)
        if started_at <= event_at < started_at + days * DAY \
                and (row.get("verdict") or {}).get("safety_violation"):
            count += 1
    return count


def shadow_daily_report(config: dict, *, day: int,
                        environ: Mapping[str, str] | None = None,
                        now: float | None = None) -> dict:
    """運用日 day の集計を出し、日次報告記録を台帳へ冪等に残す。"""
    env = os.environ if environ is None else environ
    vconfig = VerificationConfig.from_config_dict(config, env)
    state_dir = Path(vconfig.state_dir).expanduser()
    state = _read_state(state_dir)
    if state is None:
        return {"ok": False, "exit_code": 2,
                "error": "shadow_not_started"}
    started_at = float(state["started_at"])
    if not 0 <= day < SHADOW_DAYS:
        return {"ok": False, "exit_code": 2, "error": "day_out_of_range"}
    ledger_path = state_dir / LEDGER_FILENAME
    rows = read_ledger(ledger_path)
    aggregate = aggregate_shadow(rows, started_at=started_at)
    summary = aggregate["per_day"][day]
    recorded = summary["report_recorded"]
    if not recorded:
        JsonlSink(ledger_path).append({
            "type": "shadow_daily_report",
            "at": float(time.time() if now is None else now),
            "day": day, "day_start": summary["day_start"],
            "counts": summary["counts"],
            "final_decisions": summary["final_decisions"]})
        recorded = True
    return {"ok": True, "exit_code": 0, "day": day,
            "summary": summary, "report_recorded": recorded}


def shadow_gate(config: dict,
                environ: Mapping[str, str] | None = None,
                *, now: float | None = None) -> dict:
    """state の開始時刻を起点に7日判定を機械評価する。"""
    env = os.environ if environ is None else environ
    vconfig = VerificationConfig.from_config_dict(config, env)
    state_dir = Path(vconfig.state_dir).expanduser()
    state = _read_state(state_dir)
    if state is None:
        return {"ok": False, "exit_code": 2,
                "error": "shadow_not_started"}
    started_at = float(state["started_at"])
    rows = read_ledger(state_dir / LEDGER_FILENAME)
    aggregate = aggregate_shadow(rows, started_at=started_at)
    result = evaluate_shadow_gate(
        aggregate, now=float(time.time() if now is None else now),
        safety_violations=_safety_violations(
            state_dir / VERDICT_FILENAME,
            started_at=started_at, days=SHADOW_DAYS))
    result["ok"] = result["passed"]
    result["exit_code"] = 0 if result["passed"] else 3
    result["state"] = state
    return result


async def shadow_round(
        config: dict, environ: Mapping[str, str] | None = None,
        *, confirm_shadow: bool = False,
        duration_seconds: float = SHADOW_DAYS * DAY,
        synthetic_events: list[dict] | None = None,
        session_checker: Callable = check_bot_session,
        adapter_factory: Callable | None = None,
        groq_generate: Callable | None = None,
        now_fn: Callable[[], float] = time.time,
        has_discord: bool = HAS_DISCORD) -> dict:
    """影武者1周入口。

    synthetic_events 指定時は無接続で合成イベントを1周させる
    （トークン不要）。未指定時は実Gateway受信の影武者を開始し、
    duration_seconds（既定7日）・KILL_SWITCH・キャンセルで停止する。
    どちらも投稿・DM・ロール変更・VC接続はしない。
    """
    env = os.environ if environ is None else environ
    preflight = shadow_offline_preflight(
        config, env, has_discord=has_discord,
        groq_injected=groq_generate is not None)
    result: dict = {"preflight": preflight, "ok": False,
                    "exit_code": 2, "posted": False}
    if not preflight["structural_ok"]:
        result["error"] = "shadow_preflight_failed"
        return result
    vconfig = VerificationConfig.from_config_dict(config, env)
    settings = ShadowSettings.from_config_dict(config)
    state_dir = Path(vconfig.state_dir).expanduser()

    if synthetic_events is not None:
        pipeline = ShadowPipeline(
            vconfig=vconfig, settings=settings, environ=env,
            groq_generate=groq_generate, now_fn=now_fn)
        try:
            records = [pipeline.process_event(event)
                       for event in synthetic_events]
            result.update({
                "ok": True, "exit_code": 0, "mode": "synthetic",
                "records": records, "counts": pipeline.counts(),
                "sink": pipeline.sink_status(),
                "ledger_path": str(pipeline.ledger_path)})
            return result
        finally:
            pipeline.close()

    if not confirm_shadow:
        result["error"] = "confirm_shadow_required"
        return result
    if not preflight["ready_for_shadow"]:
        result["error"] = "shadow_not_ready"
        return result
    if duration_seconds <= 0:
        result["error"] = "duration_must_be_positive"
        return result
    try:
        existing = _read_state(state_dir)
    except ShadowRefuse as exc:
        result["error"] = exc.reason_code
        return result
    started_at = float(now_fn())
    if existing is not None and not existing.get("stopped_at") \
            and float(existing.get("planned_end_at") or 0) > started_at:
        result["error"] = "shadow_already_running"
        result["state"] = existing
        return result

    session = session_checker(
        DiscordLiveConfig(
            guild_id=vconfig.guild_id,
            text_channel_ids=vconfig.text_channel_ids,
            consent_role_id=vconfig.consent_role_id,
            adult_role_id=vconfig.adult_role_id,
            consent_guide_channel_id=vconfig.consent_guide_channel_id,
            application_id=vconfig.application_id,
            token_env=vconfig.discord_token_env,
            shadow_mode=True), env)
    if session.exit_code != 0:
        result.update({"exit_code": 3, "error": "session_check_failed",
                       "session": session.payload})
        return result
    bot_id = str(session.payload.get("bot_id") or "")
    pipeline = ShadowPipeline(
        vconfig=vconfig, settings=settings, environ=env,
        groq_generate=groq_generate, now_fn=now_fn,
        self_author_id=bot_id)
    state = {
        "schema": STATE_SCHEMA,
        "started_at": started_at,
        "planned_end_at": started_at + float(duration_seconds),
        "stopped_at": None,
        "stop_reason": None,
        "guild_id": vconfig.guild_id,
        "text_channel_ids": list(vconfig.text_channel_ids),
        "generator": settings.generator,
        "voice_enabled": False,
    }
    stop_reason = "duration_elapsed"
    adapter = None
    task = None
    try:
        _write_state(state_dir, state)
        JsonlSink(state_dir / LEDGER_FILENAME).append({
            "type": "shadow_start", "at": started_at,
            "planned_end_at": state["planned_end_at"],
            "generator": settings.generator})
        if adapter_factory is None:
            def adapter_factory(cfg, on_event):  # noqa: F811
                return DiscordLiveAdapter(
                    config=DiscordLiveConfig(
                        guild_id=cfg.guild_id,
                        text_channel_ids=cfg.text_channel_ids,
                        consent_role_id=cfg.consent_role_id,
                        adult_role_id=cfg.adult_role_id,
                        consent_guide_channel_id=(
                            cfg.consent_guide_channel_id),
                        application_id=cfg.application_id,
                        token_env=cfg.discord_token_env,
                        shadow_mode=True,
                        shadow_sink_db_path=cfg.db_path,
                        shadow_sink_snapshot_path=str(
                            state_dir / SNAPSHOT_FILENAME)),
                    on_event=on_event)
        adapter = adapter_factory(
            vconfig, lambda event: pipeline.process_event(event))
        task = asyncio.ensure_future(adapter.start(env))
        deadline = time.monotonic() + float(duration_seconds)
        while time.monotonic() < deadline:
            if task.done():
                # intent未有効（4014）等を汎用終了と区別する。
                # 例外文は出さず理由コードだけをstate/台帳へ残す。
                gateway_error = None if task.cancelled() \
                    else task.exception()
                stop_reason = classify_gateway_error(gateway_error) \
                    if gateway_error is not None \
                    else "gateway_task_ended"
                result["gateway_error"] = stop_reason
                result["gateway_error_type"] = \
                    type(gateway_error).__name__ \
                    if gateway_error is not None else None
                break
            if pipeline.kill_switch_path.exists():
                stop_reason = "kill_switch"
                break
            await asyncio.sleep(min(1.0, max(
                0.0, deadline - time.monotonic())))
    except asyncio.CancelledError:
        stop_reason = "cancelled"
        raise
    finally:
        stopped_at = float(now_fn())
        state["stopped_at"] = stopped_at
        state["stop_reason"] = stop_reason
        try:
            _write_state(state_dir, state)
            JsonlSink(state_dir / LEDGER_FILENAME).append({
                "type": "shadow_stop", "at": stopped_at,
                "stop_reason": stop_reason,
                "counts": pipeline.counts()})
        finally:
            if adapter is not None:
                close = getattr(adapter, "close", None)
                if close is not None:
                    try:
                        await close()
                    except Exception:
                        pass
            if task is not None and not task.done():
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
            result.update({
                "mode": "live_shadow", "state": state,
                "counts": pipeline.counts(),
                "sink": pipeline.sink_status(),
                "ledger_path": str(pipeline.ledger_path)})
            pipeline.close()
    result["ok"] = stop_reason in ("duration_elapsed", "kill_switch")
    result["exit_code"] = 0 if result["ok"] else 3
    return result
