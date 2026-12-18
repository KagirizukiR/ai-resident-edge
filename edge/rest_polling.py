"""edge.rest_polling: Discord REST polling取り込み＋送信egress層（暫定実装）。

【暫定実装・判断10未承認】本モジュールは「REST polling可・検知遅れ
上限は現行維持」という判断10の推奨案に基づく暫定実装であり、採用
確定ではない。既定は無効で、設定 ``edge.rest_polling.enabled=true``
を明示した時だけ常駐入口が組み立てる。判断10が承認されるまで実
Discordへ接続して運用してはならない（合成モックでの実走のみ）。

責務: 対象チャンネルのメッセージ履歴をRESTで一定間隔取得し、新規分
だけを既存の候補抽出入力形（normalize_gateway_eventと同形）へ写して
sink（常駐入口の _route_event）へ渡す。あわせて送信側も、polling
有効かつ実送信モードの時だけ単一egressへ注入されるREST送信
transport（RestEgressTransport、POST /channels/{id}/messages）を
持つ（第288波）。送信は単一egressのsenderとしてだけ呼ばれ、
署名検証・冪等キー・guard（頻度上限・連続投稿制限）・dead letter
整理は既存経路をそのまま通る。mock/shadowでは常駐入口がこの
transportを注入しないため投稿経路自体が存在しない。Gateway経路
（discord_liveのon_message／DiscordLiveTransport）とは設定
``edge.rest_polling.enabled`` の切替だけで往復でき、候補抽出・
機械検知・guard・egress・SQL記憶の所有は既存モジュールのまま
変えない。本文は
Edge SQL正本（edge.memory）の規律に従い、ここでは永続化しない。
Coreへ渡るのは既存経路の最小文脈だけであり、本モジュールはCoreへ
直接何も送らない。429停止・認証失敗・検知遅れ上限超過・権限不足の
状態遷移は常駐入口がstatus/周期要約から観測し、既存escalation契約
（ack outbox経由、shared列挙の rest_polling_* kind、権限不足は既存
permission_missing再利用）でCore台帳へ報告する（第285波）。

所有state（同一edge.dbの専用テーブル、本文・著者名は持たない）:
- チャンネルごとの最終取得メッセージID（重複排除と再起動継続の正本）
- チャンネル状態（ok / permission_missing / channel_not_found /
  error / rate_limited）と理由コード・次回許可時刻
- 5xx・通信失敗のチャンネル単位指数バックオフ（連続失敗回数・
  失敗開始時刻・次回試行時刻。第286波）。@me取得失敗も全域
  バックオフとして同じ式で永続化する
- 検知遅れの集計（件数・合計・最大・直近・上限超過件数）
- rate limit停止の解除時刻（再起動しても即再開して叩かないため）

ネットワーク能力は持たない。実REST送受信はDiscord接続境界
（edge.discord_live.DiscordRestClient）だけが行い、ここは注入された
transportの向こう側を呼ぶだけである（egress_scanの単一境界を守る）。
429停止と認証失敗停止は取り込みと送信で共有するセッションゲート
（RestSessionGate）が所有し、どちらで踏んでも両経路が即停止する。
429の解除時刻は永続化して再起動後も即再開して叩かない。認証失敗は
polling従来どおりメモリだけに持ち、再開はトークン差し替え後の
再起動だけである。送信失敗の最終処分は既存egress意味論どおり
dead letterであり、再送はdead letter整理経路（再送操作→
retry_pending）を通す。429分だけは、既定無効の設定
edge.rest_polling.auto_resend_rate_limited_dead_letter=true
の時に限り、ゲート解除後かつ指示TTL内の分を整理経路が自動で
再送へ戻す（第290波。冪等キー・上限3回・最小間隔60秒・
自動再送監査は整理経路の既存契約、TTL切れは破棄整理へ残す）。

検知遅れ上限の既定600秒は現行の影武者判定上限
（core側 ops.shadow.MAX_DETECTION_DELAY_SECONDS）と同値であり、
判断10の「上限は現行維持」に従う。Edgeはcoreをimportできないため
値だけをここに写し、変更は判断を経て両方を揃えること。
"""
from __future__ import annotations

import math
import random
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Protocol

from shared.storage import connect, migrate

from .discord_adapter import (DiscordSendRequest, DiscordSendResult,
                              DiscordTransportError,
                              normalize_gateway_event)

# 暫定実装であることの機械可読な印。ログ・statusへそのまま出す。
PROVISIONAL = True
PROVISIONAL_DECISION = "decision_10_unapproved"

# 現行の検知遅れ上限（秒）。判断10「上限は現行維持」の写し。
DEFAULT_DETECTION_DELAY_LIMIT_SECONDS = 600.0
DEFAULT_INTERVAL_SECONDS = 30.0
DEFAULT_PAGE_LIMIT = 100
DEFAULT_MAX_PAGES_PER_POLL = 5
DEFAULT_PERMISSION_RECHECK_SECONDS = 300.0
# 5xx・通信失敗の指数バックオフ（第286波）。初期30秒（既定の取得
# 間隔と同値）から失敗ごとに2倍し、上限600秒（検知遅れ上限と
# 同値）で頭打ちにする。±25%のジッタで、Discord側障害で全
# チャンネルが同時に失敗しても再試行時刻を分散させる（上限は
# ジッタ込みの硬い上限）。成功で連続失敗回数をリセットする。
# 429（即全停止・retry_after）と401（再起動まで停止）はこの
# バックオフの対象外であり、既存意味論を変えない。
DEFAULT_ERROR_BACKOFF_BASE_SECONDS = 30.0
DEFAULT_ERROR_BACKOFF_MAX_SECONDS = 600.0
DEFAULT_ERROR_BACKOFF_JITTER_RATIO = 0.25

_DISCORD_EPOCH_MS = 1420070400000
_SEEN_CAPACITY = 4096
# retry_afterが欠けた429で即再開しないための既定停止秒数。
_DEFAULT_RATE_LIMIT_STOP_SECONDS = 60.0
_MAX_RATE_LIMIT_STOP_SECONDS = 3600.0

# Discord APIエラーコード→理由コード（列挙。自由文は残さない）。
_API_ERROR_REASONS = {
    50001: "missing_access",
    50013: "missing_permissions",
    10003: "unknown_channel",
    10004: "unknown_guild",
}


class RestTransportError(Exception):
    """transport側の通信失敗。理由コードだけを持つ（本文なし）。"""

    def __init__(self, reason_code: str = "transport_error") -> None:
        super().__init__(reason_code)
        self.reason_code = reason_code


@dataclass(frozen=True)
class RestResponse:
    """REST応答の最小形。headersのキーは小文字化済み前提。"""

    status: int
    payload: object = None
    headers: dict = field(default_factory=dict)


class RestTransport(Protocol):
    """実接続が実装すべき最小面。実物はdiscord_live側だけに置く。"""

    def get_current_user(self) -> RestResponse:
        ...

    def get_channel_messages(self, channel_id: str, *, after_id: str,
                             limit: int) -> RestResponse:
        ...

    def post_channel_message(self, channel_id: str,
                             payload: dict) -> RestResponse:
        ...

    def create_dm_channel(self, user_id: str) -> RestResponse:
        ...


def snowflake_at(epoch_seconds: float) -> str:
    """指定時刻のDiscord snowflake下限IDを作る（初期カーソル用）。"""
    ms = int(float(epoch_seconds) * 1000) - _DISCORD_EPOCH_MS
    return str(max(0, ms) << 22)


def snowflake_epoch(message_id: str) -> float:
    """snowflakeから作成時刻（epoch秒）を復元する。不正IDは0。"""
    try:
        value = int(str(message_id))
    except (TypeError, ValueError):
        return 0.0
    if value <= 0:
        return 0.0
    return ((value >> 22) + _DISCORD_EPOCH_MS) / 1000.0


def _parse_timestamp(value: object) -> float:
    if isinstance(value, (int, float)) and value:
        return float(value)
    if isinstance(value, str) and value:
        try:
            parsed = datetime.fromisoformat(
                value.replace("Z", "+00:00"))
        except ValueError:
            return 0.0
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.timestamp()
    return 0.0


def normalize_rest_message(raw: dict, *, channel_id: str = "",
                           self_author_id: str = "") -> dict:
    """REST履歴の1件を候補抽出の入力形へ写す。

    GatewayのMESSAGE_CREATEとREST履歴はほぼ同形であり、差は
    timestampがISO8601文字列である点だけである。写像は既存の
    normalize_gateway_eventへ寄せ、経路間で候補抽出の入力形を
    分岐させない。時刻が読めない場合はsnowflakeから復元する。
    """
    merged = dict(raw)
    if not merged.get("channel_id") and channel_id:
        merged["channel_id"] = channel_id
    created_at = _parse_timestamp(merged.get("timestamp"))
    if not created_at:
        created_at = snowflake_epoch(str(merged.get("id", "")))
    merged["timestamp_epoch"] = created_at
    event = normalize_gateway_event(
        merged, self_author_id=self_author_id)
    event["ingest_source"] = "rest_polling"
    return event


@dataclass(frozen=True)
class RestPollingConfig:
    """polling設定。対象チャンネル一覧は設定から受ける。"""

    channel_ids: tuple[str, ...]
    interval_seconds: float = DEFAULT_INTERVAL_SECONDS
    page_limit: int = DEFAULT_PAGE_LIMIT
    max_pages_per_poll: int = DEFAULT_MAX_PAGES_PER_POLL
    detection_delay_limit_seconds: float = \
        DEFAULT_DETECTION_DELAY_LIMIT_SECONDS
    permission_recheck_seconds: float = \
        DEFAULT_PERMISSION_RECHECK_SECONDS
    # 上限を超えて古い取りこぼしは候補へ渡さず、件数と遅れだけを
    # 記録してカーソルを進める（長時間停止後の旧会話への返信防止）。
    drop_stale_over_limit: bool = True
    self_author_id: str = ""
    error_backoff_base_seconds: float = \
        DEFAULT_ERROR_BACKOFF_BASE_SECONDS
    error_backoff_max_seconds: float = \
        DEFAULT_ERROR_BACKOFF_MAX_SECONDS
    error_backoff_jitter_ratio: float = \
        DEFAULT_ERROR_BACKOFF_JITTER_RATIO

    def __post_init__(self) -> None:
        channels = tuple(str(c) for c in self.channel_ids if str(c))
        if not channels:
            raise ValueError("rest_polling channel_ids must not be empty")
        if len(set(channels)) != len(channels):
            raise ValueError("rest_polling channel_ids must be unique")
        object.__setattr__(self, "channel_ids", channels)
        if float(self.interval_seconds) < 5.0:
            raise ValueError(
                "rest_polling interval_seconds must be >= 5 "
                "(rate limit safety)")
        if float(self.detection_delay_limit_seconds) <= 0:
            raise ValueError(
                "rest_polling detection_delay_limit_seconds "
                "must be positive")
        if float(self.interval_seconds) > \
                float(self.detection_delay_limit_seconds):
            raise ValueError(
                "rest_polling interval_seconds must not exceed "
                "detection_delay_limit_seconds "
                "(delay limit cannot hold otherwise)")
        if not 1 <= int(self.page_limit) <= 100:
            raise ValueError("rest_polling page_limit must be 1..100")
        if not 1 <= int(self.max_pages_per_poll) <= 20:
            raise ValueError(
                "rest_polling max_pages_per_poll must be 1..20")
        if float(self.permission_recheck_seconds) <= 0:
            raise ValueError(
                "rest_polling permission_recheck_seconds "
                "must be positive")
        base = float(self.error_backoff_base_seconds)
        cap = float(self.error_backoff_max_seconds)
        jitter = float(self.error_backoff_jitter_ratio)
        if not math.isfinite(base) or not 1.0 <= base <= 3600.0:
            raise ValueError(
                "rest_polling error_backoff_base_seconds "
                "must be 1..3600")
        if not math.isfinite(cap) or not base <= cap <= 86400.0:
            raise ValueError(
                "rest_polling error_backoff_max_seconds "
                "must be >= base and <= 86400")
        if not math.isfinite(jitter) or not 0.0 <= jitter <= 0.5:
            raise ValueError(
                "rest_polling error_backoff_jitter_ratio "
                "must be 0..0.5")


@dataclass
class _ChannelState:
    channel_id: str
    last_message_id: str = ""
    status: str = "not_started"
    reason_code: str = ""
    status_since: float = 0.0
    last_poll_at: float = 0.0
    last_success_at: float = 0.0
    next_allowed_at: float = 0.0
    consecutive_errors: int = 0
    # 取得失敗（5xx・通信失敗等）が続いている開始時刻。成功・
    # 429・401・権限不足で0へ戻す。検知遅れ上限を超えて続く
    # 取得失敗を rest_polling_degraded/fetch_unavailable として
    # 捕捉するための正本（第286波）。
    error_since: float = 0.0
    fetched_total: int = 0
    emitted_total: int = 0
    duplicates_total: int = 0
    stale_dropped_total: int = 0
    invalid_total: int = 0
    delay_count: int = 0
    delay_sum: float = 0.0
    delay_max: float = 0.0
    delay_over_limit_total: int = 0
    last_delay_seconds: float = 0.0


_MIGRATIONS = [(1, [
    "CREATE TABLE IF NOT EXISTS rest_polling_channels ("
    " channel_id TEXT PRIMARY KEY,"
    " last_message_id TEXT NOT NULL DEFAULT '',"
    " status TEXT NOT NULL DEFAULT 'not_started',"
    " reason_code TEXT NOT NULL DEFAULT '',"
    " status_since REAL NOT NULL DEFAULT 0,"
    " last_poll_at REAL NOT NULL DEFAULT 0,"
    " last_success_at REAL NOT NULL DEFAULT 0,"
    " next_allowed_at REAL NOT NULL DEFAULT 0,"
    " consecutive_errors INTEGER NOT NULL DEFAULT 0,"
    " fetched_total INTEGER NOT NULL DEFAULT 0,"
    " emitted_total INTEGER NOT NULL DEFAULT 0,"
    " duplicates_total INTEGER NOT NULL DEFAULT 0,"
    " stale_dropped_total INTEGER NOT NULL DEFAULT 0,"
    " invalid_total INTEGER NOT NULL DEFAULT 0,"
    " delay_count INTEGER NOT NULL DEFAULT 0,"
    " delay_sum REAL NOT NULL DEFAULT 0,"
    " delay_max REAL NOT NULL DEFAULT 0,"
    " delay_over_limit_total INTEGER NOT NULL DEFAULT 0,"
    " last_delay_seconds REAL NOT NULL DEFAULT 0,"
    " updated_at REAL NOT NULL DEFAULT 0)",
    "CREATE TABLE IF NOT EXISTS rest_polling_global ("
    " key TEXT PRIMARY KEY, value TEXT NOT NULL DEFAULT '',"
    " updated_at REAL NOT NULL DEFAULT 0)",
]), (2, [
    # 第286波: 取得失敗の継続開始時刻（degraded捕捉の正本）。
    "ALTER TABLE rest_polling_channels"
    " ADD COLUMN error_since REAL NOT NULL DEFAULT 0",
])]

_CHANNEL_COLUMNS = (
    "last_message_id", "status", "reason_code", "status_since",
    "last_poll_at", "last_success_at", "next_allowed_at",
    "consecutive_errors", "error_since",
    "fetched_total", "emitted_total",
    "duplicates_total", "stale_dropped_total", "invalid_total",
    "delay_count", "delay_sum", "delay_max", "delay_over_limit_total",
    "last_delay_seconds",
)


def _retry_after_seconds(response: RestResponse) -> float:
    """429応答からRetry-After秒数を読む（payload優先、欠落は既定）。"""
    candidates = []
    if isinstance(response.payload, dict):
        candidates.append(response.payload.get("retry_after"))
    headers = response.headers or {}
    candidates.append(headers.get("retry-after"))
    candidates.append(headers.get("x-ratelimit-reset-after"))
    for candidate in candidates:
        try:
            value = float(candidate)
        except (TypeError, ValueError):
            continue
        if value > 0:
            return min(value, _MAX_RATE_LIMIT_STOP_SECONDS)
    return _DEFAULT_RATE_LIMIT_STOP_SECONDS


class RestSessionGate:
    """REST取り込みと送信で共有する停止ゲート（暫定実装）。

    429（即全停止・Retry-After経過で再開）と認証失敗（401/@me403、
    再開はトークン差し替え後の再起動だけ）を一箇所で所有する。
    どちらか一方の経路で踏んでも、もう一方もリクエスト自体を
    行わない。429解除時刻だけを同一edge.dbのrest_polling_globalへ
    永続化し、再起動しても解除前に叩かない。認証失敗はpolling
    従来どおりメモリだけに持つ（再起動が再開条件そのもの）。
    """

    def __init__(self, db_path: str | None = None) -> None:
        self._lock = threading.Lock()
        self._rate_limited_until = 0.0
        self._auth_failed = False
        self._auth_failed_reason = ""
        self._conn = connect(db_path) if db_path else None
        if self._conn is not None:
            with self._lock:
                migrate(self._conn, _MIGRATIONS,
                        namespace="edge.rest_polling")
                row = self._conn.execute(
                    "SELECT value FROM rest_polling_global"
                    " WHERE key = 'rate_limited_until'").fetchone()
                if row is not None:
                    try:
                        self._rate_limited_until = float(row[0] or 0.0)
                    except (TypeError, ValueError):
                        self._rate_limited_until = 0.0

    @property
    def rate_limited_until(self) -> float:
        with self._lock:
            return self._rate_limited_until

    @property
    def auth_failed(self) -> bool:
        with self._lock:
            return self._auth_failed

    @property
    def auth_failed_reason(self) -> str:
        with self._lock:
            return self._auth_failed_reason

    def rate_limit_remaining(self, now: float) -> float:
        with self._lock:
            return max(0.0, self._rate_limited_until - float(now))

    def enter_rate_limit(self, response: RestResponse,
                         now: float) -> float:
        """429で即停止する。戻り値はRetry-After待ち秒数。"""
        wait = _retry_after_seconds(response)
        with self._lock:
            self._rate_limited_until = max(
                self._rate_limited_until, float(now) + wait)
            if self._conn is not None:
                self._conn.execute(
                    "INSERT INTO rest_polling_global"
                    " (key, value, updated_at)"
                    " VALUES ('rate_limited_until', ?, ?)"
                    " ON CONFLICT(key) DO UPDATE SET"
                    " value = excluded.value,"
                    " updated_at = excluded.updated_at",
                    (repr(float(self._rate_limited_until)),
                     float(now)))
                self._conn.commit()
        return wait

    def enter_auth_failed(self, reason_code: str) -> None:
        with self._lock:
            self._auth_failed = True
            self._auth_failed_reason = str(reason_code)

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None


class RestPollingIngestor:
    """REST polling取り込み層（暫定実装・判断10未承認）。

    sink: 正規化済みイベント辞書を受ける呼び出し先。常駐入口では
    Gateway経路と同じ _route_event を渡し、候補抽出以降を共有する。
    sinkが例外を投げたメッセージではカーソルを進めず、次周期で
    再試行する（at-least-once。重複はカーソルと候補抽出側の
    既処理IDで二重に落とす）。
    """

    def __init__(self, config: RestPollingConfig, *,
                 transport: RestTransport,
                 sink: Callable[[dict], object],
                 db_path: str | None = None,
                 log: Callable[[dict], None] | None = None,
                 now_fn: Callable[[], float] = time.time,
                 jitter_fn: Callable[[], float] = random.random,
                 gate: RestSessionGate | None = None
                 ) -> None:
        self._config = config
        self._transport = transport
        self._sink = sink
        self._log = log
        self._now_fn = now_fn
        self._jitter_fn = jitter_fn
        self._lock = threading.Lock()
        self._channels: dict[str, _ChannelState] = {
            cid: _ChannelState(channel_id=cid)
            for cid in config.channel_ids}
        self._seen: dict[str, None] = {}
        self._self_author_id = str(config.self_author_id or "")
        # 429・認証失敗の停止は送信egressと共有するゲートが所有する
        # （第288波）。未注入時は自前で作り、従来どおり単独で止まる。
        self._owns_gate = gate is None
        self._gate = gate if gate is not None else RestSessionGate(
            db_path)
        self._global_next_allowed_at = 0.0
        self._global_consecutive_errors = 0
        self._global_error_since = 0.0
        self._global_error_reason = ""
        self._poll_cycles = 0
        self._conn = connect(db_path) if db_path else None
        if self._conn is not None:
            with self._lock:
                migrate(self._conn, _MIGRATIONS,
                        namespace="edge.rest_polling")
                self._restore_locked()

    # -- 永続化 ------------------------------------------------------
    def _restore_locked(self) -> None:
        assert self._conn is not None
        for row in self._conn.execute(
                "SELECT channel_id, " + ", ".join(_CHANNEL_COLUMNS)
                + " FROM rest_polling_channels"):
            state = self._channels.get(str(row[0]))
            if state is None:
                continue  # 設定から外れたチャンネルの行は残すだけ
            for index, column in enumerate(_CHANNEL_COLUMNS, start=1):
                value = row[index]
                if isinstance(getattr(state, column), int):
                    value = int(value or 0)
                elif isinstance(getattr(state, column), float):
                    value = float(value or 0.0)
                else:
                    value = str(value or "")
                setattr(state, column, value)
        globals_ = {}
        for key, value in self._conn.execute(
                "SELECT key, value FROM rest_polling_global"):
            globals_[str(key)] = str(value or "")

        def _float(key: str) -> float:
            try:
                return float(globals_.get(key) or 0.0)
            except (TypeError, ValueError):
                return 0.0

        # @me取得失敗の全域バックオフも再起動で継続する（第286波）。
        self._global_next_allowed_at = _float(
            "self_fetch_next_allowed_at")
        self._global_error_since = _float("self_fetch_error_since")
        try:
            self._global_consecutive_errors = int(
                globals_.get("self_fetch_consecutive_errors") or 0)
        except (TypeError, ValueError):
            self._global_consecutive_errors = 0
        self._global_error_reason = globals_.get(
            "self_fetch_error_reason", "")

    def _persist_channel_locked(self, state: _ChannelState,
                                now: float) -> None:
        if self._conn is None:
            return
        values = [getattr(state, column) for column in _CHANNEL_COLUMNS]
        self._conn.execute(
            "INSERT INTO rest_polling_channels (channel_id, "
            + ", ".join(_CHANNEL_COLUMNS) + ", updated_at) VALUES (?, "
            + ", ".join("?" * len(_CHANNEL_COLUMNS)) + ", ?)"
            " ON CONFLICT(channel_id) DO UPDATE SET "
            + ", ".join(f"{column} = excluded.{column}"
                        for column in _CHANNEL_COLUMNS)
            + ", updated_at = excluded.updated_at",
            [state.channel_id, *values, float(now)])
        self._conn.commit()

    def _persist_global_locked(self, key: str, value: str,
                               now: float) -> None:
        if self._conn is None:
            return
        self._conn.execute(
            "INSERT INTO rest_polling_global (key, value, updated_at)"
            " VALUES (?, ?, ?)"
            " ON CONFLICT(key) DO UPDATE SET"
            " value = excluded.value,"
            " updated_at = excluded.updated_at",
            (key, value, float(now)))
        self._conn.commit()

    def _persist_self_fetch_backoff_locked(self, now: float) -> None:
        self._persist_global_locked(
            "self_fetch_next_allowed_at",
            repr(float(self._global_next_allowed_at)), now)
        self._persist_global_locked(
            "self_fetch_error_since",
            repr(float(self._global_error_since)), now)
        self._persist_global_locked(
            "self_fetch_consecutive_errors",
            str(int(self._global_consecutive_errors)), now)
        self._persist_global_locked(
            "self_fetch_error_reason",
            str(self._global_error_reason), now)


    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
        if self._owns_gate:
            self._gate.close()

    # -- 状態表示 ------------------------------------------------------
    def status(self, now: float | None = None) -> dict:
        """本文・著者情報なしの状態。権限不足はここで可視化する。"""
        at = float(self._now_fn() if now is None else now)
        with self._lock:
            channels = []
            missing = []
            error_channels = []
            fetch_unavailable_channels = []
            for cid in self._config.channel_ids:
                state = self._channels[cid]
                if state.status in ("permission_missing",
                                    "channel_not_found"):
                    missing.append(cid)
                fetch_unavailable = self._fetch_unavailable(
                    state.error_since, state.consecutive_errors, at)
                if state.status == "error":
                    error_channels.append(cid)
                if fetch_unavailable:
                    fetch_unavailable_channels.append(cid)
                channels.append({
                    "channel_id": cid,
                    "status": state.status,
                    "reason_code": state.reason_code,
                    "status_since": state.status_since,
                    "last_message_id": state.last_message_id,
                    "last_poll_at": state.last_poll_at,
                    "last_success_at": state.last_success_at,
                    "next_allowed_at": state.next_allowed_at,
                    "consecutive_errors": state.consecutive_errors,
                    "error_since": state.error_since,
                    "backoff_remaining_seconds": max(
                        0.0, state.next_allowed_at - at)
                    if state.status == "error" else 0.0,
                    "fetch_unavailable": fetch_unavailable,
                    "fetched_total": state.fetched_total,
                    "emitted_total": state.emitted_total,
                    "duplicates_total": state.duplicates_total,
                    "stale_dropped_total": state.stale_dropped_total,
                    "invalid_total": state.invalid_total,
                    "detection_delay": {
                        "count": state.delay_count,
                        "mean_seconds": (
                            state.delay_sum / state.delay_count
                            if state.delay_count else None),
                        "max_seconds": (
                            state.delay_max if state.delay_count
                            else None),
                        "last_seconds": (
                            state.last_delay_seconds
                            if state.delay_count else None),
                        "over_limit_total":
                            state.delay_over_limit_total,
                        "limit_seconds": float(
                            self._config
                            .detection_delay_limit_seconds),
                    },
                })
            return {
                "provisional": PROVISIONAL,
                "provisional_decision": PROVISIONAL_DECISION,
                "interval_seconds": float(
                    self._config.interval_seconds),
                "poll_cycles": self._poll_cycles,
                "auth_failed": self._gate.auth_failed,
                "auth_failed_reason": self._gate.auth_failed_reason,
                "rate_limited": self._gate.rate_limited_until > at,
                "rate_limited_until": self._gate.rate_limited_until,
                "self_author_id_present": bool(self._self_author_id),
                "permission_missing_channels": missing,
                "error_channels": error_channels,
                "fetch_unavailable_channels":
                    fetch_unavailable_channels,
                "error_backoff": {
                    "base_seconds": float(
                        self._config.error_backoff_base_seconds),
                    "max_seconds": float(
                        self._config.error_backoff_max_seconds),
                    "jitter_ratio": float(
                        self._config.error_backoff_jitter_ratio),
                },
                "self_fetch_backoff": {
                    "consecutive_errors":
                        self._global_consecutive_errors,
                    "error_since": self._global_error_since,
                    "reason_code": self._global_error_reason,
                    "next_allowed_at": self._global_next_allowed_at,
                    "backoff_remaining_seconds": max(
                        0.0, self._global_next_allowed_at - at),
                    "fetch_unavailable": self._fetch_unavailable(
                        self._global_error_since,
                        self._global_consecutive_errors, at),
                },
                "channels": channels,
            }

    # -- 内部 ----------------------------------------------------------
    def _emit_log(self, payload: dict) -> None:
        if self._log is None:
            return
        try:
            self._log(payload)
        except Exception:
            pass  # ログ失敗で取り込みを止めない


    def _enter_rate_limit_locked(self, response: RestResponse,
                                 now: float, channel_id: str) -> float:
        """429で即停止する。再開条件は retry_after 経過後の次周期。"""
        wait = self._gate.enter_rate_limit(response, now)
        self._emit_log({
            "event": "edge.rest_polling.rate_limited",
            "channel_id": channel_id,
            "retry_after_seconds": wait,
            "resume_at": self._gate.rate_limited_until,
            "provisional": PROVISIONAL,
            "at": float(now)})
        return wait

    def _set_status_locked(self, state: _ChannelState, status: str,
                           reason_code: str, now: float) -> None:
        if state.status != status or state.reason_code != reason_code:
            state.status_since = float(now)
            self._emit_log({
                "event": "edge.rest_polling.channel_status",
                "channel_id": state.channel_id,
                "status": status,
                "reason_code": reason_code,
                "provisional": PROVISIONAL,
                "at": float(now)})
        state.status = status
        state.reason_code = reason_code

    def _fetch_unavailable(self, error_since: float,
                           consecutive_errors: int,
                           now: float) -> bool:
        """取得失敗が検知遅れ上限以上続いているか（第286波）。

        失敗中はメッセージの検知遅れ自体を測れないため、上限超の
        遅れ（detection_delay_over_limit）だけでは長引く5xx・
        通信失敗を捕捉できない。失敗継続時間が上限に達した時点で
        rest_polling_degraded/fetch_unavailable として捕捉する。
        """
        return bool(consecutive_errors > 0 and error_since > 0
                    and float(now) - float(error_since) >= float(
                        self._config
                        .detection_delay_limit_seconds))

    def _backoff_wait_seconds(self, consecutive_errors: int) -> float:
        """指数バックオフ待ち秒数（ジッタ込み・上限は硬い上限）。

        名目値 = min(上限/(1+ジッタ率), 初期 × 2^(連続失敗-1))、
        実待ち = 名目値 × (1-ジッタ率 .. 1+ジッタ率) の一様乱数。
        ジッタ率0.25では名目値の帯が重ならず、待ちは失敗ごとに
        必ず拡大し、上限600秒を超えない。
        """
        base = float(self._config.error_backoff_base_seconds)
        cap = float(self._config.error_backoff_max_seconds)
        jitter = float(self._config.error_backoff_jitter_ratio)
        exponent = min(max(int(consecutive_errors) - 1, 0), 20)
        nominal = min(cap / (1.0 + jitter), base * (2 ** exponent))
        try:
            unit = float(self._jitter_fn())
        except Exception:
            unit = 0.5
        if not math.isfinite(unit):
            unit = 0.5
        unit = min(1.0, max(0.0, unit))
        return nominal * (1.0 - jitter + 2.0 * jitter * unit)

    def _backoff_locked(self, state: _ChannelState, now: float,
                        reason_code: str = "",
                        fetch_failure: bool = True) -> float:
        """チャンネル単位バックオフを刻む。他チャンネルは続ける。"""
        if fetch_failure and not state.error_since:
            state.error_since = float(now)
        state.consecutive_errors += 1
        wait = self._backoff_wait_seconds(state.consecutive_errors)
        state.next_allowed_at = float(now) + wait
        self._emit_log({
            "event": "edge.rest_polling.backoff",
            "channel_id": state.channel_id,
            "reason_code": reason_code or state.reason_code,
            "consecutive_errors": state.consecutive_errors,
            "wait_seconds": wait,
            "next_allowed_at": state.next_allowed_at,
            "provisional": PROVISIONAL,
            "at": float(now)})
        return wait

    @staticmethod
    def _clear_error_locked(state: _ChannelState) -> None:
        state.consecutive_errors = 0
        state.error_since = 0.0

    def _global_backoff_locked(self, now: float,
                               reason_code: str) -> float:
        """@me取得失敗の全域バックオフ（チャンネルと同じ式）。"""
        if not self._global_error_since:
            self._global_error_since = float(now)
        self._global_consecutive_errors += 1
        self._global_error_reason = str(reason_code)
        wait = self._backoff_wait_seconds(
            self._global_consecutive_errors)
        self._global_next_allowed_at = float(now) + wait
        self._persist_self_fetch_backoff_locked(now)
        self._emit_log({
            "event": "edge.rest_polling.backoff",
            "channel_id": "",
            "reason_code": reason_code,
            "consecutive_errors": self._global_consecutive_errors,
            "wait_seconds": wait,
            "next_allowed_at": self._global_next_allowed_at,
            "provisional": PROVISIONAL,
            "at": float(now)})
        return wait

    def _clear_global_error_locked(self, now: float) -> None:
        if (self._global_consecutive_errors
                or self._global_error_since
                or self._global_next_allowed_at):
            self._global_consecutive_errors = 0
            self._global_error_since = 0.0
            self._global_error_reason = ""
            self._global_next_allowed_at = 0.0
            self._persist_self_fetch_backoff_locked(now)

    def _record_delay_locked(self, state: _ChannelState,
                             delay: float) -> None:
        state.delay_count += 1
        state.delay_sum += delay
        state.delay_max = max(state.delay_max, delay)
        state.last_delay_seconds = delay
        if delay > float(self._config.detection_delay_limit_seconds):
            state.delay_over_limit_total += 1

    def _ensure_self_id_locked(self, now: float,
                               summary: dict) -> bool:
        """自分IDを確定する。取れない周期は取り込まない。

        メンション判定と自分の発言の除外に要るため、未確定のまま
        候補へ渡さない（fail-closed）。設定で与えられていれば
        @me取得自体を行わない。
        """
        if self._self_author_id:
            return True
        if self._global_next_allowed_at > now:
            summary["status"] = "backoff"
            summary["backoff_remaining_seconds"] = \
                self._global_next_allowed_at - float(now)
            summary["consecutive_errors"] = \
                self._global_consecutive_errors
            return False
        try:
            response = self._transport.get_current_user()
        except Exception as exc:
            reason = getattr(exc, "reason_code", "transport_error") \
                if isinstance(exc, RestTransportError) \
                else "transport_error"
            wait = self._global_backoff_locked(now, reason)
            summary["status"] = "error"
            summary["error"] = type(exc).__name__
            summary["reason_code"] = reason
            summary["backoff_wait_seconds"] = wait
            summary["consecutive_errors"] = \
                self._global_consecutive_errors
            return False
        if response.status == 429:
            # 429は全停止の所有であり、取得失敗バックオフと
            # 二重に数えない（既存意味論不変）。
            self._clear_global_error_locked(now)
            wait = self._enter_rate_limit_locked(response, now, "")
            summary["status"] = "rate_limited"
            summary["retry_after_seconds"] = wait
            return False
        if response.status in (401, 403):
            self._clear_global_error_locked(now)
            self._gate.enter_auth_failed(
                "unauthorized" if response.status == 401
                else "forbidden")
            summary["status"] = "auth_failed"
            summary["auth_failed_reason"] = \
                self._gate.auth_failed_reason
            self._emit_log({
                "event": "edge.rest_polling.auth_failed",
                "http_status": response.status,
                "provisional": PROVISIONAL,
                "at": float(now)})
            return False
        payload = response.payload
        if response.status != 200 or not isinstance(payload, dict) \
                or not payload.get("id"):
            # 5xx等の取得失敗は全域指数バックオフ（第286波）。
            reason = f"http_{response.status}" \
                if response.status != 200 else "invalid_response"
            wait = self._global_backoff_locked(now, reason)
            summary["status"] = "error"
            summary["http_status"] = response.status
            summary["reason_code"] = reason
            summary["backoff_wait_seconds"] = wait
            summary["consecutive_errors"] = \
                self._global_consecutive_errors
            return False
        self._clear_global_error_locked(now)
        self._self_author_id = str(payload["id"])
        return True

    # -- 1周期 ----------------------------------------------------------
    def poll_once(self, now: float | None = None) -> dict:
        """1周期分の取得を行う。戻り値はメタデータだけの要約。

        - 429を受けたらその場で全チャンネル停止し、retry_after
          経過後の周期まで一切リクエストしない（再開条件）。
        - 401は認証失敗として停止し、再開はトークン差し替え後の
          再起動だけ（自動再試行で無効トークンを叩き続けない）。
        - 403/404はそのチャンネルだけ権限不足として可視化し、
          permission_recheck_seconds後に再確認する。他チャンネルは
          続ける。
        - 5xx・通信失敗（接続拒否・タイムアウト・DNS失敗等）は
          そのチャンネルだけ指数バックオフ（初期30秒・2倍・上限
          600秒・±25%ジッタ、設定可）で次回試行を遅らせ、連続
          失敗回数と次回試行時刻を永続化する。成功でリセットし、
          他チャンネルは続ける（第286波）。
        """
        at = float(self._now_fn() if now is None else now)
        summary: dict = {
            "status": "ok", "provisional": PROVISIONAL,
            "polled_channels": 0, "skipped_channels": 0,
            "fetched": 0, "emitted": 0, "duplicates": 0,
            "stale_dropped": 0, "invalid": 0,
            "max_delay_seconds": None, "over_limit": 0,
            "permission_missing_channels": [],
            "error_channels": [],
            "backlog_possible": False, "at": at,
        }
        with self._lock:
            self._poll_cycles += 1
            if self._gate.auth_failed:
                summary["status"] = "auth_failed"
                summary["auth_failed_reason"] = \
                    self._gate.auth_failed_reason
                return summary
            if self._gate.rate_limited_until > at:
                summary["status"] = "rate_limited"
                summary["retry_after_seconds"] = \
                    self._gate.rate_limited_until - at
                summary["resume_at"] = self._gate.rate_limited_until
                return summary
            if not self._ensure_self_id_locked(at, summary):
                return summary
            for cid in self._config.channel_ids:
                if self._gate.auth_failed:
                    # sink経由の送信egressで認証失敗が確定した。
                    # 以後の取得も行わず即停止する（共有ゲート）。
                    summary["status"] = "auth_failed"
                    summary["auth_failed_reason"] = \
                        self._gate.auth_failed_reason
                    break
                if self._gate.rate_limited_until > at:
                    # sink経由の送信egressで429停止が確定した。
                    summary["status"] = "rate_limited"
                    summary["retry_after_seconds"] = \
                        self._gate.rate_limited_until - at
                    summary["resume_at"] = \
                        self._gate.rate_limited_until
                    break
                state = self._channels[cid]
                if state.next_allowed_at > at:
                    summary["skipped_channels"] += 1
                    if state.status in ("permission_missing",
                                        "channel_not_found"):
                        summary["permission_missing_channels"] \
                            .append(cid)
                    continue
                stop_all = self._poll_channel_locked(
                    state, at, summary)
                if state.status in ("permission_missing",
                                    "channel_not_found"):
                    summary["permission_missing_channels"].append(cid)
                if stop_all:
                    break
            if summary["fetched"] or summary["status"] != "ok" \
                    or summary["permission_missing_channels"] \
                    or summary["error_channels"]:
                self._emit_log({
                    "event": "edge.rest_polling.cycle",
                    **{key: summary[key] for key in (
                        "status", "polled_channels",
                        "skipped_channels", "fetched", "emitted",
                        "duplicates", "stale_dropped", "invalid",
                        "max_delay_seconds", "over_limit",
                        "permission_missing_channels",
                        "error_channels",
                        "backlog_possible")},
                    "detection_delay_limit_seconds": float(
                        self._config.detection_delay_limit_seconds),
                    "provisional": PROVISIONAL,
                    "at": at})
            return summary

    def _poll_channel_locked(self, state: _ChannelState, now: float,
                             summary: dict) -> bool:
        """1チャンネル分。Trueは全停止（429/401）を意味する。"""
        summary["polled_channels"] += 1
        state.last_poll_at = float(now)
        if not state.last_message_id:
            # 初回は現在時刻のsnowflakeを初期カーソルにし、過去履歴を
            # 遡って候補化しない（Gateway再接続が過去を再生しないのと
            # 同じ契約）。空チャンネルでも次周期から新規分を拾える。
            state.last_message_id = snowflake_at(now)
            self._persist_channel_locked(state, now)
        # Discord実APIは after 直後の塊を新しい順で返すため、
        # カーソルを進めながら前方ページングできる。塊の中は
        # _consume_page_locked が古い順へ並べ替えて渡す。
        for _page in range(int(self._config.max_pages_per_poll)):
            cursor_before = state.last_message_id
            try:
                response = self._transport.get_channel_messages(
                    state.channel_id, after_id=cursor_before,
                    limit=int(self._config.page_limit))
            except Exception as exc:
                reason = getattr(
                    exc, "reason_code", "transport_error") \
                    if isinstance(exc, RestTransportError) \
                    else "transport_error"
                self._set_status_locked(state, "error", reason, now)
                summary["error"] = type(exc).__name__
                summary["error_channels"].append(state.channel_id)
                self._backoff_locked(state, now, reason)
                self._persist_channel_locked(state, now)
                return False
            if response.status == 429:
                self._clear_error_locked(state)
                wait = self._enter_rate_limit_locked(
                    response, now, state.channel_id)
                self._set_status_locked(
                    state, "rate_limited", "rate_limited", now)
                state.next_allowed_at = \
                    self._gate.rate_limited_until
                summary["status"] = "rate_limited"
                summary["retry_after_seconds"] = wait
                summary["resume_at"] = \
                    self._gate.rate_limited_until
                self._persist_channel_locked(state, now)
                return True
            if response.status == 401:
                self._clear_error_locked(state)
                self._gate.enter_auth_failed("unauthorized")
                self._set_status_locked(
                    state, "auth_failed", "unauthorized", now)
                summary["status"] = "auth_failed"
                summary["auth_failed_reason"] = \
                    self._gate.auth_failed_reason
                self._emit_log({
                    "event": "edge.rest_polling.auth_failed",
                    "channel_id": state.channel_id,
                    "http_status": 401,
                    "provisional": PROVISIONAL,
                    "at": float(now)})
                self._persist_channel_locked(state, now)
                return True
            if response.status in (403, 404):
                code = None
                if isinstance(response.payload, dict):
                    code = response.payload.get("code")
                reason = _API_ERROR_REASONS.get(
                    code,
                    "missing_access" if response.status == 403
                    else "unknown_channel")
                self._clear_error_locked(state)
                self._set_status_locked(
                    state,
                    "permission_missing" if response.status == 403
                    else "channel_not_found",
                    reason, now)
                state.next_allowed_at = float(now) + float(
                    self._config.permission_recheck_seconds)
                self._persist_channel_locked(state, now)
                return False
            if response.status != 200 \
                    or not isinstance(response.payload, list):
                # 5xx（Discord側障害）とその他非200・不正応答は
                # チャンネル単位指数バックオフの対象（第286波）。
                reason = f"http_{response.status}" \
                    if response.status != 200 \
                    else "invalid_response"
                self._set_status_locked(state, "error", reason, now)
                summary["error_channels"].append(state.channel_id)
                self._backoff_locked(state, now, reason)
                self._persist_channel_locked(state, now)
                return False
            page = response.payload
            state.fetched_total += len(page)
            summary["fetched"] += len(page)
            self._set_status_locked(state, "ok", "", now)
            self._clear_error_locked(state)
            state.next_allowed_at = 0.0
            state.last_success_at = float(now)
            if not self._consume_page_locked(
                    state, page, now, summary):
                self._persist_channel_locked(state, now)
                return False
            self._persist_channel_locked(state, now)
            if len(page) < int(self._config.page_limit):
                return False
            if state.last_message_id == cursor_before:
                # 満杯ページなのにカーソルが進まない（全件重複・不正）。
                # 同じページを無限に取り直さず次周期へ回す。
                summary["backlog_possible"] = True
                return False
        summary["backlog_possible"] = True
        return False

    def _consume_page_locked(self, state: _ChannelState, page: list,
                             now: float, summary: dict) -> bool:
        """ページ内を古い順に候補経路へ渡す。Falseは中断。"""
        def sort_key(raw: object) -> int:
            if isinstance(raw, dict):
                try:
                    return int(str(raw.get("id", "")))
                except (TypeError, ValueError):
                    return -1
            return -1

        limit = float(self._config.detection_delay_limit_seconds)
        for raw in sorted(page, key=sort_key):
            if not isinstance(raw, dict):
                state.invalid_total += 1
                summary["invalid"] += 1
                continue
            message_id = str(raw.get("id", "") or "")
            try:
                numeric_id = int(message_id)
            except (TypeError, ValueError):
                state.invalid_total += 1
                summary["invalid"] += 1
                continue
            try:
                cursor_numeric = int(state.last_message_id or 0)
            except ValueError:
                cursor_numeric = 0
            if numeric_id <= cursor_numeric \
                    or message_id in self._seen:
                state.duplicates_total += 1
                summary["duplicates"] += 1
                continue
            event = normalize_rest_message(
                raw, channel_id=state.channel_id,
                self_author_id=self._self_author_id)
            created_at = float(event.get("created_at") or 0.0)
            delay = max(0.0, float(now) - created_at) \
                if created_at else 0.0
            if self._config.drop_stale_over_limit and delay > limit:
                state.stale_dropped_total += 1
                summary["stale_dropped"] += 1
                summary["over_limit"] += 1
                self._record_delay_locked(state, delay)
                state.last_message_id = message_id
                self._remember_seen_locked(message_id)
                self._persist_channel_locked(state, now)
                continue
            try:
                self._sink(event)
            except Exception as exc:
                # カーソルを進めず次周期で再試行する。本文は残さない。
                self._set_status_locked(
                    state, "error", "sink_failed", now)
                summary["error"] = type(exc).__name__
                if state.channel_id not in summary["error_channels"]:
                    summary["error_channels"].append(state.channel_id)
                # sink失敗は取得失敗ではないため、degraded/
                # fetch_unavailable の継続時間には数えない。
                self._backoff_locked(
                    state, now, "sink_failed", fetch_failure=False)
                return False
            state.emitted_total += 1
            summary["emitted"] += 1
            self._record_delay_locked(state, delay)
            if delay > limit:
                summary["over_limit"] += 1
            current_max = summary["max_delay_seconds"]
            summary["max_delay_seconds"] = delay \
                if current_max is None else max(current_max, delay)
            state.last_message_id = message_id
            self._remember_seen_locked(message_id)
            self._persist_channel_locked(state, now)
        return True

    def _remember_seen_locked(self, message_id: str) -> None:
        self._seen[message_id] = None
        while len(self._seen) > _SEEN_CAPACITY:
            self._seen.pop(next(iter(self._seen)))


class RestEgressTransport:
    """REST送信transport（暫定実装・判断10未承認、第288波）。

    単一egressへ make_sender 経由で注入される送信先であり、
    DiscordTransport面（send_message）だけを持つ。ここへ来る前に
    署名検証・冪等キー台帳・guard（頻度上限・連続投稿制限・
    チャンネル許可・kill switch）は既存経路で済んでおり、本層は
    POST /channels/{id}/messages への写像と失敗分類だけを行う。
    本人DM（dm:<user_id>）はGateway transportと同じ宛先契約で、
    POST /users/@me/channels でDMチャンネルを解決してから送る
    （解決結果はメモリにだけ保持する）。

    失敗意味論（既存egress／pollingと揃える）:
    - 429: 共有ゲートで即全停止し、Retry-After経過まで取り込み・
      送信ともリクエスト自体を行わない。指示はdead letterとなり、
      再開後の再送はdead letter整理経路を通す（即時再試行で
      rate limitを叩き続けないため retryable=False。自動再送は
      既定無効の設定を有効化した時だけ、解除後かつTTL内の分を
      整理経路が戻す。第290波）。
    - 401: 認証失敗として共有ゲートで全停止し、再開はトークン
      差し替え後の再起動だけ。指示はdead letter（unauthorized）。
    - 403/404: そのチャンネルだけ権限不足／不明として可視化し、
      指示はdead letter。他チャンネルは続ける。送信はguardの
      頻度上限で有界であり、各指示は短い期限を持つため、polling
      の再確認待ちで送信自体を止めず、次指示で1回だけ再判定する。
    - 5xx・通信失敗: retryable=Trueで既存egressの試行上限まで
      即時再試行し、尽きればdead letter（Gateway経路と同じ）。
    - その他4xx・不正応答・宛先不正: 即時再試行せずdead letter。
    """

    def __init__(self, transport: RestTransport, *,
                 gate: RestSessionGate | None = None,
                 db_path: str | None = None,
                 log: Callable[[dict], None] | None = None,
                 now_fn: Callable[[], float] = time.time) -> None:
        self._transport = transport
        self._owns_gate = gate is None
        self._gate = gate if gate is not None else RestSessionGate(
            db_path)
        self._log = log
        self._now_fn = now_fn
        self._lock = threading.Lock()
        self._sent_total = 0
        self._failed_total = 0
        self._blocked_total = 0
        self._last_reason_code = ""
        self._last_at = 0.0
        # channel_id -> (status, reason_code, since)
        self._channel_issues: dict[str, tuple[str, str, float]] = {}
        self._dm_channels: dict[str, str] = {}

    # -- 状態表示 ------------------------------------------------------
    def status(self, now: float | None = None) -> dict:
        """本文・宛先本文なしの状態。401/403はここで可視化する。"""
        at = float(self._now_fn() if now is None else now)
        with self._lock:
            issues = dict(self._channel_issues)
            sent, failed, blocked = (self._sent_total,
                                     self._failed_total,
                                     self._blocked_total)
            last_reason, last_at = self._last_reason_code, self._last_at
        return {
            "provisional": PROVISIONAL,
            "provisional_decision": PROVISIONAL_DECISION,
            "transport": "rest",
            "sent_total": sent,
            "failed_total": failed,
            "blocked_total": blocked,
            "auth_failed": self._gate.auth_failed,
            "auth_failed_reason": self._gate.auth_failed_reason,
            "rate_limited": self._gate.rate_limited_until > at,
            "rate_limited_until": self._gate.rate_limited_until,
            "permission_missing_channels": sorted(
                cid for cid, (status, _r, _s) in issues.items()
                if status == "permission_missing"),
            "channel_not_found_channels": sorted(
                cid for cid, (status, _r, _s) in issues.items()
                if status == "channel_not_found"),
            "channel_issues": [
                {"channel_id": cid, "status": status,
                 "reason_code": reason, "since": since}
                for cid, (status, reason, since)
                in sorted(issues.items())],
            "last_reason_code": last_reason,
            "last_at": last_at,
        }

    def close(self) -> None:
        if self._owns_gate:
            self._gate.close()

    # -- 内部 ----------------------------------------------------------
    def _emit_log(self, payload: dict) -> None:
        if self._log is None:
            return
        try:
            self._log(payload)
        except Exception:
            pass  # ログ失敗で送信を止めない

    def _record_failure(self, reason_code: str, now: float, *,
                        blocked: bool = False) -> None:
        with self._lock:
            self._failed_total += 1
            if blocked:
                self._blocked_total += 1
            self._last_reason_code = str(reason_code)
            self._last_at = float(now)

    @staticmethod
    def _numeric_id(value: str) -> str:
        text = str(value or "")
        return text if text.isdigit() and len(text) <= 25 else ""

    def _gate_error(self, now: float) -> DiscordTransportError | None:
        """停止ゲート中なら、リクエストせずに返す失敗を作る。"""
        if self._gate.auth_failed:
            reason = self._gate.auth_failed_reason or "unauthorized"
            self._record_failure(reason, now, blocked=True)
            return DiscordTransportError(
                f"discord rest egress auth failed: {reason}",
                retryable=False, reason_code=reason)
        remaining = self._gate.rate_limit_remaining(now)
        if remaining > 0:
            self._record_failure("rate_limited", now, blocked=True)
            return DiscordTransportError(
                "discord rest egress rate limited",
                retryable=False, retry_after_seconds=remaining,
                reason_code="rate_limited")
        return None

    def _response_error(self, response: RestResponse, *,
                        channel_id: str, now: float,
                        dm_resolution: bool = False
                        ) -> DiscordTransportError:
        """非成功応答を既存意味論へ分類する（本文は残さない）。"""
        status = int(response.status)
        code = None
        if isinstance(response.payload, dict):
            code = response.payload.get("code")
        if status == 429:
            wait = self._gate.enter_rate_limit(response, now)
            self._record_failure("rate_limited", now)
            self._emit_log({
                "event": "edge.rest_egress.rate_limited",
                "channel_id": channel_id,
                "retry_after_seconds": wait,
                "resume_at": self._gate.rate_limited_until,
                "provisional": PROVISIONAL,
                "at": float(now)})
            return DiscordTransportError(
                "discord rest egress rate limited",
                retryable=False, retry_after_seconds=wait,
                reason_code="rate_limited")
        if status == 401:
            self._gate.enter_auth_failed("unauthorized")
            self._record_failure("unauthorized", now)
            self._emit_log({
                "event": "edge.rest_egress.auth_failed",
                "channel_id": channel_id,
                "http_status": 401,
                "provisional": PROVISIONAL,
                "at": float(now)})
            return DiscordTransportError(
                "discord rest egress unauthorized",
                retryable=False, reason_code="unauthorized")
        if status == 403 and not dm_resolution:
            reason = _API_ERROR_REASONS.get(code, "missing_permissions")
            with self._lock:
                self._channel_issues[channel_id] = (
                    "permission_missing", reason, float(now))
            self._record_failure(reason, now)
            self._emit_log({
                "event": "edge.rest_egress.permission_missing",
                "channel_id": channel_id,
                "reason_code": reason,
                "provisional": PROVISIONAL,
                "at": float(now)})
            return DiscordTransportError(
                "discord rest egress permission missing",
                retryable=False, reason_code=reason)
        if status == 404 and not dm_resolution:
            reason = _API_ERROR_REASONS.get(code, "unknown_channel")
            with self._lock:
                self._channel_issues[channel_id] = (
                    "channel_not_found", reason, float(now))
            self._record_failure(reason, now)
            return DiscordTransportError(
                "discord rest egress channel not found",
                retryable=False, reason_code=reason)
        reason = f"http_{status}"
        self._record_failure(reason, now)
        return DiscordTransportError(
            f"discord rest egress rejected status={status}",
            retryable=status >= 500, reason_code=reason)

    def _call(self, fn, *, channel_id: str, now: float,
              dm_resolution: bool = False) -> RestResponse:
        """transport呼び出し。成功応答だけを返し、失敗は分類して投げる。"""
        try:
            response = fn()
        except RestTransportError as exc:
            reason = str(getattr(exc, "reason_code", "")
                         or "transport_error")
            self._record_failure(reason, now)
            raise DiscordTransportError(
                f"discord rest egress transport error: {reason}",
                retryable=reason != "discord_token_unset",
                reason_code=reason) from exc
        except Exception as exc:
            self._record_failure("transport_error", now)
            raise DiscordTransportError(
                "discord rest egress transport error: "
                f"{type(exc).__name__}",
                retryable=True, reason_code="transport_error") from exc
        if int(response.status) not in (200, 201):
            raise self._response_error(
                response, channel_id=channel_id, now=now,
                dm_resolution=dm_resolution)
        return response

    def _resolve_channel(self, channel_id: str,
                         now: float) -> str:
        """宛先を数値チャンネルIDへ解決する。dm: はDM解決を通す。"""
        if channel_id.startswith("dm:"):
            user_id = self._numeric_id(channel_id[3:])
            if not user_id:
                self._record_failure("invalid_channel_id", now)
                raise DiscordTransportError(
                    "discord rest egress invalid dm user id",
                    retryable=False, reason_code="invalid_channel_id")
            with self._lock:
                cached = self._dm_channels.get(user_id, "")
            if cached:
                return cached
            response = self._call(
                lambda: self._transport.create_dm_channel(user_id),
                channel_id=channel_id, now=now, dm_resolution=True)
            resolved = ""
            if isinstance(response.payload, dict):
                resolved = self._numeric_id(
                    str(response.payload.get("id", "") or ""))
            if not resolved:
                self._record_failure("invalid_response", now)
                raise DiscordTransportError(
                    "discord rest egress dm resolution failed",
                    retryable=False, reason_code="invalid_response")
            with self._lock:
                self._dm_channels[user_id] = resolved
            return resolved
        numeric = self._numeric_id(channel_id)
        if not numeric:
            self._record_failure("invalid_channel_id", now)
            raise DiscordTransportError(
                "discord rest egress invalid channel id",
                retryable=False, reason_code="invalid_channel_id")
        return numeric

    # -- DiscordTransport面 ---------------------------------------------
    def send_message(self, request: DiscordSendRequest
                     ) -> DiscordSendResult:
        now = float(self._now_fn())
        gate_error = self._gate_error(now)
        if gate_error is not None:
            raise gate_error
        channel_id = self._resolve_channel(
            str(request.channel_id), now)
        # DM解決で429/401を踏んだ場合も、投稿リクエストは行わない。
        gate_error = self._gate_error(now)
        if gate_error is not None:
            raise gate_error
        # メンション通知抑制（Gateway経路と共通のMentionPolicy）。
        # 生成文中の @everyone/@here/ロール/ユーザーメンションで
        # 通知が飛ばないよう allowed_mentions を必ず明示する。
        # 本文自体は書き換えない。replied_user既定Falseは従来の
        # 未指定時（Discord API既定false）と同挙動。
        payload: dict = {
            "content": request.content,
            "allowed_mentions": request.mention_policy.payload()}
        if request.nonce:
            # Discordのnonceは最大25文字。冪等キーを切り詰めて渡す
            # （Gateway transportと同じ写像。二重投稿防止の正本は
            # 単一egressの冪等キー台帳である）。
            payload["nonce"] = str(request.nonce)[:25]
        if request.reply_to_message_id:
            payload["message_reference"] = {
                "message_id": str(request.reply_to_message_id),
                "channel_id": channel_id,
                "fail_if_not_exists": False,
            }
        response = self._call(
            lambda: self._transport.post_channel_message(
                channel_id, payload),
            channel_id=channel_id, now=now)
        message_id = ""
        if isinstance(response.payload, dict):
            message_id = str(response.payload.get("id", "") or "")
        if not message_id:
            # 投稿が成立したか確定できない応答では即時再試行しない
            # （二重投稿防止）。dead letter整理で扱う。
            self._record_failure("invalid_response", now)
            raise DiscordTransportError(
                "discord rest egress invalid response",
                retryable=False, reason_code="invalid_response")
        with self._lock:
            self._sent_total += 1
            self._channel_issues.pop(channel_id, None)
            self._last_reason_code = ""
            self._last_at = float(now)
        return DiscordSendResult(message_id=message_id,
                                 channel_id=channel_id)


__all__ = [
    "DEFAULT_DETECTION_DELAY_LIMIT_SECONDS",
    "DEFAULT_ERROR_BACKOFF_BASE_SECONDS",
    "DEFAULT_ERROR_BACKOFF_JITTER_RATIO",
    "DEFAULT_ERROR_BACKOFF_MAX_SECONDS",
    "DEFAULT_INTERVAL_SECONDS",
    "PROVISIONAL",
    "PROVISIONAL_DECISION",
    "RestEgressTransport",
    "RestPollingConfig",
    "RestPollingIngestor",
    "RestSessionGate",
    "RestResponse",
    "RestTransport",
    "RestTransportError",
    "normalize_rest_message",
    "snowflake_at",
    "snowflake_epoch",
]
