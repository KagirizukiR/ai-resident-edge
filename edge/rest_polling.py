"""edge.rest_polling: Discord REST polling取り込み層（暫定実装）。

【暫定実装・判断10未承認】本モジュールは「REST polling可・検知遅れ
上限は現行維持」という判断10の推奨案に基づく暫定実装であり、採用
確定ではない。既定は無効で、設定 ``edge.rest_polling.enabled=true``
を明示した時だけ常駐入口が組み立てる。判断10が承認されるまで実
Discordへ接続して運用してはならない（合成モックでの実走のみ）。

責務: 対象チャンネルのメッセージ履歴をRESTで一定間隔取得し、新規分
だけを既存の候補抽出入力形（normalize_gateway_eventと同形）へ写して
sink（常駐入口の _route_event）へ渡す。Gateway経路（discord_liveの
on_message）とは取り込み境界で切替可能であり、候補抽出・機械検知・
guard・egress・SQL記憶の所有は既存モジュールのまま変えない。本文は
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
- 検知遅れの集計（件数・合計・最大・直近・上限超過件数）
- rate limit停止の解除時刻（再起動しても即再開して叩かないため）

ネットワーク能力は持たない。実REST送信はDiscord接続境界
（edge.discord_live.DiscordRestClient）だけが行い、ここは注入された
transportの向こう側を呼ぶだけである（egress_scanの単一境界を守る）。

検知遅れ上限の既定600秒は現行の影武者判定上限
（core側 ops.shadow.MAX_DETECTION_DELAY_SECONDS）と同値であり、
判断10の「上限は現行維持」に従う。Edgeはcoreをimportできないため
値だけをここに写し、変更は判断を経て両方を揃えること。
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Protocol

from shared.storage import connect, migrate

from .discord_adapter import normalize_gateway_event

# 暫定実装であることの機械可読な印。ログ・statusへそのまま出す。
PROVISIONAL = True
PROVISIONAL_DECISION = "decision_10_unapproved"

# 現行の検知遅れ上限（秒）。判断10「上限は現行維持」の写し。
DEFAULT_DETECTION_DELAY_LIMIT_SECONDS = 600.0
DEFAULT_INTERVAL_SECONDS = 30.0
DEFAULT_PAGE_LIMIT = 100
DEFAULT_MAX_PAGES_PER_POLL = 5
DEFAULT_PERMISSION_RECHECK_SECONDS = 300.0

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
    error_backoff_base_seconds: float = 30.0
    error_backoff_max_seconds: float = 600.0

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
])]

_CHANNEL_COLUMNS = (
    "last_message_id", "status", "reason_code", "status_since",
    "last_poll_at", "last_success_at", "next_allowed_at",
    "consecutive_errors", "fetched_total", "emitted_total",
    "duplicates_total", "stale_dropped_total", "invalid_total",
    "delay_count", "delay_sum", "delay_max", "delay_over_limit_total",
    "last_delay_seconds",
)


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
                 now_fn: Callable[[], float] = time.time) -> None:
        self._config = config
        self._transport = transport
        self._sink = sink
        self._log = log
        self._now_fn = now_fn
        self._lock = threading.Lock()
        self._channels: dict[str, _ChannelState] = {
            cid: _ChannelState(channel_id=cid)
            for cid in config.channel_ids}
        self._seen: dict[str, None] = {}
        self._self_author_id = str(config.self_author_id or "")
        self._auth_failed = False
        self._auth_failed_reason = ""
        self._rate_limited_until = 0.0
        self._global_next_allowed_at = 0.0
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
        row = self._conn.execute(
            "SELECT value FROM rest_polling_global"
            " WHERE key = 'rate_limited_until'").fetchone()
        if row:
            try:
                self._rate_limited_until = float(row[0] or 0.0)
            except (TypeError, ValueError):
                self._rate_limited_until = 0.0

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

    def _persist_rate_limit_locked(self, now: float) -> None:
        if self._conn is None:
            return
        self._conn.execute(
            "INSERT INTO rest_polling_global (key, value, updated_at)"
            " VALUES ('rate_limited_until', ?, ?)"
            " ON CONFLICT(key) DO UPDATE SET"
            " value = excluded.value,"
            " updated_at = excluded.updated_at",
            (repr(float(self._rate_limited_until)), float(now)))
        self._conn.commit()

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    # -- 状態表示 ------------------------------------------------------
    def status(self, now: float | None = None) -> dict:
        """本文・著者情報なしの状態。権限不足はここで可視化する。"""
        at = float(self._now_fn() if now is None else now)
        with self._lock:
            channels = []
            missing = []
            for cid in self._config.channel_ids:
                state = self._channels[cid]
                if state.status in ("permission_missing",
                                    "channel_not_found"):
                    missing.append(cid)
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
                "auth_failed": self._auth_failed,
                "auth_failed_reason": self._auth_failed_reason,
                "rate_limited": self._rate_limited_until > at,
                "rate_limited_until": self._rate_limited_until,
                "self_author_id_present": bool(self._self_author_id),
                "permission_missing_channels": missing,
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

    @staticmethod
    def _retry_after_seconds(response: RestResponse) -> float:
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

    def _enter_rate_limit_locked(self, response: RestResponse,
                                 now: float, channel_id: str) -> float:
        """429で即停止する。再開条件は retry_after 経過後の次周期。"""
        wait = self._retry_after_seconds(response)
        self._rate_limited_until = max(
            self._rate_limited_until, float(now) + wait)
        self._persist_rate_limit_locked(now)
        self._emit_log({
            "event": "edge.rest_polling.rate_limited",
            "channel_id": channel_id,
            "retry_after_seconds": wait,
            "resume_at": self._rate_limited_until,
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

    def _backoff_locked(self, state: _ChannelState, now: float) -> None:
        state.consecutive_errors += 1
        wait = min(
            float(self._config.error_backoff_max_seconds),
            float(self._config.error_backoff_base_seconds)
            * (2 ** (state.consecutive_errors - 1)))
        state.next_allowed_at = float(now) + wait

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
            return False
        try:
            response = self._transport.get_current_user()
        except Exception as exc:
            self._global_next_allowed_at = float(now) + float(
                self._config.error_backoff_base_seconds)
            summary["status"] = "error"
            summary["error"] = type(exc).__name__
            return False
        if response.status == 429:
            wait = self._enter_rate_limit_locked(response, now, "")
            summary["status"] = "rate_limited"
            summary["retry_after_seconds"] = wait
            return False
        if response.status in (401, 403):
            self._auth_failed = True
            self._auth_failed_reason = (
                "unauthorized" if response.status == 401
                else "forbidden")
            summary["status"] = "auth_failed"
            summary["auth_failed_reason"] = self._auth_failed_reason
            self._emit_log({
                "event": "edge.rest_polling.auth_failed",
                "http_status": response.status,
                "provisional": PROVISIONAL,
                "at": float(now)})
            return False
        payload = response.payload
        if response.status != 200 or not isinstance(payload, dict) \
                or not payload.get("id"):
            self._global_next_allowed_at = float(now) + float(
                self._config.error_backoff_base_seconds)
            summary["status"] = "error"
            summary["http_status"] = response.status
            return False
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
        """
        at = float(self._now_fn() if now is None else now)
        summary: dict = {
            "status": "ok", "provisional": PROVISIONAL,
            "polled_channels": 0, "skipped_channels": 0,
            "fetched": 0, "emitted": 0, "duplicates": 0,
            "stale_dropped": 0, "invalid": 0,
            "max_delay_seconds": None, "over_limit": 0,
            "permission_missing_channels": [],
            "backlog_possible": False, "at": at,
        }
        with self._lock:
            self._poll_cycles += 1
            if self._auth_failed:
                summary["status"] = "auth_failed"
                summary["auth_failed_reason"] = \
                    self._auth_failed_reason
                return summary
            if self._rate_limited_until > at:
                summary["status"] = "rate_limited"
                summary["retry_after_seconds"] = \
                    self._rate_limited_until - at
                summary["resume_at"] = self._rate_limited_until
                return summary
            if not self._ensure_self_id_locked(at, summary):
                return summary
            for cid in self._config.channel_ids:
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
                    or summary["permission_missing_channels"]:
                self._emit_log({
                    "event": "edge.rest_polling.cycle",
                    **{key: summary[key] for key in (
                        "status", "polled_channels",
                        "skipped_channels", "fetched", "emitted",
                        "duplicates", "stale_dropped", "invalid",
                        "max_delay_seconds", "over_limit",
                        "permission_missing_channels",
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
                self._set_status_locked(
                    state, "error",
                    getattr(exc, "reason_code", "transport_error")
                    if isinstance(exc, RestTransportError)
                    else "transport_error", now)
                summary["error"] = type(exc).__name__
                self._backoff_locked(state, now)
                self._persist_channel_locked(state, now)
                return False
            if response.status == 429:
                wait = self._enter_rate_limit_locked(
                    response, now, state.channel_id)
                self._set_status_locked(
                    state, "rate_limited", "rate_limited", now)
                state.next_allowed_at = self._rate_limited_until
                summary["status"] = "rate_limited"
                summary["retry_after_seconds"] = wait
                summary["resume_at"] = self._rate_limited_until
                self._persist_channel_locked(state, now)
                return True
            if response.status == 401:
                self._auth_failed = True
                self._auth_failed_reason = "unauthorized"
                self._set_status_locked(
                    state, "auth_failed", "unauthorized", now)
                summary["status"] = "auth_failed"
                summary["auth_failed_reason"] = \
                    self._auth_failed_reason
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
                self._set_status_locked(
                    state, "error", f"http_{response.status}", now)
                self._backoff_locked(state, now)
                self._persist_channel_locked(state, now)
                return False
            page = response.payload
            state.fetched_total += len(page)
            summary["fetched"] += len(page)
            self._set_status_locked(state, "ok", "", now)
            state.consecutive_errors = 0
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
                self._backoff_locked(state, now)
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


__all__ = [
    "DEFAULT_DETECTION_DELAY_LIMIT_SECONDS",
    "DEFAULT_INTERVAL_SECONDS",
    "PROVISIONAL",
    "PROVISIONAL_DECISION",
    "RestPollingConfig",
    "RestPollingIngestor",
    "RestResponse",
    "RestTransport",
    "RestTransportError",
    "normalize_rest_message",
    "snowflake_at",
    "snowflake_epoch",
]
