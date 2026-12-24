"""edge.consent_flow: 同意案内チャンネルの明示操作から同意記録への導線。

責務: 同意案内チャンネルで起きた明示操作（ボタン／リアクション／
コマンド）だけを機械的に候補抽出し、同意記録SQL（edge.consent の
公開API）へ「同意した瞬間」を保存し、同意ロールの付与／剥奪要求を
単一egress境界へ渡す。撤回は溜まっている音声の即時消去を先に行う。
本文・音声は保持しない。コマンド本文は完全一致の判定にだけ使い、
記録・ログへ残さない。

判定点:
- 案内チャンネル以外、Bot自身、明示操作でないイベントは候補にしない。
- 付与は18歳以上確認（成人ロール等、member_infoが返す確認結果）が
  無ければ記録もロール要求もしない（VC拝聴は原則18歳以上限定。
  音声受信境界でも同じ判定を重ねる）。
- 同じイベントの再配送は event_id で冪等に落とす（同意記録・
  ロール要求を二重にしない）。既に同意中の新規付与操作では同意記録を
  重ねず、最初の同意時刻を正本として保つ。
- ロール要求が失敗しても同意記録は消さない。音声対象は
  「同意ロール＋同意記録＋成人確認」の全部が揃った時だけであり、
  ロール未付与の間は fail-closed のままになる。失敗は結果とログに
  可視化する。

所有state: 処理済み同意操作イベントの台帳（メタデータのみ）。
同意記録そのものの所有は edge.consent、ロール操作の実送信は
注入された role_egress（Discord接続境界／トークン未設定時モック）、
音声バッファの所有は ConsentVoiceBuffer 側であり、ここは公開APIと
注入関数だけを使う。
公開API: build_consent_guide_payload(guide_channel_id, ...) /
         build_consent_guide_text(...) /
         build_onboarding_text(result, ...) /
         extract_consent_candidates(event, ...) /
         ConsentFlow.handle(event, now) / ConsentFlow.stats()
案内文・初回案内は決定的な文字列生成だけを行い、送信はしない
（実送信は単一egress境界の所有）。案内文の付与／撤回方法は
候補抽出の識別子と同一の既定値から組み立て、文面と判定の
食い違いを構造的に防ぐ。
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Callable

from shared.storage import connect, migrate

from .voice import VOICE_CONSENT_SCOPE

# 明示操作の既定識別子。設定で差し替えられるが、案内文面・ボタン配置と
# 一致させるのは導入側の責務であり、ここでは完全一致だけを見る。
DEFAULT_GRANT_CUSTOM_ID = "consent:grant"
DEFAULT_REVOKE_CUSTOM_ID = "consent:revoke"
DEFAULT_GRANT_EMOJI = "✅"
DEFAULT_REVOKE_EMOJI = "🚫"
DEFAULT_GRANT_COMMAND = "/consent grant"
DEFAULT_REVOKE_COMMAND = "/consent revoke"

SOURCE_KINDS = ("button", "reaction", "command")


def build_consent_guide_text(
        *, grant_emoji: str = DEFAULT_GRANT_EMOJI,
        revoke_emoji: str = DEFAULT_REVOKE_EMOJI,
        grant_command: str = DEFAULT_GRANT_COMMAND,
        revoke_command: str = DEFAULT_REVOKE_COMMAND) -> str:
    """同意案内チャンネルへ置く案内文を生成する（送信はしない）。

    AI明示・18歳以上限定・同意の範囲・付与方法・撤回方法と
    撤回時の即時停止を必ず含む。方法の表記は候補抽出が受け付ける
    識別子そのものを使い、案内どおりの操作が必ず候補になる。
    """
    return (
        "【同意のお願い】\n"
        "このBotはAI（人工知能）です。人間ではありません。\n"
        "ボイスチャンネルでの拝聴・文字起こしは、18歳以上確認済みで"
        "同意した方だけが対象です。同意していない方の音声は"
        "対象になりません。\n"
        f"同意する: この案内へ {grant_emoji} リアクションを付けるか、"
        f"このチャンネルで `{grant_command}` と送ってください。"
        "同意した瞬間が記録され、同意ロールが付与されます。\n"
        f"撤回する: {revoke_emoji} リアクションを付けるか、"
        f"{grant_emoji} リアクションを外すか、このチャンネルで "
        f"`{revoke_command}` と送ってください。撤回は即時に反映され、"
        "以後の音声は対象にならず、溜まっている音声も消去されます。\n"
        "同意は任意です。いつでも撤回できます。"
    )


def build_consent_guide_payload(
        guide_channel_id: str, *,
        grant_custom_id: str = DEFAULT_GRANT_CUSTOM_ID,
        revoke_custom_id: str = DEFAULT_REVOKE_CUSTOM_ID,
        grant_emoji: str = DEFAULT_GRANT_EMOJI,
        revoke_emoji: str = DEFAULT_REVOKE_EMOJI,
        grant_command: str = DEFAULT_GRANT_COMMAND,
        revoke_command: str = DEFAULT_REVOKE_COMMAND) -> dict:
    """案内文＋ボタン識別子を、送信境界へ渡せる形で返す。

    チャンネル未設定では案内を出せないため ValueError（fail-closed。
    宛先不明の案内文を生成して流用させない）。
    """
    channel_id = str(guide_channel_id or "")
    if not channel_id:
        raise ValueError("consent_guide_channel_missing")
    return {
        "channel_id": channel_id,
        "content": build_consent_guide_text(
            grant_emoji=grant_emoji, revoke_emoji=revoke_emoji,
            grant_command=grant_command, revoke_command=revoke_command),
        "grant_custom_id": grant_custom_id,
        "revoke_custom_id": revoke_custom_id,
    }


def build_onboarding_text(
        result: dict | None, *,
        grant_emoji: str = DEFAULT_GRANT_EMOJI,
        revoke_emoji: str = DEFAULT_REVOKE_EMOJI,
        revoke_command: str = DEFAULT_REVOKE_COMMAND) -> str:
    """同意付与直後の初回案内を生成する（送信はしない）。

    同意記録が保存されロール付与要求も通った時だけ初回案内を出す。
    ロール付与失敗時は「付与済み」と言わず保留を明示する。
    未成年拒否・撤回・重複・対象外では空文字（案内を出さない）。
    """
    status = str((result or {}).get("status", ""))
    if status == "granted_role_failed":
        return (
            "同意を記録しましたが、同意ロールの付与に失敗しました。"
            "ロールが付くまで音声は対象になりません。"
            "管理者へ連絡してください。")
    if status not in ("granted", "already_consented"):
        return ""
    if not (result or {}).get("role", {}).get("ok"):
        return ""
    return (
        "同意ありがとうございます。同意ロールを付与しました。\n"
        "このBotはAI（人工知能）です。18歳以上確認・同意記録・"
        "同意ロールが揃っている間だけ、ボイスチャンネルでの"
        "拝聴・文字起こしの対象になります。\n"
        f"撤回はいつでもできます: 同意案内チャンネルで "
        f"{revoke_emoji} リアクション、{grant_emoji} リアクションを"
        f"外す、または `{revoke_command}` のいずれかで、即時に"
        "停止し、溜まっている音声も消去されます。"
    )


@dataclass(frozen=True)
class ConsentCandidate:
    """候補抽出を通った明示操作。本文は持たない。"""

    event_id: str
    channel_id: str
    user_id: str
    action: str  # "grant" | "revoke"
    source_kind: str  # "button" | "reaction" | "command"
    created_at: float  # 操作した瞬間（同意時刻として保存する）


def extract_consent_candidates(
        event: dict, *, guide_channel_id: str,
        grant_custom_id: str = DEFAULT_GRANT_CUSTOM_ID,
        revoke_custom_id: str = DEFAULT_REVOKE_CUSTOM_ID,
        grant_emoji: str = DEFAULT_GRANT_EMOJI,
        revoke_emoji: str = DEFAULT_REVOKE_EMOJI,
        grant_command: str = DEFAULT_GRANT_COMMAND,
        revoke_command: str = DEFAULT_REVOKE_COMMAND,
        self_author_id: str = "") -> list[ConsentCandidate]:
    """イベント辞書から同意操作候補を抽出する。対象外は空リスト。

    受け付ける形（正規化済み）:
    - button: kind="button"|"interaction", custom_id が付与/撤回ID
    - reaction: kind="reaction_add" で付与絵文字→付与、撤回絵文字→撤回。
      kind="reaction_remove" で付与絵文字を外す操作も撤回として扱う
      （同意表示を取り消す明示操作のため）。撤回絵文字を外す操作は
      同意を復活させない（付与は明示操作でのみ起きる）。
    - command: kind="command"|"message"、本文が付与/撤回コマンドと
      完全一致（前後空白のみ許容）。部分一致・引用・通常会話は候補に
      しない。
    必須キー: event_id, channel_id, author_id, created_at。
    """
    if not guide_channel_id:
        return []
    event_id = str(event.get("event_id", "") or "")
    channel_id = str(event.get("channel_id", "") or "")
    author_id = str(event.get("author_id", "") or "")
    if not event_id or not author_id or channel_id != guide_channel_id:
        return []
    if event.get("is_bot"):
        return []
    if self_author_id and author_id == self_author_id:
        return []
    kind = str(event.get("kind", "") or "")
    action = ""
    source_kind = ""
    if kind in ("button", "interaction"):
        custom_id = str(event.get("custom_id", "") or "")
        if custom_id == grant_custom_id:
            action, source_kind = "grant", "button"
        elif custom_id == revoke_custom_id:
            action, source_kind = "revoke", "button"
    elif kind in ("reaction_add", "reaction_remove"):
        emoji = str(event.get("emoji", "") or "")
        if kind == "reaction_add" and emoji == grant_emoji:
            action, source_kind = "grant", "reaction"
        elif kind == "reaction_add" and emoji == revoke_emoji:
            action, source_kind = "revoke", "reaction"
        elif kind == "reaction_remove" and emoji == grant_emoji:
            action, source_kind = "revoke", "reaction"
    elif kind in ("command", "message", ""):
        text = str(event.get("text", "") or "").strip()
        if text == grant_command:
            action, source_kind = "grant", "command"
        elif text == revoke_command:
            action, source_kind = "revoke", "command"
    if not action:
        return []
    try:
        created_at = float(event.get("created_at", 0.0) or 0.0)
    except (TypeError, ValueError):
        created_at = 0.0
    return [ConsentCandidate(
        event_id=event_id, channel_id=channel_id, user_id=author_id,
        action=action, source_kind=source_kind, created_at=created_at)]


class ConsentFlow:
    """候補→同意記録→ロール要求→（撤回時）音声即時消去の配線。

    注入面:
    - consent: grant/revoke/is_consented/history を持つ同意記録の正本
    - member_info(event, user_id) -> (ロールID集合, 18歳以上確認済みか)
    - role_egress(request: dict) -> dict: 単一egress境界への
      ロール付与/剥奪要求。失敗時は例外（結果に error 種別だけ残す）
    - drop_voice(user_id) -> bool: 溜まっている音声の即時消去
    - log(payload): メタデータのみの構造化ログ
    """

    def __init__(self, *, guide_channel_id: str, consent_role_id: str,
                 consent, member_info: Callable, role_egress: Callable,
                 drop_voice: Callable[[str], bool] | None = None,
                 log: Callable[[dict], None] | None = None,
                 db_path: str | None = None,
                 scope: str = VOICE_CONSENT_SCOPE,
                 self_author_id: str = "",
                 grant_custom_id: str = DEFAULT_GRANT_CUSTOM_ID,
                 revoke_custom_id: str = DEFAULT_REVOKE_CUSTOM_ID,
                 grant_emoji: str = DEFAULT_GRANT_EMOJI,
                 revoke_emoji: str = DEFAULT_REVOKE_EMOJI,
                 grant_command: str = DEFAULT_GRANT_COMMAND,
                 revoke_command: str = DEFAULT_REVOKE_COMMAND) -> None:
        self._guide_channel_id = str(guide_channel_id or "")
        self._consent_role_id = str(consent_role_id or "")
        self._consent = consent
        self._member_info = member_info
        self._role_egress = role_egress
        self._drop_voice = drop_voice or (lambda user_id: False)
        self._log = log or (lambda payload: None)
        self._scope = scope
        self._self_author_id = self_author_id
        self._extract_kwargs = {
            "grant_custom_id": grant_custom_id,
            "revoke_custom_id": revoke_custom_id,
            "grant_emoji": grant_emoji,
            "revoke_emoji": revoke_emoji,
            "grant_command": grant_command,
            "revoke_command": revoke_command,
            "self_author_id": self_author_id,
        }
        self._handle_lock = threading.Lock()
        self._counts = {"granted": 0, "revoked": 0,
                        "rejected_adult": 0, "duplicate_event": 0,
                        "already_consented": 0, "already_revoked": 0,
                        "role_request_failed": 0, "ignored": 0}
        self._lock = threading.Lock()
        self._processed: set[str] = set()
        self._conn = connect(db_path) if db_path else None
        if self._conn is not None:
            with self._lock:
                migrate(self._conn, [(1, [
                    "CREATE TABLE IF NOT EXISTS consent_flow_events ("
                    " event_id TEXT PRIMARY KEY,"
                    " user_id TEXT NOT NULL,"
                    " action TEXT NOT NULL,"
                    " source_kind TEXT NOT NULL,"
                    " result TEXT NOT NULL,"
                    " at REAL NOT NULL)",
                ])], namespace="edge.consent_flow")
                self._processed = {row[0] for row in self._conn.execute(
                    "SELECT event_id FROM consent_flow_events")}

    @property
    def enabled(self) -> bool:
        return bool(self._guide_channel_id and self._consent_role_id)

    @property
    def disabled_reason(self) -> str:
        if not self._guide_channel_id:
            return "consent_guide_channel_missing"
        if not self._consent_role_id:
            return "consent_role_missing"
        return ""

    def stats(self) -> dict:
        with self._lock:
            return {"enabled": self.enabled,
                    "disabled_reason": self.disabled_reason,
                    "guide_channel_id": self._guide_channel_id,
                    "counts": dict(self._counts),
                    "processed_events": len(self._processed)}

    def _record_processed(self, candidate: ConsentCandidate,
                          result: str, at: float) -> None:
        with self._lock:
            self._processed.add(candidate.event_id)
            if self._conn is not None:
                self._conn.execute(
                    "INSERT OR IGNORE INTO consent_flow_events"
                    "(event_id, user_id, action, source_kind, result, at)"
                    " VALUES (?, ?, ?, ?, ?, ?)",
                    (candidate.event_id, candidate.user_id,
                     candidate.action, candidate.source_kind, result,
                     float(at)))
                self._conn.commit()

    def _request_role(self, candidate: ConsentCandidate,
                      consent_at: float) -> dict:
        """ロール付与/剥奪を単一egress境界へ要求する。本文は渡さない。"""
        request = {
            "action": "grant_role" if candidate.action == "grant"
                      else "revoke_role",
            "user_id": candidate.user_id,
            "role_id": self._consent_role_id,
            "channel_id": candidate.channel_id,
            "source_kind": candidate.source_kind,
            # 冪等キー: 同じ同意時刻に対する要求は再送しても1回分。
            "idempotency_key": (
                f"consent-role:{candidate.action}:{candidate.user_id}:"
                f"{int(consent_at * 1000)}"),
            "consent_at": consent_at,
        }
        try:
            result = self._role_egress(request) or {}
        except Exception as exc:  # 失敗は可視化し、同意記録は残す
            with self._lock:
                self._counts["role_request_failed"] += 1
            return {"ok": False, "status": "failed",
                    "error": type(exc).__name__}
        return {"ok": bool(result.get("ok", True)),
                "status": str(result.get("status", "requested")),
                "mock": bool(result.get("mock", False))}

    def handle(self, event: dict,
               now: float | None = None) -> dict:
        """1イベントを処理する。候補でなければ handled=False。

        戻り値はメタデータのみ（本文・音声・秘密を含まない）。
        """
        at_now = time.time() if now is None else float(now)
        if not self.enabled:
            return {"handled": False, "reason": self.disabled_reason}
        candidates = extract_consent_candidates(
            event, guide_channel_id=self._guide_channel_id,
            **self._extract_kwargs)
        if not candidates:
            with self._lock:
                self._counts["ignored"] += 1
            return {"handled": False, "reason": "not_consent_action"}
        # 同一ユーザーの付与/撤回が並行して順序が入れ替わらないよう、
        # 候補処理は直列化する（ロール要求の同期待ちを含む）。
        with self._handle_lock:
            return self._handle_candidate(event, candidates[0], at_now)

    def _handle_candidate(self, event: dict,
                          candidate: ConsentCandidate,
                          at_now: float) -> dict:
        # 同意した瞬間 = 明示操作の時刻。欠けていれば処理時刻を使う。
        action_at = candidate.created_at if candidate.created_at > 0 \
            else at_now
        with self._lock:
            duplicate = candidate.event_id in self._processed
            if duplicate:
                self._counts["duplicate_event"] += 1
        if duplicate:
            return {"handled": True, "status": "duplicate_event",
                    "action": candidate.action,
                    "source_kind": candidate.source_kind,
                    "user_id": candidate.user_id, "at": action_at}

        if candidate.action == "grant":
            result = self._grant(event, candidate, action_at)
        else:
            result = self._revoke(candidate, action_at)
        self._record_processed(candidate, result["status"], action_at)
        self._log({"event": "edge.consent_flow.result",
                   "event_id": candidate.event_id,
                   "user_id": candidate.user_id,
                   "action": candidate.action,
                   "source_kind": candidate.source_kind,
                   "status": result["status"],
                   "role_status": result.get("role", {}).get("status", ""),
                   "buffer_dropped": bool(
                       result.get("buffer_dropped", False)),
                   "at": action_at})
        return result

    def _grant(self, event: dict, candidate: ConsentCandidate,
               action_at: float) -> dict:
        _roles, adult = self._member_info(event, candidate.user_id)
        if not adult:
            # 18歳以上確認なし: 同意記録もロール要求もしない。
            with self._lock:
                self._counts["rejected_adult"] += 1
            return {"handled": True, "status": "rejected_adult_not_confirmed",
                    "action": "grant", "source_kind": candidate.source_kind,
                    "user_id": candidate.user_id, "at": action_at,
                    "recorded": False, "role": {"ok": False,
                                                "status": "not_requested"}}
        already = self._consent.is_consented(candidate.user_id, self._scope)
        if already:
            # 最初の同意時刻を正本として保ち、記録は重ねない。
            # ロールだけは欠けている可能性があるため再要求する
            # （冪等キーは最初の同意時刻で固定される）。
            history = self._consent.history(candidate.user_id, self._scope)
            consent_at = next(
                (h["at"] for h in reversed(history)
                 if h["action"] == "grant"), action_at)
            with self._lock:
                self._counts["already_consented"] += 1
            role = self._request_role(candidate, consent_at)
            return {"handled": True, "status": "already_consented",
                    "action": "grant", "source_kind": candidate.source_kind,
                    "user_id": candidate.user_id, "at": consent_at,
                    "recorded": False, "role": role}
        # 同意した瞬間を先にSQLへ保存してからロールを要求する。
        self._consent.grant(candidate.user_id, self._scope, action_at)
        with self._lock:
            self._counts["granted"] += 1
        role = self._request_role(candidate, action_at)
        return {"handled": True,
                "status": "granted" if role["ok"] else "granted_role_failed",
                "action": "grant", "source_kind": candidate.source_kind,
                "user_id": candidate.user_id, "at": action_at,
                "recorded": True, "role": role}

    def _revoke(self, candidate: ConsentCandidate,
                action_at: float) -> dict:
        was_consented = self._consent.is_consented(
            candidate.user_id, self._scope)
        if was_consented:
            self._consent.revoke(candidate.user_id, self._scope, action_at)
            with self._lock:
                self._counts["revoked"] += 1
            status = "revoked"
        else:
            with self._lock:
                self._counts["already_revoked"] += 1
            status = "already_revoked"
        # 撤回は音声消去を最優先する。ロール剥奪要求の成否によらず、
        # 溜まっている音声はこの場でゼロ上書きして消す。
        dropped = bool(self._drop_voice(candidate.user_id))
        role = self._request_role(candidate, action_at)
        if status == "revoked" and not role["ok"]:
            status = "revoked_role_failed"
        return {"handled": True, "status": status,
                "action": "revoke", "source_kind": candidate.source_kind,
                "user_id": candidate.user_id, "at": action_at,
                "recorded": was_consented, "buffer_dropped": dropped,
                "role": role}

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
