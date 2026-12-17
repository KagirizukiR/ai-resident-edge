"""edge.pinned_classifier: 固定事実候補の機械判定（LLMなし）。

責務: 発言1件が固定事実（safety / prohibition / promise / reservation）に
当たるか、登録経路（自動登録 / 本人・運用者確認 / 棄却）を決定的規則で
判定する。stateを持たない純粋関数だけを置く。登録・確認・解除の実行は
edge.pinned_registration が所有し、固定事実の保持は edge.memory が所有する。

判定原則（非対称リスクで決める）:
- safety / prohibition の本人明示申告は自動登録する。取りこぼし（アレル
  ギー事実の脱落）は実害方向、誤登録は「避ける」方向で害が小さいため。
- promise / reservation は店側の義務・席の確保を生むため、自由文からは
  自動登録しない。運用者の明示登録か、予約システム等の構造化イベント
  （actor_role="system"）だけが自動登録でき、それ以外は確認待ち。
- 第三者申告・伝聞・推量・仮定・質問・否定・解消済みは自動登録しない。
  本人確認が取れるものは確認待ち、事実でないもの（仮定・質問・否定・
  解消）は棄却する。好み（「嫌い」だけ）は固定事実にせず通常記憶へ。
- 運用者（actor_role="operator"）の明示登録指示は分類信号があれば
  自動登録する。運用者が分類を明示した場合は分類器を介さない経路
  （pinned_registration.register_explicit）を使う。
"""
from __future__ import annotations

import re
from dataclasses import dataclass

# 判定結果。auto=即登録、confirm=本人/運用者確認待ち、reject=固定事実にしない。
DECISIONS = ("auto", "confirm", "reject")

_SAFETY = (
    "アレルギー", "アレルゲン", "持病", "禁忌", "発作", "糖尿病",
    "高血圧", "喘息", "ぜんそく", "服薬", "薬を飲んで", "妊娠中",
    "食べると体調", "飲むと体調", "倒れてしまう", "救急",
)
_PROHIBITION = (
    "しないで", "出さないで", "入れないで", "触らないで", "連絡しないで",
    "送らないで", "呼ばないで", "禁止", "絶対にやめて", "やめてください",
    "避けてください", "避けてほしい",
)
_PROMISE = (
    "約束", "次回無料", "次回1杯無料", "無料にします", "割引します",
    "保証します", "必ず用意", "必ずご用意", "お約束",
)
_RESERVATION = (
    "予約確定", "予約が確定", "席を確保", "席確保", "ご予約を承",
    "予約を受け付け", "予約完了", "予約をキャンセル", "予約の変更",
)
# 事実でない／もう有効でない言い方。自動登録を構造的に閉じる。
_NEGATED = (
    "ではない", "じゃない", "ではありません", "じゃありません",
    "治った", "治りました", "もう大丈夫", "解除して", "解除しました",
    "取り消して", "キャンセル", "やっぱりなし", "なくなった",
)
_HYPOTHETICAL = ("もし", "だったら", "かもしれない", "かも知れない",
                 "例えば", "たとえば", "仮に")
_HEARSAY = ("と言っていた", "と言ってた", "らしい", "そうです",
            "と聞いた", "だって")
_THIRD_PARTY = ("彼は", "彼女は", "友達が", "友人が", "あの人は",
                "息子が", "娘が", "夫が", "妻が", "母が", "父が")
_QUESTION = ("ですか", "ますか", "でしょうか", "？", "?")
_PREFERENCE_ONLY = ("嫌い", "苦手", "好きじゃない", "好みじゃない")
_EXPLICIT_SELF = ("私は", "わたしは", "僕は", "俺は", "自分は")
_EXPLICIT_REQUEST = ("覚えておいて", "覚えてください", "記録して",
                     "登録して", "メモして")

_CATEGORY_SIGNALS = (
    ("safety", _SAFETY),
    ("prohibition", _PROHIBITION),
    ("promise", _PROMISE),
    ("reservation", _RESERVATION),
)
_DATE_RE = re.compile(r"\d{1,2}月\d{1,2}日|\d{1,2}:\d{2}|\d{1,2}時")


@dataclass(frozen=True)
class Classification:
    category: str | None
    decision: str  # auto | confirm | reject
    reasons: tuple[str, ...]
    signals: tuple[str, ...]


def _hits(text: str, words: tuple[str, ...]) -> tuple[str, ...]:
    return tuple(w for w in words if w in text)


def has_third_party_marker(text: str) -> bool:
    """「彼は」「友達が」等、主体が発言者でないことを示す言い方か。

    入口が主体（メンション）未特定のまま発言者本人の候補へ
    誤帰属させないための機械判定。主体の特定自体はしない。
    """
    return bool(_hits((text or "").strip(), _THIRD_PARTY))


def classify(text: str, actor_role: str = "self") -> Classification:
    """発言1件を判定する。actor_role: self / operator / system / third_party。

    subject（事実の主体）が発言者本人でない場合は actor_role="third_party"
    として呼ぶこと（主体照合は呼び出し側の機械判定が担う）。
    """
    body = (text or "").strip()
    if not body:
        return Classification(None, "reject", ("empty",), ())
    matched = [(cat, _hits(body, words))
               for cat, words in _CATEGORY_SIGNALS]
    matched = [(cat, hits) for cat, hits in matched if hits]
    if not matched:
        if _hits(body, _PREFERENCE_ONLY):
            return Classification(None, "reject",
                                  ("preference_only_not_pinned",), ())
        return Classification(None, "reject", ("no_category_signal",), ())
    # 安全が最優先。複数分類に当たる場合は安全側へ寄せ、確認を挟む。
    category, signals = matched[0]
    multi = len(matched) > 1
    reasons: list[str] = [f"signal:{category}"]
    if multi:
        reasons.append("multi_category")

    negated = _hits(body, _NEGATED)
    if negated:
        # 「アレルギーではない」「治った」は新規登録でなく、既存固定事実
        # の解除・訂正候補。自動では消さず確認待ちにし、解除経路へ回す。
        return Classification(category, "confirm",
                              tuple(reasons + ["negation_or_resolved",
                                               "route:unpin_or_correct"]),
                              signals)
    if _hits(body, _HYPOTHETICAL):
        return Classification(category, "reject",
                              tuple(reasons + ["hypothetical"]), signals)
    if _hits(body, _QUESTION) and not _hits(body, _EXPLICIT_REQUEST):
        return Classification(category, "reject",
                              tuple(reasons + ["question"]), signals)

    if actor_role == "system":
        # 予約システム等の構造化イベント。自由文の推測ではない。
        return Classification(category, "auto",
                              tuple(reasons + ["structured_system_event"]),
                              signals)
    if actor_role == "operator":
        return Classification(category, "auto",
                              tuple(reasons + ["operator_explicit"]), signals)
    if actor_role == "third_party" or _hits(body, _THIRD_PARTY) \
            or _hits(body, _HEARSAY):
        return Classification(category, "confirm",
                              tuple(reasons + ["third_party_or_hearsay",
                                               "needs_subject_confirmation"]),
                              signals)
    # 本人申告。
    if category in ("safety", "prohibition"):
        explicit = bool(_hits(body, _EXPLICIT_SELF)
                        or _hits(body, _EXPLICIT_REQUEST)
                        or category == "prohibition")
        if explicit and not multi:
            return Classification(category, "auto",
                                  tuple(reasons + ["self_declared",
                                                   "asymmetric_safety"]),
                                  signals)
        return Classification(category, "confirm",
                              tuple(reasons + ["self_declared_weak"]),
                              signals)
    # promise / reservation の本人自由文は店側義務を生むため確認待ち。
    if category == "reservation" and not _DATE_RE.search(body):
        reasons.append("reservation_without_datetime")
    return Classification(category, "confirm",
                          tuple(reasons + ["obligation_needs_confirmation"]),
                          signals)
