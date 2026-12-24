"""同意案内→同意ロール付与→オンボーディング案内の合成1周（第282波）。

実Discord接続・実ロール操作・トークンは使わない。案内チャンネル
1583235867827241011 を想定し、案内文生成（AI明示・18歳以上・
撤回方法）→明示操作→同意記録SQLへ同意瞬間を保存→ロール付与判定
（モックegress）→初回案内生成→撤回で即時停止、までを既存
edge.consent / edge.consent_flow 経路で閉じる。
"""
import tempfile
import unittest
from pathlib import Path

from edge.consent import ConsentStore
from edge.consent_flow import (ConsentFlow, build_consent_guide_payload,
                               build_consent_guide_text,
                               build_onboarding_text)
from edge.voice import VOICE_CONSENT_SCOPE

GUIDE = "1583235867827241011"
CONSENT_ROLE = "role-consent-synthetic"
USER = "user-synthetic-1"
GRANT_AT = 1_700_000_100.0
REVOKE_AT = 1_700_000_200.0


class ClosedLoop:
    def __init__(self, tmp, *, adult=True, role_ok=True):
        self.store = ConsentStore(str(Path(tmp) / "edge.db"))
        self.role_requests = []
        self.dropped = []
        self.adult = adult
        self.role_ok = role_ok
        self.flow = ConsentFlow(
            guide_channel_id=GUIDE, consent_role_id=CONSENT_ROLE,
            consent=self.store,
            member_info=lambda event, user_id: (
                frozenset({"role-adult"} if self.adult else set()),
                self.adult),
            role_egress=self._role_egress,
            drop_voice=lambda user_id: self.dropped.append(user_id) or True,
            db_path=str(Path(tmp) / "flow.db"))

    def _role_egress(self, request):
        self.role_requests.append(dict(request))
        if not self.role_ok:
            raise RuntimeError("synthetic role failure")
        return {"ok": True, "status": "requested", "mock": True}

    def close(self):
        self.flow.close()
        self.store.close()


def grant_event(**over):
    event = {"event_id": "ev-grant-1", "channel_id": GUIDE,
             "author_id": USER, "kind": "command",
             "text": "/consent grant", "created_at": GRANT_AT}
    event.update(over)
    return event


class TestGuideText(unittest.TestCase):
    def test_guide_contains_ai_adult_and_revoke(self):
        payload = build_consent_guide_payload(GUIDE)
        self.assertEqual(payload["channel_id"], GUIDE)
        text = payload["content"]
        for needle in ("AI（人工知能）", "人間ではありません", "18歳以上",
                       "/consent grant", "/consent revoke", "✅", "🚫",
                       "撤回は即時", "同意していない方"):
            self.assertIn(needle, text)
        self.assertEqual(payload["grant_custom_id"], "consent:grant")
        self.assertEqual(payload["revoke_custom_id"], "consent:revoke")

    def test_guide_without_channel_fails_closed(self):
        with self.assertRaises(ValueError):
            build_consent_guide_payload("")

    def test_guide_methods_match_extraction_defaults(self):
        # 案内文の表記そのものが候補抽出の既定識別子であること。
        text = build_consent_guide_text()
        self.assertIn("`/consent grant`", text)
        self.assertIn("`/consent revoke`", text)


class TestClosedLoop(unittest.TestCase):
    def test_guide_to_onboarding_to_revoke(self):
        with tempfile.TemporaryDirectory() as tmp:
            loop = ClosedLoop(tmp)
            try:
                # (1) 案内生成
                guide = build_consent_guide_payload(GUIDE)
                self.assertIn("AI（人工知能）", guide["content"])
                self.assertFalse(loop.store.is_consented(
                    USER, VOICE_CONSENT_SCOPE))

                # (2) 案内どおりの明示操作 → 同意瞬間をSQL保存
                result = loop.flow.handle(grant_event(), now=GRANT_AT + 5)
                self.assertEqual(result["status"], "granted", result)
                self.assertTrue(result["recorded"])
                history = loop.store.history(USER, VOICE_CONSENT_SCOPE)
                self.assertEqual(history,
                                 [{"action": "grant", "at": GRANT_AT}])
                self.assertTrue(loop.store.is_consented(
                    USER, VOICE_CONSENT_SCOPE))

                # (3) ロール付与判定（モックegressへ1件、冪等キー付き）
                self.assertEqual(len(loop.role_requests), 1)
                req = loop.role_requests[0]
                self.assertEqual(req["action"], "grant_role")
                self.assertEqual(req["role_id"], CONSENT_ROLE)
                self.assertEqual(req["user_id"], USER)
                self.assertEqual(req["consent_at"], GRANT_AT)
                self.assertIn(str(int(GRANT_AT * 1000)),
                              req["idempotency_key"])

                # (4) 初回案内（オンボーディング）生成
                onboarding = build_onboarding_text(result)
                for needle in ("同意ロールを付与しました", "AI（人工知能）",
                               "18歳以上", "/consent revoke", "即時"):
                    self.assertIn(needle, onboarding)

                # (5) 撤回 → 即時停止（記録・音声消去・ロール剥奪要求）
                revoked = loop.flow.handle(
                    grant_event(event_id="ev-revoke-1",
                                text="/consent revoke",
                                created_at=REVOKE_AT),
                    now=REVOKE_AT + 5)
                self.assertEqual(revoked["status"], "revoked", revoked)
                self.assertTrue(revoked["buffer_dropped"])
                self.assertEqual(loop.dropped, [USER])
                self.assertFalse(loop.store.is_consented(
                    USER, VOICE_CONSENT_SCOPE))
                self.assertEqual(
                    loop.store.history(USER, VOICE_CONSENT_SCOPE),
                    [{"action": "grant", "at": GRANT_AT},
                     {"action": "revoke", "at": REVOKE_AT}])
                self.assertEqual(loop.role_requests[-1]["action"],
                                 "revoke_role")
                # 撤回後は初回案内を出さない。
                self.assertEqual(build_onboarding_text(revoked), "")
            finally:
                loop.close()

    def test_non_adult_gets_no_record_no_role_no_onboarding(self):
        with tempfile.TemporaryDirectory() as tmp:
            loop = ClosedLoop(tmp, adult=False)
            try:
                result = loop.flow.handle(grant_event(), now=GRANT_AT)
                self.assertEqual(result["status"],
                                 "rejected_adult_not_confirmed")
                self.assertFalse(result["recorded"])
                self.assertEqual(loop.store.history(
                    USER, VOICE_CONSENT_SCOPE), [])
                self.assertEqual(loop.role_requests, [])
                self.assertEqual(build_onboarding_text(result), "")
            finally:
                loop.close()

    def test_wrong_channel_and_role_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            loop = ClosedLoop(tmp, role_ok=False)
            try:
                ignored = loop.flow.handle(
                    grant_event(channel_id="999"), now=GRANT_AT)
                self.assertFalse(ignored["handled"])
                self.assertEqual(loop.store.history(
                    USER, VOICE_CONSENT_SCOPE), [])
                # ロール失敗でも同意記録は残り、案内は保留を明示する
                # （付与済みとは言わない）。
                result = loop.flow.handle(grant_event(), now=GRANT_AT)
                self.assertEqual(result["status"], "granted_role_failed")
                self.assertTrue(loop.store.is_consented(
                    USER, VOICE_CONSENT_SCOPE))
                onboarding = build_onboarding_text(result)
                self.assertIn("失敗", onboarding)
                self.assertNotIn("付与しました", onboarding)
            finally:
                loop.close()


if __name__ == "__main__":
    unittest.main()
