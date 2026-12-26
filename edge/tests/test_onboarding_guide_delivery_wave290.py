"""同意案内・初回案内の配送配線（レーンC第290波）。

顧客導入通し合成で検出した欠落の回帰: 案内文・初回案内は生成
だけが存在し配送経路が無かった。Edge入口が案内文を1回だけ配送
し（再起動で再投稿しない）、付与直後に初回案内を配送し、kill
switch中は配送しないことを、モックsinkで固定する。
実Discord接続・トークン・Groq実呼出は使わない。
"""
import hashlib
import json
import tempfile
import time
import unittest
from pathlib import Path

from shared.signing import derive_public_key, encode_key
from tools.run_service import build_edge_service

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
ENV = {"AI_RESIDENT_TENANT_TOKEN": "test-tenant-token-value",
       "AI_RESIDENT_VERIFY_PUBLIC_KEY": encode_key(
           derive_public_key(PRIVATE_KEY))}
GUIDE = "c-consent"
BASE = 1_700_000_000.0


def make_config(workdir):
    return {"tenant_id": "tenant-guide-test", "edge": {
        "db_path": f"{workdir}/edge.db",
        "consent_role_id": "role-consent",
        "tenant_token": "env:AI_RESIDENT_TENANT_TOKEN",
        "verify_public_key": "env:AI_RESIDENT_VERIFY_PUBLIC_KEY",
        "channels": [{"channel_id": "c1", "kind": "text", "purpose": "general"},
                     {"channel_id": "v1", "kind": "voice", "purpose": "voice_chat"}],
        "core_connection": {"host": "127.0.0.1", "port": 9},
        "discord": {"guild_id": "g1", "adult_role_id": "role-adult"},
        "egress": {"mode": "mock"},
        "voice": {"enabled": False},
        "notes": {"enabled": False},
        "status": {"enabled": False},
        "consent_guide": {"channel_id": GUIDE},
        "worker": {"pending_interval_seconds": 30.0,
                   "heartbeat_interval_seconds": 30.0,
                   "tick_seconds": 0.1},
    }}


def sink_rows(service):
    path = Path(service.mock_sink_path)
    if not path.exists():
        return []
    return [json.loads(line) for line in
            path.read_text(encoding="utf-8").splitlines() if line.strip()]


def build(tmp, logs):
    return build_edge_service(
        make_config(tmp), environ=ENV, log=logs.append,
        member_info=lambda user_id: (frozenset({"role-adult"}), True))


class TestGuideDelivery290(unittest.TestCase):
    def test_guide_once_onboarding_and_restart_no_repost(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            service = build(tmp, logs)
            service.start()
            try:
                deadline = time.time() + 10
                rows = []
                while time.time() < deadline:
                    rows = [r for r in sink_rows(service)
                            if r["action"] == "consent_guide"]
                    if rows:
                        break
                    time.sleep(0.1)
                self.assertEqual(len(rows), 1, sink_rows(service))
                self.assertEqual(rows[0]["channel_id"], GUIDE)
                self.assertEqual(rows[0]["model"], "system-notice")
                # 周期tickを重ねても再投稿しない。
                self.assertEqual(
                    service._consent_guide_tick(time.time())["status"],
                    "already_delivered")
                self.assertEqual(len([r for r in sink_rows(service)
                                      if r["action"] == "consent_guide"]),
                                 1)
                # 付与直後に初回案内が配送される。
                grant = {"event_id": "evt-grant-1", "channel_id": GUIDE,
                         "author_id": "user-1", "kind": "command",
                         "text": "/consent grant", "created_at": BASE}
                result = service.handle_consent_event(grant, now=BASE + 3)
                self.assertEqual(result["status"], "granted", result)
                self.assertEqual(
                    result["onboarding_delivery"]["status"], "delivered")
                onboarding = [r for r in sink_rows(service)
                              if r["action"] == "onboarding"]
                self.assertEqual(len(onboarding), 1)
                self.assertEqual(onboarding[0]["channel_id"], GUIDE)
                # 再配送では初回案内を重ねない。
                again = service.handle_consent_event(grant, now=BASE + 4)
                self.assertEqual(again["status"], "duplicate_event")
                self.assertEqual(len([r for r in sink_rows(service)
                                      if r["action"] == "onboarding"]),
                                 1)
            finally:
                service.stop()
            # 再起動しても案内文は再投稿されない（永続マーカー）。
            logs2 = []
            service2 = build(tmp, logs2)
            try:
                self.assertEqual(
                    service2._consent_guide_tick(time.time())["status"],
                    "already_delivered")
                self.assertEqual(len([r for r in sink_rows(service2)
                                      if r["action"] == "consent_guide"]),
                                 1)
            finally:
                service2.stop()

    def test_kill_switch_blocks_guide_until_cleared(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            service = build(tmp, logs)
            try:
                service.guard.set_kill_switch(True)
                delivery = service._consent_guide_tick(BASE)
                self.assertEqual(delivery["status"], "skipped")
                self.assertEqual(delivery["reason"], "kill_switch")
                self.assertEqual(sink_rows(service), [])
                service.guard.set_kill_switch(False)
                delivery = service._consent_guide_tick(BASE + 1)
                self.assertEqual(delivery["status"], "delivered")
                self.assertEqual(len(sink_rows(service)), 1)
            finally:
                service.stop()


if __name__ == "__main__":
    unittest.main()
