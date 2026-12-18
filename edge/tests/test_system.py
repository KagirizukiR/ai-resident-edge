import hashlib
import sqlite3
import pathlib
import tempfile
import unittest
from dataclasses import replace

from edge.candidate import CandidateExtractor
from edge.consent import ConsentStore
from edge.contracts import Instruction
from edge.discord_adapter import (MockDiscordTransport, make_sender,
                                  normalize_gateway_event)
from edge.egress import Egress
from edge.memory import MemoryStore
from edge.observe import HeartbeatSender, PermissionPreflight
from edge.update import UpdateManager, manifest_payload
from shared.storage import backup_db, restore_db
from shared.signing import derive_public_key, sign_payload

# テスト専用ダミー鍵ペア。秘密鍵はCore側、公開鍵だけEdge側へ渡す。
PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = 1_700_000_000.0


def sign_instruction(instruction):
    """Core役の署名（テスト専用）。Edge本番コードに署名手段は無い。"""
    return replace(
        instruction,
        signature=sign_payload(instruction.payload(), PRIVATE_KEY))


def instruction(**over):
    base = dict(instruction_id="i1", idempotency_key="k1", action="post",
                channel_id="c1", text="返信です", expires_at=NOW + 600)
    base.update(over)
    return sign_instruction(Instruction(**base))


class TestEdgePersistence(unittest.TestCase):
    def test_restart_keeps_memory_consent_outbox_and_processed(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(pathlib.Path(tmp) / "edge.db")
            MemoryStore(db).record("c1", "u1", "覚えている", NOW)
            consent = ConsentStore(db)
            consent.grant("u1", "voice", NOW)
            consent.close()
            extractor = CandidateExtractor({"c1"}, db_path=db)
            extractor.mark_processed("e1", NOW)
            extractor.close()
            egress = Egress(PUBLIC_KEY, db_path=db)
            self.assertTrue(egress.deliver(instruction(), NOW).ok)
            failing = Egress(PUBLIC_KEY, db_path=db,
                sender=lambda _i: (_ for _ in ()).throw(RuntimeError()))
            ack = failing.deliver(
                instruction(instruction_id="i2", idempotency_key="k2"), NOW)
            self.assertEqual(ack.status, "dead_letter")
            egress.close()
            failing.close()

            # 再起動相当: 同じDBファイルから開き直す。
            memory = MemoryStore(db)
            self.assertEqual(memory.count(), 1)
            memory.close()
            self.assertTrue(ConsentStore(db).is_consented("u1", "voice"))
            reopened = CandidateExtractor({"c1"}, db_path=db)
            self.assertEqual(reopened.extract(
                {"event_id": "e1", "channel_id": "c1", "author_id": "u1",
                 "text": "x", "created_at": NOW}), [])
            reopened.close()
            egress2 = Egress(PUBLIC_KEY, db_path=db)
            self.assertEqual(
                egress2.deliver(instruction(), NOW).status, "duplicate")
            self.assertEqual(
                [i.idempotency_key for i in egress2.dead_letters()], ["k2"])
            egress2.close()

    def test_mark_processed_records_real_timestamp(self):
        # at省略時はepoch 0でなく実時刻、指定時はその時刻を記録する。
        with tempfile.TemporaryDirectory() as tmp:
            db = str(pathlib.Path(tmp) / "edge.db")
            extractor = CandidateExtractor({"c1"}, db_path=db)
            extractor.mark_processed("e-default")
            extractor.mark_processed("e-fixed", NOW)
            extractor.close()
            rows = dict(sqlite3.connect(db).execute(
                "SELECT event_id, processed_at FROM processed_events"))
            self.assertGreater(rows["e-default"], NOW)
            self.assertEqual(rows["e-fixed"], NOW)

    def test_pending_outbox_survives_and_retries(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(pathlib.Path(tmp) / "edge.db")
            egress = Egress(PUBLIC_KEY, db_path=db)
            # 送信前に落ちた状態を再現する。
            egress._persist_locked(
                instruction(),
                type(egress.deliver(instruction(
                    instruction_id="x", idempotency_key="kx",
                    action="silence", text=""), NOW))(
                    False, "k1", "pending", "", 0),
                NOW)
            egress.close()
            reopened = Egress(PUBLIC_KEY, db_path=db)
            self.assertEqual(
                [i.idempotency_key for i in reopened.pending_outbox()],
                ["k1"])
            results = reopened.retry_pending(NOW)
            self.assertEqual(results[0].status, "delivered")
            self.assertEqual(reopened.pending_outbox(), [])
            reopened.close()

    def test_backup_and_restore(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(pathlib.Path(tmp) / "edge.db")
            backup = str(pathlib.Path(tmp) / "backup.db")
            memory = MemoryStore(db)
            memory.record("c1", "u1", "大切", NOW)
            memory.close()
            backup_db(db, backup)
            memory = MemoryStore(db)
            memory.record("c1", "u1", "消える分", NOW)
            memory.close()
            restore_db(backup, db)
            memory = MemoryStore(db)
            self.assertEqual(memory.count(), 1)
            memory.close()


class TestObserveUpdateAdapter(unittest.TestCase):
    def test_heartbeat_sender_interval_and_failure(self):
        sent = []
        sender = HeartbeatSender("t1", sent.append, interval_seconds=60)
        self.assertTrue(sender.tick(NOW))
        self.assertFalse(sender.tick(NOW + 30))
        self.assertTrue(sender.tick(NOW + 60))
        self.assertEqual(len(sent), 2)
        failing = HeartbeatSender(
            "t1", lambda _p: (_ for _ in ()).throw(RuntimeError()))
        self.assertFalse(failing.tick(NOW))
        self.assertEqual(failing.status()["consecutive_failures"], 1)

    def test_preflight_disables_only_affected_features(self):
        preflight = PermissionPreflight({
            "bot_token_valid": lambda: True,
            "send_messages": lambda: True,
            "target_channels_registered": lambda: True,
            "vc_connect": lambda: False,
            "consent_role_exists": lambda: True,
            "adult_role_exists": lambda: True,
            "transcription_quota": lambda: True,
            "sql_writable": lambda: True,
            "core_reachable": lambda: (_ for _ in ()).throw(RuntimeError()),
            "tenant_token_valid": lambda: True,
        })
        result = preflight.run()
        self.assertIn("text_posting", result["enabled_features"])
        self.assertIn("vc_listening", result["disabled_features"])
        self.assertIn("core_generation", result["disabled_features"])
        self.assertEqual(result["missing"],
                         ["core_reachable", "vc_connect"])

    def test_update_verify_stage_and_rollback(self):
        files = {"app.py": b"print('v2')"}
        manifest = {
            "version": "1.1.0", "expires_at": NOW + 3600,
            "files": {"app.py": hashlib.sha256(files["app.py"]).hexdigest()},
        }
        # 署名は配布側（秘密鍵保持側）の仕事。Edgeは公開鍵で検証だけする。
        manifest["signature"] = sign_payload(
            manifest_payload(manifest), PRIVATE_KEY)
        manager = UpdateManager("1.0.0", PUBLIC_KEY)
        self.assertTrue(manager.stage(manifest, files, NOW).ok)
        self.assertEqual(manager.confirm_applied(health_ok=False)["action"],
                         "rollback")
        self.assertEqual(manager.current_version, "1.0.0")
        self.assertTrue(manager.stage(manifest, files, NOW).ok)
        self.assertEqual(manager.confirm_applied(health_ok=True)["action"],
                         "applied")
        self.assertEqual(manager.current_version, "1.1.0")
        decision = manager.rollback_decision(
            health_ok=False, consecutive_failures=0)
        self.assertEqual(decision["version"], "1.0.0")
        tampered = dict(manifest, version="9.9.9")
        self.assertEqual(
            manager.verify_package(tampered, files, NOW).reason,
            "bad_signature")

    def test_discord_adapter_normalize_and_send(self):
        event = normalize_gateway_event({
            "id": "m1", "channel_id": "c1",
            "author": {"id": "u1", "bot": False},
            "content": "やあ", "timestamp_epoch": NOW,
            "mentions": [{"id": "self"}],
            "referenced_message": {"id": "m0", "author": {"id": "self"}},
        }, self_author_id="self")
        self.assertTrue(event["mentions_self"])
        self.assertTrue(event["reply_to_self"])
        transport = MockDiscordTransport(fail_times=1)
        egress = Egress(PUBLIC_KEY, sender=make_sender(transport), max_attempts=3)
        ack = egress.deliver(instruction(), NOW)
        self.assertTrue(ack.ok)
        self.assertEqual(ack.attempts, 2)
        self.assertEqual(transport.requests[0].nonce, "k1")


if __name__ == "__main__":
    unittest.main()
