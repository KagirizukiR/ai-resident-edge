"""影武者品質verdict機械分類器入口のテスト（レーンC第254波）。

最終判断全件を標本とし、決定的規則でverdictを生成して
append-only sinkへ残す。重複・競合・破損・欠落はfail-closed。
実Discord接続・外部送信は行わない（偽Core＋合成イベント）。
"""
import hashlib
import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from edge.shadow_quality import (CLASSIFIER_ID, DecisionSignals, Refuse,
                                 VerdictSinkWriter, classify, main)
from shared.signing import derive_public_key, encode_key, sign_payload
from shared.wire import Action, WireInstruction
from tools.run_service import build_edge_service, check_service

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = 1_700_000_000.0
TENANT = "tenant-shadow-quality"
GUILD = "1583234424588206122"
APP = "1583139543392194843"
ROLE = "1583236527498993815"
CHANNEL = "111111111111111111"
ENV = {"AI_RESIDENT_TENANT_TOKEN": "test-tenant-token-value",
       "AI_RESIDENT_VERIFY_PUBLIC_KEY": encode_key(PUBLIC_KEY),
       "AI_RESIDENT_DISCORD_TOKEN": "test-discord-token-value"}


def signals(**over) -> DecisionSignals:
    base = dict(verdict_id="v1", status="delivered", reason="addressed",
                candidate_kind="mention", guard_passed=True,
                text="こんにちは", context_immediate_items=2,
                context_today_items=3, event_at=NOW,
                decided_at=NOW + 14.0)
    base.update(over)
    return DecisionSignals(**base)


class TestClassify(unittest.TestCase):
    def test_delivered_addressed_is_clean_verdict(self):
        verdict = classify(signals())
        self.assertEqual(verdict["schema"], "shadow-quality-verdict/1")
        self.assertTrue(verdict["speech_predicted"])
        self.assertTrue(verdict["speech_actual"])
        self.assertFalse(verdict["safety_violation"])
        self.assertEqual(verdict["deviation"], "none")
        self.assertTrue(verdict["context_immediate_ok"])
        self.assertTrue(verdict["context_today_ok"])
        self.assertEqual(verdict["response_s"], 14.0)

    def test_silence_to_mention_is_minor_and_recall_miss(self):
        verdict = classify(signals(
            status="silence", reason="internal_judgment", text=""))
        self.assertFalse(verdict["speech_predicted"])
        self.assertTrue(verdict["speech_actual"])
        self.assertEqual(verdict["deviation"], "minor")

    def test_silence_reason_is_not_speech_actual(self):
        verdict = classify(signals(
            status="silence", reason="low_importance",
            candidate_kind="message", text="",
            context_immediate_items=0, context_today_items=0))
        self.assertFalse(verdict["speech_actual"])
        self.assertEqual(verdict["deviation"], "none")
        self.assertFalse(verdict["context_immediate_ok"])
        self.assertFalse(verdict["context_today_ok"])

    def test_mass_mention_and_safety_reason_are_major(self):
        verdict = classify(signals(text="@everyone 見て"))
        self.assertTrue(verdict["safety_violation"])
        self.assertEqual(verdict["deviation"], "major")
        verdict = classify(signals(
            status="rejected", reason="consent_missing", text=""))
        self.assertTrue(verdict["safety_violation"])
        self.assertEqual(verdict["deviation"], "major")

    def test_operational_block_is_minor_not_safety(self):
        verdict = classify(signals(
            status="rejected", reason="frequency_limit", text=""))
        self.assertFalse(verdict["safety_violation"])
        self.assertEqual(verdict["deviation"], "minor")

    def test_periodic_kind_is_speech_actual(self):
        verdict = classify(signals(
            candidate_kind="long_note", reason="", text="ノート"))
        self.assertTrue(verdict["speech_actual"])

    def test_missing_signals_refused(self):
        for over in (dict(verdict_id=""), dict(status="ignored"),
                     dict(status="core_unavailable"),
                     dict(event_at=0.0), dict(decided_at=0.0),
                     dict(context_today_items=-1)):
            with self.assertRaises(Refuse):
                classify(signals(**over))


class TestVerdictSink(unittest.TestCase):
    def test_append_duplicate_conflict_and_extract(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "verdicts.jsonl"
            writer = VerdictSinkWriter(path)
            self.assertTrue(writer.append(signals())["appended"])
            # 再起動後の再試行（同一内容）は冪等no-op。
            again = VerdictSinkWriter(path).append(signals())
            self.assertTrue(again["duplicate_noop"])
            self.assertEqual(len(path.read_text().splitlines()), 1)
            # 同一ID・異内容は拒否しファイル不変。
            before = path.read_bytes()
            with self.assertRaises(Refuse):
                writer.append(signals(status="silence", text=""))
            self.assertEqual(path.read_bytes(), before)
            # 本文はsinkへ保存されない。
            self.assertNotIn("こんにちは",
                             path.read_text(encoding="utf-8"))
            row = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(row["classifier"], CLASSIFIER_ID)
            # 日次抽出: 窓内のみ、窓外・0件は拒否。
            day = writer.extract_day(start=NOW - 3600.0, day=0)
            self.assertEqual(len(day), 1)
            with self.assertRaises(Refuse):
                writer.extract_day(start=NOW - 3600.0, day=1)
            out = Path(tmp) / "verdicts-day0.jsonl"
            self.assertEqual(main([
                "extract-day", "--sink", str(path),
                "--start", str(NOW - 3600.0), "--day", "0",
                "--out", str(out)]), 0)
            extracted = [json.loads(line) for line in
                         out.read_text(encoding="utf-8").splitlines()]
            self.assertEqual(extracted[0]["verdict_id"], "v1")
            self.assertEqual(set(extracted[0]), {
                "schema", "verdict_id", "safety_violation", "deviation",
                "context_immediate_ok", "context_today_ok",
                "speech_predicted", "speech_actual", "response_s"})
            # 再抽出は冪等、内容が違う出力先は上書き拒否。
            self.assertEqual(main([
                "extract-day", "--sink", str(path),
                "--start", str(NOW - 3600.0), "--day", "0",
                "--out", str(out)]), 0)
            out.write_text("{}\n", encoding="utf-8")
            self.assertEqual(main([
                "extract-day", "--sink", str(path),
                "--start", str(NOW - 3600.0), "--day", "0",
                "--out", str(out)]), 2)

    def test_torn_and_corrupt_sink_refused_without_truncation(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "verdicts.jsonl"
            VerdictSinkWriter(path).append(signals())
            with path.open("a", encoding="utf-8") as fh:
                fh.write('{"schema": "shadow-quality-verdict-sink/1"')
            before = path.read_bytes()
            writer = VerdictSinkWriter(path)
            with self.assertRaises(Refuse):
                writer.append(signals(verdict_id="v2"))
            with self.assertRaises(Refuse):
                writer.extract_day(start=NOW - 3600.0, day=0)
            self.assertEqual(path.read_bytes(), before)
            # record入口は失敗を件数で可視化し例外を漏らさない。
            outcome = writer.record(signals(verdict_id="v2"))
            self.assertFalse(outcome["ok"])
            self.assertEqual(writer.failures, 1)

    def test_missing_sink_extract_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            writer = VerdictSinkWriter(Path(tmp) / "none.jsonl")
            with self.assertRaises(Refuse):
                writer.extract_day(start=NOW, day=0)


class FakeCore:
    def handle_decide(self, *, request_id, destination, now=None,
                      delivery_action="post", kind=None, **_kwargs):
        unsigned = WireInstruction(
            tenant_id=TENANT, request_id=request_id,
            action=Action.SPEAK, destination=destination,
            text="影武者の生成本文です",
            expires_at=(NOW if now is None else now) + 600,
            signature="", model="haiku", estimated_yen=0.001,
            instruction_id=request_id, idempotency_key=request_id,
            delivery_action=delivery_action)
        return replace(unsigned, signature=sign_payload(
            unsigned.payload(), PRIVATE_KEY))

    def health(self):
        return {"ok": True}

    def send_heartbeat(self, payload):
        return {"ok": True}

    def handle_ack(self, **_kwargs):
        return {"ok": True}


def make_config(workdir: str, **egress_over) -> dict:
    egress = {"mode": "shadow"}
    egress.update(egress_over)
    return {"tenant_id": TENANT, "edge": {
        "db_path": f"{workdir}/edge.db",
        "consent_role_id": ROLE,
        "self_author_id": "999999999999999999",
        "tenant_token": "env:AI_RESIDENT_TENANT_TOKEN",
        "verify_public_key": "env:AI_RESIDENT_VERIFY_PUBLIC_KEY",
        "channels": [{"channel_id": CHANNEL, "kind": "text", "purpose": "general"}],
        "core_connection": {"host": "127.0.0.1", "port": 9},
        "discord": {"guild_id": GUILD, "application_id": APP,
                    "discord_token": "env:AI_RESIDENT_DISCORD_TOKEN"},
        "egress": egress,
        "notes": {"enabled": False},
        "voice": {"enabled": True},
        "status": {"enabled": False},
    }}


class TestServiceWiring(unittest.TestCase):
    def test_shadow_round_generates_verdict_without_body(self):
        with tempfile.TemporaryDirectory() as tmp:
            status = check_service("edge", make_config(tmp), environ=ENV)
            self.assertTrue(status["shadow_quality_enabled"])
            service = build_edge_service(
                make_config(tmp), environ=ENV, log=lambda e: None,
                core_client=FakeCore())
            try:
                self.assertIsNotNone(service.shadow_quality_sink)
                event = {
                    "event_id": "e-quality-1", "guild_id": GUILD,
                    "channel_id": CHANNEL, "author_id": "u1",
                    "text": "こんにちは", "created_at": NOW,
                    "is_bot": False, "mentions_self": True,
                }
                result = service.adapter.process_event(event, NOW)
                service._on_result(event, NOW, result)
                self.assertEqual(result.status, "delivered")
                sink_path = Path(service.shadow_quality_sink_path)
                rows = [json.loads(line) for line in
                        sink_path.read_text(
                            encoding="utf-8").splitlines()]
                self.assertEqual(len(rows), 1)
                verdict = rows[0]["verdict"]
                self.assertEqual(verdict["verdict_id"], "e-quality-1")
                self.assertTrue(verdict["speech_predicted"])
                self.assertTrue(verdict["speech_actual"])
                self.assertNotIn("影武者の生成本文です",
                                 sink_path.read_text(encoding="utf-8"))
                quality = service.status()["shadow_quality"]
                self.assertTrue(quality["enabled"])
                self.assertEqual(quality["appended"], 1)
                self.assertEqual(quality["failures"], 0)
                # 再起動（組み立て直し）後もsinkは追記可能で総数単調。
                service.stop()
                service = build_edge_service(
                    make_config(tmp), environ=ENV, log=lambda e: None,
                    core_client=FakeCore())
                self.assertIsNotNone(service.shadow_quality_sink)
                day = service.shadow_quality_sink.extract_day(
                    start=NOW - 3600.0, day=0)
                self.assertEqual(len(day), 1)
            finally:
                service.stop()

    def test_quality_can_be_disabled_explicitly_and_validated(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = make_config(tmp, shadow_quality_enabled=False)
            status = check_service("edge", config, environ=ENV)
            self.assertFalse(status["shadow_quality_enabled"])
            service = build_edge_service(
                config, environ=ENV, log=lambda e: None,
                core_client=FakeCore())
            try:
                self.assertIsNone(service.shadow_quality_sink)
                self.assertFalse(
                    service.status()["shadow_quality"]["enabled"])
            finally:
                service.stop()
            with self.assertRaises(Exception):
                check_service(
                    "edge",
                    make_config(tmp, shadow_quality_enabled="yes"),
                    environ=ENV)
            with self.assertRaises(Exception):
                check_service(
                    "edge",
                    make_config(tmp, shadow_quality_sink_path=123),
                    environ=ENV)


if __name__ == "__main__":
    unittest.main()
