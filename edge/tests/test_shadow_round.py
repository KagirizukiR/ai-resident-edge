"""shadow_round単体テスト。実Discord接続・実トークン・実Groqは使わない。"""
import asyncio
import json
import tempfile
import time
import unittest
from pathlib import Path

from edge.discord_live import BotSessionHealth, GatewayHealth
from integration.live_preflight import offline_preflight
from integration.shadow_round import (DAY, ShadowPipeline,
                                      ShadowSettings, aggregate_shadow,
                                      evaluate_shadow_gate, read_ledger,
                                      shadow_daily_report, shadow_gate,
                                      shadow_offline_preflight,
                                      shadow_round)
from integration.verification_runner import VerificationConfig

GUILD = "1583234424588206122"
TEXT = "1583235196298465300"
NOTE = "1583235478528987157"
GUIDE = "1583235867827241011"
VOICE = "1583236085956214885"
ROLE = "1583236527498993815"
APP = "1583139543392194843"
ENV = {"AI_RESIDENT_DISCORD_TOKEN": "test-only-dummy"}


def config(tmp, **edge_overrides):
    edge = {
        "db_path": str(Path(tmp) / "edge.db"),
        "consent_role_id": ROLE,
        "channels": [{"channel_id": TEXT, "kind": "text"},
                     {"channel_id": NOTE, "kind": "text"},
                     {"channel_id": VOICE, "kind": "voice"}],
        "discord": {"guild_id": GUILD, "application_id": APP,
                    "discord_token": "env:AI_RESIDENT_DISCORD_TOKEN"},
        "egress": {"mode": "shadow"},
        "rest_polling": {"enabled": False},
        "consent_guide": {"channel_id": GUIDE},
        "verification": {"state_dir": str(Path(tmp) / "state")},
    }
    edge.update(edge_overrides)
    return {"tenant_id": "verification-shadow", "edge": edge}


def event(event_id, *, kind="message", channel=TEXT, at=1000.0,
          text="合成イベント本文", **extra):
    base = {"event_id": event_id, "channel_id": channel,
            "author_id": "111111111111111111", "text": text,
            "created_at": at, "kind": kind,
            "mentions_self": kind == "mention",
            "reply_to_self": kind == "reply"}
    base.update(extra)
    return base


class PreflightTest(unittest.TestCase):
    def test_ready_without_adult_role_or_core(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = shadow_offline_preflight(
                config(tmp), ENV, has_discord=True)
            self.assertTrue(result["structural_ok"], result)
            self.assertTrue(result["ready_for_shadow"], result)
            self.assertFalse(result["adult_role_configured"])
            self.assertFalse(result["voice_enabled"])
            self.assertNotIn("test-only-dummy", str(result))

    def test_token_absent_and_wrong_mode_not_ready(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = shadow_offline_preflight(
                config(tmp), {}, has_discord=True)
            self.assertTrue(result["structural_ok"])
            self.assertFalse(result["ready_for_shadow"])
            wrong = shadow_offline_preflight(
                config(tmp, egress={"mode": "discord"}), ENV,
                has_discord=True)
            self.assertFalse(wrong["structural_ok"])
            self.assertFalse(wrong["checks"]["egress_mode_shadow"])

    def test_groq_requires_key_env_presence(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = config(tmp, shadow={
                "generator": "groq",
                "groq_api_key": "env:GROQ_API_KEY"})
            missing = shadow_offline_preflight(
                cfg, ENV, has_discord=True)
            self.assertFalse(missing["structural_ok"])
            present = shadow_offline_preflight(
                cfg, {**ENV, "GROQ_API_KEY": "test-only-key"},
                has_discord=True)
            self.assertTrue(present["ready_for_shadow"], present)
            self.assertNotIn("test-only-key", str(present))

    def test_live_preflight_knows_shadow_but_not_ready(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = offline_preflight(
                config(tmp), ENV, has_discord=True,
                has_voice_recv=True)
            self.assertTrue(result["checks"]["egress_mode_known"])
            self.assertFalse(result["ready_for_live"])


class SyntheticRoundTest(unittest.TestCase):
    def test_one_round_decisions_and_ledger(self):
        with tempfile.TemporaryDirectory() as tmp:
            now = [1000.0]
            events = [
                event("e1", kind="mention", at=1000.0),
                event("e2", kind="message", at=1001.0),
                event("e3", kind="reply", at=1002.0),
                event("e4", kind="mention", channel=GUIDE, at=1003.0),
                event("e1", kind="mention", at=1004.0),  # 重複
            ]
            result = asyncio.run(shadow_round(
                config(tmp), {}, synthetic_events=events,
                now_fn=lambda: now[0]))
            self.assertTrue(result["ok"], result)
            self.assertFalse(result["posted"])
            decisions = [r["decision"] for r in result["records"]]
            self.assertEqual(
                decisions,
                ["would_post", "silence", "would_post",
                 "ignored", "ignored"])
            self.assertEqual(result["sink"]["records_total"], 2)
            ledger = Path(result["ledger_path"]).read_text(
                encoding="utf-8")
            self.assertNotIn("合成イベント本文", ledger)
            self.assertNotIn("影武者mock生成", ledger)
            rows = read_ledger(result["ledger_path"])
            would = [r for r in rows
                     if r["decision"] == "would_post"]
            self.assertTrue(all(r["generated_sha256"] for r in would))
            self.assertTrue(all(r["posted"] is False for r in rows))
            verdicts = (Path(tmp) / "state"
                        / "shadow-quality-verdicts.jsonl")
            self.assertEqual(
                len(verdicts.read_text(
                    encoding="utf-8").splitlines()), 3)

    def test_kill_switch_rejects_without_generation(self):
        with tempfile.TemporaryDirectory() as tmp:
            vconfig = VerificationConfig.from_config_dict(
                config(tmp), {})
            pipeline = ShadowPipeline(
                vconfig=vconfig, settings=ShadowSettings(
                    egress_mode="shadow"),
                now_fn=lambda: 1000.0)
            try:
                pipeline.kill_switch_path.write_text(
                    "", encoding="utf-8")
                record = pipeline.process_event(
                    event("k1", kind="mention"))
                self.assertEqual(record["decision"], "rejected")
                self.assertEqual(record["reason"], "kill_switch")
                self.assertEqual(
                    pipeline.sink_status()["records_total"], 0)
            finally:
                pipeline.close()

    def test_groq_without_injected_evaluator_defers(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = config(tmp, shadow={
                "generator": "groq",
                "groq_api_key": "env:GROQ_API_KEY"})
            result = asyncio.run(shadow_round(
                cfg, {"GROQ_API_KEY": "test-only-key"},
                synthetic_events=[event("g1", kind="mention")],
                now_fn=lambda: 1000.0))
            self.assertEqual(result["records"][0]["decision"], "defer")
            self.assertEqual(
                result["records"][0]["reason"], "llm_unavailable")
            self.assertEqual(result["sink"]["records_total"], 0)
            self.assertNotIn("test-only-key", str(result))

    def test_groq_injected_evaluator_generates(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = config(tmp, shadow={
                "generator": "groq",
                "groq_api_key": "env:GROQ_API_KEY"})
            result = asyncio.run(shadow_round(
                cfg, {"GROQ_API_KEY": "test-only-key"},
                synthetic_events=[event("g2", kind="mention")],
                groq_generate=lambda _c: "評価枠生成文",
                now_fn=lambda: 1000.0))
            self.assertEqual(
                result["records"][0]["decision"], "would_post")
            self.assertEqual(result["sink"]["records_total"], 1)


class FakeAdapter:
    def __init__(self, on_event):
        self.health = GatewayHealth()
        self.on_event = on_event
        self.closed = False

    async def start(self, environ=None):
        self.health.record_ready(time.time())
        self.on_event(event("live1", kind="mention",
                            at=time.time()))
        await asyncio.sleep(3600)

    async def close(self):
        self.closed = True


def fake_session(_cfg, _env):
    return BotSessionHealth(
        exit_code=0, payload={"status": "ok", "bot_id": APP})


class LiveStartTest(unittest.TestCase):
    def test_confirm_required_no_connection(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = asyncio.run(shadow_round(
                config(tmp), ENV, has_discord=True))
            self.assertEqual(result["exit_code"], 2)
            self.assertEqual(
                result["error"], "confirm_shadow_required")

    def test_one_command_start_duration_stop_and_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            adapters = []

            def factory(_cfg, on_event):
                adapter = FakeAdapter(on_event)
                adapters.append(adapter)
                return adapter

            result = asyncio.run(shadow_round(
                config(tmp), ENV, confirm_shadow=True,
                duration_seconds=0.3, session_checker=fake_session,
                adapter_factory=factory, has_discord=True))
            self.assertTrue(result["ok"], result)
            self.assertEqual(result["counts"]["would_post"], 1)
            self.assertEqual(
                result["state"]["stop_reason"], "duration_elapsed")
            self.assertTrue(adapters[0].closed)
            rows = read_ledger(result["ledger_path"])
            self.assertEqual(
                [r["type"] for r in rows],
                ["shadow_start", "shadow_decision", "shadow_stop"])

    def test_double_start_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp) / "state"
            state_dir.mkdir(parents=True)
            now = time.time()
            (state_dir / "shadow-state.json").write_text(json.dumps({
                "schema": "shadow-round-state/1",
                "started_at": now, "planned_end_at": now + DAY,
                "stopped_at": None, "stop_reason": None}),
                encoding="utf-8")
            result = asyncio.run(shadow_round(
                config(tmp), ENV, confirm_shadow=True,
                session_checker=fake_session, has_discord=True))
            self.assertEqual(result["exit_code"], 2)
            self.assertEqual(
                result["error"], "shadow_already_running")


class GateTest(unittest.TestCase):
    def _rows(self, started):
        rows = []
        for day in range(7):
            at = started + day * DAY + 60
            rows.append({
                "type": "shadow_decision", "event_at": at,
                "decision": "would_post", "guard_passed": True,
                "detection_delay_s": 1.0})
            rows.append({
                "type": "shadow_decision", "event_at": at + 30,
                "decision": "silence", "guard_passed": True,
                "detection_delay_s": 1.0})
            rows.append({"type": "shadow_daily_report", "day": day})
        return rows

    def test_gate_passes_after_seven_days(self):
        started = 1_000_000.0
        aggregate = aggregate_shadow(
            self._rows(started), started_at=started)
        result = evaluate_shadow_gate(
            aggregate, now=started + 7 * DAY, safety_violations=0)
        self.assertTrue(result["passed"], result)
        self.assertEqual(aggregate["report_days"], 7)

    def test_gate_fails_before_elapsed_and_on_safety(self):
        started = 1_000_000.0
        aggregate = aggregate_shadow(
            self._rows(started), started_at=started)
        early = evaluate_shadow_gate(
            aggregate, now=started + 6 * DAY, safety_violations=0)
        self.assertFalse(early["passed"])
        self.assertFalse(early["criteria"]["seven_days_elapsed"])
        unsafe = evaluate_shadow_gate(
            aggregate, now=started + 7 * DAY, safety_violations=1)
        self.assertFalse(unsafe["passed"])

    def test_daily_report_and_gate_via_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            started = time.time() - 7 * DAY - 60
            state_dir = Path(tmp) / "state"
            state_dir.mkdir(parents=True)
            (state_dir / "shadow-state.json").write_text(json.dumps({
                "schema": "shadow-round-state/1",
                "started_at": started,
                "planned_end_at": started + 7 * DAY,
                "stopped_at": started + 7 * DAY,
                "stop_reason": "duration_elapsed"}),
                encoding="utf-8")
            decisions = [r for r in self._rows(started)
                         if r["type"] == "shadow_decision"]
            (state_dir / "shadow-ledger.jsonl").write_text(
                "".join(json.dumps(r) + "\n" for r in decisions),
                encoding="utf-8")
            for day in range(7):
                report = shadow_daily_report(config(tmp), day=day)
                self.assertTrue(report["ok"], report)
            again = shadow_daily_report(config(tmp), day=0)
            self.assertTrue(again["report_recorded"])
            rows = read_ledger(state_dir / "shadow-ledger.jsonl")
            self.assertEqual(
                sum(1 for r in rows
                    if r["type"] == "shadow_daily_report"), 7)
            gate = shadow_gate(config(tmp))
            self.assertTrue(gate["passed"], gate)
            self.assertEqual(gate["exit_code"], 0)


if __name__ == "__main__":
    unittest.main()
