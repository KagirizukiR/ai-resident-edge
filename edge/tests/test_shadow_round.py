"""shadow_round単体テスト。実Discord接続・実トークン・実Groqは使わない。"""
import asyncio
import json
import tempfile
import time
import unittest
from pathlib import Path

from edge.discord_live import BotSessionHealth, GatewayHealth
from integration.live_preflight import offline_preflight
from integration.shadow_round import (DAY, GenerationResult,
                                      ShadowPipeline, ShadowRefuse,
                                      ShadowSettings, aggregate_shadow,
                                      evaluate_shadow_gate,
                                      make_env_groq_generate,
                                      read_ledger, shadow_daily_report,
                                      shadow_gate,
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
        "channels": [{"channel_id": TEXT, "kind": "text", "purpose": "general"},
                     {"channel_id": NOTE, "kind": "text", "purpose": "general"},
                     {"channel_id": VOICE, "kind": "voice", "purpose": "voice_chat"}],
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

    def test_blockers_and_intent_unconfirmed(self):
        # レーンC第327波: トークン未格納はblocker、成人ロール未作成は
        # warning（影武者はVC無効のため開始を妨げない）、intentは未確認表示。
        with tempfile.TemporaryDirectory() as tmp:
            result = shadow_offline_preflight(
                config(tmp), {}, has_discord=True)
            self.assertFalse(result["ready_for_shadow"])
            self.assertIn("discord_token_missing", result["blockers"])
            self.assertFalse(any("adult_role" in b
                                 for b in result["blockers"]))
            self.assertTrue(any(w.startswith("adult_role_missing")
                                for w in result["warnings"]))
            self.assertEqual(result["privileged_intents_required"],
                             ["members", "message_content"])
            self.assertEqual(
                result["privileged_intents_status"],
                "unconfirmed_until_gateway_connect")
            self.assertTrue(any(
                w.startswith("privileged_intents_unconfirmed")
                for w in result["warnings"]))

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

    def test_groq_without_key_or_injection_defers(self):
        # envキーも注入callableも無い Groq 設定は preflight で弾く。
        with tempfile.TemporaryDirectory() as tmp:
            cfg = config(tmp, shadow={
                "generator": "groq",
                "groq_api_key": "env:GROQ_API_KEY"})
            result = asyncio.run(shadow_round(
                cfg, {},
                synthetic_events=[event("g1", kind="mention")],
                now_fn=lambda: 1000.0))
            self.assertFalse(result["ok"])
            self.assertEqual(
                result["error"], "shadow_preflight_failed")
            self.assertFalse(result["preflight"]["checks"][
                "groq_key_present_if_selected"])

    def test_groq_injected_evaluator_generates(self):
        # 注入経路は envキー無しでもよい（キーは注入側保持）。
        # 台帳は key_source=injected で env経路と区別する。
        with tempfile.TemporaryDirectory() as tmp:
            cfg = config(tmp, shadow={
                "generator": "groq",
                "groq_api_key": "env:GROQ_API_KEY"})
            result = asyncio.run(shadow_round(
                cfg, {},
                synthetic_events=[event("g2", kind="mention")],
                groq_generate=lambda _c: GenerationResult(
                    text="評価枠生成文", evidence="groq",
                    model="openai/gpt-oss-20b",
                    key_source="injected", prompt_tokens=100,
                    completion_tokens=20, total_tokens=120,
                    latency_s=0.5, cost_usd_estimate=0.0000242,
                    http_status=200),
                now_fn=lambda: 1000.0))
            record = result["records"][0]
            self.assertEqual(record["decision"], "would_post")
            self.assertEqual(record["generation_evidence"], "groq")
            self.assertTrue(record["groq_quality_evidence"])
            self.assertEqual(
                record["generation_key_source"], "injected")
            self.assertEqual(record["total_tokens"], 120)
            self.assertEqual(result["sink"]["records_total"], 1)
            self.assertEqual(
                result["preflight"]["groq_key_source"], "injected")

    def test_mock_ledger_is_not_groq_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = asyncio.run(shadow_round(
                config(tmp), {},
                synthetic_events=[event("m1", kind="mention"),
                                  event("m2", kind="message")],
                now_fn=lambda: 1000.0))
            would, silence = result["records"]
            self.assertEqual(would["generation_evidence"], "mock")
            self.assertFalse(would["groq_quality_evidence"])
            self.assertEqual(
                would["generation_key_source"], "mock")
            self.assertIsNone(would["total_tokens"])
            self.assertEqual(silence["generation_evidence"], "none")
            aggregate = aggregate_shadow(
                read_ledger(result["ledger_path"]),
                started_at=0.0, days=1)
            # event_at=1000 は day0 窓内
            self.assertEqual(
                aggregate["would_post_by_evidence"],
                {"mock": 1, "groq": 0, "none": 0})
            self.assertEqual(aggregate["groq_quality_evidence"], 0)


class _FakeResponse:
    status = 200

    def __init__(self, payload):
        self._body = json.dumps(payload).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self):
        return self._body


class EnvGroqGenerateTest(unittest.TestCase):
    """envキー直結callable。実ネットワーク・実キーは使わない。"""

    def _candidate(self):
        from edge.contracts import Candidate
        return Candidate(
            event_id="c1", channel_id=TEXT,
            author_id="111111111111111111", kind="mention",
            text="合成の呼びかけ", created_at=1000.0)

    def _settings(self):
        return ShadowSettings(
            egress_mode="shadow", generator="groq",
            groq_key_env="GROQ_API_KEY")

    def test_env_key_call_metadata_and_no_key_leak(self):
        seen = {}

        def opener(request, timeout=None):
            seen["url"] = request.full_url
            seen["auth_present"] = bool(
                request.get_header("Authorization"))
            seen["payload"] = json.loads(request.data.decode())
            return _FakeResponse({
                "model": "openai/gpt-oss-20b",
                "choices": [{"message": {"content": "合成返信です。"}}],
                "usage": {"prompt_tokens": 100,
                          "completion_tokens": 20,
                          "total_tokens": 120}})

        generate = make_env_groq_generate(
            self._settings(), {"GROQ_API_KEY": "test-only-key"},
            opener=opener, clock=iter([10.0, 10.4]).__next__)
        result = generate(self._candidate())
        self.assertEqual(result.text, "合成返信です。")
        self.assertEqual(result.key_source, "env:GROQ_API_KEY")
        self.assertEqual(result.total_tokens, 120)
        self.assertAlmostEqual(result.latency_s, 0.4)
        self.assertAlmostEqual(
            result.cost_usd_estimate,
            (100 * 0.17 + 20 * 0.36) / 1_000_000)
        self.assertTrue(seen["auth_present"])
        self.assertEqual(
            seen["payload"]["reasoning_effort"], "low")
        self.assertNotIn("test-only-key", str(result))
        self.assertNotIn("test-only-key", str(seen["payload"]))

    def test_missing_env_key_refuses_without_call(self):
        calls = []
        generate = make_env_groq_generate(
            self._settings(), {},
            opener=lambda *a, **k: calls.append(1))
        with self.assertRaises(ShadowRefuse) as ctx:
            generate(self._candidate())
        self.assertEqual(ctx.exception.reason_code, "llm_unavailable")
        self.assertEqual(
            ctx.exception.metadata["generation_error"],
            "key_env_missing")
        self.assertEqual(calls, [])

    def test_429_rate_limited_and_pipeline_latches(self):
        import urllib.error
        calls = []

        def opener(request, timeout=None):
            calls.append(1)
            raise urllib.error.HTTPError(
                request.full_url, 429, "rate", {}, None)

        with tempfile.TemporaryDirectory() as tmp:
            cfg = config(tmp, shadow={
                "generator": "groq",
                "groq_api_key": "env:GROQ_API_KEY"})
            vconfig = VerificationConfig.from_config_dict(cfg, {})
            pipeline = ShadowPipeline(
                vconfig=vconfig,
                settings=ShadowSettings.from_config_dict(cfg),
                environ={"GROQ_API_KEY": "test-only-key"},
                groq_generate=make_env_groq_generate(
                    ShadowSettings.from_config_dict(cfg),
                    {"GROQ_API_KEY": "test-only-key"},
                    opener=opener),
                now_fn=lambda: 1000.0)
            try:
                first = pipeline.process_event(
                    event("r1", kind="mention"))
                second = pipeline.process_event(
                    event("r2", kind="mention", at=1001.0))
            finally:
                pipeline.close()
            self.assertEqual(first["decision"], "defer")
            self.assertEqual(first["reason"], "llm_rate_limited")
            self.assertEqual(
                first["generation_evidence"], "groq_failed")
            self.assertEqual(first["generation_http_status"], 429)
            self.assertFalse(first["groq_quality_evidence"])
            # ラッチ: 2件目は再呼出せず defer（429即停止）
            self.assertEqual(second["decision"], "defer")
            self.assertEqual(second["reason"], "llm_rate_limited")
            self.assertEqual(second["generation_attempts"], 0)
            self.assertEqual(len(calls), 1)
            self.assertNotIn("test-only-key", str(first))

    def test_empty_response_retries_once(self):
        bodies = [
            {"model": "openai/gpt-oss-20b",
             "choices": [{"message": {"content": ""}}],
             "usage": {"prompt_tokens": 10,
                       "completion_tokens": 5, "total_tokens": 15}},
            {"model": "openai/gpt-oss-20b",
             "choices": [{"message": {"content": "再試行で生成。"}}],
             "usage": {"prompt_tokens": 10,
                       "completion_tokens": 8, "total_tokens": 18}},
        ]
        generate = make_env_groq_generate(
            self._settings(), {"GROQ_API_KEY": "test-only-key"},
            opener=lambda req, timeout=None: _FakeResponse(
                bodies.pop(0)))
        result = generate(self._candidate())
        self.assertEqual(result.attempts, 2)
        self.assertEqual(result.total_tokens, 33)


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

    def test_intent_rejection_safe_stop_classified(self):
        # レーンC第327波: 特権intent未有効（4014）は汎用終了でなく
        # 理由コード付きで安全停止し、投稿はしない。
        class PrivilegedIntentsRequired(Exception):
            code = 4014

        with tempfile.TemporaryDirectory() as tmp:
            def factory(_cfg, on_event):
                adapter = FakeAdapter(on_event)

                async def start(environ=None):
                    raise PrivilegedIntentsRequired("synthetic 4014")

                adapter.start = start
                return adapter

            result = asyncio.run(shadow_round(
                config(tmp), ENV, confirm_shadow=True,
                duration_seconds=5.0, session_checker=fake_session,
                adapter_factory=factory, has_discord=True))
            self.assertFalse(result["ok"])
            self.assertEqual(result["exit_code"], 3)
            self.assertFalse(result["posted"])
            self.assertEqual(result["gateway_error"],
                             "privileged_intents_not_enabled")
            self.assertEqual(
                result["state"]["stop_reason"],
                "privileged_intents_not_enabled")
            rows = read_ledger(result["ledger_path"])
            self.assertEqual(rows[-1]["stop_reason"],
                             "privileged_intents_not_enabled")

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
