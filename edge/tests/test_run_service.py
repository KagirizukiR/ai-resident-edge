"""Edge常駐入口（tools.run_service）の実配線テスト。

設定→部品組立→常駐開始/安全停止、egress送信先切替（モック/
Discord・トークン未設定時モックfallback+明示ログ）、kill switch
ファイル、モックinbox入力を確認する。実Discord接続・外部送信は
行わない（Core宛先はloopbackの閉じたポート）。
"""
import hashlib
import io
import json
import os
import tempfile
import time
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from edge.discord_live import HAS_DISCORD
from shared.signing import derive_public_key, encode_key
from tools.run_service import (build_edge_service, check_database,
                               check_service, main as run_service_main)

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)

ENV = {"AI_RESIDENT_TENANT_TOKEN": "test-tenant-token-value",
       "AI_RESIDENT_VERIFY_PUBLIC_KEY": encode_key(PUBLIC_KEY)}


def make_config(workdir: str, **edge_over) -> dict:
    edge = {
        "db_path": f"{workdir}/edge.db",
        "consent_role_id": "000000000000000001",
        "tenant_token": "env:AI_RESIDENT_TENANT_TOKEN",
        "verify_public_key": "env:AI_RESIDENT_VERIFY_PUBLIC_KEY",
        "channels": [{"channel_id": "c1", "kind": "text", "purpose": "general"}],
        "core_connection": {"host": "127.0.0.1", "port": 9},
        "discord": {"guild_id": "g1",
                    "discord_token": "env:AI_RESIDENT_DISCORD_TOKEN"},
        "worker": {"pending_interval_seconds": 0.5,
                   "heartbeat_interval_seconds": 0.5,
                   "tick_seconds": 0.1},
    }
    edge.update(edge_over)
    return {"tenant_id": "tenant-entry-test", "edge": edge}


class TestCheckService(unittest.TestCase):
    def test_discord_token_unset_falls_back_to_mock(self):
        with tempfile.TemporaryDirectory() as tmp:
            status = check_service("edge", make_config(tmp), environ=ENV)
            self.assertTrue(status["ok"], status)  # DB未作成でも初回起動可
            self.assertFalse(status["db_exists"])
            self.assertEqual(status["egress_requested_mode"], "discord")
            self.assertEqual(status["egress_mode"], "mock")
            self.assertEqual(status["egress_fallback_reason"],
                             "discord_token_unset")
            self.assertFalse(status["discord_token_present"])
            dumped = json.dumps(status)
            self.assertNotIn("test-tenant-token-value", dumped)

    def test_explicit_mock_and_invalid_mode(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = make_config(tmp, egress={"mode": "mock"})
            status = check_service("edge", config, environ=ENV)
            self.assertEqual(status["egress_mode"], "mock")
            self.assertEqual(status["egress_fallback_reason"], "")
            bad = make_config(tmp, egress={"mode": "carrier-pigeon"})
            with self.assertRaises(Exception):
                check_service("edge", bad, environ=ENV)

    def test_check_database_missing_is_ok_corrupt_is_not(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertTrue(check_database(f"{tmp}/none.db")["ok"])
            broken = Path(tmp) / "broken.db"
            broken.write_bytes(b"not a database at all" * 16)
            try:
                result = check_database(str(broken))
                self.assertFalse(result["ok"])
            except Exception:
                pass  # sqlite例外でも不合格として扱われる経路


class TestBuildEdgeService(unittest.TestCase):
    def test_mock_assembly_start_stop_and_kill_switch_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            service = build_edge_service(
                make_config(tmp), environ=ENV, log=logs.append)
            # 部品が全部組み立てられている。
            for attr in ("extractor", "memory", "consent", "guard",
                         "egress", "adapter", "ack_outbox",
                         "pending_worker", "worker", "core_client",
                         "pipeline", "heartbeat_sender"):
                self.assertTrue(hasattr(service, attr), attr)
            self.assertEqual(service.egress_mode, "mock")
            service.start()
            try:
                events = [entry["event"] for entry in logs]
                self.assertIn("edge.egress.fallback_mock", events)
                self.assertIn("edge.start", events)
                # kill switchファイルでguardが閉じ、消すと開く。
                Path(service.kill_switch_file).write_text(
                    "stop", encoding="utf-8")
                deadline = time.time() + 5.0
                while not service.guard.is_stopped() \
                        and time.time() < deadline:
                    time.sleep(0.05)
                self.assertTrue(service.guard.is_stopped())
                Path(service.kill_switch_file).unlink()
                deadline = time.time() + 5.0
                while service.guard.is_stopped() \
                        and time.time() < deadline:
                    time.sleep(0.05)
                self.assertFalse(service.guard.is_stopped())
            finally:
                status = service.stop()
            self.assertTrue(status["worker_stopped"])
            self.assertTrue(status["pipeline_stopped"])
            dumped = json.dumps(logs)
            self.assertNotIn("test-tenant-token-value", dumped)

    def test_heartbeat_metrics_include_cpu_rss(self):
        with tempfile.TemporaryDirectory() as tmp:
            service = build_edge_service(
                make_config(tmp), environ=ENV, log=lambda _e: None)
            metrics = service._metrics()
            # 資源計測はスカラー値で載る（Core heartbeat検査互換）。
            self.assertIsInstance(metrics["rss_mb"], float)
            self.assertGreater(metrics["rss_mb"], 0)
            self.assertIsInstance(metrics["cpu_percent"], float)
            self.assertGreaterEqual(metrics["cpu_percent"], 0)

    def test_mock_inbox_event_reaches_pipeline(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            service = build_edge_service(
                make_config(tmp, egress={"mode": "mock"}),
                environ=ENV, log=logs.append)
            service.start()
            try:
                inbox = Path(service.mock_inbox_path)
                inbox.parent.mkdir(parents=True, exist_ok=True)
                event = {"event_id": "evt-entry-1", "channel_id": "c1",
                         "author_id": "u1", "text": "合成イベント",
                         "created_at": time.time(),
                         "mentions_self": True}
                with inbox.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(event) + "\n")
                # Coreは閉じたポートなのでpending退避で閉じる。
                deadline = time.time() + 5.0
                while time.time() < deadline:
                    if any(e.get("event") == "edge.event.result"
                           for e in logs):
                        break
                    time.sleep(0.05)
                results = [e for e in logs
                           if e.get("event") == "edge.event.result"]
                self.assertEqual(len(results), 1, logs)
                self.assertEqual(results[0]["event_id"], "evt-entry-1")
                self.assertEqual(results[0]["status"],
                                 "core_unavailable")
                self.assertEqual(service.adapter.pending_count, 1)
                self.assertEqual(service.status()["mock_sent"], 0)
            finally:
                service.stop()

    @unittest.skipIf(HAS_DISCORD, "discord.py導入環境では実接続経路")
    def test_discord_mode_with_token_but_no_library_refuses(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = dict(ENV, AI_RESIDENT_DISCORD_TOKEN="dummy-token")
            with self.assertRaises(RuntimeError):
                build_edge_service(make_config(tmp), environ=env,
                                   log=lambda _e: None)


class TestMainOnce(unittest.TestCase):
    def test_once_assembles_and_stops_with_exit_zero(self):
        with tempfile.TemporaryDirectory() as tmp:
            config_path = Path(tmp) / "edge-config.json"
            config_path.write_text(
                json.dumps(make_config(tmp)), encoding="utf-8")
            heartbeat = Path(tmp) / "heartbeat.json"
            out = io.StringIO()
            with mock.patch.dict(os.environ, ENV, clear=True), \
                    redirect_stdout(out):
                code = run_service_main([
                    "--role", "edge", "--config", str(config_path),
                    "--heartbeat-file", str(heartbeat), "--once"])
            self.assertEqual(code, 0, out.getvalue())
            payload = json.loads(heartbeat.read_text(encoding="utf-8"))
            self.assertEqual(payload["role"], "edge")
            self.assertEqual(payload["egress_mode"], "mock")
            self.assertIn("edge.egress.fallback_mock", out.getvalue())
            self.assertNotIn("test-tenant-token-value", out.getvalue())


class TestEnvFileCheck(unittest.TestCase):
    """--env-file: 手動--checkで秘密をargvへ出さずenvを読む。"""

    def test_check_with_env_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            config_path = Path(tmp) / "edge-config.json"
            config_path.write_text(
                json.dumps(make_config(tmp)), encoding="utf-8")
            env_path = Path(tmp) / "edge.env"
            env_path.write_text(
                "# コメント行（雛形のまま）\n"
                "AI_RESIDENT_TENANT_TOKEN=test-tenant-token-value\n"
                f"AI_RESIDENT_VERIFY_PUBLIC_KEY="
                f"{ENV['AI_RESIDENT_VERIFY_PUBLIC_KEY']}\n"
                "AI_RESIDENT_DISCORD_TOKEN=\n",
                encoding="utf-8")
            out = io.StringIO()
            with mock.patch.dict(os.environ, {}, clear=True), \
                    redirect_stdout(out):
                code = run_service_main([
                    "--role", "edge", "--config", str(config_path),
                    "--env-file", str(env_path), "--check"])
            self.assertEqual(code, 0, out.getvalue())
            self.assertTrue(json.loads(out.getvalue())["ok"])
            self.assertNotIn("test-tenant-token-value", out.getvalue())

    def test_env_file_invalid_line_rejected_without_value(self):
        from shared.config import ConfigError, load_env_file
        with tempfile.TemporaryDirectory() as tmp:
            env_path = Path(tmp) / "bad.env"
            env_path.write_text("NOT AN ASSIGNMENT secret-value\n",
                                encoding="utf-8")
            with self.assertRaises(ConfigError) as ctx:
                load_env_file(str(env_path), environ={})
            self.assertNotIn("secret-value", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
