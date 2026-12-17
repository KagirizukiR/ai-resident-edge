"""REST polling取り込み層（暫定実装・判断10未承認）の合成実走。

127.0.0.1のモックRESTサーバだけで履歴取得→候補抽出→重複排除、
429即停止と再開、権限不足の可視化、再起動後の最終ID継続、検知
遅れ計測を実走する。実Discordへの接続・実トークン使用は一切しない
（テスト用transportはloopback固定、実クライアントはopener注入で
宛先固定とヘッダだけを確認する）。
"""
import hashlib
import json
import sqlite3
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from edge.candidate import CandidateExtractor
from edge.discord_live import DiscordRestClient
from edge.rest_polling import (RestPollingConfig, RestPollingIngestor,
                               RestResponse, RestTransportError,
                               normalize_rest_message, snowflake_at)
from shared.signing import derive_public_key, encode_key
from tools.run_service import build_edge_service, check_service

T0 = 1_800_000_000.0
BOT_ID = "999999999999999999"
USER_ID = "123456789012345678"
C1 = "111111111111111111"
C2 = "222222222222222222"


def make_message(seq, channel_id, *, author_id=USER_ID, text="hello",
                 created_at=T0, bot=False, mentions=(),
                 referenced=None):
    message_id = str(int(snowflake_at(created_at)) + seq)
    raw = {
        "id": message_id,
        "channel_id": channel_id,
        "author": {"id": author_id, "bot": bot},
        "content": text,
        "timestamp": datetime.fromtimestamp(
            created_at, tz=timezone.utc).isoformat(),
        "mentions": [{"id": m} for m in mentions],
    }
    if referenced is not None:
        raw["referenced_message"] = referenced
    return raw


class MockDiscordState:
    def __init__(self):
        self.messages = {}
        self.forced = {}  # channel_id -> [(status, payload, headers)]
        self.ignore_after = False
        self.requests = []  # (path, query dict)
        self.lock = threading.Lock()

    def add(self, raw):
        with self.lock:
            self.messages.setdefault(raw["channel_id"], []).append(raw)

    def request_count(self, channel_id=None):
        with self.lock:
            if channel_id is None:
                return len(self.requests)
            return sum(1 for path, _ in self.requests
                       if f"/channels/{channel_id}/" in path)


def make_handler(state):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, status, payload, headers=None):
            body = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            for key, value in (headers or {}).items():
                self.send_header(key, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            parsed = urlparse(self.path)
            query = {k: v[0] for k, v in parse_qs(parsed.query).items()}
            with state.lock:
                state.requests.append((parsed.path, query))
                if parsed.path == "/api/v10/users/@me":
                    return self._send(200, {"id": BOT_ID,
                                            "username": "mock-bot"})
                parts = parsed.path.split("/")
                # /api/v10/channels/{id}/messages
                if len(parts) == 6 and parts[3] == "channels" \
                        and parts[5] == "messages":
                    channel_id = parts[4]
                    queue = state.forced.get(channel_id) or []
                    if queue:
                        status, payload, headers = queue.pop(0)
                        return self._send(status, payload, headers)
                    after = int(query.get("after", "0"))
                    limit = int(query.get("limit", "100"))
                    rows = list(state.messages.get(channel_id, []))
                    if not state.ignore_after:
                        rows = [r for r in rows
                                if int(r["id"]) > after]
                    # Discord実APIの意味論: after直後の塊を選び、
                    # 塊の中は新しい順で返す（前方ページング可能）。
                    rows.sort(key=lambda r: int(r["id"]))
                    rows = rows[:limit]
                    rows.sort(key=lambda r: int(r["id"]), reverse=True)
                    return self._send(200, rows)
            return self._send(404, {"code": 0, "message": "not found"})

    return Handler


class LocalRestTransport:
    """テスト専用transport。宛先は127.0.0.1モックだけ。"""

    def __init__(self, base_url):
        self._base = base_url

    def _get(self, path):
        request = urllib.request.Request(
            self._base + path,
            headers={"Authorization": "Bot test-only-dummy-token"})
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return RestResponse(
                    status=response.status,
                    payload=json.loads(response.read().decode("utf-8")),
                    headers={k.lower(): v for k, v in
                             response.headers.items()})
        except urllib.error.HTTPError as exc:
            return RestResponse(
                status=exc.code,
                payload=json.loads(exc.read().decode("utf-8")),
                headers={k.lower(): v for k, v in
                         exc.headers.items()})

    def get_current_user(self):
        return self._get("/api/v10/users/@me")

    def get_channel_messages(self, channel_id, *, after_id, limit):
        return self._get(
            f"/api/v10/channels/{channel_id}/messages"
            f"?limit={limit}&after={after_id}")


class RestPollingTestCase(unittest.TestCase):
    def setUp(self):
        self.state = MockDiscordState()
        self.server = ThreadingHTTPServer(
            ("127.0.0.1", 0), make_handler(self.state))
        self.thread = threading.Thread(
            target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base_url = \
            f"http://127.0.0.1:{self.server.server_address[1]}"
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self.tmp.name) / "edge.db")
        self.events = []
        self.logs = []
        self.ingestors = []

    def tearDown(self):
        for ingestor in self.ingestors:
            ingestor.close()
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()

    def make_ingestor(self, channels=(C1,), sink=None, **config_over):
        config = RestPollingConfig(
            channel_ids=tuple(channels), **config_over)
        ingestor = RestPollingIngestor(
            config,
            transport=LocalRestTransport(self.base_url),
            sink=sink if sink is not None else self.events.append,
            db_path=self.db_path,
            log=self.logs.append)
        self.ingestors.append(ingestor)
        return ingestor


class TestHistoryToCandidate(RestPollingTestCase):
    def test_history_candidate_dedup_and_delay(self):
        # 初期カーソル以前の過去履歴は候補化しない。
        self.state.add(make_message(
            1, C1, text="old", created_at=T0 - 3600))
        candidates = []
        extractor = CandidateExtractor({C1}, self_author_id=BOT_ID)
        ingestor = self.make_ingestor(
            sink=lambda e: candidates.extend(extractor.extract(e)))
        summary = ingestor.poll_once(T0)
        self.assertEqual(summary["emitted"], 0)
        self.assertEqual(candidates, [])

        self.state.add(make_message(
            2, C1, text="mention", created_at=T0 + 10,
            mentions=(BOT_ID,)))
        self.state.add(make_message(
            3, C1, text="bot post", created_at=T0 + 12,
            author_id=BOT_ID, bot=True))
        self.state.add(make_message(
            4, C1, text="normal", created_at=T0 + 20))
        summary = ingestor.poll_once(T0 + 30)
        self.assertEqual(summary["status"], "ok")
        self.assertEqual(summary["fetched"], 3)
        self.assertEqual(summary["emitted"], 3)
        self.assertEqual(summary["duplicates"], 0)
        # 候補抽出: メンションと通常だけ（自分のbot発言は除外）。
        self.assertEqual([c.kind for c in candidates],
                         ["mention", "message"])
        self.assertEqual(candidates[0].priority, 100)
        # 検知遅れ: 最古の新規分 T0+10 を T0+30 に検知 = 20秒。
        self.assertEqual(summary["max_delay_seconds"], 20.0)
        status = ingestor.status(T0 + 30)
        delay = status["channels"][0]["detection_delay"]
        self.assertEqual(delay["count"], 3)
        self.assertEqual(delay["max_seconds"], 20.0)
        self.assertEqual(delay["limit_seconds"], 600.0)
        self.assertEqual(delay["over_limit_total"], 0)
        self.assertTrue(status["provisional"])

        # 次周期はカーソル以降だけ取得し、重複しない。
        summary = ingestor.poll_once(T0 + 60)
        self.assertEqual(summary["fetched"], 0)
        self.assertEqual(summary["emitted"], 0)

        # サーバが同じページを返しても重複排除で候補は増えない。
        self.state.ignore_after = True
        summary = ingestor.poll_once(T0 + 90)
        self.assertEqual(summary["emitted"], 0)
        self.assertGreaterEqual(summary["duplicates"], 3)
        self.assertEqual(len(candidates), 2)
        extractor.close()

    def test_pagination_oldest_first(self):
        ingestor = self.make_ingestor(page_limit=2,
                                      max_pages_per_poll=5)
        ingestor.poll_once(T0)
        for seq in range(2, 7):
            self.state.add(make_message(
                seq, C1, text=f"m{seq}", created_at=T0 + seq))
        summary = ingestor.poll_once(T0 + 30)
        self.assertEqual(summary["emitted"], 5)
        self.assertEqual([e["text"] for e in self.events],
                         ["m2", "m3", "m4", "m5", "m6"])
        self.assertFalse(summary["backlog_possible"])


class TestRateLimitAndAuth(RestPollingTestCase):
    def test_429_immediate_stop_and_resume_after_retry_after(self):
        ingestor = self.make_ingestor(channels=(C1, C2))
        ingestor.poll_once(T0)
        self.state.add(make_message(2, C2, created_at=T0 + 5))
        self.state.forced[C1] = [(429, {"retry_after": 120.0,
                                        "global": False}, {})]
        before = self.state.request_count()
        summary = ingestor.poll_once(T0 + 30)
        self.assertEqual(summary["status"], "rate_limited")
        self.assertEqual(summary["retry_after_seconds"], 120.0)
        self.assertEqual(summary["resume_at"], T0 + 150)
        # 即停止: C2はこの周期に一切リクエストされていない。
        self.assertEqual(self.state.request_count(C2), 1)  # 初回分のみ
        self.assertEqual(self.state.request_count(), before + 1)

        # retry_after経過前はリクエスト自体を行わない。
        summary = ingestor.poll_once(T0 + 90)
        self.assertEqual(summary["status"], "rate_limited")
        self.assertEqual(self.state.request_count(), before + 1)

        # 停止状態は永続化され、再起動しても即再開しない。
        ingestor.close()
        reopened = self.make_ingestor(channels=(C1, C2))
        summary = reopened.poll_once(T0 + 100)
        self.assertEqual(summary["status"], "rate_limited")
        self.assertEqual(self.state.request_count(), before + 1)

        # 再開条件（retry_after経過）で通常取得へ戻る。
        summary = reopened.poll_once(T0 + 151)
        self.assertEqual(summary["status"], "ok")
        self.assertEqual(summary["emitted"], 1)
        self.assertEqual(self.events[0]["channel_id"], C2)

    def test_401_auth_failed_stops_without_retry(self):
        ingestor = self.make_ingestor()
        ingestor.poll_once(T0)
        self.state.forced[C1] = [(401, {"code": 0,
                                        "message": "401"}, {})]
        summary = ingestor.poll_once(T0 + 30)
        self.assertEqual(summary["status"], "auth_failed")
        before = self.state.request_count()
        summary = ingestor.poll_once(T0 + 60)
        self.assertEqual(summary["status"], "auth_failed")
        self.assertEqual(self.state.request_count(), before)
        self.assertTrue(ingestor.status(T0 + 60)["auth_failed"])


class TestPermissionAndRestart(RestPollingTestCase):
    def test_permission_missing_visible_recheck_and_recovery(self):
        ingestor = self.make_ingestor(
            channels=(C1, C2), permission_recheck_seconds=300)
        ingestor.poll_once(T0)
        self.state.forced[C1] = [(403, {"code": 50013,
                                        "message": "missing"}, {})]
        self.state.add(make_message(2, C2, created_at=T0 + 5))
        summary = ingestor.poll_once(T0 + 30)
        self.assertEqual(summary["permission_missing_channels"], [C1])
        self.assertEqual(summary["emitted"], 1)  # 他チャンネルは続く
        status = ingestor.status(T0 + 30)
        self.assertEqual(status["permission_missing_channels"], [C1])
        channel = status["channels"][0]
        self.assertEqual(channel["status"], "permission_missing")
        self.assertEqual(channel["reason_code"], "missing_permissions")
        self.assertEqual(channel["next_allowed_at"], T0 + 330)

        # 再確認時刻前は不足チャンネルを叩かない。
        before = self.state.request_count(C1)
        summary = ingestor.poll_once(T0 + 60)
        self.assertEqual(self.state.request_count(C1), before)
        self.assertEqual(summary["permission_missing_channels"], [C1])

        # 権限が戻れば再確認で解消する。
        self.state.add(make_message(3, C1, created_at=T0 + 320))
        summary = ingestor.poll_once(T0 + 331)
        self.assertEqual(summary["permission_missing_channels"], [])
        self.assertEqual(summary["emitted"], 1)
        self.assertEqual(
            ingestor.status(T0 + 331)["channels"][0]["status"], "ok")

    def test_restart_continues_from_last_message_id(self):
        ingestor = self.make_ingestor()
        ingestor.poll_once(T0)
        self.state.add(make_message(2, C1, created_at=T0 + 5))
        self.state.add(make_message(3, C1, created_at=T0 + 6))
        ingestor.poll_once(T0 + 30)
        last_id = ingestor.status(T0 + 30)["channels"][0][
            "last_message_id"]
        self.assertTrue(last_id)
        ingestor.close()

        reopened = self.make_ingestor()
        status = reopened.status(T0 + 40)
        self.assertEqual(status["channels"][0]["last_message_id"],
                         last_id)
        self.assertEqual(status["channels"][0]["emitted_total"], 2)
        self.assertEqual(
            status["channels"][0]["detection_delay"]["count"], 2)
        self.state.add(make_message(4, C1, created_at=T0 + 45))
        summary = reopened.poll_once(T0 + 60)
        self.assertEqual(summary["emitted"], 1)
        self.assertEqual(summary["duplicates"], 0)
        self.assertEqual(len(self.events), 3)

    def test_stale_over_limit_dropped_and_recorded(self):
        ingestor = self.make_ingestor()
        ingestor.poll_once(T0)
        # 停止中に溜まった上限（600秒）超の取りこぼし。
        self.state.add(make_message(2, C1, text="stale",
                                    created_at=T0 + 10))
        summary = ingestor.poll_once(T0 + 700)
        self.assertEqual(summary["emitted"], 0)
        self.assertEqual(summary["stale_dropped"], 1)
        self.assertEqual(summary["over_limit"], 1)
        delay = ingestor.status(T0 + 700)["channels"][0][
            "detection_delay"]
        self.assertEqual(delay["max_seconds"], 690.0)
        self.assertEqual(delay["over_limit_total"], 1)
        # カーソルは進み、鮮度のある新規分は通常どおり拾う。
        self.state.add(make_message(3, C1, text="fresh",
                                    created_at=T0 + 705))
        summary = ingestor.poll_once(T0 + 720)
        self.assertEqual(summary["emitted"], 1)
        self.assertEqual(self.events[0]["text"], "fresh")

    def test_sink_failure_does_not_advance_cursor(self):
        attempts = []

        def flaky(event):
            attempts.append(event["event_id"])
            if len(attempts) == 1:
                raise RuntimeError("synthetic sink failure")

        ingestor = self.make_ingestor(sink=flaky)
        ingestor.poll_once(T0)
        self.state.add(make_message(2, C1, created_at=T0 + 5))
        summary = ingestor.poll_once(T0 + 30)
        self.assertEqual(summary["emitted"], 0)
        cursor = ingestor.status(T0 + 30)["channels"][0][
            "last_message_id"]
        self.assertEqual(cursor, snowflake_at(T0))
        summary = ingestor.poll_once(T0 + 120)
        self.assertEqual(summary["emitted"], 1)
        self.assertEqual(len(attempts), 2)


class TestNormalizeAndConfig(unittest.TestCase):
    def test_normalize_rest_message(self):
        raw = make_message(
            2, C1, created_at=T0 + 10, mentions=(BOT_ID,),
            referenced={"id": "555", "author": {"id": BOT_ID}})
        event = normalize_rest_message(raw, self_author_id=BOT_ID)
        self.assertEqual(event["channel_id"], C1)
        self.assertEqual(event["created_at"], T0 + 10)
        self.assertTrue(event["mentions_self"])
        self.assertTrue(event["reply_to_self"])
        self.assertEqual(event["reply_to"], "555")
        self.assertEqual(event["ingest_source"], "rest_polling")

    def test_config_validation(self):
        with self.assertRaises(ValueError):
            RestPollingConfig(channel_ids=())
        with self.assertRaises(ValueError):
            RestPollingConfig(channel_ids=(C1,), interval_seconds=1)
        with self.assertRaises(ValueError):
            RestPollingConfig(channel_ids=(C1,),
                              interval_seconds=601)
        with self.assertRaises(ValueError):
            RestPollingConfig(channel_ids=(C1,), page_limit=101)


class TestDiscordRestClientBoundary(unittest.TestCase):
    def test_fixed_host_headers_and_numeric_validation(self):
        captured = {}

        class FakeResponse:
            status = 200
            headers = {"X-RateLimit-Remaining": "49"}

            def read(self):
                return b"[]"

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        def opener(request, timeout=None):
            captured["url"] = request.full_url
            captured["auth"] = request.get_header("Authorization")
            captured["method"] = request.get_method()
            return FakeResponse()

        client = DiscordRestClient(
            token_env="TEST_DISCORD_TOKEN",
            environ={"TEST_DISCORD_TOKEN": "test-only-dummy-token"},
            opener=opener)
        response = client.get_channel_messages(
            C1, after_id="123456789", limit=100)
        self.assertEqual(response.status, 200)
        self.assertEqual(
            captured["url"],
            "https://discord.com/api/v10/channels/"
            f"{C1}/messages?limit=100&after=123456789")
        self.assertEqual(captured["auth"],
                         "Bot test-only-dummy-token")
        self.assertEqual(captured["method"], "GET")
        # 数値でないIDではリクエスト自体を行わない。
        captured.clear()
        with self.assertRaises(ValueError):
            client.get_channel_messages(
                "../users/@me", after_id="1", limit=1)
        self.assertEqual(captured, {})

    def test_token_unset_never_requests(self):
        client = DiscordRestClient(
            token_env="TEST_DISCORD_TOKEN", environ={},
            opener=lambda *a, **k: self.fail("must not request"))
        with self.assertRaises(RestTransportError):
            client.get_current_user()


PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
ENV = {"AI_RESIDENT_TENANT_TOKEN": "test-tenant-token-value",
       "AI_RESIDENT_VERIFY_PUBLIC_KEY": encode_key(
           derive_public_key(PRIVATE_KEY)),
       "AI_RESIDENT_DISCORD_TOKEN": "test-only-dummy-token"}


def make_service_config(workdir, **edge_over):
    edge = {
        "db_path": f"{workdir}/edge.db",
        "consent_role_id": "000000000000000001",
        "tenant_token": "env:AI_RESIDENT_TENANT_TOKEN",
        "verify_public_key": "env:AI_RESIDENT_VERIFY_PUBLIC_KEY",
        "channels": [{"channel_id": C1, "kind": "text"}],
        "core_connection": {"host": "127.0.0.1", "port": 9},
        "discord": {"guild_id": "333333333333333333",
                    "discord_token": "env:AI_RESIDENT_DISCORD_TOKEN"},
        "egress": {"mode": "mock"},
        "status": {"enabled": False},
        "worker": {"pending_interval_seconds": 0.5,
                   "heartbeat_interval_seconds": 0.5,
                   "tick_seconds": 0.1},
    }
    edge.update(edge_over)
    return {"tenant_id": "tenant-rest-polling-test", "edge": edge}


class FakeRestTransport:
    def __init__(self):
        self.messages = []
        self.requests = 0

    def get_current_user(self):
        return RestResponse(200, {"id": BOT_ID})

    def get_channel_messages(self, channel_id, *, after_id, limit):
        self.requests += 1
        rows = [m for m in self.messages
                if int(m["id"]) > int(after_id)]
        rows.sort(key=lambda m: int(m["id"]), reverse=True)
        return RestResponse(200, rows[:limit])


class TestRunServiceWiring(unittest.TestCase):
    def test_default_disabled_and_check_fields(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = make_service_config(tmp)
            status = check_service("edge", config, environ=ENV)
            self.assertFalse(status["rest_polling_enabled"])
            self.assertFalse(status["rest_polling_requested_enabled"])
            self.assertEqual(status["rest_polling_disabled_reason"],
                             "config_disabled")
            self.assertTrue(status["rest_polling_provisional"])
            service = build_edge_service(
                config, environ=ENV, log=lambda payload: None)
            try:
                self.assertIsNone(service.rest_poller)
                self.assertFalse(
                    service.status()["rest_polling"]["enabled"])
            finally:
                service.stop()

    def test_enabled_switch_suppresses_gateway_ingest(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = make_service_config(
                tmp, rest_polling={"enabled": True,
                                   "channels": [C1],
                                   "interval_seconds": 30})
            status = check_service("edge", config, environ=ENV)
            self.assertTrue(status["rest_polling_enabled"])
            transport = FakeRestTransport()
            logs = []
            service = build_edge_service(
                config, environ=ENV, log=logs.append,
                rest_transport=transport)
            try:
                self.assertIsNotNone(service.rest_poller)
                summary = service._rest_polling_tick(T0)
                self.assertEqual(summary["emitted"], 0)
                transport.messages.append(make_message(
                    2, C1, text="polling hello",
                    created_at=T0 + 10, mentions=(BOT_ID,)))
                summary = service._rest_polling_tick(T0 + 30)
                self.assertEqual(summary["emitted"], 1)
                polling = service.status()["rest_polling"]
                self.assertTrue(polling["enabled"])
                self.assertEqual(
                    polling["channels"][0]["emitted_total"], 1)
                # Gatewayテキスト取り込みは止まり、二重にならない。
                service._on_discord_event({
                    "event_id": "gateway-1", "channel_id": C1,
                    "author_id": USER_ID, "text": "gateway hello",
                    "created_at": T0 + 31})
                self.assertEqual(
                    service.rest_polling_status()[
                        "gateway_ingest_suppressed_total"], 1)
            finally:
                service.stop()

    def test_enabled_without_token_disabled_with_reason(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = make_service_config(
                tmp, rest_polling={"enabled": True})
            env = {k: v for k, v in ENV.items()
                   if k != "AI_RESIDENT_DISCORD_TOKEN"}
            status = check_service("edge", config, environ=env)
            self.assertFalse(status["rest_polling_enabled"])
            self.assertEqual(status["rest_polling_disabled_reason"],
                             "discord_token_unset")

    def test_channel_outside_text_channels_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = make_service_config(
                tmp, rest_polling={"enabled": True,
                                   "channels": [C2]})
            with self.assertRaises(Exception):
                check_service("edge", config, environ=ENV)


class TestRestPollingEscalationWiring(RestPollingTestCase):
    """polling異常のCore報告語彙配線（第285波）。

    429停止・401停止・検知遅れ上限超過・権限不足（既存kind再利用）
    が状態遷移としてack outboxへ預けられ、復帰でresolvedになる。
    """

    def _escalation_rows(self, workdir):
        conn = sqlite3.connect(str(Path(workdir) / "edge.db"))
        try:
            rows = conn.execute(
                "SELECT metadata_json FROM ack_outbox"
                " WHERE status = 'edge_escalation'"
                " ORDER BY rowid").fetchall()
        finally:
            conn.close()
        return [(json.loads(r[0])["kind"], json.loads(r[0])["state"],
                 json.loads(r[0])["reason_code"]) for r in rows]

    def test_transitions_reported_and_resolved(self):
        workdir = self.tmp.name
        config = make_service_config(
            workdir, rest_polling={"enabled": True,
                                   "channels": [C1],
                                   "interval_seconds": 30})
        service = build_edge_service(
            config, environ=ENV, log=lambda payload: None,
            rest_transport=LocalRestTransport(self.base_url))
        try:
            # 初回観測は現在状態の同期（全てresolved）。Core側に
            # 未解消が残っていれば解消し、無ければduplicateで捨てる。
            service._rest_polling_tick(T0)
            self.assertEqual(self._escalation_rows(workdir), [
                ("rest_polling_rate_limited", "resolved", "recovered"),
                ("rest_polling_auth_failed", "resolved", "recovered"),
                ("permission_missing", "resolved", "recovered"),
                ("rest_polling_degraded", "resolved", "recovered"),
            ])

            # 429即停止→継続中は再報告なし→retry_after後復帰。
            self.state.forced[C1] = [(429, {"retry_after": 120.0},
                                      {})]
            summary = service._rest_polling_tick(T0 + 30)
            self.assertEqual(summary["status"], "rate_limited")
            service._rest_polling_tick(T0 + 60)
            rows = self._escalation_rows(workdir)
            self.assertEqual(rows[-1], (
                "rest_polling_rate_limited", "active", "rate_limited"))
            self.assertEqual(len(rows), 5)
            summary = service._rest_polling_tick(T0 + 151)
            self.assertEqual(summary["status"], "ok")
            self.assertEqual(self._escalation_rows(workdir)[-1], (
                "rest_polling_rate_limited", "resolved", "recovered"))

            # 検知遅れ上限超過→上限超の無い周期で解消。
            self.state.add(make_message(2, C1, text="stale",
                                        created_at=T0 + 160))
            summary = service._rest_polling_tick(T0 + 800)
            self.assertEqual(summary["over_limit"], 1)
            self.assertEqual(self._escalation_rows(workdir)[-1], (
                "rest_polling_degraded", "active",
                "detection_delay_over_limit"))
            service._rest_polling_tick(T0 + 830)
            self.assertEqual(self._escalation_rows(workdir)[-1], (
                "rest_polling_degraded", "resolved", "recovered"))

            # 権限不足は既存permission_missingで報告し再確認で解消。
            self.state.forced[C1] = [(403, {"code": 50013}, {})]
            service._rest_polling_tick(T0 + 860)
            self.assertEqual(self._escalation_rows(workdir)[-1], (
                "permission_missing", "active", "permission_missing"))
            service._rest_polling_tick(T0 + 900)  # 再確認待ち
            rows = self._escalation_rows(workdir)
            self.assertEqual(
                [r for r in rows if r[0] == "permission_missing"
                 and r[1] == "active"],
                [("permission_missing", "active",
                  "permission_missing")])
            service._rest_polling_tick(T0 + 1161)
            self.assertEqual(self._escalation_rows(workdir)[-1], (
                "permission_missing", "resolved", "recovered"))

            # 401停止は認証失敗として報告し、自動再試行しない。
            self.state.forced[C1] = [(401, {"code": 0}, {})]
            summary = service._rest_polling_tick(T0 + 1200)
            self.assertEqual(summary["status"], "auth_failed")
            self.assertEqual(summary["auth_failed_reason"],
                             "unauthorized")
            self.assertEqual(self._escalation_rows(workdir)[-1], (
                "rest_polling_auth_failed", "active", "unauthorized"))
            before = self.state.request_count()
            service._rest_polling_tick(T0 + 1230)
            self.assertEqual(self.state.request_count(), before)
            self.assertEqual(
                service.status()["edge_escalation"]["active"],
                ["rest_polling_auth_failed"])
        finally:
            service.stop()

    def test_disabled_polling_reports_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            service = build_edge_service(
                make_service_config(tmp), environ=ENV,
                log=lambda payload: None)
            try:
                self.assertEqual(service._rest_polling_tick(T0),
                                 {"status": "disabled"})
                self.assertEqual(self._escalation_rows(tmp), [])
            finally:
                service.stop()


if __name__ == "__main__":
    unittest.main()
