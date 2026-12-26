"""REST polling取り込み＋REST送信egress（暫定実装・判断10未承認）の合成実走。

127.0.0.1のモックRESTサーバだけで履歴取得→候補抽出→重複排除、
429即停止と再開、権限不足の可視化、再起動後の最終ID継続、検知
遅れ計測に加え、送信egress（POST /channels/{id}/messages）の
成功・429停止再開・401/403可視化・dead letter化と整理・polling
取り込みとの往復1周を実走する。実Discordへの接続・実トークン
使用は一切しない（テスト用transportはloopback固定、実クライアント
はopener注入で宛先固定とヘッダだけを確認する）。
"""
import hashlib
import json
import socket
import sqlite3
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from dataclasses import replace
from unittest import mock
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from edge.candidate import CandidateExtractor
from edge.contracts import Instruction
from edge.discord_adapter import DiscordTransportError, make_sender
from edge.discord_live import DiscordRestClient
from edge.egress import Egress
from edge.guard import Guard
from edge.rest_polling import (RestEgressTransport, RestPollingConfig,
                               RestPollingIngestor, RestResponse,
                               RestSessionGate, RestTransportError,
                               normalize_rest_message, snowflake_at)
from integration.dead_letter import DeadLetterOps, DeadLetterStore
from integration.worker import AckOutbox
from shared.signing import derive_public_key, encode_key, sign_payload
from tools.run_service import build_edge_service, check_service

T0 = 1_800_000_000.0
BOT_ID = "999999999999999999"
USER_ID = "123456789012345678"
C1 = "111111111111111111"
C2 = "222222222222222222"
DM_CHANNEL = "333333333333333333"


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
        self.forced_post = {}  # channel_id -> [(status, payload, headers)]
        self.posts = []  # (channel_id, payload dict)
        self.dm_creates = []  # recipient_id
        self.post_seq = 1000
        self.ignore_after = False
        self.requests = []  # (path, query dict)
        self.lock = threading.Lock()

    def add(self, raw):
        with self.lock:
            self.messages.setdefault(raw["channel_id"], []).append(raw)

    def post_count(self, channel_id=None):
        with self.lock:
            if channel_id is None:
                return len(self.posts)
            return sum(1 for cid, _ in self.posts
                       if cid == channel_id)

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

        def do_POST(self):
            parsed = urlparse(self.path)
            length = int(self.headers.get("Content-Length", "0"))
            payload = json.loads(
                self.rfile.read(length).decode("utf-8")) \
                if length else {}
            with state.lock:
                state.requests.append((parsed.path, {}))
                if parsed.path == "/api/v10/users/@me/channels":
                    state.dm_creates.append(
                        str(payload.get("recipient_id", "")))
                    return self._send(200, {"id": DM_CHANNEL})
                parts = parsed.path.split("/")
                if len(parts) == 6 and parts[3] == "channels" \
                        and parts[5] == "messages":
                    channel_id = parts[4]
                    queue = state.forced_post.get(channel_id) or []
                    if queue:
                        status, body, headers = queue.pop(0)
                        state.posts.append((channel_id, payload))
                        return self._send(status, body, headers)
                    state.posts.append((channel_id, payload))
                    state.post_seq += 1
                    # 投稿は履歴にも現れる（polling往復の確認用）。
                    raw = make_message(
                        state.post_seq, channel_id,
                        author_id=BOT_ID,
                        text=str(payload.get("content", "")),
                        created_at=T0 + 40,
                        bot=True)
                    state.messages.setdefault(
                        channel_id, []).append(raw)
                    return self._send(201, raw)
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

    def _post(self, path, payload):
        request = urllib.request.Request(
            self._base + path,
            data=json.dumps(payload).encode("utf-8"),
            headers={"Authorization": "Bot test-only-dummy-token",
                     "Content-Type": "application/json"},
            method="POST")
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

    def post_channel_message(self, channel_id, payload):
        return self._post(
            f"/api/v10/channels/{channel_id}/messages", payload)

    def create_dm_channel(self, user_id):
        return self._post("/api/v10/users/@me/channels",
                          {"recipient_id": user_id})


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

    def make_ingestor(self, channels=(C1,), sink=None,
                      jitter_fn=lambda: 0.5, transport=None,
                      db_path=None, gate=None, **config_over):
        config = RestPollingConfig(
            channel_ids=tuple(channels), **config_over)
        ingestor = RestPollingIngestor(
            config,
            transport=transport if transport is not None
            else LocalRestTransport(self.base_url),
            sink=sink if sink is not None else self.events.append,
            db_path=db_path if db_path is not None else self.db_path,
            log=self.logs.append,
            jitter_fn=jitter_fn,
            gate=gate)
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


class TestErrorBackoff(RestPollingTestCase):
    """5xx・通信失敗のチャンネル単位指数バックオフ（第286波）。"""

    def _channel(self, ingestor, now, index=0):
        return ingestor.status(now)["channels"][index]

    def test_5xx_backoff_expands_caps_and_resets_on_success(self):
        ingestor = self.make_ingestor(channels=(C1, C2))
        ingestor.poll_once(T0)
        self.state.forced[C1] = [
            (code, {"code": 0}, {})
            for code in (500, 502, 503, 500, 502, 503)]
        self.state.add(make_message(2, C2, created_at=T0 + 5))
        waits = []
        at = T0 + 30
        for expected_errors in range(1, 7):
            summary = ingestor.poll_once(at)
            self.assertEqual(summary["error_channels"], [C1])
            channel = self._channel(ingestor, at)
            self.assertEqual(channel["status"], "error")
            self.assertEqual(
                channel["consecutive_errors"], expected_errors)
            self.assertEqual(channel["error_since"], T0 + 30)
            waits.append(channel["next_allowed_at"] - at)
            at = channel["next_allowed_at"] + 1
        # 初期30秒から2倍、上限600秒（ジッタ込み）で頭打ち。
        self.assertEqual(waits, [30.0, 60.0, 120.0, 240.0,
                                 480.0, 480.0])
        # 他チャンネルは失敗中も取得を続けた。
        self.assertEqual(
            [e["channel_id"] for e in self.events], [C2])
        # バックオフ待ちの周期は失敗チャンネルを叩かない。
        before = self.state.request_count(C1)
        summary = ingestor.poll_once(at - 100)
        self.assertEqual(self.state.request_count(C1), before)
        self.assertEqual(summary["skipped_channels"], 1)
        # 失敗が検知遅れ上限（600秒）以上続けばdegraded捕捉対象。
        status = ingestor.status(T0 + 631)
        self.assertEqual(status["error_channels"], [C1])
        self.assertEqual(
            status["fetch_unavailable_channels"], [C1])
        self.assertTrue(
            status["channels"][0]["fetch_unavailable"])
        self.assertEqual(status["error_backoff"], {
            "base_seconds": 30.0, "max_seconds": 600.0,
            "jitter_ratio": 0.25})
        # 成功で連続失敗・失敗開始時刻・次回試行をリセットする。
        summary = ingestor.poll_once(at)
        self.assertEqual(summary["status"], "ok")
        self.assertEqual(summary["error_channels"], [])
        channel = self._channel(ingestor, at)
        self.assertEqual(channel["status"], "ok")
        self.assertEqual(channel["consecutive_errors"], 0)
        self.assertEqual(channel["error_since"], 0.0)
        self.assertEqual(channel["next_allowed_at"], 0.0)
        backoff_logs = [log for log in self.logs
                        if log["event"]
                        == "edge.rest_polling.backoff"]
        self.assertEqual(
            [log["wait_seconds"] for log in backoff_logs], waits)
        self.assertEqual(
            [log["reason_code"] for log in backoff_logs],
            ["http_500", "http_502", "http_503",
             "http_500", "http_502", "http_503"])

    def test_transport_failure_restart_continues_backoff(self):
        calls = []

        class FailingTransport:
            def get_current_user(self):
                return RestResponse(200, {"id": BOT_ID})

            def get_channel_messages(self, channel_id, *,
                                     after_id, limit):
                calls.append(channel_id)
                if channel_id == C1:
                    raise RestTransportError("connection_refused")
                return RestResponse(200, [])

        ingestor = self.make_ingestor(
            channels=(C1, C2), transport=FailingTransport())
        summary = ingestor.poll_once(T0)
        self.assertEqual(summary["error_channels"], [C1])
        channel = self._channel(ingestor, T0)
        self.assertEqual(channel["reason_code"],
                         "connection_refused")
        self.assertEqual(channel["next_allowed_at"], T0 + 30)
        ingestor.close()
        # 再起動後も次回試行時刻・連続失敗回数が継続し、期限前に
        # 叩き直さない。他チャンネルは続ける。
        reopened = self.make_ingestor(
            channels=(C1, C2), transport=FailingTransport())
        summary = reopened.poll_once(T0 + 10)
        self.assertEqual(calls.count(C1), 1)
        self.assertEqual(summary["skipped_channels"], 1)
        summary = reopened.poll_once(T0 + 31)
        self.assertEqual(calls.count(C1), 2)
        channel = self._channel(reopened, T0 + 31)
        self.assertEqual(channel["consecutive_errors"], 2)
        self.assertEqual(channel["error_since"], T0)
        self.assertEqual(channel["next_allowed_at"], T0 + 31 + 60)

    def test_jitter_bounds_and_hard_cap(self):
        for unit, expected in ((0.0, 22.5), (1.0, 37.5)):
            ingestor = self.make_ingestor(
                jitter_fn=lambda unit=unit: unit,
                db_path=str(Path(self.tmp.name)
                            / f"jitter-{unit}.db"))
            ingestor.poll_once(T0)
            self.state.forced[C1] = [(500, {"code": 0}, {})]
            ingestor.poll_once(T0 + 30)
            channel = self._channel(ingestor, T0 + 30)
            self.assertEqual(
                channel["next_allowed_at"] - (T0 + 30), expected)
            ingestor.close()
        # ジッタ上限でも待ちはmax_secondsを超えない。
        ingestor = self.make_ingestor(
            jitter_fn=lambda: 1.0,
            db_path=str(Path(self.tmp.name) / "jitter-cap.db"),
            error_backoff_base_seconds=300.0,
            error_backoff_max_seconds=600.0)
        ingestor.poll_once(T0)
        self.state.forced[C1] = [(500, {"code": 0}, {}),
                                 (500, {"code": 0}, {})]
        ingestor.poll_once(T0 + 30)
        channel = self._channel(ingestor, T0 + 30)
        self.assertEqual(channel["next_allowed_at"], T0 + 30 + 375)
        ingestor.poll_once(T0 + 406)
        channel = self._channel(ingestor, T0 + 406)
        self.assertEqual(channel["next_allowed_at"], T0 + 406 + 600)

    def test_429_and_401_semantics_unchanged_after_errors(self):
        ingestor = self.make_ingestor()
        ingestor.poll_once(T0)
        self.state.forced[C1] = [(500, {"code": 0}, {}),
                                 (429, {"retry_after": 120.0}, {})]
        ingestor.poll_once(T0 + 30)
        self.assertEqual(
            self._channel(ingestor, T0 + 30)["consecutive_errors"],
            1)
        summary = ingestor.poll_once(T0 + 61)
        self.assertEqual(summary["status"], "rate_limited")
        channel = self._channel(ingestor, T0 + 61)
        # 429は全停止の所有であり、取得失敗として二重に数えない。
        self.assertEqual(channel["consecutive_errors"], 0)
        self.assertEqual(channel["error_since"], 0.0)
        before = self.state.request_count()
        ingestor.poll_once(T0 + 100)
        self.assertEqual(self.state.request_count(), before)
        summary = ingestor.poll_once(T0 + 182)
        self.assertEqual(summary["status"], "ok")
        # 401も同様に認証失敗の所有で、自動再試行しない。
        self.state.forced[C1] = [(500, {"code": 0}, {}),
                                 (401, {"code": 0}, {})]
        ingestor.poll_once(T0 + 212)
        summary = ingestor.poll_once(T0 + 243)
        self.assertEqual(summary["status"], "auth_failed")
        channel = self._channel(ingestor, T0 + 243)
        self.assertEqual(channel["consecutive_errors"], 0)
        before = self.state.request_count()
        ingestor.poll_once(T0 + 400)
        self.assertEqual(self.state.request_count(), before)

    def test_self_fetch_backoff_exponential_and_persisted(self):
        me_calls = []

        class MeFailingTransport:
            def get_current_user(self):
                me_calls.append(1)
                if len(me_calls) <= 2:
                    return RestResponse(503, {"code": 0})
                return RestResponse(200, {"id": BOT_ID})

            def get_channel_messages(self, channel_id, *,
                                     after_id, limit):
                return RestResponse(200, [])

        ingestor = self.make_ingestor(
            transport=MeFailingTransport())
        summary = ingestor.poll_once(T0)
        self.assertEqual(summary["status"], "error")
        self.assertEqual(summary["reason_code"], "http_503")
        self.assertEqual(summary["backoff_wait_seconds"], 30.0)
        summary = ingestor.poll_once(T0 + 10)
        self.assertEqual(summary["status"], "backoff")
        self.assertEqual(len(me_calls), 1)
        ingestor.close()
        reopened = self.make_ingestor(
            transport=MeFailingTransport())
        summary = reopened.poll_once(T0 + 20)
        self.assertEqual(summary["status"], "backoff")
        self.assertEqual(len(me_calls), 1)
        summary = reopened.poll_once(T0 + 31)
        self.assertEqual(summary["backoff_wait_seconds"], 60.0)
        self.assertEqual(summary["consecutive_errors"], 2)
        summary = reopened.poll_once(T0 + 92)
        self.assertEqual(summary["status"], "ok")
        self_fetch = reopened.status(T0 + 92)["self_fetch_backoff"]
        self.assertEqual(self_fetch["consecutive_errors"], 0)
        self.assertEqual(self_fetch["error_since"], 0.0)

    def test_transport_reason_classification(self):
        cases = [
            (urllib.error.URLError(
                ConnectionRefusedError("refused")),
             "connection_refused"),
            (urllib.error.URLError(
                socket.gaierror("name resolution")),
             "dns_failure"),
            (TimeoutError("timed out"), "timeout"),
            (ConnectionResetError("reset"), "connection_reset"),
        ]
        for exc, expected in cases:
            def opener(request, timeout=None, exc=exc):
                raise exc
            client = DiscordRestClient(
                token_env="TEST_DISCORD_TOKEN",
                environ={"TEST_DISCORD_TOKEN": "test-only-dummy"},
                opener=opener)
            with self.assertRaises(RestTransportError) as caught:
                client.get_channel_messages(
                    C1, after_id="123456789", limit=100)
            self.assertEqual(caught.exception.reason_code, expected)

    def test_backoff_config_validation(self):
        for over in (
                {"error_backoff_base_seconds": 0},
                {"error_backoff_base_seconds": 700.0,
                 "error_backoff_max_seconds": 600.0},
                {"error_backoff_max_seconds": 90000.0},
                {"error_backoff_jitter_ratio": 0.6},
                {"error_backoff_jitter_ratio": -0.1}):
            with self.assertRaises(ValueError):
                RestPollingConfig(channel_ids=(C1,), **over)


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
        "channels": [{"channel_id": C1, "kind": "text", "purpose": "general"}],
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
        self.posts = []
        self.dm_creates = []
        self.forced_posts = []  # RestResponse queue

    def get_current_user(self):
        return RestResponse(200, {"id": BOT_ID})

    def get_channel_messages(self, channel_id, *, after_id, limit):
        self.requests += 1
        rows = [m for m in self.messages
                if int(m["id"]) > int(after_id)]
        rows.sort(key=lambda m: int(m["id"]), reverse=True)
        return RestResponse(200, rows[:limit])

    def post_channel_message(self, channel_id, payload):
        self.posts.append((channel_id, payload))
        if self.forced_posts:
            return self.forced_posts.pop(0)
        return RestResponse(201, {
            "id": str(900000000000000000 + len(self.posts)),
            "channel_id": channel_id,
            "content": payload.get("content", "")})

    def create_dm_channel(self, user_id):
        self.dm_creates.append(user_id)
        return RestResponse(200, {"id": DM_CHANNEL})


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

    def test_prolonged_fetch_failure_reports_degraded(self):
        # 5xxが検知遅れ上限以上続くと、遅れ自体を測れなくても
        # rest_polling_degraded/fetch_unavailable で捕捉され、
        # 取得成功で解消する（第286波）。
        workdir = self.tmp.name
        config = make_service_config(
            workdir, rest_polling={"enabled": True,
                                   "channels": [C1],
                                   "interval_seconds": 30})
        service = build_edge_service(
            config, environ=ENV, log=lambda payload: None,
            rest_transport=LocalRestTransport(self.base_url))
        try:
            service._rest_polling_tick(T0)
            self.state.forced[C1] = [(500, {"code": 0}, {})] * 5
            at = T0 + 30
            for _ in range(5):
                summary = service._rest_polling_tick(at)
                self.assertEqual(summary["error_channels"], [C1])
                channel = service.rest_poller.status(at)[
                    "channels"][0]
                at = channel["next_allowed_at"] + 1
            error_since = channel["error_since"]
            self.assertEqual(error_since, T0 + 30)
            # 上限到達前はdegraded未発生（バックオフで吸収）。
            self.assertNotIn(
                ("rest_polling_degraded", "active",
                 "fetch_unavailable"),
                self._escalation_rows(workdir))
            # バックオフ待ち（試行なし）の周期でも時刻経過で捕捉。
            service._rest_polling_tick(error_since + 601)
            self.assertEqual(self._escalation_rows(workdir)[-1], (
                "rest_polling_degraded", "active",
                "fetch_unavailable"))
            metrics = service._rest_polling_metrics()
            self.assertEqual(
                metrics["rest_polling_error_channels"], 1)
            self.assertGreaterEqual(
                metrics["rest_polling_max_consecutive_errors"], 5)
            status = service.rest_polling_status(error_since + 601)
            self.assertEqual(
                status["fetch_unavailable_channels"], [C1])
            self.assertEqual(
                status["error_backoff_base_seconds"], 30.0)
            self.assertEqual(
                status["error_backoff_max_seconds"], 600.0)
            # 次回試行で成功すれば解消し、連続失敗もリセット。
            summary = service._rest_polling_tick(at)
            self.assertEqual(summary["status"], "ok")
            self.assertEqual(self._escalation_rows(workdir)[-1], (
                "rest_polling_degraded", "resolved", "recovered"))
            channel = service.rest_poller.status(at)["channels"][0]
            self.assertEqual(channel["consecutive_errors"], 0)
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


def signed_instruction(key="k1", channel_id=C1, text="synthetic reply",
                       action="post", reply_to=None,
                       expires_at=T0 + 86400):
    base = Instruction(
        instruction_id=f"i-{key}", idempotency_key=key, action=action,
        channel_id=channel_id, text=text, expires_at=expires_at,
        reply_to=reply_to)
    return replace(base, signature=sign_payload(base.payload(),
                                                PRIVATE_KEY))


class RestEgressTestCase(RestPollingTestCase):
    """REST送信egress合成実走の共通組み立て（127.0.0.1モックのみ）。"""

    def setUp(self):
        super().setUp()
        self.clock = [T0]
        self.gate = RestSessionGate(self.db_path)
        self.transport = LocalRestTransport(self.base_url)
        self.rest_egress = RestEgressTransport(
            self.transport, gate=self.gate, log=self.logs.append,
            now_fn=lambda: self.clock[0])
        self.egress = Egress(
            derive_public_key(PRIVATE_KEY),
            sender=make_sender(self.rest_egress), db_path=self.db_path)
        self.guard = Guard({C1, C2}, max_posts_per_hour=20,
                           max_consecutive=2)

    def tearDown(self):
        self.egress.close()
        self.gate.close()
        super().tearDown()

    def deliver(self, instruction, now=None):
        at = self.clock[0] if now is None else now
        self.clock[0] = at
        # guard（頻度上限・連続制限・チャンネル許可）を通常経路と
        # 同じ順で通してから単一egressへ渡す。
        # 本人DM宛て機械定型文はverify_mechanicalが実経路。
        verdict = self.guard.verify_mechanical(instruction, at) \
            if instruction.channel_id.startswith("dm:") \
            else self.guard.verify(instruction, at)
        self.assertTrue(verdict.allowed, verdict.reason)
        ack = self.egress.deliver(instruction, at)
        if ack.ok and ack.status == "delivered":
            self.guard.note_posted(
                instruction.channel_id, at,
                delivery_key=instruction.idempotency_key)
        return ack


class TestRestEgressSend(RestEgressTestCase):
    def test_send_success_idempotent_and_payload(self):
        instruction = signed_instruction(
            key="rest-egress-key-0000000001", action="reply",
            reply_to="555000111222333444")
        ack = self.deliver(instruction, T0)
        self.assertTrue(ack.ok)
        self.assertEqual(ack.status, "delivered")
        self.assertTrue(ack.message_id)
        self.assertEqual(self.state.post_count(C1), 1)
        channel_id, payload = self.state.posts[0]
        self.assertEqual(channel_id, C1)
        self.assertEqual(payload["content"], "synthetic reply")
        # 冪等キーはnonceへ25文字切り詰めで渡る（Gatewayと同じ写像）。
        self.assertEqual(payload["nonce"],
                         "rest-egress-key-0000000001"[:25])
        self.assertEqual(payload["message_reference"], {
            "message_id": "555000111222333444",
            "channel_id": C1, "fail_if_not_exists": False})
        # 同じ冪等キーの再提示は二重投稿しない。
        again = self.egress.deliver(instruction, T0 + 1)
        self.assertEqual(again.status, "duplicate")
        self.assertEqual(again.message_id, ack.message_id)
        self.assertEqual(self.state.post_count(C1), 1)
        status = self.rest_egress.status(T0 + 1)
        self.assertEqual(status["sent_total"], 1)
        self.assertTrue(status["provisional"])

    def test_mention_suppression_in_rest_payload(self):
        # 生成文に全体・ロール・ユーザーメンションが混入しても
        # allowed_mentionsで通知を止める。本文は書き換えない。
        # 返信先本人への通知も従来（未指定時）と同挙動でなし。
        text = "@everyone @here <@&444000111222333444> " \
            "<@555000111222333444> お知らせ"
        ack = self.deliver(signed_instruction(
            key="mention-1", text=text, action="reply",
            reply_to="555000111222333444"), T0)
        self.assertTrue(ack.ok)
        _channel_id, payload = self.state.posts[0]
        self.assertEqual(payload["content"], text)
        self.assertEqual(payload["allowed_mentions"],
                         {"parse": [], "replied_user": False})
        self.assertIn("message_reference", payload)

    def test_normal_text_payload_shape_unchanged(self):
        ack = self.deliver(signed_instruction(
            key="mention-normal", text="通常文"), T0)
        self.assertTrue(ack.ok)
        _channel_id, payload = self.state.posts[0]
        self.assertEqual(payload["content"], "通常文")
        self.assertNotIn("message_reference", payload)
        self.assertEqual(payload["allowed_mentions"],
                         {"parse": [], "replied_user": False})

    def test_guard_limits_apply_before_rest_send(self):
        # 連続投稿制限（max_consecutive=2）はREST送信でも効く。
        for seq in range(2):
            ack = self.deliver(
                signed_instruction(key=f"burst-{seq}"), T0 + seq)
            self.assertTrue(ack.ok)
        third = signed_instruction(key="burst-2")
        verdict = self.guard.verify(third, T0 + 2)
        self.assertFalse(verdict.allowed)
        self.assertEqual(verdict.reason, "consecutive_limit")
        self.assertEqual(self.state.post_count(C1), 2)

    def test_dm_resolution_and_cache(self):
        ack = self.deliver(
            signed_instruction(key="dm-1",
                               channel_id=f"dm:{USER_ID}"), T0)
        self.assertTrue(ack.ok)
        self.assertEqual(self.state.dm_creates, [USER_ID])
        self.assertEqual(self.state.posts[0][0], DM_CHANNEL)
        # 2通目はDM解決を再実行しない。
        ack = self.egress.deliver(
            signed_instruction(key="dm-2",
                               channel_id=f"dm:{USER_ID}"), T0 + 1)
        self.assertTrue(ack.ok)
        self.assertEqual(self.state.dm_creates, [USER_ID])
        self.assertEqual(self.state.post_count(DM_CHANNEL), 2)

    def test_invalid_channel_never_requests(self):
        ack = self.egress.deliver(
            signed_instruction(key="bad-1", channel_id="../users/@me"),
            T0)
        self.assertEqual(ack.status, "dead_letter")
        self.assertEqual(ack.detail, "invalid_channel_id")
        self.assertEqual(ack.attempts, 1)
        self.assertEqual(self.state.post_count(), 0)


class TestRestEgressRateLimit(RestEgressTestCase):
    def test_429_immediate_stop_shared_gate_and_resume_via_requeue(self):
        self.state.forced_post[C1] = [
            (429, {"retry_after": 120.0}, {})]
        ack = self.deliver(signed_instruction(key="rl-1"), T0)
        # 429は即時再試行せず1回でdead letterへ確定する。
        self.assertEqual(ack.status, "dead_letter")
        self.assertEqual(ack.detail, "rate_limited")
        self.assertEqual(ack.attempts, 1)
        self.assertEqual(self.state.post_count(C1), 1)
        status = self.rest_egress.status(T0)
        self.assertTrue(status["rate_limited"])
        self.assertEqual(status["rate_limited_until"], T0 + 120)

        # 停止中は送信も取り込みもリクエスト自体を行わない。
        ack = self.deliver(signed_instruction(key="rl-2"), T0 + 30)
        self.assertEqual(ack.status, "dead_letter")
        self.assertEqual(ack.detail, "rate_limited")
        self.assertEqual(self.state.post_count(C1), 1)
        ingestor = self.make_ingestor(gate=self.gate)
        before = self.state.request_count()
        summary = ingestor.poll_once(T0 + 30)
        self.assertEqual(summary["status"], "rate_limited")
        self.assertEqual(self.state.request_count(), before)

        # 解除時刻は永続化され、再起動（ゲート再生成）後も止まる。
        gate2 = RestSessionGate(self.db_path)
        try:
            self.assertEqual(gate2.rate_limited_until, T0 + 120)
        finally:
            gate2.close()

        # Retry-After経過後はdead letter整理の再送で配送成立する。
        self.clock[0] = T0 + 121
        result = self.egress.requeue_dead_letter("rl-1", T0 + 121)
        self.assertTrue(result["ok"], result)
        results = self.egress.retry_pending(T0 + 121)
        self.assertEqual([a.status for a in results], ["delivered"])
        self.assertEqual(self.state.post_count(C1), 2)
        # 取り込みも再開する。
        summary = ingestor.poll_once(T0 + 121)
        self.assertEqual(summary["status"], "ok")


class TestRateLimitedDeadLetterAutoResend(RestEgressTestCase):
    """429 dead letterのTTL内自動再送（第290波、既定無効の設定で
    有効化した時だけ常駐側が呼ぶ整理経路の機械条件を実走する）。
    127.0.0.1モックRESTのみ。実Discord接続・実トークンなし。"""

    def make_ops(self):
        outbox = AckOutbox(self.db_path, max_attempts=1)
        store = DeadLetterStore(self.db_path)
        self.addCleanup(store.close)
        self.addCleanup(outbox.close)
        return DeadLetterOps(self.egress, outbox, store)

    def auto_cycle(self, ops, now):
        """常駐のPendingWorker周期と同じ順序（自動判定→再送）。"""
        self.clock[0] = now
        result = ops.auto_resend_rate_limited(
            now, rate_limited_until=self.gate.rate_limited_until,
            auth_failed=self.gate.auth_failed)
        return result, self.egress.retry_pending(now)

    def test_auto_resend_after_retry_after_within_ttl(self):
        ops = self.make_ops()
        # 429以外（5xx）のdead letterは自動再送の対象にしない。
        self.state.forced_post[C1] = [(500, {"code": 0}, {})] * 3
        ack = self.deliver(signed_instruction(key="auto-srv"), T0)
        self.assertEqual(ack.detail, "http_500")
        # 指示TTL既定120秒・Retry-After60秒で429 dead letter化。
        self.state.forced_post[C1] = [
            (429, {"retry_after": 60.0}, {})]
        ack = self.deliver(
            signed_instruction(key="auto-rl-1", expires_at=T0 + 120),
            T0)
        self.assertEqual(ack.status, "dead_letter")
        self.assertEqual(ack.detail, "rate_limited")
        posts_before = self.state.post_count(C1)
        # ゲート解除前は自動再送もリクエストもしない。
        result, results = self.auto_cycle(ops, T0 + 30)
        self.assertEqual(result["gate"], "rate_limited")
        self.assertEqual(result["succeeded"], 0)
        self.assertEqual(results, [])
        self.assertEqual(self.state.post_count(C1), posts_before)
        # 認証失敗中も自動再送しない（理由をunauthorizedへ
        # 書き換えて再送回数を消費させない）。
        blocked = ops.auto_resend_rate_limited(
            T0 + 61, rate_limited_until=self.gate.rate_limited_until,
            auth_failed=True)
        self.assertEqual(blocked["gate"], "auth_failed")
        self.assertEqual(blocked["succeeded"], 0)
        # 解除後かつTTL内: 同じ冪等キーで自動再送され配送成立。
        result, results = self.auto_cycle(ops, T0 + 61)
        self.assertEqual(result["succeeded"], 1, result)
        self.assertEqual([a.status for a in results], ["delivered"])
        self.assertEqual(results[0].idempotency_key, "auto-rl-1")
        self.assertEqual(self.state.post_count(C1), posts_before + 1)
        self.assertEqual(self.state.posts[-1][1]["nonce"], "auto-rl-1")
        # 5xx分は滞留のまま（運用者整理のみ）。
        self.assertEqual(
            [i.idempotency_key for i in self.egress.dead_letters()],
            ["auto-srv"])
        # 監査へ自動再送である旨と理由コードが残り、連鎖も正しい。
        audit = ops.audit_log()
        self.assertEqual(len(audit), 1)
        self.assertEqual(audit[0]["action"], "auto_resend")
        self.assertEqual(audit[0]["operator"], "auto:rate-limit")
        self.assertEqual(audit[0]["reason_code"],
                         "rate_limit_cleared")
        self.assertEqual(audit[0]["target_count"], 1)
        self.assertTrue(ops.verify_audit(T0 + 61)["ok"])
        self.assertEqual(ops.auto_resend_status()["total"], 1)
        # 運用者は自動再送の理由コードを名乗れない。
        with self.assertRaises(ValueError):
            ops.resend("egress", "auto-srv", operator="op-a",
                       reason_code="rate_limit_cleared", now=T0 + 62)

    def test_ttl_expired_never_auto_resends_discard_cleanup(self):
        ops = self.make_ops()
        # Retry-After180秒 > 指示TTL120秒: 解除時点で期限切れ。
        self.state.forced_post[C1] = [
            (429, {"retry_after": 180.0}, {})]
        ack = self.deliver(
            signed_instruction(key="auto-exp", expires_at=T0 + 120),
            T0)
        self.assertEqual(ack.detail, "rate_limited")
        result, results = self.auto_cycle(ops, T0 + 181)
        self.assertEqual(result["succeeded"], 0)
        self.assertEqual(result["expired_skipped"], 1)
        self.assertEqual(results, [])
        self.assertEqual(self.state.post_count(C1), 1)
        # 自動破棄もせず、運用者の破棄整理へ残る。
        self.assertEqual(len(self.egress.dead_letters()), 1)
        self.assertEqual(ops.audit_log(), [])
        discarded = ops.discard(
            "egress", "auto-exp", operator="op-a",
            reason_code="stale_expired", now=T0 + 182)
        self.assertTrue(discarded["ok"], discarded)
        self.assertEqual(self.egress.dead_letters(), [])

    def test_auto_resend_limit_and_min_interval_stop(self):
        ops = self.make_ops()
        # 上限判定のためTTLは長く取る（既定TTLでは間隔60秒の
        # 制約で上限前に期限が来る）。毎回429で再び滞留する。
        self.state.forced_post[C1] = [
            (429, {"retry_after": 10.0}, {})] * 4
        ack = self.deliver(signed_instruction(key="auto-lim"), T0)
        self.assertEqual(ack.detail, "rate_limited")
        # 1回目: 解除後（T0+11）に自動再送→再び429。
        result, results = self.auto_cycle(ops, T0 + 11)
        self.assertEqual(result["succeeded"], 1)
        self.assertEqual([a.detail for a in results],
                         ["rate_limited"])
        # 最小間隔60秒未満はゲート解除後でも自動再送しない。
        result, results = self.auto_cycle(ops, T0 + 30)
        self.assertEqual(result["succeeded"], 0)
        self.assertEqual(result["refused"][0]["code"],
                         "requeue_too_soon")
        self.assertEqual(results, [])
        # 2・3回目は間隔を空けて自動再送され、毎回429で戻る。
        for at in (T0 + 71, T0 + 131):
            result, results = self.auto_cycle(ops, at)
            self.assertEqual(result["succeeded"], 1, (at, result))
            self.assertEqual([a.detail for a in results],
                             ["rate_limited"])
        # 上限3回到達後は自動再送を止め、リクエストもしない。
        posts_before = self.state.post_count(C1)
        result, results = self.auto_cycle(ops, T0 + 191)
        self.assertEqual(result["succeeded"], 0)
        self.assertEqual(result["refused"][0]["code"],
                         "requeue_limit")
        self.assertEqual(results, [])
        self.assertEqual(self.state.post_count(C1), posts_before)
        self.assertEqual(len(self.egress.dead_letters()), 1)
        # 監査は実際に再送した3回分だけ（拒否周期で膨らまない）。
        self.assertEqual(
            [row["action"] for row in ops.audit_log()],
            ["auto_resend"] * 3)
        self.assertEqual(ops.auto_resend_status()["total"], 3)
        self.assertTrue(ops.verify_audit(T0 + 191)["ok"])


class TestRestEgressAuthAndPermission(RestEgressTestCase):
    def test_401_stops_all_without_retry(self):
        self.state.forced_post[C1] = [(401, {"code": 0}, {})]
        ack = self.deliver(signed_instruction(key="auth-1"), T0)
        self.assertEqual(ack.status, "dead_letter")
        self.assertEqual(ack.detail, "unauthorized")
        self.assertEqual(ack.attempts, 1)
        status = self.rest_egress.status(T0)
        self.assertTrue(status["auth_failed"])
        self.assertEqual(status["auth_failed_reason"], "unauthorized")
        # 以後は送信も取り込みもリクエストしない（再起動が再開条件）。
        ack = self.deliver(signed_instruction(key="auth-2"), T0 + 10)
        self.assertEqual(ack.detail, "unauthorized")
        self.assertEqual(self.state.post_count(C1), 1)
        ingestor = self.make_ingestor(gate=self.gate)
        before = self.state.request_count()
        summary = ingestor.poll_once(T0 + 10)
        self.assertEqual(summary["status"], "auth_failed")
        self.assertEqual(self.state.request_count(), before)

    def test_403_permission_missing_visible_other_channel_continues(self):
        self.state.forced_post[C1] = [(403, {"code": 50013}, {})]
        ack = self.deliver(signed_instruction(key="perm-1"), T0)
        self.assertEqual(ack.status, "dead_letter")
        self.assertEqual(ack.detail, "missing_permissions")
        self.assertEqual(ack.attempts, 1)
        status = self.rest_egress.status(T0)
        self.assertEqual(status["permission_missing_channels"], [C1])
        self.assertFalse(status["auth_failed"])
        # 他チャンネルは続ける。
        ack = self.deliver(
            signed_instruction(key="perm-2", channel_id=C2), T0 + 1)
        self.assertTrue(ack.ok)
        # 権限回復後の次指示で1回再判定され、状態も解消する。
        ack = self.deliver(signed_instruction(key="perm-3"), T0 + 2)
        self.assertTrue(ack.ok)
        self.assertEqual(
            self.rest_egress.status(T0 + 2)[
                "permission_missing_channels"], [])

    def test_5xx_retries_to_limit_then_dead_letter_ops_resend(self):
        self.state.forced_post[C1] = [(500, {"code": 0}, {})] * 3
        ack = self.deliver(signed_instruction(key="srv-1"), T0)
        self.assertEqual(ack.status, "dead_letter")
        self.assertEqual(ack.detail, "http_500")
        self.assertEqual(ack.attempts, 3)
        self.assertEqual(self.state.post_count(C1), 3)
        records = self.egress.dead_letter_records(T0)
        self.assertEqual(records[0]["reason_code"], "http_500")
        # dead letter整理経路（運用者再送→retry_pending）で回復する。
        outbox = AckOutbox(self.db_path, max_attempts=1)
        store = DeadLetterStore(self.db_path)
        try:
            ops = DeadLetterOps(self.egress, outbox, store)
            result = ops.resend(
                "egress", "srv-1", operator="op-a",
                reason_code="gateway_recovered", now=T0 + 60)
            self.assertTrue(result["ok"], result)
            self.clock[0] = T0 + 60
            results = self.egress.retry_pending(T0 + 60)
            self.assertEqual([a.status for a in results],
                             ["delivered"])
            self.assertEqual(self.state.post_count(C1), 4)
            self.assertEqual(self.egress.dead_letters(), [])
        finally:
            outbox.close()
            store.close()


class TestRestPollingEgressRoundTrip(RestEgressTestCase):
    def test_polling_ingress_to_rest_egress_one_round(self):
        candidates = []
        extractor = CandidateExtractor({C1}, self_author_id=BOT_ID)
        ingestor = self.make_ingestor(gate=self.gate, sink=lambda e: (
            candidates.extend(extractor.extract(e))))
        summary = ingestor.poll_once(T0)
        self.assertEqual(summary["emitted"], 0)
        self.state.add(make_message(
            2, C1, text="mention hello", created_at=T0 + 10,
            mentions=(BOT_ID,)))
        summary = ingestor.poll_once(T0 + 30)
        self.assertEqual(summary["emitted"], 1)
        self.assertEqual(len(candidates), 1)
        # 候補への返信をguard→単一egress→REST送信で返す。
        ack = self.deliver(
            signed_instruction(key="round-1", action="reply",
                               reply_to=candidates[0].event_id),
            T0 + 30)
        self.assertTrue(ack.ok)
        self.assertEqual(self.state.post_count(C1), 1)
        # 自分の投稿が履歴へ現れても候補化されない（往復1周）。
        summary = ingestor.poll_once(T0 + 60)
        self.assertEqual(summary["emitted"], 1)
        self.assertEqual(len(candidates), 1)


class TestRestEgressClientBoundary(unittest.TestCase):
    def test_fixed_host_post_and_dm_and_numeric_validation(self):
        captured = []

        class FakeResponse:
            status = 201
            headers = {}

            def read(self):
                return b'{"id": "123456789012345678"}'

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        def opener(request, timeout=None):
            captured.append({
                "url": request.full_url,
                "auth": request.get_header("Authorization"),
                "method": request.get_method(),
                "body": json.loads(request.data.decode("utf-8")),
            })
            return FakeResponse()

        client = DiscordRestClient(
            token_env="TEST_DISCORD_TOKEN",
            environ={"TEST_DISCORD_TOKEN": "test-only-dummy-token"},
            opener=opener)
        response = client.post_channel_message(
            C1, {"content": "synthetic", "nonce": "k1"})
        self.assertEqual(response.status, 201)
        self.assertEqual(
            captured[0]["url"],
            f"https://discord.com/api/v10/channels/{C1}/messages")
        self.assertEqual(captured[0]["method"], "POST")
        self.assertEqual(captured[0]["auth"],
                         "Bot test-only-dummy-token")
        self.assertEqual(captured[0]["body"],
                         {"content": "synthetic", "nonce": "k1"})
        client.create_dm_channel(USER_ID)
        self.assertEqual(
            captured[1]["url"],
            "https://discord.com/api/v10/users/@me/channels")
        self.assertEqual(captured[1]["body"],
                         {"recipient_id": USER_ID})
        # 数値でないID・本文なしではリクエスト自体を行わない。
        captured.clear()
        with self.assertRaises(ValueError):
            client.post_channel_message(
                "../users/@me", {"content": "x"})
        with self.assertRaises(ValueError):
            client.create_dm_channel("not-a-user")
        with self.assertRaises(ValueError):
            client.post_channel_message(C1, {"nonce": "k1"})
        self.assertEqual(captured, [])


class TestRestEgressRunServiceWiring(unittest.TestCase):
    def test_mock_mode_never_injects_rest_egress(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = make_service_config(
                tmp, rest_polling={"enabled": True,
                                   "channels": [C1],
                                   "interval_seconds": 30})
            status = check_service("edge", config, environ=ENV)
            self.assertTrue(status["rest_polling_enabled"])
            self.assertFalse(status["rest_egress_enabled"])
            self.assertEqual(status["rest_egress_disabled_reason"],
                             "egress_mode_mock")
            self.assertEqual(status["rest_egress_transport"],
                             "mock_sink")
            transport = FakeRestTransport()
            service = build_edge_service(
                config, environ=ENV, log=lambda payload: None,
                rest_transport=transport)
            try:
                self.assertIsNone(service.rest_egress)
                egress_status = service.rest_polling_status()["egress"]
                self.assertFalse(egress_status["enabled"])
                self.assertEqual(egress_status["disabled_reason"],
                                 "egress_mode_mock")
                # 単一egressの送信先はモックsinkのままで、RESTへ
                # 投稿しない（影武者・合成確認の構造保証）。
                ack = service.egress.deliver(
                    signed_instruction(
                        key="mock-1",
                        expires_at=2_000_000_000.0),
                    1_900_000_000.0)
                self.assertTrue(ack.ok)
                self.assertEqual(transport.posts, [])
            finally:
                service.stop()

    def test_mention_policy_default_suppressed_in_check(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = make_service_config(tmp)
            status = check_service("edge", config, environ=ENV)
            self.assertFalse(status["egress_mention_everyone"])
            self.assertFalse(status["egress_mention_roles"])
            self.assertFalse(status["egress_mention_users"])
            self.assertFalse(status["egress_mention_replied_user"])
            self.assertEqual(status["egress_mention_parse"], [])

    def test_mention_policy_config_reaches_rest_payload(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = make_service_config(
                tmp, egress={"mode": "discord",
                             "mention_users": True,
                             "mention_replied_user": True},
                rest_polling={"enabled": True, "channels": [C1],
                              "interval_seconds": 30})
            status = check_service("edge", config, environ=ENV)
            self.assertEqual(status["egress_mention_parse"], ["users"])
            self.assertTrue(status["egress_mention_replied_user"])
            self.assertFalse(status["egress_mention_everyone"])
            transport = FakeRestTransport()
            with mock.patch("tools.run_service.HAS_DISCORD", True):
                service = build_edge_service(
                    config, environ=ENV, log=lambda payload: None,
                    rest_transport=transport)
            try:
                policy = service.status()["mention_policy"]
                self.assertEqual(policy["parse"], ["users"])
                self.assertTrue(policy["replied_user"])
                self.assertFalse(policy["everyone"])
                self.assertEqual(policy["transport"], "rest")
                ack = service.egress.deliver(
                    signed_instruction(
                        key="mention-wiring-1",
                        text="@everyone <@555000111222333444>",
                        action="reply",
                        reply_to="555000111222333444",
                        expires_at=2_000_000_000.0),
                    1_900_000_000.0)
                self.assertTrue(ack.ok)
                payload = transport.posts[0][1]
                self.assertEqual(
                    payload["content"],
                    "@everyone <@555000111222333444>")
                self.assertEqual(payload["allowed_mentions"],
                                 {"parse": ["users"],
                                  "replied_user": True})
            finally:
                service.stop()

    def test_mention_policy_gateway_wiring_status(self):
        # polling無効（Gateway経路）でも同じ方針が組み立てへ届く。
        with tempfile.TemporaryDirectory() as tmp:
            config = make_service_config(
                tmp, egress={"mode": "discord",
                             "mention_roles": True})
            transport = FakeRestTransport()
            with mock.patch("tools.run_service.HAS_DISCORD", True):
                service = build_edge_service(
                    config, environ=ENV, log=lambda payload: None,
                    rest_transport=transport)
            try:
                self.assertIsNone(service.rest_egress)
                policy = service.status()["mention_policy"]
                self.assertEqual(policy["parse"], ["roles"])
                self.assertFalse(policy["everyone"])
                self.assertFalse(policy["replied_user"])
                self.assertEqual(policy["transport"], "gateway")
                self.assertEqual(service.mention_policy.payload(),
                                 {"parse": ["roles"],
                                  "replied_user": False})
            finally:
                service.stop()

    def test_mention_policy_rejects_non_boolean(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = make_service_config(
                tmp, egress={"mode": "mock",
                             "mention_everyone": "yes"})
            with self.assertRaises(Exception) as caught:
                check_service("edge", config, environ=ENV)
            self.assertIn("mention_everyone", str(caught.exception))

    def _auto_resend_service(self, tmp, transport, *, auto):
        config = make_service_config(
            tmp, egress={"mode": "discord"},
            rest_polling={
                "enabled": True, "channels": [C1],
                "interval_seconds": 30,
                "auto_resend_rate_limited_dead_letter": auto})
        check = check_service("edge", config, environ=ENV)
        with mock.patch("tools.run_service.HAS_DISCORD", True):
            service = build_edge_service(
                config, environ=ENV, log=lambda payload: None,
                rest_transport=transport)
        # REST送信transportの時計を合成時刻へ揃える（実時刻の
        # ゲート解除待ちでテストを眠らせない）。
        clock = [time.time()]
        if service.rest_egress is not None:
            service.rest_egress._now_fn = lambda: clock[0]
        return check, service, clock

    def test_auto_resend_default_disabled_operator_only(self):
        # 既定無効: 解除後・TTL内でもPendingWorker周期は自動
        # 再送せず、従来どおり運用者整理だけが再送経路になる。
        with tempfile.TemporaryDirectory() as tmp:
            transport = FakeRestTransport()
            transport.forced_posts = [
                RestResponse(429, {"retry_after": 30.0})]
            check, service, clock = self._auto_resend_service(
                tmp, transport, auto=False)
            try:
                self.assertFalse(check[
                    "rest_egress_auto_resend_rate_limited_dead_letter"])
                self.assertFalse(check[
                    "rest_egress_auto_resend_rate_limited_"
                    "dead_letter_requested"])
                polling = service.status()["rest_polling"]
                self.assertFalse(polling[
                    "auto_resend_rate_limited_dead_letter"])
                now = clock[0]
                ack = service.egress.deliver(
                    signed_instruction(key="auto-off-1",
                                       expires_at=now + 3600), now)
                self.assertEqual(ack.detail, "rate_limited")
                clock[0] = now + 31
                summary = service.pending_worker.run_once(now + 31)
                self.assertIsNone(
                    summary["dead_letter_auto_resend"])
                self.assertEqual(len(transport.posts), 1)
                self.assertEqual(
                    len(service.egress.dead_letters()), 1)
                # 運用者整理では従来どおり再送できる。
                result = service.dead_letter_ops.resend(
                    "egress", "auto-off-1", operator="op-a",
                    reason_code="gateway_recovered", now=now + 31)
                self.assertTrue(result["ok"], result)
                summary = service.pending_worker.run_once(now + 31)
                self.assertEqual(summary["egress_statuses"],
                                 ["delivered"])
                self.assertEqual(len(transport.posts), 2)
                self.assertEqual(
                    service.dead_letter_ops.auto_resend_status()
                    ["total"], 0)
            finally:
                service.stop()

    def test_auto_resend_enabled_wiring_pending_cycle(self):
        # 有効化時: ゲート解除前の周期は送らず、解除後かつTTL内
        # の周期で自動再送され、check/status/監査へ露出する。
        with tempfile.TemporaryDirectory() as tmp:
            transport = FakeRestTransport()
            transport.forced_posts = [
                RestResponse(429, {"retry_after": 30.0})]
            check, service, clock = self._auto_resend_service(
                tmp, transport, auto=True)
            try:
                self.assertTrue(check[
                    "rest_egress_auto_resend_rate_limited_dead_letter"])
                self.assertTrue(check[
                    "rest_egress_auto_resend_rate_limited_"
                    "dead_letter_requested"])
                self.assertTrue(check["rest_polling_provisional"])
                now = clock[0]
                ack = service.egress.deliver(
                    signed_instruction(key="auto-on-1",
                                       expires_at=now + 120), now)
                self.assertEqual(ack.status, "dead_letter")
                self.assertEqual(ack.detail, "rate_limited")
                clock[0] = now + 10
                summary = service.pending_worker.run_once(now + 10)
                self.assertEqual(
                    summary["dead_letter_auto_resend"]["gate"],
                    "rate_limited")
                self.assertEqual(len(transport.posts), 1)
                clock[0] = now + 31
                summary = service.pending_worker.run_once(now + 31)
                self.assertEqual(
                    summary["dead_letter_auto_resend"]["succeeded"],
                    1)
                self.assertEqual(summary["egress_statuses"],
                                 ["delivered"])
                self.assertEqual(len(transport.posts), 2)
                self.assertEqual(service.egress.dead_letters(), [])
                polling = service.status()["rest_polling"]
                self.assertTrue(polling[
                    "auto_resend_rate_limited_dead_letter"])
                self.assertEqual(polling["auto_resend"]["total"], 1)
                audit = service.dead_letter_ops.audit_log()
                self.assertEqual(audit[-1]["action"], "auto_resend")
                self.assertEqual(audit[-1]["reason_code"],
                                 "rate_limit_cleared")
            finally:
                service.stop()

    def test_auto_resend_requested_but_mock_mode_ineffective(self):
        # 要求があってもREST送信無効（mock）では実効にならない。
        with tempfile.TemporaryDirectory() as tmp:
            config = make_service_config(
                tmp, rest_polling={
                    "enabled": True, "channels": [C1],
                    "auto_resend_rate_limited_dead_letter": True})
            check = check_service("edge", config, environ=ENV)
            self.assertTrue(check[
                "rest_egress_auto_resend_rate_limited_"
                "dead_letter_requested"])
            self.assertFalse(check[
                "rest_egress_auto_resend_rate_limited_dead_letter"])

    def test_auto_resend_rejects_non_boolean(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = make_service_config(
                tmp, rest_polling={
                    "enabled": True, "channels": [C1],
                    "auto_resend_rate_limited_dead_letter": "yes"})
            with self.assertRaises(Exception) as caught:
                check_service("edge", config, environ=ENV)
            self.assertIn("auto_resend_rate_limited_dead_letter",
                          str(caught.exception))

    def test_default_disabled_keeps_gateway_transport(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = make_service_config(
                tmp, egress={"mode": "discord"})
            status = check_service("edge", config, environ=ENV)
            self.assertFalse(status["rest_egress_enabled"])
            self.assertEqual(status["rest_egress_disabled_reason"],
                             "config_disabled")
            self.assertEqual(status["rest_egress_transport"],
                             "gateway")

    def test_discord_mode_polling_enabled_switches_sender_to_rest(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = make_service_config(
                tmp, egress={"mode": "discord"},
                rest_polling={"enabled": True, "channels": [C1],
                              "interval_seconds": 30})
            status = check_service("edge", config, environ=ENV)
            self.assertTrue(status["rest_egress_enabled"])
            self.assertEqual(status["rest_egress_transport"], "rest")
            transport = FakeRestTransport()
            # discord.py未導入環境でも組み立て配線だけを検証する
            # （startはしない。実接続・実トークン使用なし）。
            with mock.patch("tools.run_service.HAS_DISCORD", True):
                service = build_edge_service(
                    config, environ=ENV, log=lambda payload: None,
                    rest_transport=transport)
            try:
                self.assertIsNotNone(service.rest_egress)
                self.assertIsNotNone(service.rest_poller)
                ack = service.egress.deliver(
                    signed_instruction(
                        key="wiring-1",
                        expires_at=2_000_000_000.0),
                    1_900_000_000.0)
                self.assertTrue(ack.ok)
                self.assertEqual(len(transport.posts), 1)
                self.assertEqual(transport.posts[0][0], C1)
                egress_status = service.rest_polling_status()["egress"]
                self.assertTrue(egress_status["enabled"])
                self.assertEqual(egress_status["sent_total"], 1)
                metrics = service._rest_egress_metrics()
                self.assertTrue(metrics["rest_egress_enabled"])
                self.assertEqual(metrics["rest_egress_sent_total"], 1)
                # 送信403は取得が成功していても既存
                # permission_missing escalationで報告される。
                service._rest_polling_tick(T0)
                transport.forced_posts.append(
                    RestResponse(403, {"code": 50013}))
                ack = service.egress.deliver(
                    signed_instruction(
                        key="wiring-403",
                        expires_at=2_000_000_000.0),
                    1_900_000_000.0)
                self.assertEqual(ack.status, "dead_letter")
                self.assertEqual(ack.detail, "missing_permissions")
                service._rest_polling_tick(T0 + 30)
                conn = sqlite3.connect(
                    str(Path(tmp) / "edge.db"))
                try:
                    rows = conn.execute(
                        "SELECT metadata_json FROM ack_outbox"
                        " WHERE status = 'edge_escalation'"
                        " ORDER BY rowid").fetchall()
                finally:
                    conn.close()
                kinds = [(json.loads(r[0])["kind"],
                           json.loads(r[0])["state"]) for r in rows]
                self.assertIn(
                    ("permission_missing", "active"), kinds)
            finally:
                service.stop()


if __name__ == "__main__":
    unittest.main()
