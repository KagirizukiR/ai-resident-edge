"""障害注入合成1周（レーンC第286波）。

Discord切断・再接続／heartbeat欠落／Core停止／429／権限不足403／
dead letterを、既存経路（GatewayHealth・DiscordLiveTransport・
RestPollingIngestor＋RestEgressTransport共有RestSessionGate・
IntegrationAdapter pending・単一Egress dead letter整理・
HeartbeatSender・AckOutbox）へ合成注入し、自動停止・backoff・
復旧・二重投稿0を1つの時系列で実測する。

実Discord接続・トークン・Groq実呼出は使わない。transportは
スクリプト可能な合成REST、Coreは切替可能な合成mock、時刻は
全て呼び出し側が進める（実sleepなし）。
"""
import asyncio
import hashlib
import tempfile
import unittest
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

from edge.candidate import CandidateExtractor
from edge.consent import ConsentStore
from edge.contracts import Instruction
from edge.discord_adapter import (DiscordSendRequest,
                                  DiscordTransportError, make_sender,
                                  normalize_gateway_event)
from edge.discord_live import DiscordLiveTransport, GatewayHealth
from edge.egress import Egress
from edge.guard import Guard
from edge.memory import MemoryStore
from edge.observe import HeartbeatSender
from edge.rest_polling import (RestEgressTransport, RestPollingConfig,
                               RestPollingIngestor, RestResponse,
                               RestSessionGate, snowflake_at)
from integration.adapter import IntegrationAdapter
from integration.worker import AckOutbox
from shared.signing import derive_public_key, sign_payload
from shared.wire import Action, WireInstruction

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
T0 = 1_800_000_000.0
BOT_ID = "999999999999999999"
USER_ID = "123456789012345678"
C1 = "111111111111111111"
C2 = "222222222222222222"
TENANT = "tenant-synthetic"


def signed_instruction(key, channel_id, now, *, ttl=3600.0):
    unsigned = Instruction(
        instruction_id=key, idempotency_key=key, action="post",
        channel_id=channel_id, text=f"合成応答:{key}",
        expires_at=now + ttl, tenant_id=TENANT, core_action="speak")
    return replace(unsigned, signature=sign_payload(
        unsigned.payload(), PRIVATE_KEY))


def rest_message(seq, channel_id, created_at):
    return {
        "id": str(int(snowflake_at(created_at)) + seq),
        "channel_id": channel_id,
        "author": {"id": USER_ID, "bot": False},
        "content": "合成メンションです",
        "timestamp": datetime.fromtimestamp(
            created_at, tz=timezone.utc).isoformat(),
        "mentions": [{"id": BOT_ID}],
    }


class ScriptedRestTransport:
    """合成REST。GET/POSTの強制応答キューと実リクエスト記録を持つ。"""

    def __init__(self):
        self.messages = {}
        self.forced_get = {}
        self.forced_post = {}
        self.get_requests = []
        self.post_attempts = []
        self.posts = []
        self._post_seq = 5000

    def get_current_user(self):
        return RestResponse(200, {"id": BOT_ID})

    def get_channel_messages(self, channel_id, *, after_id, limit):
        self.get_requests.append((channel_id, after_id))
        queue = self.forced_get.get(channel_id)
        if queue:
            return queue.pop(0)
        page = [m for m in self.messages.get(channel_id, [])
                if int(m["id"]) > int(after_id or 0)]
        return RestResponse(200, page[:limit])

    def post_channel_message(self, channel_id, payload):
        self.post_attempts.append((channel_id, dict(payload)))
        queue = self.forced_post.get(channel_id)
        if queue:
            return queue.pop(0)
        self._post_seq += 1
        self.posts.append((channel_id, dict(payload)))
        return RestResponse(201, {"id": str(self._post_seq)})

    def create_dm_channel(self, user_id):
        return RestResponse(201, {"id": "333333333333333333"})

    def post_count(self, channel_id=None):
        if channel_id is None:
            return len(self.posts)
        return sum(1 for cid, _ in self.posts if cid == channel_id)

    def attempt_count(self, channel_id=None):
        if channel_id is None:
            return len(self.post_attempts)
        return sum(1 for cid, _ in self.post_attempts
                   if cid == channel_id)

    def get_count(self, channel_id=None):
        if channel_id is None:
            return len(self.get_requests)
        return sum(1 for cid, _ in self.get_requests
                   if cid == channel_id)


class SwitchableCore:
    """Core停止/復旧を切り替えられる合成Core（署名付き指示）。"""

    def __init__(self):
        self.down = False
        self.calls = []

    def handle_decide(self, *, request_id, destination, now=None,
                      reply_to=None, delivery_action="post", **_kw):
        self.calls.append(request_id)
        if self.down:
            raise ConnectionError("core stopped (synthetic)")
        at = T0 if now is None else now
        unsigned = WireInstruction(
            tenant_id=TENANT, request_id=request_id,
            action=Action.SPEAK, destination=destination,
            text=f"合成応答:{request_id}", expires_at=at + 3600,
            signature="", model="mock", estimated_yen=0.0,
            instruction_id=request_id, idempotency_key=request_id,
            delivery_action=delivery_action, reply_to=reply_to,
            decision_reason="addressed")
        return replace(unsigned, signature=sign_payload(
            unsigned.payload(), PRIVATE_KEY))


class FaultRound286(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        db = str(Path(self._tmp.name) / "edge.db")
        self.clock = [T0]
        self.transport = ScriptedRestTransport()
        self.gate = RestSessionGate(db)
        self.addCleanup(self.gate.close)
        self.rest_egress = RestEgressTransport(
            self.transport, gate=self.gate,
            now_fn=lambda: self.clock[0])
        self.egress = Egress(
            PUBLIC_KEY, sender=make_sender(self.rest_egress),
            db_path=db, backoff_base_seconds=30.0)
        self.addCleanup(self.egress.close)
        self.core = SwitchableCore()
        self.acks = []
        self.adapter = IntegrationAdapter(
            extractor=CandidateExtractor({C1, C2},
                                         self_author_id=BOT_ID),
            memory=MemoryStore(), consent=ConsentStore(),
            guard=Guard({C1, C2}, max_posts_per_hour=100,
                        max_consecutive=100),
            egress=self.egress, core=self.core,
            verify_public_key=PUBLIC_KEY, tenant_id=TENANT,
            token="synthetic", self_author_id=BOT_ID,
            ack_sink=lambda *a: self.acks.append(a),
            pending_backoff_base_seconds=30.0)
        self.sink_results = []
        self.poller = RestPollingIngestor(
            RestPollingConfig(
                channel_ids=(C1, C2), interval_seconds=30.0,
                detection_delay_limit_seconds=600.0,
                permission_recheck_seconds=300.0,
                self_author_id=BOT_ID,
                error_backoff_base_seconds=30.0,
                error_backoff_max_seconds=600.0,
                error_backoff_jitter_ratio=0.0),
            transport=self.transport,
            sink=lambda event: self.sink_results.append(
                self.adapter.process_event(event, self.clock[0])),
            db_path=db, gate=self.gate,
            now_fn=lambda: self.clock[0],
            jitter_fn=lambda: 0.5)
        self.addCleanup(self.poller.close)

    def mention_event(self, event_id, channel_id, now):
        return normalize_gateway_event(
            {"id": event_id, "channel_id": channel_id,
             "author": {"id": USER_ID, "bot": False},
             "content": "合成メンションです",
             "timestamp_epoch": now,
             "mentions": [{"id": BOT_ID}]},
            self_author_id=BOT_ID)

    def test_fault_injection_round(self):
        t = self.clock

        # --- (1) Discord切断・heartbeat欠落・再接続 -------------
        health = GatewayHealth(stale_after_seconds=90.0)
        health.record_ready(t[0])
        health.record_heartbeat(t[0] + 30, latency_seconds=0.05)
        self.assertTrue(health.status(t[0] + 60)["connected"])
        health.record_disconnect()
        status = health.status(t[0] + 60)
        self.assertFalse(status["connected"])
        self.assertEqual(status["disconnects"], 1)
        # heartbeatが途絶えればstaleとして可視化される。
        self.assertTrue(health.status(t[0] + 121)["stale"])
        # 切断中transportは送信せず失敗を返す（投稿0）。
        live = DiscordLiveTransport(lambda: None, lambda: None)
        with self.assertRaises(DiscordTransportError) as ctx:
            live.send_message(DiscordSendRequest(
                channel_id=C1, content="切断中"))
        self.assertEqual(ctx.exception.reason_code,
                         "discord_disconnected")
        # 再接続でconnectedへ戻る。
        health.record_ready(t[0] + 150)
        self.assertTrue(health.status(t[0] + 150)["connected"])
        self.assertFalse(health.status(t[0] + 150)["stale"])

        # --- (2) Core停止: pending退避・backoff・復旧・二重0 ----
        t[0] = T0 + 200
        self.core.down = True
        msg1 = rest_message(1, C1, t[0])
        self.transport.messages[C1] = [msg1]
        summary = self.poller.poll_once(t[0])
        self.assertEqual(summary["emitted"], 1)
        self.assertEqual(self.sink_results[-1].status,
                         "core_unavailable")
        self.assertEqual(self.adapter.pending_count, 1)
        self.assertEqual(self.transport.post_count(), 0)
        calls = len(self.core.calls)
        # backoff期限前はCoreを叩かない。
        self.assertEqual(self.adapter.retry_pending(t[0] + 29), [])
        self.assertEqual(len(self.core.calls), calls)
        # Core復旧後、期限到達で1回だけ配送される。
        self.core.down = False
        t[0] += 31
        results = self.adapter.retry_pending(t[0])
        self.assertEqual([r.status for r in results], ["delivered"])
        self.assertEqual(self.adapter.pending_count, 0)
        self.assertEqual(self.transport.post_count(C1), 1)
        # 同じイベント再配送・同じ指示再提示でも二重投稿0。
        again = self.adapter.process_event(
            self.mention_event(msg1["id"], C1, t[0]), t[0])
        self.assertEqual(again.status, "ignored")
        dup = self.egress.deliver(
            signed_instruction(msg1["id"], C1, t[0]), t[0])
        self.assertEqual(dup.status, "duplicate")
        self.assertEqual(self.transport.post_count(C1), 1)

        # --- (3) 429: 即全停止・共有ゲート・dead letter・復旧 ---
        t[0] += 60
        self.transport.forced_post[C1] = [RestResponse(
            429, {"retry_after": 120.0})]
        ev2 = self.mention_event("ev-429", C1, t[0])
        result = self.adapter.process_event(ev2, t[0])
        self.assertEqual(result.ack.status, "dead_letter")
        self.assertEqual(result.ack.detail, "rate_limited")
        # 即時再試行でrate limitを叩き続けない（試行1回）。
        self.assertEqual(result.ack.attempts, 1)
        attempts = self.transport.attempt_count()
        gets = self.transport.get_count()
        # 停止中は取り込みも送信もリクエスト自体を行わない。
        summary = self.poller.poll_once(t[0] + 30)
        self.assertEqual(summary["status"], "rate_limited")
        self.assertEqual(self.transport.get_count(), gets)
        blocked = self.egress.deliver(
            signed_instruction("ev-429-blocked", C2, t[0] + 30),
            t[0] + 30)
        self.assertEqual(blocked.status, "dead_letter")
        self.assertEqual(blocked.detail, "rate_limited")
        self.assertEqual(self.transport.attempt_count(), attempts)
        # Retry-After経過後、dead letter整理で1回だけ再送成立。
        t[0] += 121
        self.assertEqual(
            self.egress.requeue_dead_letter("ev-429", t[0]),
            {"ok": True, "code": "requeued"})
        acks = self.egress.retry_pending(t[0])
        self.assertEqual([a.status for a in acks], ["delivered"])
        self.assertEqual(self.transport.post_count(C1), 2)
        # 整理の再実行・指示再提示でも二重投稿0。
        self.assertEqual(
            self.egress.requeue_dead_letter("ev-429", t[0])["code"],
            "not_dead_letter")
        self.assertEqual(self.egress.deliver(
            signed_instruction("ev-429", C1, t[0]), t[0]).status,
            "duplicate")
        self.assertEqual(self.transport.post_count(C1), 2)

        # --- (4) 権限不足403: チャンネル単位停止・他は継続 -----
        t[0] += 60
        self.transport.forced_get[C2] = [RestResponse(
            403, {"code": 50001})]
        summary = self.poller.poll_once(t[0])
        self.assertEqual(summary["permission_missing_channels"], [C2])
        status = self.poller.status(t[0])
        c2 = next(c for c in status["channels"]
                  if c["channel_id"] == C2)
        self.assertEqual(c2["status"], "permission_missing")
        self.assertEqual(c2["next_allowed_at"], t[0] + 300)
        gets_c2 = self.transport.get_count(C2)
        # 再確認時刻前はC2を叩かず、C1は通常どおり取得する。
        self.poller.poll_once(t[0] + 60)
        self.assertEqual(self.transport.get_count(C2), gets_c2)
        # 送信403もdead letter化し、他チャンネルは止めない。
        t[0] += 60
        self.transport.forced_post[C2] = [RestResponse(
            403, {"code": 50013})]
        result = self.adapter.process_event(
            self.mention_event("ev-403", C2, t[0]), t[0])
        self.assertEqual(result.ack.status, "dead_letter")
        self.assertEqual(result.ack.detail, "missing_permissions")
        self.assertEqual(result.ack.attempts, 1)
        self.assertEqual(
            self.rest_egress.status(t[0])
            ["permission_missing_channels"], [C2])
        ok = self.adapter.process_event(
            self.mention_event("ev-ok-c1", C1, t[0]), t[0])
        self.assertEqual(ok.status, "delivered")
        # 権限回復（再確認時刻経過＋取得成功）でpollingも戻る。
        t[0] += 301
        summary = self.poller.poll_once(t[0])
        self.assertEqual(summary["permission_missing_channels"], [])
        self.assertEqual(
            self.egress.requeue_dead_letter("ev-403", t[0])["code"],
            "requeued")
        acks = self.egress.retry_pending(t[0])
        self.assertEqual([a.status for a in acks], ["delivered"])
        self.assertEqual(self.transport.post_count(C2), 1)
        self.assertEqual(self.egress.deliver(
            signed_instruction("ev-403", C2, t[0]), t[0]).status,
            "duplicate")
        self.assertEqual(self.transport.post_count(C2), 1)

        # --- (5) dead letter: 5xx試行上限・再送間隔・復旧 ------
        t[0] += 60
        self.transport.forced_post[C1] = [
            RestResponse(500, {})] * 6
        result = self.adapter.process_event(
            self.mention_event("ev-5xx", C1, t[0]), t[0])
        self.assertEqual(result.ack.status, "dead_letter")
        self.assertEqual(result.ack.detail, "http_500")
        self.assertEqual(result.ack.attempts, 3)
        records = {r["key"]: r for r in
                   self.egress.dead_letter_records(t[0])}
        self.assertEqual(records["ev-5xx"]["reason_code"], "http_500")
        # 整理再送しても失敗すれば再びdead letter。再送の最小
        # 間隔内は整理自体が拒否され、配送先を叩かない。
        self.assertEqual(
            self.egress.requeue_dead_letter("ev-5xx", t[0])["code"],
            "requeued")
        acks = self.egress.retry_pending(t[0])
        self.assertEqual([a.status for a in acks], ["dead_letter"])
        attempts = self.transport.attempt_count()
        self.assertEqual(
            self.egress.requeue_dead_letter(
                "ev-5xx", t[0] + 30)["code"],
            "requeue_too_soon")
        self.assertEqual(self.transport.attempt_count(), attempts)
        # 間隔経過＋障害解消で1回だけ成立し、二重投稿0。
        self.transport.forced_post[C1] = []
        t[0] += 61
        self.assertEqual(
            self.egress.requeue_dead_letter("ev-5xx", t[0])["code"],
            "requeued")
        acks = self.egress.retry_pending(t[0])
        self.assertEqual([a.status for a in acks], ["delivered"])
        self.assertEqual(self.egress.deliver(
            signed_instruction("ev-5xx", C1, t[0]), t[0]).status,
            "duplicate")

        # --- (6) heartbeat欠落: 失敗backoff・劣化・復旧 ---------
        sent = []
        state = {"down": True}

        def heartbeat_sender(payload):
            if state["down"]:
                raise ConnectionError("core stopped (synthetic)")
            sent.append(payload)

        sender = HeartbeatSender(TENANT, heartbeat_sender,
                                 interval_seconds=60.0)
        base = t[0] + 1000
        self.assertFalse(sender.tick(base))
        # 失敗直後の周期tick（常駐は5秒周期）で叩き続けない。
        self.assertFalse(sender.tick(base + 5))
        self.assertEqual(sender.status()["consecutive_failures"], 1)
        self.assertFalse(sender.tick(base + 60))
        self.assertFalse(sender.tick(base + 179))
        self.assertEqual(sender.status()["consecutive_failures"], 2)
        self.assertFalse(sender.tick(base + 180))
        # 連続失敗3回で劣化判定（run_serviceの閾値）に達する。
        self.assertEqual(sender.status()["consecutive_failures"], 3)
        self.assertEqual(sender.status()["next_attempt_at"],
                         base + 180 + 240)
        state["down"] = False
        self.assertFalse(sender.tick(base + 419))
        self.assertTrue(sender.tick(base + 420))
        self.assertEqual(sender.status()["consecutive_failures"], 0)
        self.assertEqual(len(sent), 1)

        # --- (7) Core停止中のack返却: backoff・dead letter ------
        outbox = AckOutbox(":memory:", max_attempts=3,
                           backoff_base_seconds=30.0)
        self.addCleanup(outbox.close)
        outbox.enqueue("ack-1", True, "delivered", 1, base)
        outbox.enqueue("ack-1", True, "delivered", 1, base)
        self.assertEqual(outbox.pending_count(), 1)
        ack_calls = []

        def ack_transport_down(payload):
            ack_calls.append(payload["request_id"])
            raise ConnectionError("core stopped (synthetic)")

        class Down:
            send_ack = staticmethod(ack_transport_down)

        flush = outbox.flush(Down(), base)
        self.assertEqual((flush.retried, flush.dead_lettered), (1, 0))
        # backoff期限前は再送しない。
        flush = outbox.flush(Down(), base + 29)
        self.assertEqual((flush.sent, flush.retried), (0, 0))
        self.assertEqual(len(ack_calls), 1)
        flush = outbox.flush(Down(), base + 30)
        self.assertEqual(flush.retried, 1)
        flush = outbox.flush(Down(), base + 90)
        self.assertEqual(flush.dead_lettered, 1)
        self.assertEqual(len(outbox.dead_letters()), 1)
        # 整理で戻し、Core復旧後に1回だけ届く。
        self.assertEqual(
            outbox.requeue_dead_letter("ack-1", base + 200)["code"],
            "requeued")

        class Up:
            @staticmethod
            def send_ack(payload):
                ack_calls.append(payload["request_id"])

        flush = outbox.flush(Up(), base + 200)
        self.assertEqual(flush.sent, 1)
        self.assertEqual(outbox.pending_count(), 0)
        self.assertEqual(ack_calls.count("ack-1"), 4)


class GatewaySendErrorMapping286(unittest.TestCase):
    """Gateway経路の失敗分類をREST経路の意味論へ揃える。"""

    def _send_failing(self, status):
        async def send(content, **kwargs):
            error = Exception("send failed (synthetic)")
            error.status = status
            error.retry_after = 2.5
            raise error

        channel = SimpleNamespace(send=send, id=int(C1))
        client = SimpleNamespace(
            get_channel=lambda cid: channel, fetch_channel=None)
        transport = DiscordLiveTransport(lambda: client, lambda: None)
        with self.assertRaises(DiscordTransportError) as ctx:
            asyncio.run(transport.send_message_async(
                DiscordSendRequest(channel_id=C1, content="合成")))
        return ctx.exception

    def test_429_not_immediately_retried(self):
        error = self._send_failing(429)
        self.assertFalse(error.retryable)
        self.assertEqual(error.reason_code, "rate_limited")
        self.assertEqual(error.retry_after_seconds, 2.5)

    def test_403_reason_code(self):
        error = self._send_failing(403)
        self.assertFalse(error.retryable)
        self.assertEqual(error.reason_code, "missing_permissions")

    def test_401_404_5xx_reason_codes(self):
        self.assertEqual(self._send_failing(401).reason_code,
                         "unauthorized")
        self.assertEqual(self._send_failing(404).reason_code,
                         "unknown_channel")
        error = self._send_failing(503)
        self.assertTrue(error.retryable)
        self.assertEqual(error.reason_code, "http_503")


if __name__ == "__main__":
    unittest.main()
