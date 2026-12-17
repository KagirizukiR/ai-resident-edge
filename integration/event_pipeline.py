"""integration.event_pipeline: 検知と生成の分離（配布対象）。

問題: Gatewayの on_message ハンドラ内で process_event を同期実行すると、
Core生成（実LLMでは秒単位）の間Gatewayイベントループが止まり、
後続イベントの検知が生成時間だけ遅れる（head-of-line blocking）。
検知遅れ中央値が生成遅延に引きずられる構造である。

本パイプラインは2段階に分ける。
1. 検知（submit内・同期・機械経路のみ）: adapter.prepare
   （候補抽出+guard事前判定+文脈取得）。完了時刻を detected_at
   として on_detected コールバックへ渡す。
2. 判断・配送（単一ワーカースレッド・順序保持）: request_core +
   deliver。Core停止時は adapter の pending へ退避する
   （process_event と同じ扱い）。

キューは上限付きで、溢れた場合は検知済みイベントを黙って捨てず
QueueFull を返す（呼び出し側が defer として記録できる）。
ワーカースレッドは1本だけであり、投稿順序と guard の連続投稿
カウントの直列性を保つ。並列化は順序保証の設計が別途要るため
ここでは行わない。
"""
from __future__ import annotations

import queue
import threading
import time
from typing import Callable

from shared.wire import GenerationKind

from .adapter import IntegrationAdapter, Prepared, Result


class EventPipeline:
    """検知を同期、生成・配送を単一ワーカーで直列実行する配線。

    on_detected(event, detected_at): 検知完了時に呼ばれる。
    on_result(event, detected_at, result): 判断確定時に呼ばれる。
    どちらも本文を記録する用途には使わないこと（メタデータのみ）。
    """

    def __init__(self, adapter: IntegrationAdapter, *,
                 max_queue: int = 100,
                 on_detected: Callable[[dict, float], None] | None = None,
                 on_result: Callable[[dict, float, Result], None]
                 | None = None,
                 now_fn: Callable[[], float] = time.time) -> None:
        if max_queue < 1:
            raise ValueError("max_queue must be >= 1")
        self._adapter = adapter
        self._queue: queue.Queue = queue.Queue(maxsize=max_queue)
        self._on_detected = on_detected
        self._on_result = on_result
        self._now_fn = now_fn
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self._completed = 0
        self._failed = 0
        self._ever_started = False

    def start(self) -> None:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._thread = threading.Thread(
                target=self._loop, name="event-pipeline", daemon=True)
            self._thread.start()
            self._ever_started = True

    def stop(self, timeout: float = 10.0) -> bool:
        """キューを処理し切ってから止まる（sentinel方式）。"""
        with self._lock:
            thread = self._thread
        if thread is None:
            return True
        self._queue.put(None)
        thread.join(timeout=timeout)
        stopped = not thread.is_alive()
        if stopped:
            with self._lock:
                self._thread = None
        return stopped

    def submit(self, event: dict, now: float | None = None,
               kind: GenerationKind = GenerationKind.REPLY) -> str:
        """検知を同期実行し、生成・配送をキューへ入れる。

        戻り値: "queued" | "ignored" | "rejected" | "queue_full"
        ignored/rejected は検知段階で確定した結果であり、
        on_result も呼ばれる。queue_full は検知済みだが生成キューに
        入らなかった状態で、呼び出し側が defer 記録すること。
        """
        now = float(self._now_fn() if now is None else now)
        prepared = self._adapter.prepare(event, now)
        detected_at = float(self._now_fn())
        if self._on_detected is not None:
            self._on_detected(event, detected_at)
        if isinstance(prepared, Result):
            self._emit_result(event, detected_at, prepared)
            return prepared.status
        try:
            self._queue.put_nowait((event, detected_at, prepared, kind))
        except queue.Full:
            # 検知済み候補のdefer判断として確定させる。影武者判断
            # 報告（adapter経由）と on_result の両方へ1回だけ出す。
            result = self._adapter.report_queue_full(
                prepared, detected_at, now)
            self._emit_result(event, detected_at, result)
            return "queue_full"
        return "queued"

    def _loop(self) -> None:
        while True:
            item = self._queue.get()
            try:
                if item is None:
                    return
                event, detected_at, prepared, kind = item
                result = self._decide_and_deliver(prepared, kind)
                with self._lock:
                    self._completed += 1
                self._emit_result(event, detected_at, result)
            except Exception:
                # 1件の失敗でワーカーを止めない。結果は失敗として数える。
                with self._lock:
                    self._failed += 1
            finally:
                self._queue.task_done()

    def _decide_and_deliver(self, prepared: Prepared,
                            kind: GenerationKind) -> Result:
        return self._adapter.decide_and_deliver(
            prepared, float(self._now_fn()), kind=kind)

    def _emit_result(self, event: dict, detected_at: float,
                     result: Result) -> None:
        if self._on_result is None:
            return
        try:
            self._on_result(event, detected_at, result)
        except Exception:
            with self._lock:
                self._failed += 1

    def stats(self) -> dict:
        with self._lock:
            return {"queued": self._queue.qsize(),
                    "completed": self._completed,
                    "failed": self._failed,
                    "running": bool(self._thread
                                    and self._thread.is_alive()),
                    # 起動前（running=False）と起動後の停止を区別
                    # する。候補抽出停止の検知（第273波）は
                    # ever_started かつ not running を使う。
                    "ever_started": self._ever_started}


__all__ = ["EventPipeline"]
