"""integration.resident_worker: 常駐タイマー駆動ワーカー。

責務: 周期タスクの実行時刻管理と、安全な開始・停止だけを持つ。
各タスクの中身（pending再送、ack flush、保持期間sweep、heartbeat、
定期生成）は注入された呼び出し先が所有し、ここでは触らない。

- run_due(now): 期限が来たタスクだけを1回ずつ実行する決定的な面。
  テストと外部タイマー駆動はここを使う。
- start()/stop(): スレッド常駐。停止信号（stop()またはSIGTERM/SIGINT）
  で、実行中タスクの完了を待ってから安全に止まる。
- タスク失敗は隔離する。1つの失敗で他タスクと常駐ループを止めず、
  直近エラーをstatsへ記録する（本文は記録しない）。
"""
from __future__ import annotations

import signal
import threading
import time
from dataclasses import dataclass, field
from typing import Callable

TaskFn = Callable[[float], object]


@dataclass
class _Task:
    name: str
    interval_seconds: float
    fn: TaskFn
    next_run_at: float = 0.0
    runs: int = 0
    failures: int = 0
    last_error: str = ""
    last_result: object = None


@dataclass
class ResidentWorker:
    """周期タスクを回す常駐ワーカー。

    tick_seconds: ループの起床間隔。タスク周期より細かくする。
    now_fn: 時刻源（テストで差し替え可能）。
    """

    tick_seconds: float = 1.0
    now_fn: Callable[[], float] = time.time
    _tasks: list[_Task] = field(default_factory=list)
    _stop_event: threading.Event = field(default_factory=threading.Event)
    _thread: threading.Thread | None = None
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def add_task(self, name: str, interval_seconds: float,
                 fn: TaskFn, *, run_immediately: bool = True) -> None:
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be positive")
        with self._lock:
            if any(t.name == name for t in self._tasks):
                raise ValueError(f"duplicate task: {name}")
            task = _Task(name=name,
                         interval_seconds=float(interval_seconds), fn=fn)
            if not run_immediately:
                task.next_run_at = float(self.now_fn()) + task.interval_seconds
            self._tasks.append(task)

    # -- 決定的な1回実行 --------------------------------------------------
    def run_due(self, now: float) -> dict:
        """期限が来たタスクを実行し、タスク名→結果/エラー種別を返す。"""
        results: dict[str, object] = {}
        with self._lock:
            due = [t for t in self._tasks if t.next_run_at <= now]
        for task in due:
            # 次回時刻は実行前に進める。失敗しても周期で再試行され、
            # 失敗直後の連続再実行で暴走しない。
            with self._lock:
                task.next_run_at = float(now) + task.interval_seconds
            try:
                result = task.fn(float(now))
            except Exception as exc:  # 隔離: 他タスクとループを止めない
                with self._lock:
                    task.runs += 1
                    task.failures += 1
                    task.last_error = type(exc).__name__
                results[task.name] = {"error": type(exc).__name__}
                continue
            with self._lock:
                task.runs += 1
                task.last_error = ""
                task.last_result = result
            results[task.name] = result
        return results

    def stats(self) -> dict:
        with self._lock:
            return {
                t.name: {
                    "interval_seconds": t.interval_seconds,
                    "runs": t.runs,
                    "failures": t.failures,
                    "last_error": t.last_error,
                    "next_run_at": t.next_run_at,
                }
                for t in self._tasks
            }

    # -- 常駐 -------------------------------------------------------------
    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def start(self) -> None:
        with self._lock:
            if self.running:
                return
            self._stop_event.clear()
            self._thread = threading.Thread(
                target=self._loop, name="resident-worker", daemon=True)
            self._thread.start()

    def stop(self, timeout: float = 10.0) -> bool:
        """停止信号を出し、実行中タスク完了後にスレッドが止まるのを待つ。"""
        self._stop_event.set()
        thread = self._thread
        if thread is None:
            return True
        thread.join(timeout=timeout)
        stopped = not thread.is_alive()
        if stopped:
            self._thread = None
        return stopped

    def request_stop(self) -> None:
        """シグナルハンドラ等から呼ぶ、待たない停止要求。"""
        self._stop_event.set()

    def install_signal_handlers(self) -> None:
        """SIGTERM/SIGINTで安全停止する。メインスレッドでのみ呼べる。"""
        def handler(signum, frame):  # noqa: ARG001
            self.request_stop()
        signal.signal(signal.SIGTERM, handler)
        signal.signal(signal.SIGINT, handler)

    def run_forever(self) -> None:
        """現在のスレッドで常駐する。停止信号まで戻らない。"""
        self._stop_event.clear()
        self._loop()

    def _loop(self) -> None:
        while not self._stop_event.is_set():
            self.run_due(float(self.now_fn()))
            # 次の起床まで停止信号で即座に起きられる形で待つ。
            self._stop_event.wait(self.tick_seconds)


def build_resident_worker(*, pending_worker=None, retention_sweeper=None,
                          heartbeat_sender=None, periodic_generator=None,
                          contract_ended_at: float | None = None,
                          backup_dir: str | None = None,
                          pending_interval_seconds: float = 30.0,
                          retention_interval_seconds: float = 86400.0,
                          heartbeat_interval_seconds: float = 10.0,
                          periodic_interval_seconds: float = 3600.0,
                          tick_seconds: float = 1.0,
                          now_fn: Callable[[], float] = time.time
                          ) -> ResidentWorker:
    """標準タスク構成で常駐ワーカーを組み立てる。

    - pending: adapter pending再試行＋egress再送＋ack flush
      （PendingWorker.run_once）
    - retention: 保持期間sweep（RetentionSweeper.run_sweep）
    - heartbeat: HeartbeatSender.tick（送信間隔はsender側が判定）
    - periodic: 要約・ノート定期生成（PeriodicGenerator.tick）
    渡されなかった部品のタスクは登録しない。
    """
    worker = ResidentWorker(tick_seconds=tick_seconds, now_fn=now_fn)
    if pending_worker is not None:
        worker.add_task("pending", pending_interval_seconds,
                        pending_worker.run_once)
    if retention_sweeper is not None:
        worker.add_task(
            "retention", retention_interval_seconds,
            lambda now: retention_sweeper.run_sweep(
                now, contract_ended_at=contract_ended_at,
                backup_dir=backup_dir))
    if heartbeat_sender is not None:
        worker.add_task("heartbeat", heartbeat_interval_seconds,
                        heartbeat_sender.tick)
    if periodic_generator is not None:
        worker.add_task("periodic", periodic_interval_seconds,
                        periodic_generator.tick)
    return worker
