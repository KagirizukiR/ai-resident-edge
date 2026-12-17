"""edge.resource_metrics: プロセス資源計測（cpu/rss）。標準ライブラリのみ。

metrics/heartbeat payload へ載せる数値だけを返す。本文・個人情報は含まない。

- cpu_percent: 前回標本からのプロセスCPU時間増分 ÷ 実時間増分 × 100
  （100 = 1コア分。全スレッド合計なので100を超えうる）。
  標本間隔が短すぎる（1秒未満）場合は直近の算出値を返し、基準点は
  動かさない（status() の連打で次の定期標本が欠落しないため）。
  直近値が無ければプロセス起動以来の平均（/proc で起動時刻が取れる
  場合のみ）。
- rss_mb: 現在の常駐メモリ MiB（/proc/self/status の VmRSS。
  取れなければ resource.getrusage の ru_maxrss＝ピーク値で代用）。

計測できない項目はキー自体を出さない。0やnullで埋めないことで、
読み手が「欠落」として検知できる形にする（影武者抽出器は欄の無い
標本を0補填せず拒否する）。
"""
from __future__ import annotations

import os
import sys
import threading
import time
from typing import Callable

# これ未満の間隔では区間CPU率を算出し直さない（直近値を返す）。
MIN_INTERVAL_SECONDS = 1.0


def _rss_mb() -> float | None:
    """現在のRSS（MiB）。取れなければNone。"""
    try:
        with open("/proc/self/status", encoding="ascii") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024.0
    except (OSError, ValueError, IndexError):
        pass
    try:
        import resource
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    except Exception:
        return None
    if peak <= 0:
        return None
    # ru_maxrss の単位は Linux では KiB、macOS では byte。
    divisor = 1024.0 * 1024.0 if sys.platform == "darwin" else 1024.0
    return peak / divisor


def _lifetime_cpu_percent() -> float | None:
    """プロセス起動以来の平均CPU率（%）。/proc が無ければNone。"""
    try:
        with open("/proc/self/stat", encoding="ascii") as fh:
            stat = fh.read()
        # comm は括弧内に空白・括弧を含みうる。最後の ')' 以降が第3字段。
        fields = stat[stat.rindex(")") + 2:].split()
        utime = int(fields[11])      # 第14字段
        stime = int(fields[12])      # 第15字段
        starttime = int(fields[19])  # 第22字段（起動からのtick）
        btime = None
        with open("/proc/stat", encoding="ascii") as fh:
            for line in fh:
                if line.startswith("btime "):
                    btime = int(line.split()[1])
                    break
        if btime is None:
            return None
        ticks = os.sysconf("SC_CLK_TCK")
        age = time.time() - (btime + starttime / ticks)
        if age <= 0:
            return None
        return 100.0 * ((utime + stime) / ticks) / age
    except (OSError, ValueError, IndexError):
        return None


class ResourceSampler:
    """cpu/rss の標本器。所有state: 区間CPU率の基準点と直近値のみ。

    時刻・計測関数はテスト用に注入できる。既定は実プロセス計測。
    """

    def __init__(
            self,
            process_time_fn: Callable[[], float] = time.process_time,
            monotonic_fn: Callable[[], float] = time.monotonic,
            rss_fn: Callable[[], float | None] = _rss_mb,
            lifetime_cpu_fn: Callable[[], float | None]
            = _lifetime_cpu_percent) -> None:
        self._process_time = process_time_fn
        self._monotonic = monotonic_fn
        self._rss = rss_fn
        self._lifetime_cpu = lifetime_cpu_fn
        self._lock = threading.Lock()
        self._base_cpu = self._safe(self._process_time)
        self._base_wall = self._safe(self._monotonic)
        self._last_cpu_percent: float | None = None

    @staticmethod
    def _safe(fn):
        try:
            value = fn()
        except Exception:
            return None
        return None if value is None else float(value)

    def sample(self) -> dict:
        """{"cpu_percent": float, "rss_mb": float} の計測できた分だけ。"""
        out: dict = {}
        with self._lock:
            cpu = self._cpu_percent_locked()
            if cpu is not None:
                out["cpu_percent"] = round(cpu, 2)
            rss = self._safe(self._rss)
            if rss is not None and rss >= 0:
                out["rss_mb"] = round(rss, 2)
        return out

    def _cpu_percent_locked(self) -> float | None:
        now_cpu = self._safe(self._process_time)
        now_wall = self._safe(self._monotonic)
        if now_cpu is not None and now_wall is not None:
            if self._base_cpu is None or self._base_wall is None:
                self._base_cpu, self._base_wall = now_cpu, now_wall
            else:
                wall_delta = now_wall - self._base_wall
                if wall_delta >= MIN_INTERVAL_SECONDS:
                    cpu_delta = now_cpu - self._base_cpu
                    self._base_cpu, self._base_wall = now_cpu, now_wall
                    if cpu_delta >= 0:
                        self._last_cpu_percent = \
                            100.0 * cpu_delta / wall_delta
                        return self._last_cpu_percent
        if self._last_cpu_percent is not None:
            return self._last_cpu_percent
        # 起動以来平均は直近区間値として固定せず、毎回算出し直す。
        lifetime = self._safe(self._lifetime_cpu)
        if lifetime is not None and lifetime >= 0:
            return lifetime
        return None
