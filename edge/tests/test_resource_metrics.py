"""edge.resource_metrics の単体テスト（合成クロック注入）。

区間CPU率・短間隔時の直近値・初回起動以来平均・計測失敗時の
キー欠落（0で埋めない）を固定する。実プロセス計測は値の形だけ見る。
"""
import unittest

from edge.resource_metrics import ResourceSampler


class _Clock:
    def __init__(self):
        self.cpu = 10.0
        self.wall = 1000.0

    def advance(self, cpu, wall):
        self.cpu += cpu
        self.wall += wall


def _sampler(clock, rss=128.0, lifetime=None):
    return ResourceSampler(
        process_time_fn=lambda: clock.cpu,
        monotonic_fn=lambda: clock.wall,
        rss_fn=lambda: rss,
        lifetime_cpu_fn=lambda: lifetime)


class ResourceSamplerTest(unittest.TestCase):
    def test_interval_cpu_percent_and_rss(self):
        clock = _Clock()
        sampler = _sampler(clock)
        clock.advance(cpu=30.0, wall=60.0)  # 60秒でCPU30秒 = 50%
        self.assertEqual(sampler.sample(),
                         {"cpu_percent": 50.0, "rss_mb": 128.0})

    def test_cpu_can_exceed_100_with_multiple_threads(self):
        clock = _Clock()
        sampler = _sampler(clock)
        clock.advance(cpu=150.0, wall=60.0)
        self.assertEqual(sampler.sample()["cpu_percent"], 250.0)

    def test_short_interval_returns_last_value_without_moving_base(self):
        clock = _Clock()
        sampler = _sampler(clock)
        clock.advance(cpu=30.0, wall=60.0)
        self.assertEqual(sampler.sample()["cpu_percent"], 50.0)
        clock.advance(cpu=0.1, wall=0.2)  # status連打相当
        self.assertEqual(sampler.sample()["cpu_percent"], 50.0)
        # 基準点は動いていない: 次の定期標本は直近算出点からの区間。
        clock.advance(cpu=59.9, wall=59.8)
        self.assertEqual(sampler.sample()["cpu_percent"], 100.0)

    def test_first_sample_falls_back_to_lifetime_average(self):
        clock = _Clock()
        sampler = _sampler(clock, lifetime=12.345)
        clock.advance(cpu=0.01, wall=0.1)
        self.assertEqual(sampler.sample()["cpu_percent"], 12.35)

    def test_measurement_failure_omits_keys_not_zero(self):
        clock = _Clock()

        def boom():
            raise OSError("no proc")

        sampler = ResourceSampler(
            process_time_fn=boom, monotonic_fn=boom,
            rss_fn=boom, lifetime_cpu_fn=boom)
        self.assertEqual(sampler.sample(), {})

    def test_rss_failure_keeps_cpu_only(self):
        clock = _Clock()
        sampler = _sampler(clock, rss=None)
        clock.advance(cpu=6.0, wall=60.0)
        self.assertEqual(sampler.sample(), {"cpu_percent": 10.0})

    def test_real_process_sample_shape(self):
        sample = ResourceSampler().sample()
        # 顧客VMはLinux前提。rssは必ず取れ、cpuは起動以来平均か
        # 区間値で取れる。どちらも負値・非数値にならない。
        self.assertIn("rss_mb", sample)
        self.assertGreater(sample["rss_mb"], 0)
        if "cpu_percent" in sample:
            self.assertGreaterEqual(sample["cpu_percent"], 0)


if __name__ == "__main__":
    unittest.main()
