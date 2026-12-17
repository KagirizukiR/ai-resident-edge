"""ローカル文字起こし境界のテスト。実モデル・実音声は使わない。

同意パイプラインが受理した要求だけが文字起こしへ進み、無音区間は
ASRへ送られず、音声バッファが一度だけ消費されてゼロ上書きされる
ことを、偽VAD／偽ASRバックエンドで固定する。
"""
import array
import unittest

from edge.consent import ConsentStore
from edge.transcribe_local import (FasterWhisperBackend, LocalTranscriber,
                                   SileroVadOnnxBackend,
                                   TranscriptionRefusedError,
                                   merge_timestamps,
                                   pcm16_stereo_48k_to_mono_16k,
                                   pcm16_to_float_samples)
from edge.voice import VoicePipeline, VoiceSegment

ROLE = "role-consent"
NOW = 1_700_000_000.0


def pcm16(seconds: float, value: int = 1000) -> bytearray:
    return bytearray(array.array(
        "h", [value] * int(seconds * 16000)).tobytes())


class FakeVad:
    def __init__(self, spans):
        self.spans = spans
        self.calls = 0

    def speech_timestamps(self, samples, sample_rate):
        self.calls += 1
        assert sample_rate == 16000
        return list(self.spans)


class FakeAsr:
    def __init__(self, texts=None):
        self.texts = list(texts or [])
        self.calls = []

    def transcribe(self, samples, sample_rate, language):
        self.calls.append((len(samples), sample_rate, language))
        return self.texts.pop(0) if self.texts else "テスト"


def accepted_request(audio: bytearray, *, duration: float = 3.0):
    consent = ConsentStore()
    consent.grant("u1", "voice_transcription", NOW - 60)
    pipeline = VoicePipeline(
        consent.is_consented, consent_role_id=ROLE,
        allowed_channels={"vc1"})
    segment = VoiceSegment(
        segment_id="seg1", channel_id="vc1", speaker_id="u1",
        started_at=NOW, duration_seconds=duration, audio=audio,
        speaker_roles=frozenset({ROLE}), adult_confirmed=True)
    result = pipeline.process(segment, NOW + duration)
    assert result.status == "accepted", result
    return result.request


class LocalTranscriberTest(unittest.TestCase):
    def test_accepted_request_transcribes_speech_spans_only(self):
        audio = pcm16(3.0)
        request = accepted_request(audio)
        vad = FakeVad([(0.5, 1.2), (2.2, 2.8)])
        asr = FakeAsr(["こんにちは", "世界"])
        transcriber = LocalTranscriber(vad, asr, merge_gap_seconds=0.5)
        result = transcriber.transcribe_request(request)
        self.assertEqual(result.text, "こんにちは世界")
        self.assertEqual(len(result.segments), 2)
        self.assertAlmostEqual(result.audio_seconds, 3.0)
        # パディング0.2秒込みの発話秒数。無音はASRへ送らない。
        self.assertAlmostEqual(result.speech_seconds, 1.1 + 1.0)
        self.assertEqual(len(asr.calls), 2)
        self.assertTrue(all(call[2] == "ja" for call in asr.calls))
        # 音声は消費済みで再取得できない。
        with self.assertRaises(RuntimeError):
            request.consume_audio()
        self.assertEqual(transcriber.stats()["transcribed"], 1)

    def test_default_merge_gap_batches_nearby_speech_into_one_asr_call(self):
        # Whisperの30秒窓固定費対策: 近接発話は既定で束ねて1回で呼ぶ。
        request = accepted_request(pcm16(3.0))
        asr = FakeAsr(["まとめて"])
        result = LocalTranscriber(
            FakeVad([(0.5, 1.2), (2.2, 2.8)]), asr).transcribe_request(
                request)
        self.assertEqual(len(asr.calls), 1)
        self.assertEqual(len(result.segments), 1)
        self.assertEqual(result.text, "まとめて")

    def test_silence_never_reaches_asr(self):
        request = accepted_request(pcm16(2.0, value=0), duration=2.0)
        asr = FakeAsr()
        result = LocalTranscriber(
            FakeVad([]), asr).transcribe_request(request)
        self.assertEqual(result.text, "")
        self.assertEqual(result.speech_seconds, 0.0)
        self.assertEqual(asr.calls, [])

    def test_wrong_consent_scope_is_refused_and_audio_wiped(self):
        audio = pcm16(1.0)
        request = accepted_request(audio, duration=1.0)
        request.consent_scope = "other_scope"
        transcriber = LocalTranscriber(FakeVad([(0.0, 1.0)]), FakeAsr())
        with self.assertRaises(TranscriptionRefusedError):
            transcriber.transcribe_request(request)
        self.assertEqual(transcriber.stats()["refused"], 1)
        with self.assertRaises(RuntimeError):
            request.consume_audio()

    def test_non_request_input_is_refused(self):
        transcriber = LocalTranscriber(FakeVad([]), FakeAsr())
        with self.assertRaises(TranscriptionRefusedError):
            transcriber.transcribe_request(object())

    def test_quarantined_segment_never_produces_request(self):
        # 同意ロールが無い話者はvoice側で隔離され、要求自体が作られない。
        consent = ConsentStore()
        consent.grant("u1", "voice_transcription", NOW - 60)
        pipeline = VoicePipeline(
            consent.is_consented, consent_role_id=ROLE,
            allowed_channels={"vc1"})
        audio = pcm16(1.0)
        segment = VoiceSegment(
            segment_id="seg-x", channel_id="vc1", speaker_id="u1",
            started_at=NOW, duration_seconds=1.0, audio=audio,
            speaker_roles=frozenset(), adult_confirmed=True)
        result = pipeline.process(segment, NOW + 1.0)
        self.assertEqual(result.status, "quarantined_deleted")
        self.assertIsNone(result.request)
        self.assertTrue(all(byte == 0 for byte in audio))


class MergeTimestampsTest(unittest.TestCase):
    def test_pad_merge_and_split(self):
        spans = merge_timestamps(
            [(1.0, 2.0), (2.4, 3.0), (10.0, 80.0)],
            audio_seconds=90.0, pad_seconds=0.2,
            merge_gap_seconds=0.5, max_segment_seconds=30.0)
        self.assertEqual(spans[0], (0.8, 3.2))
        self.assertEqual(spans[1:], [(9.8, 39.8), (39.8, 69.8),
                                      (69.8, 80.2)])

    def test_clamps_to_audio_bounds(self):
        spans = merge_timestamps(
            [(0.0, 0.5), (9.8, 20.0)], audio_seconds=10.0)
        self.assertEqual(len(spans), 2)
        self.assertAlmostEqual(spans[0][0], 0.0)
        self.assertAlmostEqual(spans[0][1], 0.7)
        self.assertAlmostEqual(spans[1][0], 9.6)
        self.assertAlmostEqual(spans[1][1], 10.0)


class PcmConversionTest(unittest.TestCase):
    def test_pcm16_to_float(self):
        samples = pcm16_to_float_samples(
            array.array("h", [0, 16384, -32768]).tobytes())
        self.assertEqual(list(samples), [0.0, 0.5, -1.0])

    def test_stereo_48k_to_mono_16k(self):
        stereo = array.array("h", [3000, 1000] * 48000).tobytes()
        mono = pcm16_stereo_48k_to_mono_16k(stereo)
        ints = array.array("h")
        ints.frombytes(mono)
        self.assertEqual(len(ints), 16000)
        self.assertTrue(all(value == 2000 for value in ints))

    def test_rejects_odd_lengths(self):
        with self.assertRaises(ValueError):
            pcm16_to_float_samples(b"\x00")
        with self.assertRaises(ValueError):
            pcm16_stereo_48k_to_mono_16k(b"\x00\x00")


class BackendContractTest(unittest.TestCase):
    def test_backends_construct_without_optional_dependencies(self):
        # 任意依存が無い環境でも構築でき、読み込みは初回利用まで遅延する。
        vad = SileroVadOnnxBackend("/nonexistent/silero_vad.onnx")
        asr = FasterWhisperBackend("/nonexistent/model")
        self.assertIsNone(vad._session)
        self.assertIsNone(asr._model)
        self.assertTrue(asr._local_files_only)

    def test_vad_probability_state_machine(self):
        vad = SileroVadOnnxBackend("/nonexistent/silero_vad.onnx")
        window = 512 / 16000
        probabilities = [0.1] * 5 + [0.9] * 20 + [0.1] * 10
        spans = vad._timestamps_from_probabilities(probabilities)
        self.assertEqual(len(spans), 1)
        self.assertAlmostEqual(spans[0][0], 5 * window)
        self.assertAlmostEqual(spans[0][1], 25 * window)

    def test_short_blip_is_dropped(self):
        vad = SileroVadOnnxBackend("/nonexistent/silero_vad.onnx")
        probabilities = [0.9] * 3 + [0.1] * 10  # 約96ms < 最小発話250ms
        self.assertEqual(vad._timestamps_from_probabilities(probabilities),
                         [])


class _FakeInput:
    def __init__(self, name):
        self.name = name


class _FakeVadSession:
    """Silero VAD ONNXの版差（v5: state+sr / v6: h/c）を模す偽セッション。"""

    def __init__(self, names):
        self._names = names
        self.feeds = []

    def get_inputs(self):
        return [_FakeInput(n) for n in self._names]

    def run(self, _outputs, feed):
        import numpy
        self.feeds.append(sorted(feed))
        prob = numpy.array([[0.9]], dtype=numpy.float32)
        if "state" in feed:
            return [prob, feed["state"]]
        return [prob, feed["h"], feed["c"]]


class VadModelVersionTest(unittest.TestCase):
    """顧客VMに置かれたSileroモデルの版でVC経路が落ちないこと（B第219波）。

    faster-whisper同梱の silero_vad_v6.onnx は入力 h/c(1,1,128)・srなしで、
    従来の state(2,1,128)+sr 前提では初回推論で落ちた実測がある。
    """

    def _spans(self, names):
        vad = SileroVadOnnxBackend("/nonexistent/silero_vad.onnx")
        vad._session = _FakeVadSession(names)
        spans = vad.speech_timestamps([0.1] * 16000, 16000)
        return spans, vad._session.feeds

    def test_v5_state_interface(self):
        spans, feeds = self._spans(["input", "state", "sr"])
        self.assertEqual(len(spans), 1)
        self.assertTrue(all(f == ["input", "sr", "state"] for f in feeds))

    def test_v6_hc_interface(self):
        spans, feeds = self._spans(["input", "h", "c"])
        self.assertEqual(len(spans), 1)
        self.assertTrue(all(f == ["c", "h", "input"] for f in feeds))


if __name__ == "__main__":
    unittest.main()
