"""edge.transcribe_local: ローカル文字起こし境界（Silero VAD＋faster-whisper）。

責務: edge.voice.VoicePipeline が受理した TranscriptionRequest だけを
受け取り、顧客VM上で発話区間検出（VAD）と文字起こし（ASR）を実行する。
音声は外部事業者へ送らない。ネットワーク送信能力を持たず、モデル重みは
事前に配布・配置されたローカルファイルだけを読む
（faster-whisper は local_files_only=True が既定で、実行時の自動
ダウンロードをしない）。

同意契約の維持:
- 入力は VoicePipeline 受理済みの TranscriptionRequest に限る。
  同意ロール・同意記録・18歳以上確認・対象チャンネルの判定は
  voice 側で完了しており、ここでは再判定も迂回もしない。
- consent_scope が voice_transcription でない要求は、音声を
  ゼロ上書きして拒否する。
- 音声バッファは consume_audio() で一度だけ取り出し、処理後に
  保持しない。結果として返すのは文字起こし本文と計測メタデータだけ。

バックエンドは注入可能で、実物（SileroVadOnnxBackend /
FasterWhisperBackend）は任意依存（onnxruntime / faster-whisper）を
遅延importする。依存が無い環境でもこのモジュール自体はimportでき、
テストは偽バックエンドで回る。

入力音声形式: PCM16 mono 16kHz。Discord VCの48kHz stereo PCM16は
pcm16_stereo_48k_to_mono_16k() で変換してから渡す。
"""
from __future__ import annotations

import array
import math
import threading
from dataclasses import dataclass
from typing import Protocol, Sequence

from .voice import VOICE_CONSENT_SCOPE, TranscriptionRequest

SAMPLE_RATE = 16000


class TranscriptionRefusedError(RuntimeError):
    """同意契約に合わない要求を拒否した。音声は破棄済み。"""


@dataclass(frozen=True)
class TranscriptSegment:
    start_seconds: float
    end_seconds: float
    text: str


@dataclass(frozen=True)
class TranscriptResult:
    request_id: str
    speaker_id: str
    channel_id: str
    language: str
    text: str
    segments: tuple[TranscriptSegment, ...]
    audio_seconds: float
    speech_seconds: float

    @property
    def speech_minutes(self) -> float:
        """上限計測（core.quota の transcribe_minutes）に使う発話分数。"""
        return self.speech_seconds / 60.0


class VadBackend(Protocol):
    """発話区間検出。samples は float32相当の -1.0..1.0 列。"""

    def speech_timestamps(
            self, samples: Sequence[float],
            sample_rate: int) -> list[tuple[float, float]]:
        ...


class AsrBackend(Protocol):
    """文字起こし。発話区間だけを切り取った samples を受け取る。"""

    def transcribe(self, samples: Sequence[float], sample_rate: int,
                   language: str) -> str:
        ...


def pcm16_to_float_samples(pcm: bytes) -> array.array:
    """PCM16 little-endian を float サンプル列へ変換する。"""
    if len(pcm) % 2:
        raise ValueError("pcm16 byte length must be even")
    ints = array.array("h")
    ints.frombytes(pcm)
    if array.array("h").itemsize != 2:  # pragma: no cover - 実行環境前提
        raise RuntimeError("int16 array unavailable")
    return array.array("f", (value / 32768.0 for value in ints))


def pcm16_stereo_48k_to_mono_16k(pcm: bytes) -> bytes:
    """Discord VC形式（48kHz stereo PCM16）を16kHz mono PCM16へ落とす。

    左右平均でmono化し、3サンプル平均で48k→16kへ間引く簡易変換。
    厳密な帯域制限ではないが、音声帯域の文字起こし用途では足りる。
    """
    if len(pcm) % 4:
        raise ValueError("stereo pcm16 byte length must be a multiple of 4")
    ints = array.array("h")
    ints.frombytes(pcm)
    mono = [((ints[i] + ints[i + 1]) // 2)
            for i in range(0, len(ints), 2)]
    out = array.array("h")
    for i in range(0, len(mono) - 2, 3):
        out.append((mono[i] + mono[i + 1] + mono[i + 2]) // 3)
    return out.tobytes()


def merge_timestamps(
        timestamps: Sequence[tuple[float, float]], *,
        audio_seconds: float, pad_seconds: float = 0.2,
        merge_gap_seconds: float = 0.5,
        max_segment_seconds: float = 30.0) -> list[tuple[float, float]]:
    """VAD区間に前後パディングを付け、近い区間を束ね、長すぎる区間を割る。"""
    if not timestamps:
        return []
    padded = []
    for start, end in timestamps:
        start = max(0.0, float(start) - pad_seconds)
        end = min(audio_seconds, float(end) + pad_seconds)
        if end > start:
            padded.append((start, end))
    padded.sort()
    merged: list[list[float]] = []
    for start, end in padded:
        if merged and start - merged[-1][1] <= merge_gap_seconds:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    result: list[tuple[float, float]] = []
    for start, end in merged:
        cursor = start
        while end - cursor > max_segment_seconds:
            result.append((cursor, cursor + max_segment_seconds))
            cursor += max_segment_seconds
        result.append((cursor, end))
    return result


class LocalTranscriber:
    """同意済み要求をローカルで文字起こしする境界。"""

    def __init__(self, vad: VadBackend, asr: AsrBackend, *,
                 sample_rate: int = SAMPLE_RATE,
                 pad_seconds: float = 0.2,
                 merge_gap_seconds: float = 5.0,
                 max_segment_seconds: float = 30.0) -> None:
        # merge_gap既定5秒: Whisperは30秒窓単位で推論するため、短い
        # 発話ごとにASRを呼ぶと固定費が支配的になる（実測: 3秒発話も
        # 35秒連結もCPU時間は同オーダー）。近接発話は30秒上限まで
        # 束ねて1回のASRにし、区間タイムスタンプは束単位で持つ。
        if sample_rate != SAMPLE_RATE:
            raise ValueError("only 16kHz mono pcm16 input is supported")
        self._vad = vad
        self._asr = asr
        self._sample_rate = sample_rate
        self._pad = float(pad_seconds)
        self._merge_gap = float(merge_gap_seconds)
        self._max_segment = float(max_segment_seconds)
        self._lock = threading.Lock()
        self._transcribed_count = 0
        self._refused_count = 0

    def transcribe_request(
            self, request: TranscriptionRequest) -> TranscriptResult:
        if not isinstance(request, TranscriptionRequest):
            raise TranscriptionRefusedError(
                "only VoicePipeline-accepted requests are accepted")
        if request.consent_scope != VOICE_CONSENT_SCOPE:
            request.discard()
            with self._lock:
                self._refused_count += 1
            raise TranscriptionRefusedError(
                "consent scope is not voice_transcription")
        pcm = request.consume_audio()  # 一度だけ取り出し、元はゼロ上書き
        samples = pcm16_to_float_samples(pcm)
        audio_seconds = len(samples) / self._sample_rate
        timestamps = self._vad.speech_timestamps(samples, self._sample_rate)
        spans = merge_timestamps(
            timestamps, audio_seconds=audio_seconds,
            pad_seconds=self._pad, merge_gap_seconds=self._merge_gap,
            max_segment_seconds=self._max_segment)
        segments: list[TranscriptSegment] = []
        speech_seconds = 0.0
        for start, end in spans:
            begin = int(start * self._sample_rate)
            finish = int(end * self._sample_rate)
            text = self._asr.transcribe(
                samples[begin:finish], self._sample_rate,
                request.language).strip()
            speech_seconds += end - start
            if text:
                segments.append(TranscriptSegment(start, end, text))
        with self._lock:
            self._transcribed_count += 1
        return TranscriptResult(
            request_id=request.request_id,
            speaker_id=request.speaker_id,
            channel_id=request.channel_id,
            language=request.language,
            text="".join(segment.text for segment in segments),
            segments=tuple(segments),
            audio_seconds=audio_seconds,
            speech_seconds=speech_seconds)

    def stats(self) -> dict:
        with self._lock:
            return {"transcribed": self._transcribed_count,
                    "refused": self._refused_count}


class SileroVadOnnxBackend:
    """Silero VAD（ONNX版）をonnxruntimeで実行する実バックエンド。

    torch依存を避けるためONNXモデルファイル（silero_vad.onnx）を
    ローカル配置して使う。モデル重みはMITライセンス。
    """

    _WINDOW = 512        # 16kHz時の窓サイズ
    _CONTEXT = 64        # 16kHz時の文脈サンプル数

    def __init__(self, model_path: str, *, threshold: float = 0.5,
                 min_speech_seconds: float = 0.25,
                 min_silence_seconds: float = 0.1) -> None:
        self._model_path = model_path
        self._threshold = float(threshold)
        self._min_speech = float(min_speech_seconds)
        self._min_silence = float(min_silence_seconds)
        self._session = None
        self._lock = threading.Lock()

    def _load(self):
        if self._session is None:
            import onnxruntime  # 任意依存。無い環境ではここで失敗する

            options = onnxruntime.SessionOptions()
            options.inter_op_num_threads = 1
            options.intra_op_num_threads = 1
            self._session = onnxruntime.InferenceSession(
                self._model_path, sess_options=options,
                providers=["CPUExecutionProvider"])
        return self._session

    def speech_timestamps(
            self, samples: Sequence[float],
            sample_rate: int) -> list[tuple[float, float]]:
        if sample_rate != SAMPLE_RATE:
            raise ValueError("silero vad backend requires 16kHz input")
        import numpy

        session = self._load()
        audio = numpy.asarray(samples, dtype=numpy.float32)
        # Silero VAD ONNXは版で入出力が違う: v5系は state(2,1,128)+sr、
        # v6系（faster-whisper同梱 silero_vad_v6.onnx）は h/c(1,1,128)で
        # srなし。モデル実物の入力名で判定し、どちらでも動くようにする
        # （顧客VMに置かれた版でVC経路が落ちないため。B第219波実測）。
        input_names = {i.name for i in session.get_inputs()}
        state = numpy.zeros((2, 1, 128), dtype=numpy.float32)
        h = numpy.zeros((1, 1, 128), dtype=numpy.float32)
        c = numpy.zeros((1, 1, 128), dtype=numpy.float32)
        context = numpy.zeros((1, self._CONTEXT), dtype=numpy.float32)
        probabilities: list[float] = []
        with self._lock:
            for offset in range(0, len(audio), self._WINDOW):
                window = audio[offset:offset + self._WINDOW]
                if len(window) < self._WINDOW:
                    window = numpy.pad(
                        window, (0, self._WINDOW - len(window)))
                frame = numpy.concatenate(
                    [context, window.reshape(1, -1)], axis=1)
                if "state" in input_names:
                    output, state = session.run(
                        None, {"input": frame, "state": state,
                               "sr": numpy.array(sample_rate,
                                                 dtype=numpy.int64)})
                elif "h" in input_names and "c" in input_names:
                    output, h, c = session.run(
                        None, {"input": frame, "h": h, "c": c})
                else:
                    raise RuntimeError(
                        "unsupported silero vad model inputs: "
                        + ",".join(sorted(input_names)))
                probabilities.append(float(output.reshape(-1)[0]))
                context = frame[:, -self._CONTEXT:]
        return self._timestamps_from_probabilities(probabilities)

    def _timestamps_from_probabilities(
            self, probabilities: Sequence[float]
    ) -> list[tuple[float, float]]:
        window_seconds = self._WINDOW / SAMPLE_RATE
        neg_threshold = max(0.01, self._threshold - 0.15)
        spans: list[tuple[float, float]] = []
        start: float | None = None
        silence_start: float | None = None
        for index, probability in enumerate(probabilities):
            at = index * window_seconds
            if probability >= self._threshold:
                if start is None:
                    start = at
                silence_start = None
            elif probability < neg_threshold and start is not None:
                if silence_start is None:
                    silence_start = at
                if at - silence_start >= self._min_silence:
                    end = silence_start
                    if end - start >= self._min_speech:
                        spans.append((start, end))
                    start = None
                    silence_start = None
        if start is not None:
            end = len(probabilities) * window_seconds
            if end - start >= self._min_speech:
                spans.append((start, end))
        return spans


class FasterWhisperBackend:
    """faster-whisper（CTranslate2）でローカル文字起こしする実バックエンド。

    モデル重みはOpenAI Whisper（MIT）の変換版。既定では
    local_files_only=True で、配置済みモデルだけを読み、実行時に
    外部へ取りに行かない。配布時はモデルディレクトリを同梱するか、
    導入手順で明示的に取得してから配置する。
    """

    def __init__(self, model_path: str, *, compute_type: str = "int8",
                 cpu_threads: int = 0, beam_size: int = 1,
                 local_files_only: bool = True) -> None:
        self._model_path = model_path
        self._compute_type = compute_type
        self._cpu_threads = int(cpu_threads)
        self._beam_size = int(beam_size)
        self._local_files_only = bool(local_files_only)
        self._model = None
        self._lock = threading.Lock()

    def _load(self):
        if self._model is None:
            from faster_whisper import WhisperModel  # 任意依存

            self._model = WhisperModel(
                self._model_path, device="cpu",
                compute_type=self._compute_type,
                cpu_threads=self._cpu_threads,
                local_files_only=self._local_files_only)
        return self._model

    def transcribe(self, samples: Sequence[float], sample_rate: int,
                   language: str) -> str:
        if sample_rate != SAMPLE_RATE:
            raise ValueError("faster-whisper backend requires 16kHz input")
        if not samples or not math.isfinite(float(samples[0])):
            return ""
        import numpy

        model = self._load()
        audio = numpy.asarray(samples, dtype=numpy.float32)
        with self._lock:
            segments, _info = model.transcribe(
                audio, language=language or None,
                beam_size=self._beam_size,
                vad_filter=False,  # VADはSilero側で済ませている
                condition_on_previous_text=False)
            return "".join(segment.text for segment in segments).strip()
