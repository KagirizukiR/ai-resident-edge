"""保持期間・定期削除・削除請求とVC同意パイプラインのテスト。"""
import os
import pathlib
import tempfile
import unittest

from edge.consent import ConsentStore
from edge.memory import MemoryStore
from edge.retention import DAY, RetentionSweeper
from edge.voice import VoicePipeline, VoiceSegment
from integration.verification_runner import TranscriptSink

NOW = 1_700_000_000.0
ROLE = "role-consent"
MARKER = "SECRET-DELETION-MARKER"


def segment(**over):
    base = dict(segment_id="s1", channel_id="vc1", speaker_id="u1",
                started_at=NOW, duration_seconds=5.0,
                audio=bytearray(b"AUDIO-MARKER"),
                speaker_roles=frozenset({ROLE}), adult_confirmed=True)
    base.update(over)
    return VoiceSegment(**base)


class TestRetention(unittest.TestCase):
    def test_memory_purge_180_day_boundary(self):
        memory = MemoryStore()
        memory.record("c1", "u1", "古い", NOW - 180 * DAY - 1)
        memory.record("c1", "u1", "境界", NOW - 180 * DAY)
        memory.record("c1", "u1", "新しい", NOW)
        self.assertEqual(memory.purge_expired(NOW), 1)
        self.assertEqual(memory.count(), 2)

    def test_consent_purge_only_after_contract_plus_90_days(self):
        consent = ConsentStore()
        consent.grant("u1", "voice_transcription", NOW - 200 * DAY)
        # 契約継続中は消さない。
        self.assertEqual(consent.purge_expired(NOW, None), 0)
        # 終了後90日以内は同意証明として残す。
        ended = NOW - 90 * DAY
        self.assertEqual(consent.purge_expired(NOW, ended), 0)
        self.assertEqual(consent.count_user("u1"), 1)
        # 90日を過ぎたら消す。
        self.assertEqual(consent.purge_expired(NOW + 1, ended), 1)
        self.assertEqual(consent.count_user("u1"), 0)

    def test_deletion_request_erases_memory_and_revokes_consent(self):
        memory = MemoryStore()
        memory.record("c1", "u1", MARKER, NOW)
        memory.record("c1", "u1", "もう1件", NOW)
        memory.record("c1", "u2", "他人の記録", NOW)
        consent = ConsentStore()
        consent.grant("u1", "voice_transcription", NOW)
        sweeper = RetentionSweeper(memory, consent)

        request = sweeper.request_deletion("u1", NOW)
        self.assertEqual(request.due_at, NOW + 14 * DAY)
        completed = sweeper.process_deletion_requests(NOW + 60)
        self.assertEqual(len(completed), 1)
        self.assertEqual(completed[0].status, "completed")
        self.assertEqual(completed[0].deleted_count, 2)
        # 消し残しなし。他人の記録は残る。
        self.assertEqual(memory.count_user("u1"), 0)
        self.assertEqual(memory.count_user("u2"), 1)
        # 同意は撤回され、以後の記録対象から外れる。
        self.assertFalse(consent.is_consented("u1", "voice_transcription"))
        # 同意記録自体は証明として保持期間内は残る。
        self.assertEqual(consent.count_user("u1"), 2)
        self.assertEqual(sweeper.overdue_deletion_requests(NOW + 30 * DAY),
                         [])

    def test_deleted_text_not_in_db_file_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(pathlib.Path(tmp) / "edge.db")
            memory = MemoryStore(db)
            memory.record("c1", "u1", MARKER, NOW)
            memory.close()
            memory = MemoryStore(db)
            self.assertEqual(memory.delete_user("u1"), 1)
            memory.close()
            raw = pathlib.Path(db).read_bytes()
            wal = pathlib.Path(db + "-wal")
            if wal.exists():
                raw += wal.read_bytes()
            self.assertNotIn(MARKER.encode(), raw)


    def test_deletion_and_sweep_include_transcripts(self):
        with tempfile.TemporaryDirectory() as tmp:
            transcripts = TranscriptSink(
                pathlib.Path(tmp) / "transcripts.jsonl")
            transcripts.append({
                "at": NOW, "request_id": "r1", "speaker_id": "u1",
                "channel_id": "vc1", "text": MARKER,
                "speech_seconds": 1.0})
            transcripts.append({
                "at": NOW - 181 * DAY, "request_id": "r2",
                "speaker_id": "u2", "channel_id": "vc1",
                "text": "期限切れ", "speech_seconds": 1.0})
            transcripts.append({
                "at": NOW, "request_id": "r3", "speaker_id": "u2",
                "channel_id": "vc1", "text": "他人の記録",
                "speech_seconds": 1.0})
            memory = MemoryStore()
            memory.record("c1", "u1", "記憶", NOW)
            consent = ConsentStore()
            consent.grant("u1", "voice_transcription", NOW)
            sweeper = RetentionSweeper(
                memory, consent, transcripts=transcripts)

            sweeper.request_deletion("u1", NOW)
            completed = sweeper.process_deletion_requests(NOW + 60)
            self.assertEqual(completed[0].status, "completed")
            # 記憶1件＋文字起こし1件。消し残し確認にも含まれる。
            self.assertEqual(completed[0].deleted_count, 2)
            self.assertEqual(transcripts.count_user("u1"), 0)
            self.assertEqual(transcripts.count_user("u2"), 2)
            raw = (pathlib.Path(tmp)
                   / "transcripts.jsonl").read_bytes()
            self.assertNotIn(MARKER.encode(), raw)

            report = sweeper.run_sweep(NOW)
            self.assertEqual(report.transcripts_deleted, 1)
            self.assertEqual(transcripts.count_user("u2"), 1)

    def test_sweep_and_backup_rotation_30_days(self):
        with tempfile.TemporaryDirectory() as tmp:
            backup_dir = pathlib.Path(tmp) / "backups"
            backup_dir.mkdir()
            old = backup_dir / "old.db"
            old.write_bytes(b"old")
            os.utime(old, (NOW - 31 * DAY, NOW - 31 * DAY))
            fresh = backup_dir / "fresh.db"
            fresh.write_bytes(b"fresh")
            os.utime(fresh, (NOW - 29 * DAY, NOW - 29 * DAY))

            memory = MemoryStore()
            memory.record("c1", "u1", "古い", NOW - 181 * DAY)
            consent = ConsentStore()
            consent.grant("u1", "voice_transcription", NOW - 200 * DAY)
            sweeper = RetentionSweeper(memory, consent)
            report = sweeper.run_sweep(
                NOW, contract_ended_at=NOW - 91 * DAY,
                backup_dir=str(backup_dir))
            self.assertEqual(report.memory_deleted, 1)
            self.assertEqual(report.consent_deleted, 1)
            self.assertEqual(report.backups_deleted, 1)
            self.assertFalse(old.exists())
            self.assertTrue(fresh.exists())


class TestVoicePipeline(unittest.TestCase):
    def setUp(self):
        self.consent = ConsentStore()
        self.consent.grant("u1", "voice_transcription", NOW)
        self.pipeline = VoicePipeline(
            self.consent.is_consented, consent_role_id=ROLE,
            allowed_channels={"vc1"})

    def test_consented_speaker_accepted_audio_consumed_once(self):
        seg = segment()
        result = self.pipeline.process(seg, NOW)
        self.assertEqual(result.status, "accepted")
        self.assertEqual(result.request.consume_audio(), b"AUDIO-MARKER")
        # 取り出した後はバッファがゼロ上書きされ、再取得できない。
        self.assertEqual(bytes(seg.audio), b"\x00" * len(b"AUDIO-MARKER"))
        with self.assertRaises(RuntimeError):
            result.request.consume_audio()
        self.assertEqual(self.pipeline.stats()["accepted"], 1)

    def test_non_consented_quarantined_and_wiped(self):
        seg = segment(speaker_id="u2")  # 同意記録なし
        result = self.pipeline.process(seg, NOW)
        self.assertEqual(result.status, "quarantined_deleted")
        self.assertEqual(result.reason, "consent_record_missing")
        self.assertEqual(bytes(seg.audio), b"\x00" * len(b"AUDIO-MARKER"))
        log = self.pipeline.quarantine_log()
        self.assertEqual(len(log), 1)
        self.assertNotIn("AUDIO", repr(log))

    def test_role_missing_and_adult_unconfirmed_quarantined(self):
        result = self.pipeline.process(
            segment(speaker_roles=frozenset()), NOW)
        self.assertEqual(result.reason, "consent_role_missing")
        result = self.pipeline.process(
            segment(segment_id="s2", adult_confirmed=False), NOW)
        self.assertEqual(result.reason, "adult_not_confirmed")

    def test_overlapping_speakers_whole_segment_quarantined(self):
        seg = segment(overlapping_speaker_ids=("u2",))
        result = self.pipeline.process(seg, NOW)
        self.assertEqual(result.status, "quarantined_deleted")
        self.assertEqual(result.reason, "overlapping_speakers")
        self.assertEqual(bytes(seg.audio), b"\x00" * len(b"AUDIO-MARKER"))

    def test_revocation_during_processing_quarantined(self):
        def flipping_checker(user_id, scope, at=None, through=None):
            # 区間中は同意中、現在（直前再照会）では撤回済み。
            return at is not None

        pipeline = VoicePipeline(flipping_checker, consent_role_id=ROLE)
        seg = segment()
        result = pipeline.process(seg, NOW)
        self.assertEqual(result.reason, "consent_revoked_during_processing")
        self.assertEqual(bytes(seg.audio), b"\x00" * len(b"AUDIO-MARKER"))

    def test_channel_and_duration_guards(self):
        result = self.pipeline.process(segment(channel_id="vc9"), NOW)
        self.assertEqual(result.reason, "channel_not_allowed")
        result = self.pipeline.process(
            segment(segment_id="s2", duration_seconds=999.0), NOW)
        self.assertEqual(result.reason, "segment_too_long")


if __name__ == "__main__":
    unittest.main()
