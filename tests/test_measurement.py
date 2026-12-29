"""Unit tests for ``lib.measurement`` helpers — focus: bad-audio-hash gate (U5).

Slice-level coverage for ``measure_preimport_state`` lives in
``tests/test_integration_slices.py::TestBadAudioHashSlice``. These tests
exercise the ``_check_bad_audio_hashes`` helper and the empty-table /
hashing-error / DB-error fall-through behavior of the gate.
"""

from __future__ import annotations

import configparser
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from lib.measurement import _check_bad_audio_hashes, _iter_audio_files
from lib.spectral_check import AlbumResult, TrackResult
from tests.fakes import FakePipelineDB


class TestAttemptSpectralAudit(unittest.TestCase):
    """Attempt audit scans ordinary HAVE and preserves lossless provenance."""

    def test_shared_owner_keeps_lookup_and_analyzer_failures_independent(self):
        from lib.measurement import (
            ExistingSpectralAuditLookup,
            collect_release_attempt_spectral_audit,
        )
        from lib.quality import SpectralAnalysisDetail

        persisted = SpectralAnalysisDetail(attempted=False)

        def resolve(_mbid):
            return ExistingSpectralAuditLookup(path="existing")

        def candidate_fails(path: str) -> SpectralAnalysisDetail:
            if path == "candidate":
                raise RuntimeError("candidate failed")
            return SpectralAnalysisDetail(attempted=True, grade="suspect")

        candidate_failure = collect_release_attempt_spectral_audit(
            "candidate",
            "mbid",
            existing_spectral_evidence=persisted,
            preserve_existing_source_spectral=False,
            analyzer=candidate_fails,
            existing_resolver=resolve,
        )[0]
        assert candidate_failure.candidate is not None
        assert candidate_failure.existing is not None
        self.assertIn("candidate failed", candidate_failure.candidate.error or "")
        self.assertEqual(candidate_failure.existing.grade, "suspect")

        def existing_fails(path: str) -> SpectralAnalysisDetail:
            if path == "existing":
                raise RuntimeError("existing failed")
            return SpectralAnalysisDetail(attempted=True, grade="genuine")

        existing_failure = collect_release_attempt_spectral_audit(
            "candidate",
            "mbid",
            existing_spectral_evidence=persisted,
            preserve_existing_source_spectral=False,
            analyzer=existing_fails,
            existing_resolver=resolve,
        )[0]
        assert existing_failure.candidate is not None
        assert existing_failure.existing is not None
        self.assertEqual(existing_failure.candidate.grade, "genuine")
        self.assertIn("existing failed", existing_failure.existing.error or "")

        def lookup_fails(_mbid):
            raise RuntimeError("lookup failed")

        lookup_failure = collect_release_attempt_spectral_audit(
            "candidate",
            "mbid",
            existing_spectral_evidence=persisted,
            preserve_existing_source_spectral=False,
            analyzer=lambda _path: SpectralAnalysisDetail(
                attempted=True,
                grade="genuine",
            ),
            existing_resolver=lookup_fails,
        )[0]
        assert lookup_failure.candidate is not None
        assert lookup_failure.existing is not None
        self.assertEqual(lookup_failure.candidate.grade, "genuine")
        self.assertIn("lookup failed", lookup_failure.existing.error or "")

    def test_ordinary_existing_mp3_is_scanned_on_disk(self):
        """Non-lossless-converted HAVE is measured from the exact files."""
        from lib.beets_db import AlbumInfo
        from lib.config import CratediggerConfig
        from lib.measurement import measure_preimport_state
        from lib.quality import SpectralAnalysisDetail
        from tests.fakes import FakeBeetsDB

        with tempfile.TemporaryDirectory() as candidate, \
             tempfile.TemporaryDirectory() as existing:
            Path(candidate, "01.mp3").write_bytes(b"candidate")
            Path(existing, "01.mp3").write_bytes(b"existing")
            beets = FakeBeetsDB()
            beets.set_album_info("mbid", AlbumInfo(
                album_id=1,
                track_count=1,
                min_bitrate_kbps=320,
                avg_bitrate_kbps=320,
                median_bitrate_kbps=320,
                is_cbr=True,
                album_path=existing,
                format="MP3",
            ))
            calls: list[str] = []

            def analyze(path: str, trim_seconds: int = 30):
                del trim_seconds
                calls.append(path)
                return AlbumResult(
                    grade="suspect" if path == existing else "genuine",
                    estimated_bitrate_kbps=(128 if path == existing else None),
                    suspect_pct=(100.0 if path == existing else 0.0),
                    tracks=[],
                    # issue #829 Phase 5 PR1 review round 2, should-fix 12:
                    # the HAVE-side capture must be carried through into
                    # measured.existing_spectral, not measured and discarded.
                    cliff_hz=(16000 if path == existing else None),
                    codec_family=("mp3" if path == existing else None),
                    ultrasonic_deficit_db=(50.0 if path == existing else None),
                    spectral_measurement_version=(2 if path == existing else None),
                )

            with patch("lib.beets_db.BeetsDB", return_value=beets), \
                 patch("lib.measurement.spectral_analyze", side_effect=analyze):
                measured = measure_preimport_state(
                    path=candidate,
                    mb_release_id="mbid",
                    label="Gespenst - The Saint",
                    download_filetype="mp3",
                    download_min_bitrate_bps=219_000,
                    download_is_vbr=False,
                    cfg=CratediggerConfig(audio_check_mode="off"),
                    existing_spectral_evidence=SpectralAnalysisDetail(
                        attempted=False,
                    ),
                )

        self.assertEqual(calls, [candidate, existing])
        assert measured.spectral_audit.existing is not None
        self.assertTrue(measured.spectral_audit.existing.attempted)
        self.assertEqual(measured.spectral_audit.existing.grade, "suspect")
        self.assertEqual(measured.spectral_audit.existing.bitrate_kbps, 128)
        assert measured.existing_spectral is not None
        self.assertEqual(measured.existing_spectral.cliff_hz, 16000)
        self.assertEqual(measured.existing_spectral.codec_family, "mp3")
        self.assertEqual(measured.existing_spectral.ultrasonic_deficit_db, 50.0)
        self.assertEqual(measured.existing_spectral.spectral_measurement_version, 2)

    def test_authorized_existing_detail_skips_have_lookup_and_analysis(self):
        """A caller-authorized HAVE fact crosses the shared audit seam once."""
        from lib.measurement import collect_release_attempt_spectral_audit
        from lib.quality import SpectralAnalysisDetail

        persisted = SpectralAnalysisDetail(
            attempted=True,
            grade="suspect",
            bitrate_kbps=128,
        )
        calls: list[str] = []

        def analyze(path: str) -> SpectralAnalysisDetail:
            calls.append(path)
            return SpectralAnalysisDetail(
                attempted=True,
                grade="genuine",
            )

        audit, lookup = collect_release_attempt_spectral_audit(
            "candidate",
            "mbid",
            existing_spectral_evidence=SpectralAnalysisDetail(
                attempted=False,
            ),
            preserve_existing_source_spectral=False,
            analyzer=analyze,
            existing_resolver=lambda _mbid: self.fail(
                "authorized HAVE reuse must not resolve Beets again"
            ),
            existing_detail=persisted,
        )

        self.assertEqual(calls, ["candidate"])
        self.assertIs(audit.existing, persisted)
        self.assertIsNone(lookup.path)

    def test_lossless_converted_have_preserves_source_without_derivative_scan(self):
        """FLAC-derived HAVE keeps source evidence and skips installed Opus."""
        from lib.beets_db import AlbumInfo
        from lib.config import CratediggerConfig
        from lib.measurement import measure_preimport_state
        from lib.quality import SpectralAnalysisDetail
        from tests.fakes import FakeBeetsDB

        with tempfile.TemporaryDirectory() as candidate, \
             tempfile.TemporaryDirectory() as existing:
            Path(candidate, "01.mp3").write_bytes(b"candidate")
            Path(existing, "01.opus").write_bytes(b"derivative")
            beets = FakeBeetsDB()
            beets.set_album_info("mbid", AlbumInfo(
                album_id=1,
                track_count=3,
                min_bitrate_kbps=122,
                avg_bitrate_kbps=127,
                median_bitrate_kbps=127,
                is_cbr=False,
                album_path=existing,
                format="Opus",
            ))
            persisted = SpectralAnalysisDetail(
                attempted=True,
                grade="likely_transcode",
                bitrate_kbps=224,
            )
            calls: list[str] = []

            def analyze(path: str, trim_seconds: int = 30):
                del trim_seconds
                calls.append(path)
                return AlbumResult(
                    grade="genuine",
                    estimated_bitrate_kbps=None,
                    suspect_pct=0.0,
                    tracks=[],
                )

            with patch("lib.beets_db.BeetsDB", return_value=beets), \
                 patch("lib.measurement.spectral_analyze", side_effect=analyze):
                measured = measure_preimport_state(
                    path=candidate,
                    mb_release_id="mbid",
                    label="Taboo VI",
                    download_filetype="mp3",
                    download_min_bitrate_bps=219_000,
                    download_is_vbr=False,
                    cfg=CratediggerConfig(audio_check_mode="off"),
                    existing_spectral_evidence=persisted,
                    preserve_existing_source_spectral=True,
                )

        self.assertEqual(calls, [candidate])
        self.assertIs(measured.spectral_audit.existing, persisted)

    def test_candidate_failure_does_not_hide_existing_measurement(self):
        from lib.measurement import collect_attempt_spectral_audit

        def analyze(path: str, trim_seconds: int = 30):
            if path == "/candidate":
                raise RuntimeError("candidate decode failed")
            return AlbumResult(
                grade="suspect",
                estimated_bitrate_kbps=128,
                suspect_pct=100.0,
                tracks=[],
            )

        with patch("lib.measurement.spectral_analyze", side_effect=analyze):
            audit = collect_attempt_spectral_audit("/candidate", "/existing")

        assert audit.candidate is not None
        assert audit.existing is not None
        self.assertEqual(audit.candidate.error, "RuntimeError: candidate decode failed")
        self.assertEqual(audit.existing.grade, "suspect")

    def test_normal_harness_collector_only_analyzes_candidate(self):
        from lib.measurement import collect_attempt_spectral_audit
        result = AlbumResult(
            grade="genuine", estimated_bitrate_kbps=None,
            suspect_pct=0.0, tracks=[],
        )
        calls: list[str] = []

        def analyze(path: str, trim_seconds: int = 30):
            calls.append(path)
            return result

        with patch("lib.measurement.spectral_analyze", side_effect=analyze):
            collect_attempt_spectral_audit(
                "/candidate",
                None,
            )
        self.assertEqual(calls, ["/candidate"])

    def test_malformed_track_preserves_album_facts_and_prior_track_detail(self):
        from lib.config import CratediggerConfig
        from lib.measurement import analyze_spectral_audit_path, measure_preimport_state

        # hf_deficit_db on the second track is deliberately the wrong type
        # (str, not float) to exercise round()'s TypeError below. Built as
        # a real TrackResult (issue #829 Phase 5 PR1 review round 2,
        # should-fix 14 — a hand-rolled SimpleNamespace stand-in silently
        # AttributeErrors on the next field this repo's real dataclass
        # gains) with the one bad field patched in via plain ``setattr``
        # afterwards, which — unlike a typed keyword argument — needs no
        # typing-escape-hatch comment (this file's typing ratchet baseline
        # is frozen, no new hatches allowed).
        malformed_track = TrackResult(
            grade="suspect", cliff_detected=True, cliff_freq_hz=17000,
            estimated_bitrate_kbps=128, error=None,
        )
        setattr(  # noqa: B010 - deliberately wrong type, see comment above
            malformed_track, "hf_deficit_db", "malformed",
        )
        result = AlbumResult(
            grade="suspect", estimated_bitrate_kbps=160,
            suspect_pct=75.0,
            tracks=[
                TrackResult(
                    grade="genuine", hf_deficit_db=20.0,
                    cliff_detected=False, cliff_freq_hz=None,
                    estimated_bitrate_kbps=None, error=None,
                ),
                malformed_track,
            ],
        )
        with patch("lib.measurement.spectral_analyze", return_value=result):
            detail = analyze_spectral_audit_path("/candidate")

        self.assertEqual(detail.grade, "suspect")
        self.assertEqual(detail.bitrate_kbps, 160)
        self.assertEqual(detail.suspect_pct, 75.0)
        self.assertEqual(len(detail.per_track), 1)
        self.assertIn("TypeError", detail.error or "")

        with tempfile.TemporaryDirectory() as candidate:
            Path(candidate, "01.mp3").write_bytes(b"candidate")
            with patch("lib.measurement.spectral_analyze", return_value=result):
                measured = measure_preimport_state(
                    path=candidate, mb_release_id="", label="test",
                    download_filetype="mp3", download_min_bitrate_bps=320_000,
                    download_is_vbr=False,
                    cfg=CratediggerConfig(audio_check_mode="off"),
                )
        self.assertIsNotNone(measured.download_spectral)
        assert measured.download_spectral is not None
        self.assertEqual(measured.download_spectral.grade, "suspect")
        self.assertEqual(measured.download_spectral.bitrate_kbps, 160)
        assert measured.spectral_audit.candidate is not None
        self.assertIn(
            "TypeError", measured.spectral_audit.candidate.error or "")

    def test_candidate_audit_failure_does_not_add_existing_decision_inputs(self):
        from lib.beets_db import AlbumInfo
        from lib.config import CratediggerConfig
        from lib.measurement import measure_preimport_state
        from lib.quality import SpectralAnalysisDetail
        from tests.fakes import FakeBeetsDB

        with tempfile.TemporaryDirectory() as candidate, \
             tempfile.TemporaryDirectory() as existing:
            Path(candidate, "01.mp3").write_bytes(b"candidate")
            Path(existing, "01.mp3").write_bytes(b"existing")
            beets = FakeBeetsDB()
            beets.set_album_info("mbid", AlbumInfo(
                album_id=1, track_count=1, min_bitrate_kbps=320,
                is_cbr=True, album_path=existing, format="MP3",
            ))
            existing_result = AlbumResult(
                grade="suspect", estimated_bitrate_kbps=128,
                suspect_pct=100.0, tracks=[],
            )

            def analyze(path: str, trim_seconds: int = 30):
                if path == candidate:
                    raise RuntimeError("candidate failed")
                return existing_result

            with patch("lib.beets_db.BeetsDB", return_value=beets), \
                 patch("lib.measurement.spectral_analyze", side_effect=analyze):
                measured = measure_preimport_state(
                    path=candidate, mb_release_id="mbid", label="test",
                    download_filetype="mp3", download_min_bitrate_bps=320_000,
                    download_is_vbr=False,
                    cfg=CratediggerConfig(audio_check_mode="off"),
                    existing_spectral_evidence=SpectralAnalysisDetail(
                        attempted=True,
                        grade="suspect",
                        bitrate_kbps=128,
                    ),
                )

        self.assertIsNone(measured.download_spectral)
        self.assertIsNone(measured.existing_min_bitrate)
        self.assertIsNone(measured.existing_spectral)
        assert measured.spectral_audit.existing is not None
        self.assertEqual(measured.spectral_audit.existing.grade, "suspect")

    def test_attempt_audit_is_not_a_quality_decision_input(self):
        from lib.measurement import collect_attempt_spectral_audit
        from lib.quality import full_pipeline_decision

        def decide():
            return full_pipeline_decision(
                is_flac=False, min_bitrate=320, is_cbr=True, is_vbr=False,
                avg_bitrate=320, spectral_grade="genuine",
                spectral_bitrate=None, existing_min_bitrate=256,
                existing_spectral_grade="genuine",
                existing_spectral_bitrate=None, existing_format="mp3",
                new_format="mp3",
            )

        before = decide()
        result = AlbumResult(
            grade="suspect", estimated_bitrate_kbps=128,
            suspect_pct=100.0, tracks=[],
        )
        with patch("lib.measurement.spectral_analyze", return_value=result):
            collect_attempt_spectral_audit("/candidate", None)
        after = decide()
        self.assertEqual(before, after)


FIXTURE_DIR = Path(__file__).parent / "fixtures" / "audio_hash"


class TestCheckBadAudioHashes(unittest.TestCase):
    """Direct tests of the per-track hash + lookup loop."""

    def test_supported_exts_match_the_hasher_exactly(self):
        """The gate's ext filter IS audio_hash's support set — both ways.

        Narrowing it silently skips reported formats; widening it (the
        mutant-runner survivor R3 on the gate-revival review round) makes
        every legitimate wav/alac album log a per-track failure on every
        measurement. Pin equality against the hasher's own format map so
        drift in either direction is loud.
        """
        from lib.audio_hash import _EXT_TO_FORMAT
        from lib.measurement import _BAD_HASH_SUPPORTED_EXTS

        self.assertEqual(
            _BAD_HASH_SUPPORTED_EXTS,
            {ext.lstrip(".") for ext in _EXT_TO_FORMAT},
        )

    def test_hits_first_match_and_returns_id_and_path(self):
        """Single-track candidate whose hash matches a seeded bad hash."""
        from lib.audio_hash import hash_audio_content
        from lib.pipeline_db import BadAudioHashInput

        db = FakePipelineDB()
        mp3 = FIXTURE_DIR / "sine_440.mp3"
        digest = hash_audio_content(mp3, "mp3")
        db.add_bad_audio_hashes(
            request_id=99,
            reported_username="curator",
            reason="exemplar bad rip",
            hashes=[BadAudioHashInput(hash_value=digest, audio_format="mp3")],
        )

        match = _check_bad_audio_hashes([mp3], db)

        self.assertIsNotNone(match)
        assert match is not None  # narrow for pyright
        self.assertEqual(match.bad_hash_id, 1)
        self.assertEqual(match.track_path, str(mp3))

    def test_returns_none_when_no_match(self):
        db = FakePipelineDB()
        match = _check_bad_audio_hashes(
            [FIXTURE_DIR / "sine_440.mp3"], db,
        )
        self.assertIsNone(match)

    def test_partial_track_match_picks_the_matching_track(self):
        """12-track candidate, only one track matches — return that track."""
        from lib.audio_hash import hash_audio_content
        from lib.pipeline_db import BadAudioHashInput

        db = FakePipelineDB()
        mp3 = FIXTURE_DIR / "sine_440.mp3"
        digest = hash_audio_content(mp3, "mp3")
        db.add_bad_audio_hashes(
            request_id=99,
            reported_username=None,
            reason=None,
            hashes=[BadAudioHashInput(hash_value=digest, audio_format="mp3")],
        )

        # 11 imaginary tracks (paths that won't exist; their hash attempts
        # will fail and be skipped) plus the real fixture last.
        paths: list[Path] = [
            FIXTURE_DIR / f"missing_track_{i:02d}.mp3" for i in range(1, 12)
        ]
        paths.append(mp3)

        match = _check_bad_audio_hashes(paths, db)
        self.assertIsNotNone(match)
        assert match is not None
        self.assertEqual(match.track_path, str(mp3))

    def test_hashing_failure_logs_and_continues(self):
        """When ``hash_audio_content`` raises, the gate continues; if no
        later track matches, returns None (gate falls through)."""
        from lib.audio_hash import AudioHashError

        db = FakePipelineDB()
        # Direct lookup mock; never reached because hashing always fails.
        with patch(
            "lib.measurement.hash_audio_content",
            side_effect=AudioHashError("boom"),
        ), patch.object(db, "lookup_bad_audio_hash") as lookup:
            match = _check_bad_audio_hashes(
                [FIXTURE_DIR / "sine_440.mp3"], db,
            )
        self.assertIsNone(match)
        lookup.assert_not_called()

    def test_db_lookup_failure_logs_and_continues(self):
        """``lookup_bad_audio_hash`` raising must not crash the gate."""
        db = FakePipelineDB()
        with patch.object(
            db, "lookup_bad_audio_hash", side_effect=RuntimeError("db down"),
        ):
            match = _check_bad_audio_hashes(
                [FIXTURE_DIR / "sine_440.mp3"], db,
            )
        self.assertIsNone(match)

    def test_skips_paths_without_extensions(self):
        """A path without an extension is skipped (not hashed)."""
        db = FakePipelineDB()
        with patch("lib.measurement.hash_audio_content") as h:
            match = _check_bad_audio_hashes(
                [Path("/tmp/no_extension")], db,
            )
        self.assertIsNone(match)
        h.assert_not_called()


class TestIterAudioFiles(unittest.TestCase):
    """Directory-walk shape — must include nested layouts (multi-disc)."""

    def test_returns_empty_when_path_missing(self):
        self.assertEqual(_iter_audio_files("/tmp/this/does/not/exist/anywhere"),
                         [])

    def test_returns_supported_files_in_fixture_dir(self):
        files = _iter_audio_files(str(FIXTURE_DIR))
        names = sorted(p.name for p in files)
        self.assertIn("sine_440.flac", names)
        self.assertIn("sine_440.mp3", names)
        self.assertIn("sine_440.m4a", names)
        self.assertIn("sine_440.ogg", names)
        self.assertIn("sine_440.opus", names)


class TestBadAudioHashGateFastPath(unittest.TestCase):
    """``measure_preimport_state`` with an empty ``bad_audio_hashes`` table.

    Issue #1471 changed what the fast path saves. Every supported file is
    hashed regardless (the digests ride the candidate evidence so a later Bad
    Rip can record the source format), but an empty table still skips every
    ``lookup_bad_audio_hash`` round trip.
    """

    def _measure(self, db: FakePipelineDB | None):
        from lib.config import CratediggerConfig
        from lib.measurement import measure_preimport_state

        cfg = CratediggerConfig(audio_check_mode="off")
        with patch("lib.measurement._needs_spectral_check", return_value=False):
            return measure_preimport_state(
                path=str(FIXTURE_DIR),
                mb_release_id="mbid-empty",
                label="Empty Table",
                download_filetype="mp3",
                download_min_bitrate_bps=320_000,
                download_is_vbr=False,
                cfg=cfg,
                bad_hash_db=db,
            )

    def test_empty_table_hashes_every_file_but_skips_lookup(self):
        from lib.audio_hash import hash_audio_content

        db = FakePipelineDB()
        m = self._measure(db)

        self.assertEqual(db.has_any_bad_audio_hashes_calls, 1)
        self.assertEqual(db.lookup_bad_audio_hash_calls, [])
        self.assertEqual(
            set(m.source_audio_hashes),
            {"sine_440.flac", "sine_440.mp3", "sine_440.m4a", "sine_440.ogg",
             "sine_440.opus"},
        )
        self.assertEqual(
            m.source_audio_hashes["sine_440.flac"],
            hash_audio_content(FIXTURE_DIR / "sine_440.flac", "flac"),
        )

    def test_populated_table_reuses_the_digests_for_lookup(self):
        """Each file is decoded once: the lookups use the stored digests."""
        from lib.pipeline_db import BadAudioHashInput

        db = FakePipelineDB()
        db.add_bad_audio_hashes(
            request_id=1, reported_username=None, reason=None,
            hashes=[BadAudioHashInput(b"\xff" * 32, "mp3")],
        )
        with patch(
            "lib.measurement.hash_audio_content",
            side_effect=lambda path, _fmt: bytes([len(path.name)]) * 32,
        ) as hashfn:
            m = self._measure(db)
        self.assertEqual(hashfn.call_count, 5)
        self.assertEqual(len(db.lookup_bad_audio_hash_calls), 5)
        self.assertIsNone(m.matched_bad_hash_id)

    def test_no_gate_port_hashes_nothing(self):
        with patch("lib.measurement.hash_audio_content") as hashfn:
            m = self._measure(None)
        hashfn.assert_not_called()
        self.assertEqual(m.source_audio_hashes, {})


class TestMeasurePreimportState(unittest.TestCase):
    """U3: ``measure_preimport_state`` produces fact-only ``PreimportMeasurement``.

    The new pure measurement helper has no decision fields. These tests
    verify the measurement fields populate correctly for representative
    fixture shapes.
    """

    def test_aac_m4a_lossless_detection_probes_each_file_once(self):
        """One measurement owns M4A classification for all downstream users."""
        from lib.config import CratediggerConfig
        from lib.measurement import (
            ExistingSpectralAuditLookup,
            measure_preimport_state,
        )

        ini = configparser.ConfigParser()
        ini["Beets Validation"] = {"audio_check": "off"}
        cfg = CratediggerConfig.from_ini(ini)
        with tempfile.TemporaryDirectory() as folder:
            paths = [Path(folder) / "01.m4a", Path(folder) / "02.m4a"]
            for path in paths:
                path.write_bytes(b"aac")
            with patch(
                "lib.measurement.ffprobe_audio_codec_name",
                return_value="aac",
            ) as codec_probe:
                measurement = measure_preimport_state(
                    path=folder,
                    mb_release_id="mbid-aac",
                    label="AAC container",
                    download_filetype="m4a",
                    download_min_bitrate_bps=None,
                    download_is_vbr=False,
                    cfg=cfg,
                    existing_spectral_resolver=(
                        lambda _release_id: ExistingSpectralAuditLookup()
                    ),
                )

        self.assertFalse(measurement.lossless_candidate)
        self.assertEqual(
            [call.args[0] for call in codec_probe.call_args_list],
            [str(path) for path in paths],
        )

    def test_m4a_codec_probe_none_or_exception_is_not_a_lossy_measurement(self):
        from lib.measurement import (
            AudioCodecProbeError,
            has_supported_lossless_audio,
        )

        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "01.m4a"
            path.write_bytes(b"unknown")

            def raises(_path: str) -> str:
                raise RuntimeError("ffprobe exploded")

            for name, probe in (("none", lambda _path: None), ("error", raises)):
                with self.subTest(name=name), self.assertRaises(
                    AudioCodecProbeError,
                ):
                    has_supported_lossless_audio(
                        "m4a",
                        [path],
                        codec_probe=probe,
                    )

    def test_audio_corrupt_short_circuits_with_facts(self):
        """audio_corrupt=True and exact failed paths must flow through."""
        from lib.config import CratediggerConfig
        from lib.measurement import measure_preimport_state
        from lib.quality import AudioToolDiagnostic, AudioValidationReport
        from lib.util import AudioValidationResult

        db = FakePipelineDB()
        cfg = CratediggerConfig(audio_check_mode="normal")
        bad_result = AudioValidationResult(
            AudioValidationReport(
                outcome="audio_corrupt",
                files_checked=1,
                files_failed=1,
                diagnostics=[
                    AudioToolDiagnostic(
                        relative_path="track01.mp3",
                        category="decode_error",
                        return_code=69,
                        stderr_excerpt="decode error",
                    ),
                ],
            ),
            failed_paths=("track01.mp3",),
        )
        with patch("lib.measurement.validate_audio", return_value=bad_result):
            m = measure_preimport_state(
                path="/tmp/does-not-exist",
                mb_release_id="mbid-corrupt",
                label="Corrupt",
                download_filetype="mp3",
                download_min_bitrate_bps=320_000,
                download_is_vbr=False,
                cfg=cfg,
                bad_hash_db=db,
            )
        self.assertTrue(m.audio_corrupt)
        self.assertEqual(m.corrupt_files, ["track01.mp3"])

    def test_audio_corrupt_carries_successful_attempt_audit_into_evidence(self):
        """#1030: an early fact must not discard a successful fresh scan."""
        from lib.config import CratediggerConfig
        from lib.measurement import (
            ExistingSpectralAuditLookup,
            measure_preimport_state,
        )
        from lib.quality import (
            AudioToolDiagnostic,
            AudioValidationReport,
            SpectralAnalysisDetail,
        )
        from lib.spectral_check import SPECTRAL_MEASUREMENT_VERSION
        from lib.util import AudioValidationResult

        bad_result = AudioValidationResult(
            AudioValidationReport(
                outcome="audio_corrupt",
                files_checked=1,
                files_failed=1,
                diagnostics=[AudioToolDiagnostic(
                    relative_path="track01.flac",
                    category="decode_error",
                    return_code=69,
                    stderr_excerpt="invalid sync code",
                )],
            ),
            failed_paths=("track01.flac",),
        )
        fresh = SpectralAnalysisDetail(
            attempted=True,
            grade="genuine",
            bitrate_kbps=96,
            spectral_measurement_version=SPECTRAL_MEASUREMENT_VERSION,
        )
        with patch("lib.measurement.validate_audio", return_value=bad_result):
            measured = measure_preimport_state(
                path="/tmp/does-not-exist",
                mb_release_id="mbid-corrupt",
                label="Corrupt",
                download_filetype="flac",
                download_min_bitrate_bps=900_000,
                download_is_vbr=False,
                cfg=CratediggerConfig(audio_check_mode="normal"),
                spectral_detail_analyzer=lambda _path: fresh,
                existing_spectral_resolver=(
                    lambda _release_id: ExistingSpectralAuditLookup()
                ),
            )

        self.assertTrue(measured.audio_corrupt)
        download_spectral = measured.download_spectral
        assert download_spectral is not None
        self.assertEqual(download_spectral.grade, "genuine")
        self.assertEqual(
            download_spectral.spectral_measurement_version,
            SPECTRAL_MEASUREMENT_VERSION,
        )

    def _corrupt_m4a_result(self):
        from lib.quality import AudioToolDiagnostic, AudioValidationReport
        from lib.util import AudioValidationResult

        return AudioValidationResult(
            AudioValidationReport(
                outcome="audio_corrupt",
                files_checked=1,
                files_failed=1,
                diagnostics=[AudioToolDiagnostic(
                    relative_path="01.m4a",
                    category="decode_error",
                    return_code=1,
                    stderr_excerpt="Stream map '0:a' matches no streams.",
                )],
            ),
            failed_paths=("01.m4a",),
        )

    def _measure_with_validation(self, folder, filetype, validation):
        from lib.config import CratediggerConfig
        from lib.measurement import (
            ExistingSpectralAuditLookup,
            measure_preimport_state,
        )
        from lib.quality import SpectralAnalysisDetail

        with patch("lib.measurement.validate_audio", return_value=validation):
            return measure_preimport_state(
                path=folder,
                mb_release_id="mbid-m4a",
                label="M4A",
                download_filetype=filetype,
                download_min_bitrate_bps=256_000,
                download_is_vbr=False,
                cfg=CratediggerConfig(audio_check_mode="normal"),
                spectral_detail_analyzer=(
                    lambda _path: SpectralAnalysisDetail(attempted=False)
                ),
                existing_spectral_resolver=(
                    lambda _release_id: ExistingSpectralAuditLookup()
                ),
            )

    def test_undecodable_m4a_is_audio_corrupt_without_codec_probe(self):
        """#1424: integrity classifies an M4A before the codec probe can crash.

        ffprobe names no codec for a file with no readable audio stream. That
        is a property of the candidate, and the integrity decode already says
        so; the probe must not turn it into a measurement crash first.
        """
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder) / "01.m4a").write_bytes(b"not audio")
            with patch(
                "lib.measurement.ffprobe_audio_codec_name",
                return_value=None,
            ) as codec_probe:
                measured = self._measure_with_validation(
                    folder, "m4a", self._corrupt_m4a_result(),
                )

        self.assertTrue(measured.audio_corrupt)
        self.assertEqual(measured.corrupt_files, ["01.m4a"])
        self.assertFalse(measured.lossless_candidate)
        codec_probe.assert_not_called()

    def test_corrupt_unambiguous_lossless_keeps_lossless_candidate(self):
        """The corrupt path still reports extension-certain lossless."""
        from lib.quality import AudioToolDiagnostic, AudioValidationReport
        from lib.util import AudioValidationResult

        corrupt = AudioValidationResult(
            AudioValidationReport(
                outcome="audio_corrupt",
                files_checked=1,
                files_failed=1,
                diagnostics=[AudioToolDiagnostic(
                    relative_path="01.flac",
                    category="decode_error",
                    return_code=69,
                    stderr_excerpt="invalid sync code",
                )],
            ),
            failed_paths=("01.flac",),
        )
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder) / "01.flac").write_bytes(b"flac")
            measured = self._measure_with_validation(folder, "flac", corrupt)

        self.assertTrue(measured.audio_corrupt)
        self.assertTrue(measured.lossless_candidate)

    def test_decodable_m4a_with_unnamed_codec_still_raises(self):
        """After a clean decode, a codec-less probe is a tool failure."""
        from lib.measurement import AudioCodecProbeError
        from lib.quality import AudioValidationReport
        from lib.util import AudioValidationResult

        passed = AudioValidationResult(
            AudioValidationReport(
                outcome="passed",
                files_checked=1,
                files_failed=0,
                diagnostics=[],
            ),
        )
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder) / "01.m4a").write_bytes(b"aac")
            with patch(
                "lib.measurement.ffprobe_audio_codec_name",
                return_value=None,
            ), self.assertRaises(AudioCodecProbeError):
                self._measure_with_validation(folder, "m4a", passed)

    def test_empty_directory_reports_zero_file_count(self):
        """No audio files → audio_file_count=0, layout='flat'."""
        from lib.config import CratediggerConfig
        from lib.measurement import measure_preimport_state

        cfg = CratediggerConfig(audio_check_mode="off")
        with patch("lib.measurement._iter_audio_files", return_value=[]), \
             patch("lib.measurement._needs_spectral_check", return_value=False):
            m = measure_preimport_state(
                path="/tmp/empty",
                mb_release_id="mbid-empty",
                label="Empty",
                download_filetype="mp3",
                download_min_bitrate_bps=320_000,
                download_is_vbr=False,
                cfg=cfg,
            )
        self.assertEqual(m.audio_file_count, 0)
        self.assertEqual(m.folder_layout, "flat")
        self.assertFalse(m.audio_corrupt)
        self.assertIsNone(m.matched_bad_hash_id)

    def test_nested_layout_detected_via_inspection(self):
        """has_nested_audio=True in the inspection → folder_layout='nested'."""
        from pathlib import Path

        from lib.config import CratediggerConfig
        from lib.measurement import LocalFileInspection, measure_preimport_state

        cfg = CratediggerConfig(audio_check_mode="off")
        # Precomputed inspection signaling nested layout.
        inspection = LocalFileInspection(
            filetype="mp3", min_bitrate_bps=320_000, is_vbr=False, has_nested_audio=True,
        )
        with patch(
                 "lib.measurement._iter_audio_files",
                 return_value=[Path("/tmp/album/CD1/01.mp3"),
                               Path("/tmp/album/CD2/01.mp3")],
             ), \
             patch("lib.measurement._needs_spectral_check", return_value=False):
            m = measure_preimport_state(
                path="/tmp/album",
                mb_release_id="mbid-nested",
                label="Nested",
                download_filetype="mp3",
                download_min_bitrate_bps=320_000,
                download_is_vbr=False,
                cfg=cfg,
                precomputed_inspection=inspection,
            )
        self.assertEqual(m.folder_layout, "nested")
        self.assertEqual(m.audio_file_count, 2)

    def test_filetype_band_and_bitrate_in_kbps(self):
        """filetype_band lowercased; min_bitrate_kbps in kbps not bps."""
        from lib.config import CratediggerConfig
        from lib.measurement import measure_preimport_state

        cfg = CratediggerConfig(audio_check_mode="off")
        with patch("lib.measurement._iter_audio_files", return_value=[]), \
             patch("lib.measurement._needs_spectral_check", return_value=False):
            m = measure_preimport_state(
                path="/tmp/album",
                mb_release_id="mbid-x",
                label="X",
                download_filetype="MP3, FLAC",
                download_min_bitrate_bps=320_000,
                download_is_vbr=False,
                cfg=cfg,
            )
        self.assertEqual(m.filetype_band, "mp3, flac")
        self.assertEqual(m.min_bitrate_kbps, 320)

    def test_positive_cd_rip_proof_skips_spectral_and_aac_authenticity(self):
        from lib.config import CratediggerConfig
        from lib.measurement import (
            ExistingSpectralAuditLookup,
            measure_preimport_state,
        )
        from lib.quality import (
            AccurateRipBitMatch,
            CdRipBitVerification,
            CdTocIdentity,
        )

        cfg = CratediggerConfig(audio_check_mode="off")
        cd_rip = CdRipBitVerification(
            toc=CdTocIdentity([0], 470, "ar-id", "mb-disc"),
            accuraterip=AccurateRipBitMatch(
                provider="accuraterip",
                url="https://www.accuraterip.com/example.bin",
                checksum_version="arv1",
                read_offset_samples=0,
                track_confidences=[8],
                track_checksums=[0x12345678],
                response_sha256="a" * 64,
            ),
        )

        with patch(
            "lib.measurement._iter_audio_files",
            return_value=[Path("/tmp/album/01.flac")],
        ), patch(
            "lib.measurement._needs_spectral_check"
        ) as spectral_gate, patch(
            "lib.measurement.inspect_local_files",
        ) as inspect_again:
            measured = measure_preimport_state(
                path="/tmp/album",
                mb_release_id="exact-release",
                label="Exact rip",
                download_filetype="flac",
                download_min_bitrate_bps=800_000,
                download_is_vbr=False,
                cfg=cfg,
                cd_rip_verify_fn=lambda _path, _cfg: cd_rip,
                spectral_detail_analyzer=lambda _path: self.fail(
                    "candidate spectral authenticity must not run"
                ),
                existing_spectral_resolver=lambda _release: (
                    ExistingSpectralAuditLookup()
                ),
                aac_lattice_measure_fn=lambda _path: self.fail(
                    "AAC authenticity must not run"
                ),
            )

        self.assertEqual(measured.cd_rip_verification, cd_rip)
        self.assertIsNone(measured.download_spectral)
        self.assertIsNone(measured.aac_lattice)
        spectral_gate.assert_not_called()
        inspect_again.assert_not_called()

    def test_nested_layout_skips_the_candidate_spectral_scan(self):
        """A nested candidate is rejected on layout, so nothing reads its
        spectral grade — issue #1378 item 3. Measured on doc2 before the
        gate: 29s for a 12-track MP3 album, 22s of it the candidate scan,
        to answer "flatten the folder"."""
        from lib.config import CratediggerConfig
        from lib.measurement import (
            ExistingSpectralAuditLookup,
            measure_preimport_state,
        )

        cfg = CratediggerConfig(audio_check_mode="off")
        with patch(
            "lib.measurement._iter_audio_files",
            return_value=[Path("/tmp/album/Disc 1/01.flac")],
        ), patch(
            "lib.measurement._needs_spectral_check"
        ) as spectral_gate:
            measured = measure_preimport_state(
                path="/tmp/album",
                mb_release_id="exact-release",
                label="Nested rip",
                download_filetype="flac",
                download_min_bitrate_bps=800_000,
                download_is_vbr=False,
                cfg=cfg,
                spectral_detail_analyzer=lambda _path: self.fail(
                    "a nested candidate must not be spectrally scanned"
                ),
                existing_spectral_resolver=lambda _release: (
                    ExistingSpectralAuditLookup()
                ),
                aac_lattice_measure_fn=lambda _path: self.fail(
                    "AAC authenticity must not run"
                ),
            )

        self.assertEqual(measured.folder_layout, "nested")
        self.assertIsNone(measured.download_spectral)
        candidate = measured.spectral_audit.candidate
        assert candidate is not None
        self.assertFalse(candidate.attempted)
        spectral_gate.assert_not_called()

    def test_nested_layout_still_collects_the_have_side(self):
        """Skipping the candidate scan must not cost the HAVE side its
        collection: the tail two-sided fill still runs, so
        ``persist_exact_current_spectral_from_attempt`` keeps its input
        (reader finding, PR #1386 — the safety argument was asserted in prose
        and pinned nowhere)."""
        from lib.config import CratediggerConfig
        from lib.measurement import (
            ExistingSpectralAuditLookup,
            measure_preimport_state,
        )
        from lib.quality import SpectralAnalysisDetail
        from lib.spectral_check import SPECTRAL_MEASUREMENT_VERSION

        cfg = CratediggerConfig(audio_check_mode="off")
        scanned: list[str] = []

        def analyze(path: str) -> SpectralAnalysisDetail:
            scanned.append(path)
            return SpectralAnalysisDetail(
                attempted=True,
                grade="genuine",
                bitrate_kbps=900,
                spectral_measurement_version=SPECTRAL_MEASUREMENT_VERSION,
            )

        with patch(
            "lib.measurement._iter_audio_files",
            return_value=[Path("/tmp/album/Disc 1/01.flac")],
        ):
            measured = measure_preimport_state(
                path="/tmp/album",
                mb_release_id="exact-release",
                label="Nested rip",
                download_filetype="flac",
                download_min_bitrate_bps=800_000,
                download_is_vbr=False,
                cfg=cfg,
                spectral_detail_analyzer=analyze,
                existing_spectral_resolver=lambda _release: (
                    ExistingSpectralAuditLookup(
                        path="/library/album", min_bitrate_kbps=900,
                    )
                ),
            )

        self.assertEqual(scanned, ["/library/album"])
        self.assertEqual(measured.existing_spectral_path, "/library/album")
        existing = measured.spectral_audit.existing
        assert existing is not None
        self.assertTrue(existing.attempted)
        candidate = measured.spectral_audit.candidate
        assert candidate is not None
        self.assertFalse(candidate.attempted)

    def test_flat_layout_still_runs_the_candidate_spectral_scan(self):
        """Must-still-work control for the nested skip above: the same
        world, one directory level flatter, is scanned as before."""
        from lib.config import CratediggerConfig
        from lib.measurement import (
            ExistingSpectralAuditLookup,
            measure_preimport_state,
        )
        from lib.quality import SpectralAnalysisDetail
        from lib.spectral_check import SPECTRAL_MEASUREMENT_VERSION

        cfg = CratediggerConfig(audio_check_mode="off")
        scanned: list[str] = []

        def analyze(path: str) -> SpectralAnalysisDetail:
            scanned.append(path)
            return SpectralAnalysisDetail(
                attempted=True,
                grade="genuine",
                bitrate_kbps=900,
                spectral_measurement_version=SPECTRAL_MEASUREMENT_VERSION,
            )

        with patch(
            "lib.measurement._iter_audio_files",
            return_value=[Path("/tmp/album/01.flac")],
        ):
            measured = measure_preimport_state(
                path="/tmp/album",
                mb_release_id="exact-release",
                label="Flat rip",
                download_filetype="flac",
                download_min_bitrate_bps=800_000,
                download_is_vbr=False,
                cfg=cfg,
                spectral_detail_analyzer=analyze,
                existing_spectral_resolver=lambda _release: (
                    ExistingSpectralAuditLookup()
                ),
            )

        self.assertEqual(measured.folder_layout, "flat")
        self.assertEqual(scanned, ["/tmp/album"])
        download_spectral = measured.download_spectral
        assert download_spectral is not None
        self.assertEqual(download_spectral.grade, "genuine")


if __name__ == "__main__":
    unittest.main()
