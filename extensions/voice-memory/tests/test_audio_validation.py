"""Audio format, container, truncation, duration, and size validation tests."""

from __future__ import annotations

import struct

import pytest
from _omh_voice_conftest import atom, make_m4a_bytes, make_mp3_bytes, make_wav_bytes
from hindsight_api.engine.parsers.base import UnsupportedFileTypeError

from voice_memory.audio import inspect_audio, supports_audio_input


@pytest.mark.parametrize(
    ("filename", "content_type", "expected"),
    [
        ("call.wav", None, True),
        ("voice.MP3", None, True),
        ("memo.m4a", None, True),
        ("upload.bin", "audio/wav", True),
        ("upload.bin", "audio/mp4; codecs=mp4a.40.2", True),
        ("recording", "audio/wav", True),
        ("report.pdf", "application/pdf", False),
        ("notes.txt", "text/plain", False),
        ("clip.mp4", "video/mp4", False),
        ("clip.mp4", "audio/mp4", False),
    ],
)
def test_supports_audio_input(filename: str, content_type: str | None, expected: bool) -> None:
    assert supports_audio_input(filename, content_type) is expected


def test_inspect_audio_accepts_valid_formats_and_sniffs_extensionless() -> None:
    wav_meta = inspect_audio(make_wav_bytes(sample_rate=48000, channels=2, duration_seconds=0.5), "stereo48.wav")
    assert (wav_meta.audio_format, wav_meta.sample_rate, wav_meta.channels, wav_meta.duration_ms) == ("wav", 48000, 2, 500)

    mp3_meta = inspect_audio(make_mp3_bytes(4), "sample.mp3")
    assert (mp3_meta.audio_format, mp3_meta.sample_rate, mp3_meta.channels) == ("mp3", 44100, 1) and mp3_meta.duration_ms > 0

    m4a_meta = inspect_audio(make_m4a_bytes(duration_ms=2500, sample_rate=48000, channels=2), "memo.m4a")
    assert (m4a_meta.audio_format, m4a_meta.sample_rate, m4a_meta.channels, m4a_meta.duration_ms) == ("m4a", 48000, 2, 2500)

    assert inspect_audio(make_wav_bytes(duration_seconds=0.5), "recording").audio_format == "wav"
    assert inspect_audio(make_mp3_bytes(4), "upload.bin").audio_format == "mp3"
    sniffed_m4a = inspect_audio(make_m4a_bytes(duration_ms=1200), "upload.bin")
    assert (sniffed_m4a.audio_format, sniffed_m4a.duration_ms) == ("m4a", 1200)


@pytest.mark.parametrize(
    ("name", "data"),
    [
        ("report.pdf", b"%PDF-1.7\nhello"),
        ("notes.txt", b"Plain text notes"),
        ("readme.md", b"# Heading\n"),
        ("slides.docx", b"PK\x03\x04dummy"),
    ],
)
def test_inspect_audio_raises_unsupported_file_type_for_documents(name: str, data: bytes) -> None:
    with pytest.raises(UnsupportedFileTypeError):
        inspect_audio(data, name)


@pytest.mark.parametrize(
    ("data", "name", "kwargs", "pattern"),
    [
        *((b"\x00\x01\x02\x03", n, {}, "Unsupported media format") for n in ("clip.mp4", "movie.mov", "raw.pcm", "voice.amr", "song.flac", "chat.ogg")),
        *((b"", n, {}, "empty") for n in ("empty.wav", "empty.mp3", "empty.m4a")),
        (b"not really wave audio", "spoof.wav", {}, "Invalid WAV header"),
        (make_wav_bytes(), "wav_renamed.mp3", {}, "Invalid MP3 content"),
        (b"plain text disguised as mp3", "text.mp3", {}, "invalid frames or zero duration"),
        (make_m4a_bytes(brand=b"isom"), "mp4_renamed.m4a", {}, "Unsupported container brand"),
        (make_wav_bytes(sample_rate=16000, channels=1, duration_seconds=1.0)[:-500], "truncated.wav", {}, "Truncated|Corrupt"),
        (make_wav_bytes(sample_rate=16000, channels=1, duration_seconds=2.0), "long.wav", {"max_audio_seconds": 1}, "exceeds limit of 1s"),
        (make_wav_bytes(sample_rate=16000, channels=1, duration_seconds=2.0), "huge.wav", {"max_file_bytes": 100}, "500 MB limit"),
    ],
)
def test_inspect_audio_rejects_unsupported_media_spoofing_truncation_and_limits(
    data: bytes, name: str, kwargs: dict[str, int], pattern: str
) -> None:
    with pytest.raises(RuntimeError, match=pattern):
        inspect_audio(data, name, **kwargs)


def test_inspect_m4a_rejects_quicktime_video_track_and_ignores_mdat_bytes() -> None:
    base_m4a = make_m4a_bytes(duration_ms=1500)
    mdat_with_decoy = atom(b"mdat", b"\x00" * 64 + b"hdlr\x00\x00\x00\x00\x00\x00\x00\x00vide" + b"\x00" * 64)
    meta = inspect_audio(base_m4a + mdat_with_decoy, "decoy_mdat.m4a")
    assert (meta.audio_format, meta.duration_ms) == ("m4a", 1500)

    qt_video_trak = atom(b"trak", atom(b"mdia", atom(b"hdlr", b"\x00\x00\x00\x00mhlrvide" + b"\x00" * 12)))
    ftyp_size = struct.unpack_from(">I", base_m4a, 0)[0]
    m4a_with_qt_video = base_m4a[:ftyp_size] + atom(b"moov", base_m4a[ftyp_size + 8 :] + qt_video_trak)
    with pytest.raises(RuntimeError, match="Video track is not supported"):
        inspect_audio(m4a_with_qt_video, "qt_video.m4a")
