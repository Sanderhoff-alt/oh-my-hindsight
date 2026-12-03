"""Audio format, container, truncation, duration, and size validation tests."""

from __future__ import annotations

import io
import struct
import wave

import pytest
from hindsight_api.engine.parsers.base import UnsupportedFileTypeError

from voice_memory.audio import inspect_audio, supports_audio_input


def make_wav_bytes(*, sample_rate: int = 16000, channels: int = 1, duration_seconds: float = 0.25) -> bytes:
    buf = io.BytesIO()
    nframes = max(1, int(sample_rate * duration_seconds))
    with wave.open(buf, "wb") as wf:
        wf.setnchannels(channels)
        wf.setsampwidth(2)
        wf.setframerate(sample_rate)
        wf.writeframes(b"\x01\x00" * (nframes * channels))
    return buf.getvalue()


def make_mp3_bytes(frame_count: int = 4) -> bytes:
    # MPEG-1 Layer III, 128 kbps, 44.1 kHz, Mono -> 417 bytes per frame (0.02612s/frame)
    # Header: 0xFF 0xFB 0x90 0xC4 (sync + MPEG1 L3 + 128kbps + 44100Hz + Mono)
    frame = b"\xff\xfb\x90\xc4" + (b"\x00" * (417 - 4))
    return frame * frame_count


def _atom(tag: bytes, payload: bytes) -> bytes:
    return struct.pack(">I", 8 + len(payload)) + tag + payload


def make_m4a_bytes(*, brand: bytes = b"M4A ", duration_ms: int = 1500, sample_rate: int = 48000, channels: int = 2) -> bytes:
    ftyp = _atom(b"ftyp", brand + struct.pack(">I", 0) + brand + b"mp42")
    # mvhd version 0: 4B version+flags, 4B ctime, 4B mtime, 4B timescale=1000, 4B duration_ms
    mvhd = _atom(b"mvhd", struct.pack(">IIIII", 0, 0, 0, 1000, duration_ms) + (b"\x00" * 80))
    # mdhd version 0: timescale = 1000, duration = duration_ms
    mdhd = _atom(b"mdhd", struct.pack(">IIIIHH", 0, 0, 0, 1000, duration_ms, 0))
    hdlr = _atom(b"hdlr", b"\x00" * 8 + b"soun" + b"\x00" * 12)
    # Standard AudioSampleEntry (28B payload) + minimal esds atom (MPEG-4 AAC LC)
    dec_cfg = struct.pack(">BB3sII", 0x40, 0x15, b"\x00\x00\x00", 128000, 128000)
    es_desc = b"\x03\x13\x00\x01\x00\x04\x0d" + dec_cfg
    esds = _atom(b"esds", b"\x00\x00\x00\x00" + es_desc)
    sample_entry = (
        b"\x00" * 6
        + struct.pack(">H", 1)
        + b"\x00" * 8
        + struct.pack(">HHHH", channels, 16, 0, 0)
        + struct.pack(">HH", sample_rate, 0)
    )
    mp4a = _atom(b"mp4a", sample_entry + esds)
    stsd = _atom(b"stsd", struct.pack(">II", 0, 1) + mp4a)
    stbl = _atom(b"stbl", stsd)
    minf = _atom(b"minf", stbl)
    mdia = _atom(b"mdia", mdhd + hdlr + minf)
    trak = _atom(b"trak", mdia)
    moov = _atom(b"moov", mvhd + trak)
    return ftyp + moov


def test_supports_audio_input() -> None:
    assert supports_audio_input("call.wav")
    assert supports_audio_input("voice.MP3")
    assert supports_audio_input("memo.m4a")
    assert supports_audio_input("upload.bin", "audio/wav")
    assert supports_audio_input("upload.bin", "audio/mp4; codecs=mp4a.40.2")
    assert not supports_audio_input("report.pdf", "application/pdf")
    assert not supports_audio_input("notes.txt", "text/plain")
    assert not supports_audio_input("clip.mp4", "video/mp4")
    assert not supports_audio_input("clip.mp4", "audio/mp4")
    assert supports_audio_input("recording", "audio/wav")


def test_inspect_audio_accepts_valid_wav_mp3_and_48khz_stereo_m4a() -> None:
    wav_meta = inspect_audio(make_wav_bytes(sample_rate=48000, channels=2, duration_seconds=0.5), "stereo48.wav")
    assert wav_meta.audio_format == "wav"
    assert wav_meta.sample_rate == 48000
    assert wav_meta.channels == 2
    assert wav_meta.duration_ms == 500

    mp3_meta = inspect_audio(make_mp3_bytes(4), "sample.mp3")
    assert mp3_meta.audio_format == "mp3"
    assert mp3_meta.sample_rate == 44100
    assert mp3_meta.channels == 1
    assert mp3_meta.duration_ms > 0

    m4a_meta = inspect_audio(make_m4a_bytes(duration_ms=2500, sample_rate=48000, channels=2), "memo.m4a")
    assert m4a_meta.audio_format == "m4a"
    assert m4a_meta.sample_rate == 48000
    assert m4a_meta.channels == 2
    assert m4a_meta.duration_ms == 2500


def test_inspect_audio_raises_unsupported_file_type_for_documents() -> None:
    for name, data in [
        ("report.pdf", b"%PDF-1.7\nhello"),
        ("notes.txt", b"Plain text notes"),
        ("readme.md", b"# Heading\n"),
        ("slides.docx", b"PK\x03\x04dummy"),
    ]:
        with pytest.raises(UnsupportedFileTypeError):
            inspect_audio(data, name)


def test_inspect_audio_rejects_unsupported_media_spoofing_truncation_and_limits() -> None:
    # Unsupported media containers fail immediately as RuntimeError (no fallback to markitdown when explicit).
    for name in ("clip.mp4", "movie.mov", "raw.pcm", "voice.amr", "song.flac", "chat.ogg"):
        with pytest.raises(RuntimeError, match="Unsupported media format"):
            inspect_audio(b"\x00\x01\x02\x03", name)

    # Empty audio files
    for name in ("empty.wav", "empty.mp3", "empty.m4a"):
        with pytest.raises(RuntimeError, match="empty"):
            inspect_audio(b"", name)

    # Spoofed extensions
    with pytest.raises(RuntimeError, match="Invalid WAV header"):
        inspect_audio(b"not really wave audio", "spoof.wav")
    with pytest.raises(RuntimeError, match="Invalid MP3 content"):
        inspect_audio(make_wav_bytes(), "wav_renamed.mp3")
    with pytest.raises(RuntimeError, match="invalid frames or zero duration"):
        inspect_audio(b"plain text disguised as mp3", "text.mp3")
    with pytest.raises(RuntimeError, match="Unsupported container brand"):
        inspect_audio(make_m4a_bytes(brand=b"isom"), "mp4_renamed.m4a")

    # Truncated WAV payload (header promises 1s, payload cut short)
    full_wav = make_wav_bytes(sample_rate=16000, channels=1, duration_seconds=1.0)
    truncated_wav = full_wav[:-500]
    with pytest.raises(RuntimeError, match="Truncated|Corrupt"):
        inspect_audio(truncated_wav, "truncated.wav")

    # Over-duration and over-byte-limit
    wav_2s = make_wav_bytes(sample_rate=16000, channels=1, duration_seconds=2.0)
    with pytest.raises(RuntimeError, match="exceeds limit of 1s"):
        inspect_audio(wav_2s, "long.wav", max_audio_seconds=1)
    with pytest.raises(RuntimeError, match="500 MB limit"):
        inspect_audio(wav_2s, "huge.wav", max_file_bytes=100)


def test_inspect_audio_sniffs_extensionless_and_bin_audio() -> None:
    wav_meta = inspect_audio(make_wav_bytes(duration_seconds=0.5), "recording")
    assert wav_meta.audio_format == "wav"
    assert wav_meta.duration_ms == 500

    mp3_meta = inspect_audio(make_mp3_bytes(4), "upload.bin")
    assert mp3_meta.audio_format == "mp3"
    assert mp3_meta.duration_ms > 0

    m4a_meta = inspect_audio(make_m4a_bytes(duration_ms=1200), "upload.bin")
    assert m4a_meta.audio_format == "m4a"
    assert m4a_meta.duration_ms == 1200


def test_inspect_m4a_rejects_quicktime_video_track_and_ignores_mdat_bytes() -> None:
    base_m4a = make_m4a_bytes(duration_ms=1500)

    # Bytes matching hdlr...vide inside mdat must NOT falsely trigger video-track rejection.
    mdat_with_decoy = _atom(b"mdat", b"\x00" * 64 + b"hdlr\x00\x00\x00\x00\x00\x00\x00\x00vide" + b"\x00" * 64)
    meta = inspect_audio(base_m4a + mdat_with_decoy, "decoy_mdat.m4a")
    assert meta.audio_format == "m4a"
    assert meta.duration_ms == 1500

    # QuickTime-muxed video track (component_type='mhlr', handler_type='vide') inside moov/trak/mdia/hdlr MUST fail.
    qt_video_hdlr = _atom(b"hdlr", b"\x00\x00\x00\x00" + b"mhlr" + b"vide" + b"\x00" * 12)
    qt_video_trak = _atom(b"trak", _atom(b"mdia", qt_video_hdlr))
    # Insert qt_video_trak inside the existing moov box (rebuild ftyp + expanded moov)
    ftyp_size = struct.unpack_from(">I", base_m4a, 0)[0]
    ftyp = base_m4a[:ftyp_size]
    moov_body = base_m4a[ftyp_size + 8 :]
    m4a_with_qt_video = ftyp + _atom(b"moov", moov_body + qt_video_trak)
    with pytest.raises(RuntimeError, match="Video track is not supported"):
        inspect_audio(m4a_with_qt_video, "qt_video.m4a")
