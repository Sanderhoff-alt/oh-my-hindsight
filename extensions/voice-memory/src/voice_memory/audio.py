"""Pure-Python audio validation and metadata inspection for voice-memory."""

from __future__ import annotations

import io
import os
import struct
import wave
from dataclasses import dataclass

from hindsight_api.engine.parsers.base import UnsupportedFileTypeError
from tinytag import TinyTag, TinyTagException

from voice_memory.config import DEFAULT_MAX_AUDIO_SECONDS, MAX_ASR_FILE_BYTES

SUPPORTED_AUDIO_EXTENSIONS: dict[str, str] = {".wav": "wav", ".mp3": "mp3", ".m4a": "m4a"}
SUPPORTED_AUDIO_CONTENT_TYPES: frozenset[str] = frozenset({
    "audio/wav", "audio/x-wav", "audio/wave", "audio/vnd.wave",
    "audio/mpeg", "audio/mp3", "audio/mp4", "audio/m4a", "audio/x-m4a",
})
UNSUPPORTED_MEDIA_EXTENSIONS: frozenset[str] = frozenset({
    ".mp4", ".mov", ".m4v", ".pcm", ".raw", ".amr", ".awb", ".ogg", ".oga",
    ".opus", ".flac", ".aac", ".wma", ".webm", ".mkv", ".avi", ".3gp", ".3g2",
})
_ACCEPTED_M4A_BRANDS: frozenset[bytes] = frozenset({b"M4A ", b"M4B "})
_DISALLOWED_NON_MP3_MAGICS: tuple[bytes, ...] = (
    b"RIFF", b"%PDF", b"PK\x03\x04", b"\x89PNG", b"fLaC", b"OggS", b"#!AMR", b"\x1a\x45\xdf\xa3",
)
_UNSUPPORTED_MAGIC_LABELS: tuple[tuple[bytes, str], ...] = (
    (b"#!AMR", "AMR"), (b"OggS", "Ogg"), (b"fLaC", "FLAC"), (b"\x1a\x45\xdf\xa3", "Matroska/WebM"),
)


@dataclass(frozen=True)
class AudioMetadata:
    """Validated pure-audio inspection result."""

    audio_format: str
    duration_seconds: float
    duration_ms: int
    sample_rate: int
    channels: int


def supports_audio_input(filename: str, content_type: str | None = None) -> bool:
    """Return True when filename or content-type indicates wav/mp3/m4a audio."""
    ext = os.path.splitext(filename)[1].lower()
    if ext in SUPPORTED_AUDIO_EXTENSIONS:
        return True
    if ext in UNSUPPORTED_MEDIA_EXTENSIONS or not content_type:
        return False
    return content_type.split(";", 1)[0].strip().lower() in SUPPORTED_AUDIO_CONTENT_TYPES


def _sniff_supported_audio_format(file_data: bytes) -> str | None:
    if len(file_data) >= 12 and file_data[:4] == b"RIFF" and file_data[8:12] == b"WAVE":
        return "wav"
    if len(file_data) >= 12 and file_data[4:8] == b"ftyp" and file_data[8:12] in _ACCEPTED_M4A_BRANDS:
        return "m4a"
    if not file_data.startswith(_DISALLOWED_NON_MP3_MAGICS) and (
        file_data.startswith(b"ID3") or (len(file_data) >= 2 and file_data[0] == 0xFF and (file_data[1] & 0xE0) == 0xE0)
    ):
        return "mp3"
    return None


def _iter_bmff_boxes(data: bytes, start: int, end: int):
    offset = start
    while offset + 8 <= end:
        size, box_type = struct.unpack_from(">I4s", data, offset)
        header_size = 8
        if size == 1:
            if offset + 16 > end:
                break
            (size,), header_size = struct.unpack_from(">Q", data, offset + 8), 16
        elif size == 0:
            size = end - offset
        if size < header_size or offset + size > end:
            break
        yield box_type, offset + header_size, offset + size
        offset += size


def _has_m4a_video_track(file_data: bytes) -> bool:
    """Walk ISO BMFF / QuickTime metadata boxes (skipping ``mdat``) to detect any ``vide`` handler."""
    for top_type, moov_s, moov_e in _iter_bmff_boxes(file_data, 0, len(file_data)):
        if top_type != b"moov":
            continue
        for c1, trak_s, trak_e in _iter_bmff_boxes(file_data, moov_s, moov_e):
            if c1 != b"trak":
                continue
            for c2, mdia_s, mdia_e in _iter_bmff_boxes(file_data, trak_s, trak_e):
                if c2 != b"mdia":
                    continue
                for c3, hdlr_s, hdlr_e in _iter_bmff_boxes(file_data, mdia_s, mdia_e):
                    if c3 == b"hdlr" and hdlr_e - hdlr_s >= 12 and file_data[hdlr_s + 8 : hdlr_s + 12] == b"vide":
                        return True
    return False


def _looks_like_unsupported_media_bytes(file_data: bytes) -> str | None:
    if len(file_data) >= 12 and file_data[4:8] == b"ftyp" and file_data[8:12] not in _ACCEPTED_M4A_BRANDS:
        return f"ISO BMFF container brand {file_data[8:12].decode('latin-1', 'replace')!r}"
    return next((label for magic, label in _UNSUPPORTED_MAGIC_LABELS if file_data.startswith(magic)), None)


def _inspect_wav(file_data: bytes, filename: str) -> AudioMetadata:
    if len(file_data) < 12 or file_data[:4] != b"RIFF" or file_data[8:12] != b"WAVE":
        raise RuntimeError(f"Invalid WAV header or spoofed extension for '{filename}'")
    try:
        with wave.open(io.BytesIO(file_data), "rb") as wf:
            if wf.getcomptype() != "NONE":
                raise RuntimeError(f"Unsupported WAV compression {wf.getcomptype()!r} for '{filename}'; PCM WAV required")
            channels, sampwidth, framerate, nframes = wf.getnchannels(), wf.getsampwidth(), wf.getframerate(), wf.getnframes()
            if channels < 1 or sampwidth not in (1, 2, 3, 4) or framerate <= 0 or nframes <= 0:
                raise RuntimeError(f"Invalid WAV stream parameters for '{filename}'")
            wf.setpos(nframes - 1)
            if len(wf.readframes(1)) != channels * sampwidth:
                raise RuntimeError(f"Truncated WAV audio payload for '{filename}'")
    except (wave.Error, EOFError) as exc:
        raise RuntimeError(f"Corrupt or truncated WAV file '{filename}': {exc}") from exc

    duration_seconds = nframes / float(framerate)
    return AudioMetadata("wav", duration_seconds, max(1, round(duration_seconds * 1000.0)), framerate, channels)


def _inspect_tinytag(file_data: bytes, filename: str, fmt: str, invalid_msg: str) -> AudioMetadata:
    ext = f".{fmt}"
    hint_name = filename if filename.lower().endswith(ext) else f"{filename}{ext}"
    try:
        tag = TinyTag.get(file_obj=io.BytesIO(file_data), filename=hint_name, tags=False, duration=True, image=False)
    except TinyTagException as exc:
        raise RuntimeError(f"Corrupt or invalid {fmt.upper()} file '{filename}': {exc}") from exc
    if not tag.duration or tag.duration <= 0 or not tag.samplerate or tag.samplerate <= 0 or not tag.channels or tag.channels < 1:
        raise RuntimeError(invalid_msg)
    dur = float(tag.duration)
    return AudioMetadata(fmt, dur, max(1, round(dur * 1000.0)), int(tag.samplerate), int(tag.channels))


def _inspect_m4a(file_data: bytes, filename: str) -> AudioMetadata:
    if len(file_data) < 12 or file_data[4:8] != b"ftyp":
        raise RuntimeError(f"Invalid M4A header or spoofed extension for '{filename}'")
    if (brand := file_data[8:12]) not in _ACCEPTED_M4A_BRANDS:
        raise RuntimeError(f"Unsupported container brand {brand.decode('latin-1', 'replace')!r} in '{filename}'; pure M4A audio required")
    if _has_m4a_video_track(file_data):
        raise RuntimeError(f"Video track is not supported inside M4A container '{filename}'")
    return _inspect_tinytag(file_data, filename, "m4a", f"M4A file '{filename}' is missing valid audio stream metadata or has zero duration")


def _inspect_mp3(file_data: bytes, filename: str) -> AudioMetadata:
    if file_data.startswith(_DISALLOWED_NON_MP3_MAGICS) or (len(file_data) >= 12 and file_data[4:8] == b"ftyp"):
        raise RuntimeError(f"Invalid MP3 content or spoofed extension for '{filename}'")
    return _inspect_tinytag(file_data, filename, "mp3", f"MP3 file '{filename}' has invalid frames or zero duration")


def inspect_audio(
    file_data: bytes,
    filename: str,
    *,
    max_audio_seconds: int = DEFAULT_MAX_AUDIO_SECONDS,
    max_file_bytes: int = MAX_ASR_FILE_BYTES,
) -> AudioMetadata:
    """Validate audio payload before calling Qianfan."""
    ext = os.path.splitext(filename)[1].lower()
    if ext in UNSUPPORTED_MEDIA_EXTENSIONS:
        raise RuntimeError(f"Unsupported media format '{ext}' for '{filename}'; accepted audio formats: wav, mp3, m4a")

    fmt = SUPPORTED_AUDIO_EXTENSIONS.get(ext) or _sniff_supported_audio_format(file_data)
    if fmt is None:
        if media_hint := _looks_like_unsupported_media_bytes(file_data):
            raise RuntimeError(f"Unsupported media content ({media_hint}) for '{filename}'; accepted audio formats: wav, mp3, m4a")
        raise UnsupportedFileTypeError(f"QianfanASRParser only supports wav, mp3, and m4a audio files (got '{filename}')")

    if not file_data:
        raise RuntimeError(f"Audio file '{filename}' is empty (0 bytes)")
    if len(file_data) > max_file_bytes:
        raise RuntimeError(f"Audio file '{filename}' is {len(file_data)} bytes, exceeding Qianfan 500 MB limit ({max_file_bytes} bytes)")

    meta = _inspect_wav(file_data, filename) if fmt == "wav" else _inspect_m4a(file_data, filename) if fmt == "m4a" else _inspect_mp3(file_data, filename)
    if meta.duration_seconds > max_audio_seconds:
        raise RuntimeError(f"Audio file '{filename}' duration {meta.duration_seconds:.2f}s exceeds limit of {max_audio_seconds}s")
    return meta
