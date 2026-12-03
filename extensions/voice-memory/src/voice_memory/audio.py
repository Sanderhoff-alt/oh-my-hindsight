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

SUPPORTED_AUDIO_EXTENSIONS: dict[str, str] = {
    ".wav": "wav",
    ".mp3": "mp3",
    ".m4a": "m4a",
}

SUPPORTED_AUDIO_CONTENT_TYPES: frozenset[str] = frozenset(
    {
        "audio/wav",
        "audio/x-wav",
        "audio/wave",
        "audio/vnd.wave",
        "audio/mpeg",
        "audio/mp3",
        "audio/mp4",
        "audio/m4a",
        "audio/x-m4a",
    }
)

# Recognized non-accepted media extensions: rejected immediately as RuntimeError (0 quota spent)
# so callers know the media container/codec itself is unsupported rather than falling through silently.
UNSUPPORTED_MEDIA_EXTENSIONS: frozenset[str] = frozenset(
    {
        ".mp4",
        ".mov",
        ".m4v",
        ".pcm",
        ".raw",
        ".amr",
        ".awb",
        ".ogg",
        ".oga",
        ".opus",
        ".flac",
        ".aac",
        ".wma",
        ".webm",
        ".mkv",
        ".avi",
        ".3gp",
        ".3g2",
    }
)

_ACCEPTED_M4A_BRANDS: frozenset[bytes] = frozenset({b"M4A ", b"M4B "})

_DISALLOWED_NON_MP3_MAGICS: tuple[bytes, ...] = (
    b"RIFF",
    b"%PDF",
    b"PK\x03\x04",
    b"\x89PNG",
    b"fLaC",
    b"OggS",
    b"#!AMR",
    b"\x1a\x45\xdf\xa3",  # Matroska / WebM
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
    if ext in UNSUPPORTED_MEDIA_EXTENSIONS:
        return False
    if content_type:
        mime = content_type.split(";", 1)[0].strip().lower()
        return mime in SUPPORTED_AUDIO_CONTENT_TYPES
    return False


def _sniff_supported_audio_format(file_data: bytes) -> str | None:
    """Detect supported audio container/stream format from bytes when filename lacks an audio extension."""
    if len(file_data) >= 12 and file_data[:4] == b"RIFF" and file_data[8:12] == b"WAVE":
        return "wav"
    if len(file_data) >= 12 and file_data[4:8] == b"ftyp" and file_data[8:12] in _ACCEPTED_M4A_BRANDS:
        return "m4a"
    if not file_data.startswith(_DISALLOWED_NON_MP3_MAGICS) and (
        file_data.startswith(b"ID3")
        or (len(file_data) >= 2 and file_data[0] == 0xFF and (file_data[1] & 0xE0) == 0xE0)
    ):
        return "mp3"
    return None


def _iter_bmff_boxes(data: bytes, start: int, end: int):
    """Yield ``(box_type, body_start, box_end)`` for ISO BMFF / QuickTime boxes in ``[start, end)``."""
    offset = start
    while offset + 8 <= end:
        size, box_type = struct.unpack_from(">I4s", data, offset)
        header_size = 8
        if size == 1:
            if offset + 16 > end:
                break
            (size,) = struct.unpack_from(">Q", data, offset + 8)
            header_size = 16
        elif size == 0:
            size = end - offset
        if size < header_size or offset + size > end:
            break
        yield box_type, offset + header_size, offset + size
        offset += size


def _has_m4a_video_track(file_data: bytes) -> bool:
    """Walk ISO BMFF / QuickTime metadata boxes (skipping ``mdat``) to detect any ``vide`` handler."""
    total = len(file_data)
    for top_type, moov_start, moov_end in _iter_bmff_boxes(file_data, 0, total):
        if top_type != b"moov":
            continue
        for moov_child, trak_start, trak_end in _iter_bmff_boxes(file_data, moov_start, moov_end):
            if moov_child != b"trak":
                continue
            for trak_child, mdia_start, mdia_end in _iter_bmff_boxes(file_data, trak_start, trak_end):
                if trak_child != b"mdia":
                    continue
                for mdia_child, hdlr_start, hdlr_end in _iter_bmff_boxes(file_data, mdia_start, mdia_end):
                    if mdia_child == b"hdlr" and hdlr_end - hdlr_start >= 12:
                        # FullBox: 4B version+flags, 4B pre_defined/component_type (0 or 'mhlr'), 4B handler_type
                        if file_data[hdlr_start + 8 : hdlr_start + 12] == b"vide":
                            return True
    return False


def _looks_like_unsupported_media_bytes(file_data: bytes) -> str | None:
    if len(file_data) >= 12 and file_data[4:8] == b"ftyp":
        brand = file_data[8:12]
        if brand not in _ACCEPTED_M4A_BRANDS:
            return f"ISO BMFF container brand {brand.decode('latin-1', 'replace')!r}"
    if file_data.startswith(b"#!AMR"):
        return "AMR"
    if file_data.startswith(b"OggS"):
        return "Ogg"
    if file_data.startswith(b"fLaC"):
        return "FLAC"
    if file_data.startswith(b"\x1a\x45\xdf\xa3"):
        return "Matroska/WebM"
    return None


def _inspect_wav(file_data: bytes, filename: str) -> AudioMetadata:
    if len(file_data) < 12 or file_data[:4] != b"RIFF" or file_data[8:12] != b"WAVE":
        raise RuntimeError(f"Invalid WAV header or spoofed extension for '{filename}'")
    try:
        with wave.open(io.BytesIO(file_data), "rb") as wf:
            if wf.getcomptype() != "NONE":
                raise RuntimeError(
                    f"Unsupported WAV compression {wf.getcomptype()!r} for '{filename}'; PCM WAV required"
                )
            channels = wf.getnchannels()
            sampwidth = wf.getsampwidth()
            framerate = wf.getframerate()
            nframes = wf.getnframes()
            if channels < 1 or sampwidth not in (1, 2, 3, 4) or framerate <= 0 or nframes <= 0:
                raise RuntimeError(f"Invalid WAV stream parameters for '{filename}'")
            # O(1) RAM integrity check: verify the declared final frame actually exists.
            wf.setpos(nframes - 1)
            tail = wf.readframes(1)
            if len(tail) != channels * sampwidth:
                raise RuntimeError(f"Truncated WAV audio payload for '{filename}'")
    except (wave.Error, EOFError) as exc:
        raise RuntimeError(f"Corrupt or truncated WAV file '{filename}': {exc}") from exc

    duration_seconds = nframes / float(framerate)
    duration_ms = max(1, round(duration_seconds * 1000.0))
    return AudioMetadata(
        audio_format="wav",
        duration_seconds=duration_seconds,
        duration_ms=duration_ms,
        sample_rate=framerate,
        channels=channels,
    )


def _inspect_m4a(file_data: bytes, filename: str) -> AudioMetadata:
    if len(file_data) < 12 or file_data[4:8] != b"ftyp":
        raise RuntimeError(f"Invalid M4A header or spoofed extension for '{filename}'")
    brand = file_data[8:12]
    if brand not in _ACCEPTED_M4A_BRANDS:
        raise RuntimeError(
            f"Unsupported container brand {brand.decode('latin-1', 'replace')!r} in '{filename}'; "
            "pure M4A audio required"
        )
    if _has_m4a_video_track(file_data):
        raise RuntimeError(f"Video track is not supported inside M4A container '{filename}'")

    hint_name = filename if filename.lower().endswith(".m4a") else f"{filename}.m4a"
    try:
        tag = TinyTag.get(file_obj=io.BytesIO(file_data), filename=hint_name, tags=False, duration=True, image=False)
    except TinyTagException as exc:
        raise RuntimeError(f"Corrupt or invalid M4A file '{filename}': {exc}") from exc

    if not tag.duration or tag.duration <= 0 or not tag.samplerate or tag.samplerate <= 0 or not tag.channels or tag.channels < 1:
        raise RuntimeError(f"M4A file '{filename}' is missing valid audio stream metadata or has zero duration")

    duration_ms = max(1, round(float(tag.duration) * 1000.0))
    return AudioMetadata(
        audio_format="m4a",
        duration_seconds=float(tag.duration),
        duration_ms=duration_ms,
        sample_rate=int(tag.samplerate),
        channels=int(tag.channels),
    )


def _inspect_mp3(file_data: bytes, filename: str) -> AudioMetadata:
    if file_data.startswith(_DISALLOWED_NON_MP3_MAGICS) or (
        len(file_data) >= 12 and file_data[4:8] == b"ftyp"
    ):
        raise RuntimeError(f"Invalid MP3 content or spoofed extension for '{filename}'")

    hint_name = filename if filename.lower().endswith(".mp3") else f"{filename}.mp3"
    try:
        tag = TinyTag.get(file_obj=io.BytesIO(file_data), filename=hint_name, tags=False, duration=True, image=False)
    except TinyTagException as exc:
        raise RuntimeError(f"Corrupt or invalid MP3 file '{filename}': {exc}") from exc

    if (
        not tag.duration
        or tag.duration <= 0
        or not tag.samplerate
        or tag.samplerate <= 0
        or not tag.channels
        or tag.channels < 1
    ):
        raise RuntimeError(f"MP3 file '{filename}' has invalid frames or zero duration")

    duration_ms = max(1, round(float(tag.duration) * 1000.0))
    return AudioMetadata(
        audio_format="mp3",
        duration_seconds=float(tag.duration),
        duration_ms=duration_ms,
        sample_rate=int(tag.samplerate),
        channels=int(tag.channels),
    )


def inspect_audio(
    file_data: bytes,
    filename: str,
    *,
    max_audio_seconds: int = DEFAULT_MAX_AUDIO_SECONDS,
    max_file_bytes: int = MAX_ASR_FILE_BYTES,
) -> AudioMetadata:
    """Validate audio payload before calling Qianfan.

    Raises:
        UnsupportedFileTypeError: For non-audio documents (``.pdf``, ``.txt``, etc.)
            so fallback chains such as ``qianfan_asr,markitdown`` route them elsewhere.
        RuntimeError: For empty, oversized, corrupt, spoofed, over-duration, or
            unsupported media containers (``mp4``, ``mov``, ``pcm``, ``amr``, etc.).
    """
    ext = os.path.splitext(filename)[1].lower()
    if ext in UNSUPPORTED_MEDIA_EXTENSIONS:
        raise RuntimeError(
            f"Unsupported media format '{ext}' for '{filename}'; accepted audio formats: wav, mp3, m4a"
        )

    fmt = SUPPORTED_AUDIO_EXTENSIONS.get(ext)
    if fmt is None:
        fmt = _sniff_supported_audio_format(file_data)
    if fmt is None:
        media_hint = _looks_like_unsupported_media_bytes(file_data)
        if media_hint is not None:
            raise RuntimeError(
                f"Unsupported media content ({media_hint}) for '{filename}'; accepted audio formats: wav, mp3, m4a"
            )
        raise UnsupportedFileTypeError(
            f"QianfanASRParser only supports wav, mp3, and m4a audio files (got '{filename}')"
        )

    if len(file_data) == 0:
        raise RuntimeError(f"Audio file '{filename}' is empty (0 bytes)")
    if len(file_data) > max_file_bytes:
        raise RuntimeError(
            f"Audio file '{filename}' is {len(file_data)} bytes, exceeding Qianfan 500 MB limit ({max_file_bytes} bytes)"
        )

    if fmt == "wav":
        meta = _inspect_wav(file_data, filename)
    elif fmt == "m4a":
        meta = _inspect_m4a(file_data, filename)
    else:
        meta = _inspect_mp3(file_data, filename)

    if meta.duration_seconds > max_audio_seconds:
        raise RuntimeError(
            f"Audio file '{filename}' duration {meta.duration_seconds:.2f}s exceeds limit of {max_audio_seconds}s"
        )
    return meta
