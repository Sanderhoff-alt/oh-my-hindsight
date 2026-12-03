"""Shared PostgreSQL fixtures, audio byte builders, and mock transports for voice-memory tests."""

from __future__ import annotations

import asyncio
import io
import os
import struct
import sys
import uuid
import wave
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import contextmanager

import httpx
import pytest
from hindsight_api.config import clear_config_cache
from hindsight_ext_composite.migrations import run_extension_migrations
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

from voice_memory.migrations import MIGRATION_SCHEMA, MIGRATIONS_VERSIONS_DIR

sys.modules["_omh_voice_conftest"] = sys.modules[__name__]


def atom(tag: bytes, payload: bytes) -> bytes:
    return struct.pack(">I", 8 + len(payload)) + tag + payload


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
    return (b"\xff\xfb\x90\xc4" + (b"\x00" * (417 - 4))) * frame_count


def make_m4a_bytes(
    *, brand: bytes = b"M4A ", duration_ms: int = 1500, sample_rate: int = 48000, channels: int = 2
) -> bytes:
    ftyp = atom(b"ftyp", brand + struct.pack(">I", 0) + brand + b"mp42")
    mvhd = atom(b"mvhd", struct.pack(">IIIII", 0, 0, 0, 1000, duration_ms) + (b"\x00" * 80))
    mdhd = atom(b"mdhd", struct.pack(">IIIIHH", 0, 0, 0, 1000, duration_ms, 0))
    hdlr = atom(b"hdlr", b"\x00" * 8 + b"soun" + b"\x00" * 12)
    dec_cfg = struct.pack(">BB3sII", 0x40, 0x15, b"\x00\x00\x00", 128000, 128000)
    esds = atom(b"esds", b"\x00\x00\x00\x00\x03\x13\x00\x01\x00\x04\x0d" + dec_cfg)
    sample_entry = (
        b"\x00" * 6
        + struct.pack(">H", 1)
        + b"\x00" * 8
        + struct.pack(">HHHH", channels, 16, 0, 0)
        + struct.pack(">HH", sample_rate, 0)
    )
    stsd = atom(b"stsd", struct.pack(">II", 0, 1) + atom(b"mp4a", sample_entry + esds))
    trak = atom(b"trak", atom(b"mdia", mdhd + hdlr + atom(b"minf", atom(b"stbl", stsd))))
    return ftyp + atom(b"moov", mvhd + trak)


def qianfan_mock_client(handler: Callable[[httpx.Request], httpx.Response]) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


@contextmanager
def temp_db(admin_url: str, prefix: str = "omh_voice") -> Iterator[str]:
    db_name = f"{prefix}_{uuid.uuid4().hex[:10]}"
    eng = create_engine(admin_url, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    try:
        with eng.connect() as conn:
            conn.execute(text(f'CREATE DATABASE "{db_name}"'))
        yield make_url(admin_url).set(database=db_name).render_as_string(hide_password=False)
    finally:
        try:
            with eng.connect() as conn:
                conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}" WITH (FORCE)'))
        finally:
            eng.dispose()


@pytest.fixture(scope="session")
def pg_server_url() -> Iterator[str]:
    if env_url := os.getenv("OMH_TEST_POSTGRES_URL", "").strip():
        yield env_url
        return
    from hindsight_api.pg0 import EmbeddedPostgres

    pg0 = EmbeddedPostgres(name=f"omh-voice-suite-{os.getpid()}")
    url = asyncio.run(pg0.start())
    try:
        yield url
    finally:
        try:
            asyncio.run(pg0.stop())
        finally:
            try:
                pg0._get_pg0().drop()
            except Exception:
                pass


@pytest.fixture
def pg_db_url(pg_server_url: str) -> Iterator[str]:
    with temp_db(pg_server_url) as db_url:
        try:
            yield db_url
        finally:
            clear_config_cache()


@pytest.fixture
async def migrated_db_url(pg_db_url: str) -> AsyncIterator[str]:
    await run_extension_migrations(
        "voice_memory",
        version_locations=MIGRATIONS_VERSIONS_DIR,
        schema=MIGRATION_SCHEMA,
        database_url=pg_db_url,
    )
    yield pg_db_url
