"""Unit tests for generator CLI, streaming WS/SSE, and session utilities."""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from config.settings import get_settings
from database.session import build_engine, check_connection, init_schema
from generators.cli import main as generator_cli_main
from generators.stream import main as stream_cli_main


@pytest.mark.unit
def test_generator_cli_and_stream_cli(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    out_dir = tmp_path / "cli_out"
    sqlite_db = tmp_path / "cli.sqlite"

    get_settings.cache_clear()
    monkeypatch.setenv("LOCAL_SQLITE_PATH", str(sqlite_db))
    get_settings.cache_clear()

    rc = generator_cli_main(
        ["--transactions", "120", "--seed", "42", "--output-dir", str(out_dir), "--seed-db"]
    )
    assert rc == 0
    assert (out_dir / "manifest.json").exists()
    assert (out_dir / "transactions.parquet").exists()

    engine = build_engine(dsn=f"sqlite:///{sqlite_db.as_posix()}")
    init_schema(engine)
    assert check_connection(engine) is True

    stream_file = tmp_path / "cli_stream.jsonl"
    rc2 = stream_cli_main(
        ["--rate", "30", "--duration", "1", "--mode", "local", "--output-file", str(stream_file)]
    )
    assert rc2 == 0
    assert stream_file.exists()
    get_settings.cache_clear()


@pytest.mark.unit
def test_websocket_and_sse_streaming(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    duck_path = tmp_path / "ws.duckdb"
    get_settings.cache_clear()
    monkeypatch.setenv("LOCAL_DUCKDB_PATH", str(duck_path))
    get_settings.cache_clear()

    client = TestClient(create_app())
    with client.websocket_connect("/ws/live-transactions") as ws:
        msg = ws.receive_json()
        assert msg["type"] == "live_snapshot"
        assert "total_transactions" in msg

    with client.stream("GET", "/api/v1/stream/events") as resp:
        assert resp.status_code == 200
        body = "".join(resp.iter_text())
        assert "transactions_per_second" in body

    get_settings.cache_clear()
