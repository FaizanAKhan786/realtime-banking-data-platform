"""Avro schema serialization, wire framing, Schema Registry lookup, and compatibility checks."""

from __future__ import annotations

import io
import json
import struct
from functools import lru_cache
from pathlib import Path
from typing import Any

import fastavro
import httpx

SCHEMA_DIR = Path(__file__).resolve().parent / "avro"


class SchemaCompatibilityError(ValueError):
    """Raised when an Avro schema evolution violates BACKWARD compatibility."""


def load_avro_schema(filename: str) -> dict[str, Any]:
    """Load and parse an Avro .avsc schema file."""
    path = SCHEMA_DIR / filename
    raw = json.loads(path.read_text(encoding="utf-8"))
    return fastavro.parse_schema(raw)


def load_raw_avro_schema(filename: str) -> dict[str, Any]:
    path = SCHEMA_DIR / filename
    return json.loads(path.read_text(encoding="utf-8"))


@lru_cache(maxsize=64)
def fetch_schema_by_id(registry_url: str, schema_id: int) -> dict[str, Any]:
    """Fetch and cache parsed Avro writer schema by ID from Confluent Schema Registry."""
    url = f"{registry_url.rstrip('/')}/schemas/ids/{schema_id}"
    resp = httpx.get(url, timeout=5.0)
    resp.raise_for_status()
    schema_dict = json.loads(resp.json()["schema"])
    return fastavro.parse_schema(schema_dict)


def serialize_confluent_avro(
    record: dict[str, Any], parsed_schema: dict[str, Any], schema_id: int = 1
) -> bytes:
    """Serialize a record with Confluent Schema Registry 5-byte magic+schema_id header."""
    buf = io.BytesIO()
    buf.write(struct.pack(">bI", 0, schema_id))
    fastavro.schemaless_writer(buf, parsed_schema, record)
    return buf.getvalue()


def deserialize_confluent_avro(
    payload: bytes,
    writer_schema: dict[str, Any] | None = None,
    reader_schema: dict[str, Any] | None = None,
    registry_url: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """Deserialize Confluent-framed Avro bytes using explicit or Schema Registry writer schema."""
    if len(payload) < 5:
        raise ValueError("Payload too short to contain Confluent Avro header.")
    magic, schema_id = struct.unpack(">bI", payload[:5])
    if magic != 0:
        raise ValueError(f"Invalid Confluent Avro magic byte: {magic}")

    resolved_writer = writer_schema
    if resolved_writer is None and registry_url:
        resolved_writer = fetch_schema_by_id(registry_url, schema_id)
    if resolved_writer is None:
        raise ValueError("Either writer_schema or registry_url must be provided.")

    buf = io.BytesIO(payload[5:])
    record = fastavro.schemaless_reader(buf, resolved_writer, reader_schema)
    return schema_id, record


def _extract_fields_by_name(schema_dict: dict[str, Any]) -> dict[str, dict[str, Any]]:
    fields: dict[str, dict[str, Any]] = {}
    for field in schema_dict.get("fields", []):
        fields[field["name"]] = field
    return fields


def check_backward_compatibility(
    old_schema: dict[str, Any], new_schema: dict[str, Any]
) -> list[str]:
    """Validate BACKWARD compatibility: new_schema (reader) can read data written by old_schema."""
    issues: list[str] = []
    old_fields = _extract_fields_by_name(old_schema)
    new_fields = _extract_fields_by_name(new_schema)

    for name, fdef in new_fields.items():
        if name not in old_fields and "default" not in fdef:
            issues.append(
                f"New field '{name}' lacks a default value (breaks BACKWARD compatibility)."
            )

    def _find_record_fields(schema: dict[str, Any], target_name: str) -> dict[str, dict[str, Any]]:
        for f in schema.get("fields", []):
            ftype = f.get("type")
            candidates = ftype if isinstance(ftype, list) else [ftype]
            for c in candidates:
                if (
                    isinstance(c, dict)
                    and c.get("type") == "record"
                    and c.get("name") == target_name
                ):
                    return _extract_fields_by_name(c)
        return {}

    old_payload = _find_record_fields(old_schema, "TransactionPayload")
    new_payload = _find_record_fields(new_schema, "TransactionPayload")
    for name, fdef in new_payload.items():
        if name not in old_payload and "default" not in fdef:
            issues.append(
                f"Nested payload field '{name}' lacks a default value "
                "(breaks BACKWARD compatibility)."
            )

    return issues


def register_schema_remote(
    registry_url: str, subject: str, schema_dict: dict[str, Any], timeout: float = 5.0
) -> int:
    """Register an Avro schema with Confluent Schema Registry."""
    url = f"{registry_url.rstrip('/')}/subjects/{subject}/versions"
    resp = httpx.post(url, json={"schema": json.dumps(schema_dict)}, timeout=timeout)
    resp.raise_for_status()
    return int(resp.json()["id"])
