from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timezone
from typing import Any


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def build_event(event_type: str, producer: str, key: str | None, payload: dict[str, Any] | None = None) -> dict[str, Any]:
    """Tạo event envelope chuẩn của lab để các bài producer/consumer dùng thống nhất."""
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_version": 1,
        "occurred_at": now_iso(),
        "trace_id": str(uuid.uuid4()),
        "producer": producer,
        "key": key,
        "payload": payload or {},
    }


def encode_event(event: dict[str, Any]) -> bytes:
    return json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def decode_event(value: bytes | None) -> dict[str, Any] | None:
    if value is None:
        return None
    return json.loads(value.decode("utf-8"))


def monotonic_ms() -> float:
    return time.perf_counter() * 1000
