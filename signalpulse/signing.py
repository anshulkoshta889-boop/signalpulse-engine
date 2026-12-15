"""HMAC-SHA256 signing helpers for webhooks (outbound and inbound)."""

import hashlib
import hmac
import json
import time
from typing import Any


def canonical_json(obj: Any) -> bytes:
    """Deterministic JSON encoding used for every signed body."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def sign_body(secret: str, body: bytes, timestamp: int | None = None) -> str:
    """Return ``t=<unix>,v1=<hex>`` where the MAC covers ``"<t>." + body``."""
    ts = int(time.time()) if timestamp is None else int(timestamp)
    mac = hmac.new(secret.encode("utf-8"), f"{ts}.".encode("utf-8") + body, hashlib.sha256)
    return f"t={ts},v1={mac.hexdigest()}"


def verify_signature(
    secret: str,
    body: bytes,
    header: str | None,
    tolerance_s: int = 300,
    now: float | None = None,
) -> bool:
    """Verify a ``t=..,v1=..`` header; rejects tampering and stale timestamps."""
    if not header:
        return False
    parts: dict[str, str] = {}
    for chunk in header.split(","):
        if "=" in chunk:
            key, _, val = chunk.partition("=")
            parts[key.strip()] = val.strip()
    try:
        ts = int(parts.get("t", ""))
    except ValueError:
        return False
    sig = parts.get("v1", "")
    current = time.time() if now is None else now
    if tolerance_s and abs(current - ts) > tolerance_s:
        return False
    expected = hmac.new(secret.encode("utf-8"), f"{ts}.".encode("utf-8") + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, sig)


def sign_hex(secret: str, body: bytes) -> str:
    """Plain hex HMAC-SHA256 (the Cal.com ``X-Cal-Signature-256`` style)."""
    return hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()


def verify_hex(secret: str, body: bytes, signature: str | None) -> bool:
    if not signature:
        return False
    sig = signature.strip()
    if sig.lower().startswith("sha256="):
        sig = sig[7:]
    return hmac.compare_digest(sign_hex(secret, body), sig.lower())
