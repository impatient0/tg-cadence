"""Stateless HMAC-SHA256 capability token codec and authorization helpers (ADR 0003)."""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import re
import time
from collections.abc import Collection, Iterable, Sequence
from typing import Literal

from pydantic import SecretStr, ValidationError

from tg_cadence.config import MIN_MCP_SECRET_BYTES
from tg_cadence.models import TokenClaims, TokenMode, is_chat_visible, is_denylisted_chat_id

__all__ = [
    "DEFAULT_DIALOG_TOKEN_TTL_SEC",
    "TokenAuthError",
    "authorize_chat",
    "authorize_mode",
    "bind_dialog_chat_id",
    "extract_bearer_token",
    "has_required_mode",
    "is_chat_authorized",
    "mint_dialog_token",
    "mint_token",
    "verify_bearer_header",
    "verify_token",
]

DEFAULT_DIALOG_TOKEN_TTL_SEC = 900

_B64URL_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_MODE_RANK: dict[TokenMode, int] = {
    "ro": 1,
    "rw": 2,
    "control": 3,
}


class TokenAuthError(Exception):
    """Raised when a capability token, Bearer header, or authorization check fails."""


def _coerce_secret(secret: bytes | bytearray | str | SecretStr) -> bytes:
    if isinstance(secret, SecretStr):
        raw = secret.get_secret_value().encode("utf-8")
    elif isinstance(secret, str):
        raw = secret.encode("utf-8")
    elif isinstance(secret, (bytes, bytearray)):
        raw = bytes(secret)
    else:
        raise ValueError("MCP_SECRET must be bytes or str")

    # ADR 0003 §1: enforce minimum 32-byte signing key on every mint and verify path.
    if len(raw) < MIN_MCP_SECRET_BYTES:
        raise ValueError(f"MCP_SECRET must be at least {MIN_MCP_SECRET_BYTES} bytes")
    return raw


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(segment: str) -> bytes:
    if not segment or not _B64URL_RE.fullmatch(segment) or len(segment) % 4 == 1:
        raise TokenAuthError("Invalid base64url token segment")
    padded = segment + ("=" * (-len(segment) % 4))
    try:
        decoded = base64.b64decode(padded.encode("ascii"), altchars=b"-_", validate=True)
    except (binascii.Error, ValueError) as exc:
        raise TokenAuthError("Invalid base64url token segment") from exc
    if _b64url_encode(decoded) != segment:
        raise TokenAuthError("Non-canonical base64url token segment")
    return decoded


def _sign_payload(secret_bytes: bytes, payload_b64_bytes: bytes) -> bytes:
    return hmac.new(secret_bytes, payload_b64_bytes, hashlib.sha256).digest()


def _resolve_now(now: int | None) -> int:
    if now is None:
        return int(time.time())
    if isinstance(now, bool) or not isinstance(now, int):
        raise ValueError("now must be an integer Unix timestamp")
    return now


def _check_denylisted_claims(
    claims: TokenClaims,
    *,
    owner_user_id: int | None = None,
    denylisted_chat_ids: Iterable[int] = (),
) -> None:
    if isinstance(claims.chats, list):
        for chat_id in claims.chats:
            # ADR 0002 §2 & ADR 0006 §2: OTP/service chats, Saved Messages, and DENYLISTED_CHAT_IDS are always denied.
            if is_denylisted_chat_id(
                chat_id,
                owner_user_id=owner_user_id,
                denylisted_chat_ids=denylisted_chat_ids,
            ):
                raise TokenAuthError(f"Token references denylisted chat_id={chat_id}")


def mint_token(
    secret: bytes | bytearray | str | SecretStr,
    chats: Literal["*"] | Sequence[int],
    mode: TokenMode,
    *,
    ttl_sec: int | None = None,
    exp: int | None = None,
    now: int | None = None,
    owner_user_id: int | None = None,
    denylisted_chat_ids: Iterable[int] = (),
    allowed_chat_ids: Collection[int] | None = None,
) -> str:
    """Mint a stateless '<payload_b64url>.<sig_b64url>' HMAC-SHA256 capability token."""
    secret_bytes = _coerce_secret(secret)

    if ttl_sec is not None and exp is not None:
        raise ValueError("Specify either ttl_sec or exp, not both")
    if ttl_sec is not None:
        if isinstance(ttl_sec, bool) or not isinstance(ttl_sec, int) or ttl_sec <= 0:
            raise ValueError("ttl_sec must be a positive integer")
        resolved_exp: int | None = _resolve_now(now) + ttl_sec
    elif exp is not None:
        if isinstance(exp, bool) or not isinstance(exp, int):
            raise ValueError("exp must be an integer Unix timestamp")
        resolved_exp = exp
    else:
        resolved_exp = None

    if chats == "*":
        normalized_chats: Literal["*"] | list[int] = "*"
    elif isinstance(chats, (str, bytes, bytearray)):
        raise ValueError("chats must be '*' or a sequence of integer chat IDs")
    else:
        normalized_chats = list(chats)

    claims = TokenClaims(chats=normalized_chats, mode=mode, exp=resolved_exp)
    if isinstance(claims.chats, list):
        for chat_id in claims.chats:
            if is_denylisted_chat_id(
                chat_id,
                owner_user_id=owner_user_id,
                denylisted_chat_ids=denylisted_chat_ids,
            ):
                raise ValueError(f"Cannot mint token for denylisted chat_id={chat_id}")
            if allowed_chat_ids is not None and chat_id not in allowed_chat_ids:
                raise ValueError(
                    f"Cannot mint token for chat_id={chat_id} outside ALLOWED_CHAT_IDS"
                )

    payload = {
        "chats": claims.chats,
        "mode": claims.mode,
        "exp": claims.exp,
    }
    payload_bytes = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    payload_b64 = _b64url_encode(payload_bytes)
    sig_b64 = _b64url_encode(_sign_payload(secret_bytes, payload_b64.encode("ascii")))
    return f"{payload_b64}.{sig_b64}"


def mint_dialog_token(
    secret: bytes | bytearray | str | SecretStr,
    chat_id: int,
    mode: Literal["ro", "rw"] = "ro",
    *,
    ttl_sec: int = DEFAULT_DIALOG_TOKEN_TTL_SEC,
    now: int | None = None,
    owner_user_id: int | None = None,
    denylisted_chat_ids: Iterable[int] = (),
    allowed_chat_ids: Collection[int] | None = None,
) -> str:
    """Mint an auto-scoped single-dialog token defaulting fail-closed to 'ro' (ADR 0003 §1, ADR 0006 §3)."""
    if mode not in ("ro", "rw"):
        raise ValueError(f"Dialog token mode must be 'ro' or 'rw', got {mode!r}")
    return mint_token(
        secret,
        [chat_id],
        mode,
        ttl_sec=ttl_sec,
        now=now,
        owner_user_id=owner_user_id,
        denylisted_chat_ids=denylisted_chat_ids,
        allowed_chat_ids=allowed_chat_ids,
    )


def verify_token(
    token: str,
    secret: bytes | bytearray | str | SecretStr,
    *,
    now: int | None = None,
    owner_user_id: int | None = None,
    denylisted_chat_ids: Iterable[int] = (),
) -> TokenClaims:
    """Verify HMAC signature, schema, denylist, and expiry; return validated TokenClaims."""
    secret_bytes = _coerce_secret(secret)

    if not isinstance(token, str) or not token or any(ch.isspace() for ch in token):
        raise TokenAuthError("Malformed token")

    parts = token.split(".")
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise TokenAuthError("Malformed token format")

    payload_b64, sig_b64 = parts
    try:
        payload_b64_bytes = payload_b64.encode("ascii")
        sig_b64_bytes = sig_b64.encode("ascii")
    except UnicodeEncodeError as exc:
        raise TokenAuthError("Malformed non-ASCII token") from exc

    # ADR 0003 §1: verify constant-time HMAC signature before decoding or parsing payload JSON.
    expected_sig_b64_bytes = _b64url_encode(_sign_payload(secret_bytes, payload_b64_bytes)).encode(
        "ascii"
    )
    if not hmac.compare_digest(sig_b64_bytes, expected_sig_b64_bytes):
        raise TokenAuthError("Invalid token signature")

    payload_bytes = _b64url_decode(payload_b64)
    try:
        payload_text = payload_bytes.decode("utf-8")
        payload_obj = json.loads(payload_text)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise TokenAuthError("Invalid token payload encoding") from exc

    if not isinstance(payload_obj, dict):
        raise TokenAuthError("Invalid token payload schema")

    try:
        claims = TokenClaims.model_validate(payload_obj)
    except ValidationError as exc:
        raise TokenAuthError("Invalid token claims") from exc

    _check_denylisted_claims(
        claims,
        owner_user_id=owner_user_id,
        denylisted_chat_ids=denylisted_chat_ids,
    )

    current_time = _resolve_now(now)
    if claims.exp is not None and current_time >= claims.exp:
        raise TokenAuthError("Token has expired")

    return claims


def extract_bearer_token(authorization: str | None) -> str:
    """Parse an HTTP 'Authorization: Bearer <token>' header (case-insensitive scheme)."""
    if not authorization or not isinstance(authorization, str):
        raise TokenAuthError("Missing Authorization header")
    if any(ch.isspace() and ch != " " for ch in authorization):
        raise TokenAuthError("Malformed Authorization header")

    parts = authorization.strip(" ").split()
    if len(parts) != 2:
        raise TokenAuthError("Authorization header must be 'Bearer <token>'")

    scheme, token = parts
    if scheme.lower() != "bearer" or not token:
        raise TokenAuthError("Authorization header must use Bearer scheme")
    return token


def verify_bearer_header(
    authorization: str | None,
    secret: bytes | bytearray | str | SecretStr,
    *,
    now: int | None = None,
    owner_user_id: int | None = None,
    denylisted_chat_ids: Iterable[int] = (),
) -> TokenClaims:
    """Extract and verify an HTTP Bearer token from an Authorization header."""
    token = extract_bearer_token(authorization)
    return verify_token(
        token,
        secret,
        now=now,
        owner_user_id=owner_user_id,
        denylisted_chat_ids=denylisted_chat_ids,
    )


def is_chat_authorized(
    claims: TokenClaims,
    chat_id: int,
    *,
    owner_user_id: int | None = None,
    denylisted_chat_ids: Iterable[int] = (),
    allowed_chat_ids: Collection[int] | None = None,
) -> bool:
    """Return True iff claims authorize chat_id and chat_id passes denylists and ALLOWED_CHAT_IDS."""
    if isinstance(chat_id, bool) or not isinstance(chat_id, int):
        return False
    # ADR 0002 §2 & ADR 0006 §2: wildcard '*' tokens still never authorize denylisted or non-allowed chats.
    if not is_chat_visible(
        chat_id,
        owner_user_id=owner_user_id,
        denylisted_chat_ids=denylisted_chat_ids,
        allowed_chat_ids=allowed_chat_ids,
    ):
        return False
    if claims.chats == "*":
        return True
    return chat_id in claims.chats


def authorize_chat(
    claims: TokenClaims,
    chat_id: int,
    *,
    owner_user_id: int | None = None,
    denylisted_chat_ids: Iterable[int] = (),
    allowed_chat_ids: Collection[int] | None = None,
) -> int:
    """Ensure claims grant access to chat_id on /mcp or /mcp/ro, returning chat_id."""
    if not is_chat_authorized(
        claims,
        chat_id,
        owner_user_id=owner_user_id,
        denylisted_chat_ids=denylisted_chat_ids,
        allowed_chat_ids=allowed_chat_ids,
    ):
        raise TokenAuthError(f"Token is not authorized for chat_id={chat_id}")
    return chat_id


def bind_dialog_chat_id(
    claims: TokenClaims,
    *,
    owner_user_id: int | None = None,
    denylisted_chat_ids: Iterable[int] = (),
    allowed_chat_ids: Collection[int] | None = None,
) -> int:
    """Bind and return the single authorized chat_id for /mcp/dialog (ADR 0003 §2B, ADR 0006 §2)."""
    if not isinstance(claims.chats, list) or len(claims.chats) != 1:
        raise TokenAuthError("Single-dialog surface requires a token scoped to exactly one chat_id")
    bound_chat_id = claims.chats[0]
    if is_denylisted_chat_id(
        bound_chat_id,
        owner_user_id=owner_user_id,
        denylisted_chat_ids=denylisted_chat_ids,
    ):
        raise TokenAuthError(f"Bound chat_id={bound_chat_id} is denylisted")
    if allowed_chat_ids is not None and bound_chat_id not in allowed_chat_ids:
        raise TokenAuthError(f"Bound chat_id={bound_chat_id} is not in ALLOWED_CHAT_IDS")
    return bound_chat_id


def has_required_mode(claims: TokenClaims, required_mode: TokenMode) -> bool:
    """Return True iff claims.mode satisfies required_mode ('ro' < 'rw' < 'control')."""
    if required_mode not in _MODE_RANK:
        raise ValueError(f"Unknown token mode: {required_mode!r}")
    return _MODE_RANK[claims.mode] >= _MODE_RANK[required_mode]


def authorize_mode(claims: TokenClaims, required_mode: TokenMode) -> TokenMode:
    """Ensure claims.mode meets required_mode ('ro' < 'rw' < 'control'), else raise TokenAuthError."""
    if not has_required_mode(claims, required_mode):
        raise TokenAuthError(
            f"Token mode '{claims.mode}' is insufficient; requires '{required_mode}'"
        )
    return claims.mode
