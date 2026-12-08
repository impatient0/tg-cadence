"""Raw inbound webhook dispatcher and V2 HMAC-signed emitter (ADR 0005 §1)."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import ipaddress
import logging
import math
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import httpx
from pydantic import SecretStr

from tg_cadence.config import Settings
from tg_cadence.db import ChatNotAllowedError, DenylistedChatError, SqliteStore
from tg_cadence.humanizer import Humanizer
from tg_cadence.models import (
    ContactRecord,
    DaemonActivityWebhookPayload,
    HumanTakeoverWebhookPayload,
    MessageRecord,
    MotorPhase,
    OutboundJobRecord,
    PeerMessageWebhookPayload,
    PeerTypingWebhookPayload,
    WebhookPeerMessage,
    is_chat_visible,
)
from tg_cadence.tg_client import DEFAULT_TYPING_TTL_SEC, TelegramAdapter

__all__ = [
    "DEFAULT_HUMAN_TAKEOVER_THROTTLE_SEC",
    "DEFAULT_PEER_TYPING_REFRESH_SEC",
    "DEFAULT_RETRY_BASE_DELAY_SEC",
    "DEFAULT_WEBHOOK_TIMEOUT_SEC",
    "MAX_WEBHOOK_RETRIES",
    "WEBHOOK_SIGNATURE_HEADER",
    "WEBHOOK_SIGNATURE_V2_HEADER",
    "WEBHOOK_TIMESTAMP_HEADER",
    "WebhookDispatcher",
    "build_dialog_mcp_url",
    "format_utc_timestamp",
    "normalize_dialog_mcp_host",
    "sign_webhook_payload",
    "sign_webhook_payload_v2",
]

logger = logging.getLogger(__name__)

# ADR 0005 §1 & ADR 0004 §4: Raw webhook pacing/throttling, retry, and V2 signature defaults.
DEFAULT_PEER_TYPING_REFRESH_SEC = 4.0
DEFAULT_HUMAN_TAKEOVER_THROTTLE_SEC = 5.0
MAX_WEBHOOK_RETRIES = 3
DEFAULT_RETRY_BASE_DELAY_SEC = 1.0
DEFAULT_WEBHOOK_TIMEOUT_SEC = 10.0
WEBHOOK_SIGNATURE_HEADER = "X-Tg-Cadence-Signature"
WEBHOOK_TIMESTAMP_HEADER = "X-Webhook-Timestamp"
WEBHOOK_SIGNATURE_V2_HEADER = "X-Webhook-Signature-V2"
_TAKEOVER_TRIGGER_PRIORITY: dict[str, int] = {
    "read_receipt": 1,
    "draft": 2,
    "outgoing_message": 3,
}
_UNSET = object()


def normalize_dialog_mcp_host(host: str) -> str:
    """Normalize bind host into a reachable client host, bracketing IPv6 addresses."""
    cleaned = host.strip()
    if not cleaned:
        return "127.0.0.1"
    unbracketed = cleaned[1:-1] if cleaned.startswith("[") and cleaned.endswith("]") else cleaned
    if unbracketed == "0.0.0.0":
        return "127.0.0.1"
    if unbracketed in ("::", "0:0:0:0:0:0:0:0"):
        return "[::1]"
    try:
        addr = ipaddress.ip_address(unbracketed)
    except ValueError:
        return cleaned
    if addr.version == 6:
        if addr.is_unspecified:
            return "[::1]"
        return f"[{addr.compressed}]"
    if addr.is_unspecified:
        return "127.0.0.1"
    return str(addr)


def build_dialog_mcp_url(
    settings: Settings,
    *,
    host: str | None = None,
    port: int | None = None,
) -> str:
    """Resolve dialog_mcp_url from explicit override or effective serve host/port (ADR 0003 & 0004)."""
    if settings.dialog_mcp_url is not None:
        return settings.dialog_mcp_url
    raw_host = host if host is not None else settings.mcp_host
    effective_port = port if port is not None else settings.mcp_port
    normalized_host = normalize_dialog_mcp_host(raw_host)
    return f"http://{normalized_host}:{effective_port}/mcp/dialog"


def _coerce_webhook_secret(secret: bytes | bytearray | str | SecretStr) -> bytes:
    if isinstance(secret, SecretStr):
        secret_bytes = secret.get_secret_value().encode("utf-8")
    elif isinstance(secret, str):
        secret_bytes = secret.encode("utf-8")
    elif isinstance(secret, (bytes, bytearray)):
        secret_bytes = bytes(secret)
    else:
        raise ValueError("WEBHOOK_SECRET must be bytes or str")

    if not secret_bytes:
        raise ValueError("WEBHOOK_SECRET must not be empty")
    return secret_bytes


def sign_webhook_payload(
    secret: bytes | bytearray | str | SecretStr,
    body: bytes,
) -> str:
    """Compute 'sha256=<hex>' HMAC-SHA256 signature over raw UTF-8 JSON body bytes (ADR 0004 §4)."""
    secret_bytes = _coerce_webhook_secret(secret)
    digest = hmac.new(secret_bytes, body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def sign_webhook_payload_v2(
    secret: bytes | bytearray | str | SecretStr,
    timestamp: int | str,
    body: bytes,
) -> str:
    """Compute bare lowercase hex HMAC-SHA256 over '<timestamp>.<raw_body>' (ADR 0004 §4)."""
    secret_bytes = _coerce_webhook_secret(secret)
    if isinstance(timestamp, bool) or not isinstance(timestamp, (int, str)):
        raise ValueError("timestamp must be a non-empty str or int")
    if isinstance(timestamp, int):
        if timestamp < 0:
            raise ValueError("timestamp must be non-negative")
        ts_str = str(timestamp)
    else:
        if not timestamp or not timestamp.strip():
            raise ValueError("timestamp must not be empty")
        ts_str = timestamp
    signed_payload = f"{ts_str}.".encode("utf-8") + body
    return hmac.new(secret_bytes, signed_payload, hashlib.sha256).hexdigest()


def format_utc_timestamp(unix_ts: int) -> str:
    """Format an integer Unix timestamp as ISO-8601 UTC with 'Z' suffix."""
    return datetime.fromtimestamp(unix_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class _PeerTypingEmitState:
    """Per-chat edge and throttle tracker for peer_typing webhooks (ADR 0005 §1)."""

    active: bool = False
    last_emit_mono: float = 0.0
    expires_mono: float = 0.0


class WebhookDispatcher:
    """Immediate V2-signed raw inbound webhook dispatcher (ADR 0005 §1)."""

    def __init__(
        self,
        settings: Settings,
        store: SqliteStore,
        adapter: TelegramAdapter,
        *,
        humanizer: Humanizer | None = None,
        host: str | None = None,
        port: int | None = None,
        http_client: httpx.AsyncClient | None = None,
        sleep_fn: Callable[[float], Awaitable[Any]] = asyncio.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
        wall_time_fn: Callable[[], float] = time.time,
        max_retries: int = MAX_WEBHOOK_RETRIES,
        retry_base_delay_sec: float = DEFAULT_RETRY_BASE_DELAY_SEC,
        request_timeout_sec: float = DEFAULT_WEBHOOK_TIMEOUT_SEC,
        peer_typing_refresh_sec: float = DEFAULT_PEER_TYPING_REFRESH_SEC,
        human_takeover_throttle_sec: float = DEFAULT_HUMAN_TAKEOVER_THROTTLE_SEC,
    ) -> None:
        if max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        if retry_base_delay_sec < 0.0:
            raise ValueError("retry_base_delay_sec must be >= 0")
        if request_timeout_sec <= 0.0:
            raise ValueError("request_timeout_sec must be > 0")
        if peer_typing_refresh_sec < 0.0:
            raise ValueError("peer_typing_refresh_sec must be >= 0")
        if human_takeover_throttle_sec < 0.0:
            raise ValueError("human_takeover_throttle_sec must be >= 0")

        self.settings = settings
        self.store = store
        self.adapter = adapter
        self.humanizer = humanizer
        self._host = host
        self._port = port
        self._http_client = http_client
        self._owns_http_client = http_client is None
        self._sleep = sleep_fn
        self._monotonic = monotonic_fn
        self._wall_time = wall_time_fn
        self._max_retries = max_retries
        self._retry_base_delay_sec = retry_base_delay_sec
        self._request_timeout_sec = request_timeout_sec
        self._peer_typing_refresh_sec = peer_typing_refresh_sec
        self._human_takeover_throttle_sec = human_takeover_throttle_sec

        # ADR 0004 §4 / ADR 0005 §1 / ADR 0006 §4: Fail closed if webhook_url is configured without webhook_secret.
        if settings.webhook_url is not None:
            self._webhook_secret: bytes | None = settings.require_webhook_secret()
        else:
            self._webhook_secret = None

        self._delivery_tasks: set[asyncio.Task[None]] = set()
        self._peer_typing_state: dict[int, _PeerTypingEmitState] = {}
        self._last_takeover_sent: dict[int, tuple[float, str]] = {}
        self._chat_locks: dict[int, asyncio.Lock] = {}
        self._daemon_activity_locks: dict[int, asyncio.Lock] = {}
        self._started = False
        self._closing = False
        self._callbacks_registered = False

    @property
    def is_enabled(self) -> bool:
        """Return True when WEBHOOK_URL is configured."""
        return self.settings.webhook_url is not None

    @property
    def is_started(self) -> bool:
        """Return True when dispatcher is started and not closing."""
        return self._started and not self._closing

    async def __aenter__(self) -> WebhookDispatcher:
        await self.start()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    def _resolve_owner_user_id(self) -> int | None:
        if self.adapter.owner_user_id is not None:
            return self.adapter.owner_user_id
        if self.store.owner_user_id is not None:
            return self.store.owner_user_id
        return self.settings.owner_user_id

    def _ensure_http_client(self) -> httpx.AsyncClient:
        if self._http_client is None:
            self._http_client = httpx.AsyncClient(timeout=self._request_timeout_sec)
            self._owns_http_client = True
        return self._http_client

    async def start(self) -> None:
        """Bind adapter callbacks when WEBHOOK_URL is configured (no-op otherwise)."""
        if self._started and not self._closing:
            return
        self._closing = False
        if not self.is_enabled:
            self._started = True
            return

        self._webhook_secret = self.settings.require_webhook_secret()
        self._ensure_http_client()
        if not self._callbacks_registered:
            self.adapter.on_peer_message(self.on_peer_message)
            self.adapter.on_peer_message_edited(self.on_peer_message_edited)
            self.adapter.on_peer_typing(self.on_peer_typing)
            self.adapter.on_human_takeover(self.on_human_takeover)
            if self.humanizer is not None:
                self.humanizer.on_daemon_activity(self.on_daemon_activity)
            self._callbacks_registered = True
        self._started = True

    async def close(self) -> None:
        """Cancel all in-flight webhook deliveries and close owned HTTP client."""
        self._closing = True
        self._started = False

        tasks = list(self._delivery_tasks)
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        self._delivery_tasks.clear()
        self._peer_typing_state.clear()
        self._last_takeover_sent.clear()
        self._daemon_activity_locks.clear()

        if self._owns_http_client and self._http_client is not None:
            client = self._http_client
            self._http_client = None
            await client.aclose()

    async def wait_for_idle(self) -> None:
        """Await all currently scheduled webhook delivery tasks until idle."""
        while True:
            tasks = [task for task in self._delivery_tasks if not task.done()]
            if not tasks:
                return
            await asyncio.gather(*tasks, return_exceptions=True)

    @staticmethod
    def _is_valid_peer_chat_id(chat_id: Any) -> bool:
        return not isinstance(chat_id, bool) and isinstance(chat_id, int) and chat_id > 0

    def _is_suppressed_contact(self, chat_id: int, contact: ContactRecord | None) -> bool:
        """Evaluate pre-flight contact existence for peer_message and peer_typing (Cadence Protocol v1.6 §3).

        Never suppresses on human_active_in_chat_recently: Envoy owns behavioral takeover blackouts.
        """
        return contact is None

    async def on_peer_message(self, chat_id: int, message: MessageRecord) -> None:
        """Emit an immediate peer_message webhook for a non-suppressed incoming peer message."""
        await self._emit_peer_message(chat_id, message, is_edit=False, previous_text=None)

    async def on_peer_message_edited(
        self,
        chat_id: int,
        message: MessageRecord,
        previous_text: str | None = None,
    ) -> None:
        """Emit an immediate peer_message webhook for a gated on-screen peer edit."""
        await self._emit_peer_message(
            chat_id, message, is_edit=True, previous_text=previous_text
        )

    async def _emit_peer_message(
        self,
        chat_id: int,
        message: MessageRecord,
        *,
        is_edit: bool,
        previous_text: str | None,
    ) -> None:
        if self._closing or not self.is_enabled:
            return
        if not self._is_valid_peer_chat_id(chat_id):
            return

        owner_user_id = self._resolve_owner_user_id()
        # ADR 0002 §2 & ADR 0006 §2: Never emit webhooks for denylisted chats or chats outside ALLOWED_CHAT_IDS.
        if not is_chat_visible(
            chat_id,
            owner_user_id=owner_user_id,
            denylisted_chat_ids=self.settings.denylisted_chat_ids,
            allowed_chat_ids=self.settings.allowed_chat_ids,
        ):
            return
        if message.chat_id != chat_id or message.is_outgoing or message.origin != "peer":
            return

        try:
            contact = await self.store.get_contact(chat_id)
        except (DenylistedChatError, ChatNotAllowedError):
            return

        if self._closing:
            return
        if self._is_suppressed_contact(chat_id, contact):
            return
        assert contact is not None

        unread_count = await self.store.get_unread_count(
            chat_id, read_inbox_max_id=contact.read_inbox_max_id
        )
        aborted_draft = await self.store.get_last_aborted_draft(chat_id)
        if self._closing:
            return

        # Clear cached typing state so a peer's subsequent message typing starts a fresh False -> True edge.
        self._peer_typing_state.pop(chat_id, None)

        daemon_in_chat, last_daemon_in_chat_at = (
            self.humanizer.get_daemon_chat_focus(chat_id)
            if self.humanizer is not None
            else (False, None)
        )

        # ADR 0005 §1 & ADR 0006 §4: Tokenless, policy-free peer_message webhook payload.
        payload = PeerMessageWebhookPayload(
            event="peer_message",
            chat_id=chat_id,
            display_name=contact.display_name,
            username=contact.username,
            unread_count=unread_count,
            daemon_in_chat=daemon_in_chat,
            last_daemon_in_chat_at=last_daemon_in_chat_at,
            message=WebhookPeerMessage(
                msg_id=message.msg_id,
                text=message.text,
                reply_to_msg_id=message.reply_to_msg_id,
                media_type=message.media_type,
                media_meta=message.media_meta,
                timestamp=format_utc_timestamp(message.timestamp),
                edited=is_edit,
                previous_text=previous_text if is_edit else None,
            ),
            aborted_draft=aborted_draft,
        )
        raw_body = payload.model_dump_json().encode("utf-8")
        self._spawn_delivery_task(chat_id, "peer_message", raw_body)

    async def on_peer_typing(
        self,
        chat_id: int,
        typing: bool,
        expires_in_sec: float = DEFAULT_TYPING_TTL_SEC,
    ) -> None:
        """Emit edge-triggered and throttled peer_typing webhooks for non-suppressed chats (ADR 0005 §1)."""
        if self._closing or not self.is_enabled:
            return
        if not self._is_valid_peer_chat_id(chat_id):
            return
        if not isinstance(typing, bool):
            raise ValueError("typing must be a boolean")

        owner_user_id = self._resolve_owner_user_id()
        # ADR 0002 §2 & ADR 0006 §2: Never emit webhooks for denylisted chats or chats outside ALLOWED_CHAT_IDS.
        if not is_chat_visible(
            chat_id,
            owner_user_id=owner_user_id,
            denylisted_chat_ids=self.settings.denylisted_chat_ids,
            allowed_chat_ids=self.settings.allowed_chat_ids,
        ):
            return

        if typing:
            if isinstance(expires_in_sec, bool) or not isinstance(expires_in_sec, (int, float)):
                raise ValueError("expires_in_sec must be a finite non-negative number")
            effective_ttl = float(expires_in_sec)
            if not math.isfinite(effective_ttl) or effective_ttl < 0.0:
                raise ValueError("expires_in_sec must be a finite non-negative number")
        else:
            effective_ttl = 0.0

        lock = self._chat_locks.setdefault(chat_id, asyncio.Lock())
        async with lock:
            if self._closing:
                return
            try:
                contact = await self.store.get_contact(chat_id)
            except (DenylistedChatError, ChatNotAllowedError):
                return

            if self._closing:
                return
            if self._is_suppressed_contact(chat_id, contact):
                return

            now_mono = self._monotonic()
            state = self._peer_typing_state.get(chat_id)
            was_active = state is not None and state.active and now_mono < state.expires_mono

            if typing:
                if not was_active:
                    # ADR 0005 §1: Emit immediately on False -> True edge.
                    self._peer_typing_state[chat_id] = _PeerTypingEmitState(
                        active=True,
                        last_emit_mono=now_mono,
                        expires_mono=now_mono + effective_ttl,
                    )
                else:
                    assert state is not None
                    state.expires_mono = now_mono + effective_ttl
                    if (now_mono - state.last_emit_mono) < self._peer_typing_refresh_sec:
                        return
                    # ADR 0005 §1: Refresh ongoing typing at most once per ~4.0s.
                    state.last_emit_mono = now_mono
            else:
                self._peer_typing_state.pop(chat_id, None)
                if not was_active:
                    return

            # ADR 0005 §1: peer_typing never mints dialog tokens or queries aborted_draft.
            payload = PeerTypingWebhookPayload(
                event="peer_typing",
                chat_id=chat_id,
                typing=typing,
                expires_in_sec=effective_ttl,
            )
            raw_body = payload.model_dump_json().encode("utf-8")
            self._spawn_delivery_task(chat_id, "peer_typing", raw_body)

    async def on_human_takeover(self, chat_id: int, trigger_reason: str) -> None:
        """Emit coalesced/throttled human_takeover webhook for visible chats (ADR 0005 §1, Cadence Protocol v1.6 §3.3)."""
        if not self._is_valid_peer_chat_id(chat_id):
            return

        if self._closing or not self.is_enabled:
            return

        owner_user_id = self._resolve_owner_user_id()
        if not is_chat_visible(
            chat_id,
            owner_user_id=owner_user_id,
            denylisted_chat_ids=self.settings.denylisted_chat_ids,
            allowed_chat_ids=self.settings.allowed_chat_ids,
        ):
            return

        lock = self._chat_locks.setdefault(chat_id, asyncio.Lock())
        async with lock:
            if self._closing:
                return
            try:
                contact = await self.store.get_contact(chat_id)
            except (DenylistedChatError, ChatNotAllowedError):
                return

            if self._closing:
                return
            # ADR 0006 §4 & Cadence Protocol v1.6 §3: Suppress human_takeover only on visibility blocks.

            now_mono = self._monotonic()
            last_entry = self._last_takeover_sent.get(chat_id)
            if last_entry is not None:
                last_sent_mono, last_reason = last_entry
                if (now_mono - last_sent_mono) < self._human_takeover_throttle_sec:
                    # Coalesce rapid same-or-lower-tier takeover signals (e.g. draft keystrokes or
                    # read_receipt after outgoing_message), while allowing higher-tier upgrades
                    # (e.g. draft -> outgoing_message) so Envoy upgrades blackout tier and clears pause.
                    prev_prio = _TAKEOVER_TRIGGER_PRIORITY.get(last_reason, 0)
                    curr_prio = _TAKEOVER_TRIGGER_PRIORITY.get(trigger_reason, 0)
                    if curr_prio <= prev_prio:
                        return
            self._last_takeover_sent[chat_id] = (now_mono, trigger_reason)

            last_human_activity_at = (
                contact.last_human_activity_at
                if contact is not None and contact.last_human_activity_at is not None
                else int(self._wall_time())
            )
            adapter_until = self.adapter.human_takeover_until(
                chat_id, persisted_last_human_activity_at=last_human_activity_at
            )
            human_takeover_until = (
                adapter_until
                if adapter_until is not None
                else int(last_human_activity_at + self.settings.human_takeover_cooldown_sec)
            )
            payload = HumanTakeoverWebhookPayload(
                event="human_takeover",
                chat_id=chat_id,
                trigger_reason=trigger_reason,
                last_human_activity_at=last_human_activity_at,
                human_takeover_until=human_takeover_until,
            )
            raw_body = payload.model_dump_json().encode("utf-8")
            self._spawn_delivery_task(chat_id, "human_takeover", raw_body)

    def on_daemon_activity(self, payload: DaemonActivityWebhookPayload) -> None:
        """Humanizer callback scheduling a non-blocking V2-signed daemon_activity webhook."""
        self.schedule_daemon_activity(payload.chat_id, payload=payload)

    def schedule_daemon_activity(
        self,
        chat_id: int,
        *,
        daemon_in_chat: bool | object = _UNSET,
        daemon_typing: bool | object = _UNSET,
        motor_phase: MotorPhase | object = _UNSET,
        viewport_hold_remaining_sec: float | None | object = _UNSET,
        last_daemon_in_chat_at: int | None | object = _UNSET,
        active_outbound_job: OutboundJobRecord | None | object = _UNSET,
        latest_msg_id: int | None = None,
        timestamp: int | None = None,
        payload: DaemonActivityWebhookPayload | None = None,
    ) -> bool:
        """Validate visibility fuses and schedule a non-blocking V2-signed daemon_activity webhook (Cadence Protocol v1.5 §3.4)."""
        if self._closing or not self.is_enabled:
            return False
        target_chat_id = payload.chat_id if payload is not None else chat_id
        if not self._is_valid_peer_chat_id(target_chat_id):
            return False

        owner_user_id = self._resolve_owner_user_id()
        # Cadence Protocol v1.5 §3: Suppress daemon_activity only for denylisted chats or chats outside
        # ALLOWED_CHAT_IDS; never suppress on human_active_in_chat_recently.
        if not is_chat_visible(
            target_chat_id,
            owner_user_id=owner_user_id,
            denylisted_chat_ids=self.settings.denylisted_chat_ids,
            allowed_chat_ids=self.settings.allowed_chat_ids,
        ):
            return False

        if payload is None:
            telemetry = (
                self.humanizer.get_daemon_chat_telemetry(target_chat_id)
                if self.humanizer is not None
                else None
            )
            resolved_in_chat = (
                telemetry.daemon_in_chat if telemetry is not None else False
            ) if daemon_in_chat is _UNSET else daemon_in_chat
            resolved_typing = (
                telemetry.daemon_typing if telemetry is not None else False
            ) if daemon_typing is _UNSET else daemon_typing
            resolved_phase = (
                telemetry.motor_phase if telemetry is not None else "idle"
            ) if motor_phase is _UNSET else motor_phase
            resolved_hold = (
                telemetry.viewport_hold_remaining_sec if telemetry is not None else None
            ) if viewport_hold_remaining_sec is _UNSET else viewport_hold_remaining_sec
            resolved_last_in_chat = (
                telemetry.last_daemon_in_chat_at if telemetry is not None else None
            ) if last_daemon_in_chat_at is _UNSET else last_daemon_in_chat_at
            resolved_job = (
                telemetry.active_outbound_job if telemetry is not None else None
            ) if active_outbound_job is _UNSET else active_outbound_job
            resolved_ts = int(self._wall_time()) if timestamp is None else timestamp
            payload = DaemonActivityWebhookPayload(
                event="daemon_activity",
                chat_id=target_chat_id,
                daemon_in_chat=resolved_in_chat,  # type: ignore[arg-type]
                daemon_typing=resolved_typing,  # type: ignore[arg-type]
                motor_phase=resolved_phase,  # type: ignore[arg-type]
                viewport_hold_remaining_sec=resolved_hold,  # type: ignore[arg-type]
                last_daemon_in_chat_at=resolved_last_in_chat,  # type: ignore[arg-type]
                active_outbound_job=resolved_job,  # type: ignore[arg-type]
                latest_msg_id=latest_msg_id,
                timestamp=resolved_ts,
            )

        raw_body = payload.model_dump_json().encode("utf-8")
        lock = self._daemon_activity_locks.setdefault(target_chat_id, asyncio.Lock())
        # Cadence Protocol v1.5 §3.4: Best-effort observability push — single attempt (max_retries=0)
        # so unreachable receivers never accumulate multi-second exponential-backoff retry storms.
        self._spawn_delivery_task(
            target_chat_id,
            "daemon_activity",
            raw_body,
            chat_lock=lock,
            max_retries=0,
        )
        return True

    async def emit_daemon_activity(
        self,
        chat_id: int,
        *,
        daemon_in_chat: bool | object = _UNSET,
        daemon_typing: bool | object = _UNSET,
        motor_phase: MotorPhase | object = _UNSET,
        viewport_hold_remaining_sec: float | None | object = _UNSET,
        last_daemon_in_chat_at: int | None | object = _UNSET,
        active_outbound_job: OutboundJobRecord | None | object = _UNSET,
        latest_msg_id: int | None = None,
        timestamp: int | None = None,
        payload: DaemonActivityWebhookPayload | None = None,
    ) -> bool:
        """Schedule a non-blocking V2-signed daemon_activity webhook (async alias for callers)."""
        return self.schedule_daemon_activity(
            chat_id,
            daemon_in_chat=daemon_in_chat,
            daemon_typing=daemon_typing,
            motor_phase=motor_phase,
            viewport_hold_remaining_sec=viewport_hold_remaining_sec,
            last_daemon_in_chat_at=last_daemon_in_chat_at,
            active_outbound_job=active_outbound_job,
            latest_msg_id=latest_msg_id,
            timestamp=timestamp,
            payload=payload,
        )

    def _spawn_delivery_task(
        self,
        chat_id: int,
        event_name: str,
        raw_body: bytes,
        *,
        chat_lock: asyncio.Lock | None = None,
        max_retries: int | None = None,
    ) -> None:
        if self._closing:
            return
        webhook_secret = (
            self._webhook_secret
            if self._webhook_secret is not None
            else self.settings.require_webhook_secret()
        )
        signature = sign_webhook_payload(webhook_secret, raw_body)

        async def _deliver() -> None:
            try:
                if chat_lock is not None:
                    async with chat_lock:
                        if self._closing:
                            return
                        await self._post_with_retries(
                            chat_id,
                            raw_body,
                            signature,
                            webhook_secret,
                            max_retries=max_retries,
                        )
                else:
                    await self._post_with_retries(
                        chat_id,
                        raw_body,
                        signature,
                        webhook_secret,
                        max_retries=max_retries,
                    )
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "Unexpected error delivering %s webhook for chat_id=%s",
                    event_name,
                    chat_id,
                )

        task = asyncio.create_task(_deliver())
        self._delivery_tasks.add(task)
        task.add_done_callback(self._delivery_tasks.discard)

    async def _post_with_retries(
        self,
        chat_id: int,
        raw_body: bytes,
        signature: str,
        webhook_secret: bytes,
        *,
        max_retries: int | None = None,
    ) -> bool:
        webhook_url = self.settings.webhook_url
        if webhook_url is None:
            return False

        client = self._ensure_http_client()
        effective_max_retries = self._max_retries if max_retries is None else max_retries

        for attempt in range(effective_max_retries + 1):
            if self._closing:
                return False

            # ADR 0004 §4: Recompute V2 timestamp and signature per attempt so retries stay inside replay window.
            timestamp = str(int(self._wall_time()))
            signature_v2 = sign_webhook_payload_v2(webhook_secret, timestamp, raw_body)
            headers = {
                "Content-Type": "application/json",
                WEBHOOK_SIGNATURE_HEADER: signature,
                WEBHOOK_TIMESTAMP_HEADER: timestamp,
                WEBHOOK_SIGNATURE_V2_HEADER: signature_v2,
            }

            failure_desc: str | None = None
            try:
                response = await client.post(webhook_url, content=raw_body, headers=headers)
                if 200 <= response.status_code < 300:
                    return True
                if 400 <= response.status_code < 500:
                    logger.warning(
                        "Webhook delivery rejected with HTTP %s for chat_id=%s; not retrying",
                        response.status_code,
                        chat_id,
                    )
                    return False
                if response.status_code >= 500:
                    failure_desc = f"HTTP {response.status_code}"
                else:
                    logger.warning(
                        "Webhook delivery returned unexpected HTTP %s for chat_id=%s; not retrying",
                        response.status_code,
                        chat_id,
                    )
                    return False
            except httpx.HTTPError as exc:
                failure_desc = type(exc).__name__

            if attempt >= effective_max_retries:
                if effective_max_retries == 0:
                    logger.debug(
                        "Best-effort webhook delivery failed for chat_id=%s (%s); not retrying",
                        chat_id,
                        failure_desc,
                    )
                else:
                    logger.error(
                        "Webhook delivery failed after %s attempt(s) for chat_id=%s (%s)",
                        attempt + 1,
                        chat_id,
                        failure_desc,
                    )
                return False

            backoff = self._retry_base_delay_sec * (2**attempt)
            logger.warning(
                "Webhook delivery failed for chat_id=%s (%s); retrying in %.2fs (attempt %s/%s)",
                chat_id,
                failure_desc,
                backoff,
                attempt + 1,
                effective_max_retries,
            )
            await self._sleep(backoff)

        return False
