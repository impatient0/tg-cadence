"""Dual Streamable HTTP MCPServer surfaces (/mcp, /mcp/ro, /mcp/dialog) and ASGI HMAC auth (ADR 0003)."""

from __future__ import annotations

import base64
import contextlib
import contextvars
import json
import logging
import time
import urllib.parse
from collections.abc import AsyncIterator
from typing import Annotated, Any, Literal

from mcp.server.lowlevel.server import StreamableHTTPASGIApp
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import (
    AudioContent,
    BlobResourceContents,
    EmbeddedResource,
    ImageContent,
    TextContent,
    ToolAnnotations,
)
from pydantic import Field, StrictInt
from starlette.applications import Starlette
from starlette.datastructures import Headers
from starlette.middleware import Middleware
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from starlette.types import ASGIApp, Receive, Scope, Send
from telethon.errors import RPCError

from tg_cadence.auth import (
    TokenAuthError,
    authorize_chat,
    authorize_mode,
    bind_dialog_chat_id,
    is_chat_authorized,
    mint_dialog_token as auth_mint_dialog_token,
    verify_bearer_header,
)
from tg_cadence.config import Settings
from tg_cadence.db import ChatNotAllowedError, DenylistedChatError, SqliteStore
from tg_cadence.humanizer import Humanizer, HumanizerLifecycleError, WritePolicyError
from tg_cadence.models import (
    CancelOutboundJobsResponse,
    InboxStatusResponse,
    LeaveChatResponse,
    MediaDownloadError,
    MediaDownloadErrorReason,
    MintedDialogTokenResponse,
    NonNegativeFiniteFloat,
    OutboundBubble,
    OutboundJobQueuedResponse,
    OutboundJobRecord,
    PacingHistoryResponse,
    PatienceFloat,
    PositiveFiniteFloat,
    ReadChatResponse,
    SearchChatHistoryResponse,
    SendHumanMessageResponse,
    StickerEmojiContextResponse,
    StyleProfile,
    TokenClaims,
    TokenMode,
    is_chat_visible,
    is_denylisted_chat_id,
)
from tg_cadence.tg_client import TelegramAdapter
from tg_cadence.webhook import WebhookDispatcher, build_dialog_mcp_url

__all__ = [
    "create_asgi_app",
    "get_current_claims",
]

logger = logging.getLogger(__name__)
_UNIFORM_JOB_ERROR = "Outbound job not found or not authorized"
_MAX_DIALOG_TOKEN_TTL_SEC = 86400
_CURRENT_TOKEN_CLAIMS: contextvars.ContextVar[TokenClaims | None] = contextvars.ContextVar(
    "_CURRENT_TOKEN_CLAIMS",
    default=None,
)


def get_current_claims() -> TokenClaims:
    """Return the verified TokenClaims bound to the active request context."""
    claims = _CURRENT_TOKEN_CLAIMS.get()
    if claims is None:
        raise ToolError("Missing authentication context")
    return claims


def _resolve_owner_user_id(
    settings: Settings,
    store: SqliteStore,
    adapter: TelegramAdapter | None,
) -> int | None:
    if adapter is not None:
        adapter_owner_id = getattr(adapter, "owner_user_id", None)
        if isinstance(adapter_owner_id, int) and not isinstance(adapter_owner_id, bool):
            return adapter_owner_id
    if store.owner_user_id is not None:
        return store.owner_user_id
    return settings.owner_user_id


def _resolve_adapter_last_global_human_activity(adapter: TelegramAdapter) -> int | None:
    best: int | None = None
    for attr_name in ("ephemeral", "state"):
        tracker = getattr(adapter, attr_name, None)
        if tracker is None:
            continue
        ts = getattr(tracker, "last_global_human_activity_at", None)
        if isinstance(ts, int) and not isinstance(ts, bool):
            best = ts if best is None else max(best, ts)
    return best


def _enrich_inbox_response(
    response: InboxStatusResponse,
    adapter: TelegramAdapter | None,
) -> InboxStatusResponse:
    if adapter is None:
        return response

    last_human_activity_at = response.last_human_activity_at
    adapter_global_ts = _resolve_adapter_last_global_human_activity(adapter)
    if adapter_global_ts is not None:
        last_human_activity_at = (
            adapter_global_ts
            if last_human_activity_at is None
            else max(last_human_activity_at, adapter_global_ts)
        )

    enriched_dialogs = []
    for dialog in response.dialogs:
        online_status, last_seen = adapter.get_peer_presence(dialog.chat_id)
        enriched_dialogs.append(
            dialog.model_copy(
                update={
                    "online_status": online_status,
                    "last_seen": last_seen,
                    "is_typing": adapter.is_typing(dialog.chat_id),
                    "human_active_in_chat_recently": (
                        dialog.human_active_in_chat_recently
                        or adapter.human_active_in_chat_recently(dialog.chat_id)
                    ),
                }
            )
        )

    return response.model_copy(
        update={
            "owner_status": adapter.owner_status,
            "owner_active_recently": adapter.owner_active_recently,
            "last_human_activity_at": last_human_activity_at,
            "dialogs": enriched_dialogs,
        }
    )


def _enrich_read_chat_response(
    response: ReadChatResponse,
    adapter: TelegramAdapter | None,
    humanizer: Humanizer | None = None,
) -> ReadChatResponse:
    updates: dict[str, Any] = {}
    if adapter is not None:
        online_status, last_seen = adapter.get_peer_presence(response.chat_id)
        adapter_takeover_until = adapter.human_takeover_until(response.chat_id)
        takeover_until = response.human_takeover_until
        if adapter_takeover_until is not None:
            takeover_until = (
                adapter_takeover_until
                if takeover_until is None
                else max(takeover_until, adapter_takeover_until)
            )
        updates.update(
            {
                "online_status": online_status,
                "last_seen": last_seen,
                "is_typing": adapter.is_typing(response.chat_id),
                "human_active_in_chat_recently": (
                    response.human_active_in_chat_recently
                    or adapter.human_active_in_chat_recently(response.chat_id)
                ),
                "human_takeover_until": takeover_until,
            }
        )
    if humanizer is not None:
        telemetry = humanizer.get_daemon_chat_telemetry(response.chat_id)
        updates.update(
            {
                "daemon_in_chat": telemetry.daemon_in_chat,
                "last_daemon_in_chat_at": telemetry.last_daemon_in_chat_at,
                "daemon_typing": telemetry.daemon_typing,
                "motor_phase": telemetry.motor_phase,
                "viewport_hold_remaining_sec": telemetry.viewport_hold_remaining_sec,
            }
        )
    if not updates:
        return response
    return response.model_copy(update=updates)


async def _send_json_error(
    scope: Scope,
    receive: Receive,
    send: Send,
    *,
    status_code: int,
    error: str,
    detail: str,
    headers: dict[str, str] | None = None,
) -> None:
    response = JSONResponse(
        {"error": error, "detail": detail},
        status_code=status_code,
        headers=headers,
    )
    await response(scope, receive, send)


class _BearerAuthMiddleware:
    """ASGI middleware enforcing stateless HMAC Bearer tokens and surface scopes (ADR 0003 §1)."""

    def __init__(
        self,
        app: ASGIApp,
        *,
        secret_bytes: bytes,
        settings: Settings,
        store: SqliteStore,
        adapter: TelegramAdapter | None,
    ) -> None:
        self.app = app
        self._secret_bytes = secret_bytes
        self._settings = settings
        self._store = store
        self._adapter = adapter

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        headers = Headers(scope=scope)
        auth_values = headers.getlist("authorization")
        if len(auth_values) > 1:
            await _send_json_error(
                scope,
                receive,
                send,
                status_code=401,
                error="unauthorized",
                detail="Multiple Authorization headers are not allowed",
                headers={"WWW-Authenticate": "Bearer"},
            )
            return

        authorization = auth_values[0] if auth_values else None
        try:
            # Verify signature, structure, immutable denylist, and expiry before dynamic scope checks.
            claims = verify_bearer_header(
                authorization,
                self._secret_bytes,
                owner_user_id=None,
            )
        except TokenAuthError as exc:
            await _send_json_error(
                scope,
                receive,
                send,
                status_code=401,
                error="unauthorized",
                detail=str(exc),
                headers={"WWW-Authenticate": "Bearer"},
            )
            return

        owner_id = _resolve_owner_user_id(self._settings, self._store, self._adapter)
        if isinstance(claims.chats, list):
            for cid in claims.chats:
                # ADR 0002 §2 & ADR 0006 §2: denylisted or non-allowed chat_id returns 403 on valid tokens.
                if is_denylisted_chat_id(
                    cid,
                    owner_user_id=owner_id,
                    denylisted_chat_ids=self._settings.denylisted_chat_ids,
                ):
                    await _send_json_error(
                        scope,
                        receive,
                        send,
                        status_code=403,
                        error="forbidden",
                        detail=f"Token references denylisted chat_id={cid}",
                    )
                    return
                if (
                    self._settings.allowed_chat_ids is not None
                    and cid not in self._settings.allowed_chat_ids
                ):
                    await _send_json_error(
                        scope,
                        receive,
                        send,
                        status_code=403,
                        error="forbidden",
                        detail=f"Token references chat_id={cid} outside ALLOWED_CHAT_IDS",
                    )
                    return

        path = scope.get("path", "")
        if (
            path == "/mcp/dialog"
            or path.startswith("/mcp/dialog/")
            or path == "/media/dialog"
            or path.startswith("/media/dialog/")
        ):
            try:
                # ADR 0003 §2B & ADR 0006 §2: /mcp/dialog and /media/dialog require a single visible chat_id.
                bind_dialog_chat_id(
                    claims,
                    owner_user_id=owner_id,
                    denylisted_chat_ids=self._settings.denylisted_chat_ids,
                    allowed_chat_ids=self._settings.allowed_chat_ids,
                )
            except TokenAuthError as exc:
                await _send_json_error(
                    scope,
                    receive,
                    send,
                    status_code=403,
                    error="forbidden",
                    detail=str(exc),
                )
                return

        ctx_token = _CURRENT_TOKEN_CLAIMS.set(claims)
        try:
            await self.app(scope, receive, send)
        finally:
            _CURRENT_TOKEN_CLAIMS.reset(ctx_token)


def _to_write_tool_error(exc: Exception) -> ToolError:
    """Format write-tool exceptions as ToolError, prefixing policy/visibility errors with [reason] (ADR 0003 §2, ADR 0006 §2)."""
    if isinstance(exc, WritePolicyError):
        return ToolError(f"[{exc.reason}] {exc.detail}")
    if isinstance(exc, DenylistedChatError):
        return ToolError(f"[denylisted_chat] {exc}")
    if isinstance(exc, ChatNotAllowedError):
        return ToolError(f"[chat_not_allowed] {exc}")
    return ToolError(str(exc))


class _McpServiceContext:
    """Shared service operations backing /mcp, /mcp/ro, and /mcp/dialog tools."""

    def __init__(
        self,
        settings: Settings,
        store: SqliteStore,
        adapter: TelegramAdapter | None,
        humanizer: Humanizer | None = None,
        webhook_dispatcher: WebhookDispatcher | None = None,
        host: str | None = None,
        port: int | None = None,
    ) -> None:
        self.settings = settings
        self.store = store
        self.adapter = adapter
        self.humanizer = humanizer
        self.webhook_dispatcher = webhook_dispatcher
        self._host = host
        self._port = port

    def _owner_id(self) -> int | None:
        return _resolve_owner_user_id(self.settings, self.store, self.adapter)

    async def get_inbox_status(
        self,
        *,
        limit: int = 20,
        cursor: str | None = None,
        unread_only: bool = False,
        chat_ids: list[int] | None = None,
        since: int | None = None,
        include_preview: bool = True,
        preview_chars: int = 120,
        volume_window_days: int | None = None,
    ) -> InboxStatusResponse:
        claims = get_current_claims()
        owner_id = self._owner_id()

        if chat_ids is not None:
            for cid in chat_ids:
                if isinstance(cid, bool) or not isinstance(cid, int):
                    raise ToolError("chat_ids entries must be integers")

        if claims.chats != "*":
            allowed_ids = [
                cid
                for cid in claims.chats
                if is_chat_visible(
                    cid,
                    owner_user_id=owner_id,
                    denylisted_chat_ids=self.settings.denylisted_chat_ids,
                    allowed_chat_ids=self.settings.allowed_chat_ids,
                )
            ]
            if chat_ids is None:
                effective_chat_ids: list[int] | None = allowed_ids
            else:
                allowed_set = set(allowed_ids)
                effective_chat_ids = [cid for cid in chat_ids if cid in allowed_set]
        else:
            effective_chat_ids = chat_ids

        try:
            response = await self.store.get_inbox_status(
                limit=limit,
                cursor=cursor,
                unread_only=unread_only,
                chat_ids=effective_chat_ids,
                since=since,
                include_preview=include_preview,
                preview_chars=preview_chars,
                volume_window_days=volume_window_days,
            )
        except (ValueError, DenylistedChatError, ChatNotAllowedError, TokenAuthError) as exc:
            raise ToolError(str(exc)) from exc

        return _enrich_inbox_response(response, self.adapter)

    async def get_pacing_history(
        self,
        *,
        chat_ids: list[int] | None = None,
        since: int | None = None,
        until: int | None = None,
        max_chats: int = 25,
        max_messages_per_chat: int = 500,
        max_total_messages: int = 10000,
    ) -> PacingHistoryResponse:
        # Cadence Protocol v1.4 §4.2: strictly local SQLite read, zero MTProto calls or read receipts.
        claims = get_current_claims()
        owner_id = self._owner_id()

        authorized_chat_ids: list[int] | None
        if claims.chats != "*":
            authorized_chat_ids = [
                cid
                for cid in claims.chats
                if is_chat_visible(
                    cid,
                    owner_user_id=owner_id,
                    denylisted_chat_ids=self.settings.denylisted_chat_ids,
                    allowed_chat_ids=self.settings.allowed_chat_ids,
                )
            ]
        else:
            authorized_chat_ids = None

        try:
            return await self.store.get_pacing_history(
                chat_ids=chat_ids,
                since=since,
                until=until,
                max_chats=max_chats,
                max_messages_per_chat=max_messages_per_chat,
                max_total_messages=max_total_messages,
                authorized_chat_ids=authorized_chat_ids,
            )
        except (ValueError, DenylistedChatError, ChatNotAllowedError, TokenAuthError) as exc:
            raise ToolError(str(exc)) from exc

    async def read_chat(
        self,
        target_chat_id: int,
        *,
        limit: int = 30,
        before_msg_id: int | None = None,
        around_msg_id: int | None = None,
        after_msg_id: int | None = None,
    ) -> ReadChatResponse:
        try:
            if self.adapter is not None and after_msg_id is None:
                # ADR 0002 §5: lazy backfill older history without ever calling send_read_acknowledge.
                await self.adapter.ensure_older_history(
                    target_chat_id,
                    before_msg_id=before_msg_id,
                    around_msg_id=around_msg_id,
                    limit=limit,
                )
            response = await self.store.read_chat(
                target_chat_id,
                limit=limit,
                before_msg_id=before_msg_id,
                around_msg_id=around_msg_id,
                after_msg_id=after_msg_id,
            )
        except DenylistedChatError as exc:
            raise ToolError(f"[denylisted_chat] {exc}") from exc
        except ChatNotAllowedError as exc:
            raise ToolError(f"[chat_not_allowed] {exc}") from exc
        except (ValueError, TokenAuthError, RPCError) as exc:
            raise ToolError(str(exc)) from exc

        return _enrich_read_chat_response(response, self.adapter, self.humanizer)

    async def search_chat_history(
        self,
        target_chat_id: int,
        *,
        query: str,
        limit: int = 10,
    ) -> SearchChatHistoryResponse:
        try:
            return await self.store.search_chat_history(target_chat_id, query, limit=limit)
        except DenylistedChatError as exc:
            raise ToolError(f"[denylisted_chat] {exc}") from exc
        except ChatNotAllowedError as exc:
            raise ToolError(f"[chat_not_allowed] {exc}") from exc
        except (ValueError, TokenAuthError) as exc:
            raise ToolError(str(exc)) from exc

    async def get_style_profile(
        self,
        target_chat_id: int,
        *,
        lookback_days: int | None = None,
        max_candidates: int | None = None,
        max_prompt_gap_sec: int | None = None,
        max_exchange_turns: int | None = None,
    ) -> StyleProfile | None:
        # Cadence Protocol v1.7 / v1.8 §4.2: fall back to STYLE_LOOKBACK_DAYS (default 180) when lookback_days is omitted.
        effective_lookback_days = (
            lookback_days if lookback_days is not None else self.settings.style_lookback_days
        )
        effective_max_candidates = max_candidates if max_candidates is not None else 40
        effective_max_prompt_gap_sec = (
            max_prompt_gap_sec if max_prompt_gap_sec is not None else 1800
        )
        effective_max_exchange_turns = (
            max_exchange_turns if max_exchange_turns is not None else 6
        )
        try:
            return await self.store.get_style_profile(
                target_chat_id,
                lookback_days=effective_lookback_days,
                max_candidates=effective_max_candidates,
                max_prompt_gap_sec=effective_max_prompt_gap_sec,
                max_exchange_turns=effective_max_exchange_turns,
            )
        except DenylistedChatError as exc:
            raise ToolError(f"[denylisted_chat] {exc}") from exc
        except ChatNotAllowedError as exc:
            raise ToolError(f"[chat_not_allowed] {exc}") from exc
        except (ValueError, TokenAuthError) as exc:
            raise ToolError(str(exc)) from exc

    async def get_sticker_emoji_context(
        self,
        target_chat_id: int,
        *,
        lookback_days: int | None = 180,
        max_stickers: int = 15,
        max_emojis: int = 10,
        max_reactions: int = 10,
        samples_per_item: int = 3,
        context_messages_before: int = 4,
    ) -> StickerEmojiContextResponse:
        # Cadence Protocol v1.8 / v1.9 §4.2: strictly local SQLite read, zero MTProto calls or read receipts.
        effective_lookback_days = lookback_days if lookback_days is not None else 180
        try:
            return await self.store.get_sticker_emoji_context(
                target_chat_id,
                lookback_days=effective_lookback_days,
                max_stickers=max_stickers,
                max_emojis=max_emojis,
                max_reactions=max_reactions,
                samples_per_item=samples_per_item,
                context_messages_before=context_messages_before,
            )
        except DenylistedChatError as exc:
            raise ToolError(f"[denylisted_chat] {exc}") from exc
        except ChatNotAllowedError as exc:
            raise ToolError(f"[chat_not_allowed] {exc}") from exc
        except (ValueError, TokenAuthError) as exc:
            raise ToolError(str(exc)) from exc

    async def get_job_status(
        self,
        job_id: str,
        *,
        bound_chat_id: int | None = None,
    ) -> OutboundJobRecord:
        claims = get_current_claims()
        owner_id = self._owner_id()
        try:
            job = await self.store.get_outbound_job(job_id)
        except (DenylistedChatError, ChatNotAllowedError) as exc:
            # Uniform error avoids leaking whether a job_id exists in another, denylisted, or non-allowed chat.
            raise ToolError(_UNIFORM_JOB_ERROR) from exc

        if job is None:
            raise ToolError(_UNIFORM_JOB_ERROR)

        if bound_chat_id is not None:
            if job.chat_id != bound_chat_id:
                raise ToolError(_UNIFORM_JOB_ERROR)
        elif not is_chat_authorized(
            claims,
            job.chat_id,
            owner_user_id=owner_id,
            denylisted_chat_ids=self.settings.denylisted_chat_ids,
            allowed_chat_ids=self.settings.allowed_chat_ids,
        ):
            raise ToolError(_UNIFORM_JOB_ERROR)

        return job

    async def mint_dialog_token(
        self,
        chat_id: int,
        *,
        mode: Literal["ro", "rw"] = "ro",
        ttl_sec: int | None = None,
    ) -> MintedDialogTokenResponse:
        claims = get_current_claims()
        owner_id = self._owner_id()
        try:
            # ADR 0006 §3: mint_dialog_token requires control mode and defaults fail-closed to 'ro'.
            authorize_mode(claims, "control")
            if isinstance(chat_id, bool) or not isinstance(chat_id, int) or chat_id <= 0:
                raise ToolError(f"chat_id must be a positive integer, got {chat_id!r}")
            authorize_chat(claims, chat_id, owner_user_id=owner_id)
        except TokenAuthError as exc:
            raise ToolError(str(exc)) from exc

        if chat_id in self.settings.denylisted_chat_ids:
            raise ToolError(f"[denylisted_chat] chat_id={chat_id} is denylisted")
        if (
            self.settings.allowed_chat_ids is not None
            and chat_id not in self.settings.allowed_chat_ids
        ):
            raise ToolError(f"[chat_not_allowed] chat_id={chat_id} is not in ALLOWED_CHAT_IDS")

        if mode not in ("ro", "rw"):
            raise ToolError(f"mode must be 'ro' or 'rw', got {mode!r}")

        effective_ttl = self.settings.dialog_token_ttl_sec if ttl_sec is None else ttl_sec
        if (
            isinstance(effective_ttl, bool)
            or not isinstance(effective_ttl, int)
            or effective_ttl < 1
            or effective_ttl > _MAX_DIALOG_TOKEN_TTL_SEC
        ):
            raise ToolError(
                f"ttl_sec must be an integer between 1 and {_MAX_DIALOG_TOKEN_TTL_SEC}"
            )

        try:
            contact = await self.store.get_contact(chat_id)
        except DenylistedChatError as exc:
            raise ToolError(f"[denylisted_chat] {exc}") from exc
        except ChatNotAllowedError as exc:
            raise ToolError(f"[chat_not_allowed] {exc}") from exc
        except ValueError as exc:
            raise ToolError(str(exc)) from exc

        if contact is None:
            raise ToolError(f"[contact_not_found] Contact chat_id={chat_id} does not exist")

        try:
            secret = self.settings.require_mcp_secret()
            now_ts = int(time.time())
            token = auth_mint_dialog_token(
                secret,
                chat_id,
                mode=mode,
                ttl_sec=effective_ttl,
                now=now_ts,
                owner_user_id=owner_id,
                denylisted_chat_ids=self.settings.denylisted_chat_ids,
                allowed_chat_ids=self.settings.allowed_chat_ids,
            )
        except (TokenAuthError, DenylistedChatError, ChatNotAllowedError, ValueError) as exc:
            raise ToolError(str(exc)) from exc

        return MintedDialogTokenResponse(
            chat_id=chat_id,
            mode=mode,
            exp=now_ts + effective_ttl,
            dialog_mcp_url=build_dialog_mcp_url(
                self.settings,
                host=self._host,
                port=self._port,
            ),
            dialog_mcp_token=token,
        )

    async def send_message(
        self,
        target_chat_id: int,
        *,
        bubbles: list[OutboundBubble],
        mark_read: bool = True,
        patience: float | None = None,
        hold_in_chat_sec: float | None = None,
        offline_delay_sec: float | None = None,
        typing_credit_sec: float | None = None,
        reading_pause_sec: float | None = None,
        media_ingestion_speed: float | None = None,
    ) -> OutboundJobQueuedResponse:
        claims = get_current_claims()
        owner_id = self._owner_id()
        try:
            authorize_mode(claims, "rw")
            authorize_chat(claims, target_chat_id, owner_user_id=owner_id)
            if self.humanizer is None:
                raise ToolError("Humanizer is not configured for outbound writes")
            return await self.humanizer.enqueue_send_message(
                target_chat_id,
                bubbles,
                mark_read=mark_read,
                patience=patience,
                hold_in_chat_sec=hold_in_chat_sec,
                offline_delay_sec=offline_delay_sec,
                typing_credit_sec=typing_credit_sec,
                reading_pause_sec=reading_pause_sec,
                media_ingestion_speed=media_ingestion_speed,
            )
        except (
            TokenAuthError,
            WritePolicyError,
            HumanizerLifecycleError,
            DenylistedChatError,
            ChatNotAllowedError,
            ValueError,
        ) as exc:
            raise _to_write_tool_error(exc) from exc

    async def mark_as_read(
        self,
        target_chat_id: int,
        *,
        up_to_msg_id: int,
        hold_in_chat_sec: float | None = None,
        offline_delay_sec: float | None = None,
        start_typing: bool = False,
        typing_delay_sec: float | None = None,
        media_ingestion_speed: float | None = None,
    ) -> OutboundJobQueuedResponse:
        claims = get_current_claims()
        owner_id = self._owner_id()
        try:
            authorize_mode(claims, "rw")
            authorize_chat(claims, target_chat_id, owner_user_id=owner_id)
            if self.humanizer is None:
                raise ToolError("Humanizer is not configured for outbound writes")
            return await self.humanizer.enqueue_mark_as_read(
                target_chat_id,
                up_to_msg_id,
                hold_in_chat_sec=hold_in_chat_sec,
                offline_delay_sec=offline_delay_sec,
                start_typing=start_typing,
                typing_delay_sec=typing_delay_sec,
                media_ingestion_speed=media_ingestion_speed,
            )
        except (
            TokenAuthError,
            WritePolicyError,
            HumanizerLifecycleError,
            DenylistedChatError,
            ChatNotAllowedError,
            ValueError,
        ) as exc:
            raise _to_write_tool_error(exc) from exc

    async def edit_message(
        self,
        target_chat_id: int,
        *,
        msg_id: int,
        text: str,
    ) -> OutboundJobQueuedResponse:
        claims = get_current_claims()
        owner_id = self._owner_id()
        try:
            authorize_mode(claims, "rw")
            authorize_chat(claims, target_chat_id, owner_user_id=owner_id)
            if self.humanizer is None:
                raise ToolError("Humanizer is not configured for outbound writes")
            return await self.humanizer.enqueue_edit_message(
                target_chat_id,
                msg_id,
                text,
            )
        except (
            TokenAuthError,
            WritePolicyError,
            HumanizerLifecycleError,
            DenylistedChatError,
            ChatNotAllowedError,
            ValueError,
        ) as exc:
            raise _to_write_tool_error(exc) from exc

    async def delete_message(
        self,
        target_chat_id: int,
        *,
        msg_id: int,
    ) -> OutboundJobQueuedResponse:
        claims = get_current_claims()
        owner_id = self._owner_id()
        try:
            authorize_mode(claims, "rw")
            authorize_chat(claims, target_chat_id, owner_user_id=owner_id)
            if self.humanizer is None:
                raise ToolError("Humanizer is not configured for outbound writes")
            return await self.humanizer.enqueue_delete_message(
                target_chat_id,
                msg_id,
            )
        except (
            TokenAuthError,
            WritePolicyError,
            HumanizerLifecycleError,
            DenylistedChatError,
            ChatNotAllowedError,
            ValueError,
        ) as exc:
            raise _to_write_tool_error(exc) from exc

    async def send_reaction(
        self,
        target_chat_id: int,
        *,
        msg_id: int,
        emoji: str | None,
        mark_read: bool = True,
        patience: float | None = None,
        hold_in_chat_sec: float | None = None,
        offline_delay_sec: float | None = None,
        reading_pause_sec: float | None = None,
        media_ingestion_speed: float | None = None,
    ) -> OutboundJobQueuedResponse:
        claims = get_current_claims()
        owner_id = self._owner_id()
        try:
            authorize_mode(claims, "rw")
            authorize_chat(claims, target_chat_id, owner_user_id=owner_id)
            if self.humanizer is None:
                raise ToolError("Humanizer is not configured for outbound writes")
            return await self.humanizer.enqueue_send_reaction(
                target_chat_id,
                msg_id,
                emoji,
                mark_read=mark_read,
                patience=patience,
                hold_in_chat_sec=hold_in_chat_sec,
                offline_delay_sec=offline_delay_sec,
                reading_pause_sec=reading_pause_sec,
                media_ingestion_speed=media_ingestion_speed,
            )
        except (
            TokenAuthError,
            WritePolicyError,
            HumanizerLifecycleError,
            DenylistedChatError,
            ChatNotAllowedError,
            ValueError,
        ) as exc:
            raise _to_write_tool_error(exc) from exc

    async def send_sticker(
        self,
        target_chat_id: int,
        *,
        sticker_id: str,
        reply_to_msg_id: int | None = None,
        mark_read: bool = True,
        patience: float | None = None,
        hold_in_chat_sec: float | None = None,
        offline_delay_sec: float | None = None,
        reading_pause_sec: float | None = None,
        media_ingestion_speed: float | None = None,
    ) -> OutboundJobQueuedResponse:
        claims = get_current_claims()
        owner_id = self._owner_id()
        try:
            authorize_mode(claims, "rw")
            authorize_chat(claims, target_chat_id, owner_user_id=owner_id)
            if self.humanizer is None:
                raise ToolError("Humanizer is not configured for outbound writes")
            return await self.humanizer.enqueue_send_sticker(
                target_chat_id,
                sticker_id,
                reply_to_msg_id=reply_to_msg_id,
                mark_read=mark_read,
                patience=patience,
                hold_in_chat_sec=hold_in_chat_sec,
                offline_delay_sec=offline_delay_sec,
                reading_pause_sec=reading_pause_sec,
                media_ingestion_speed=media_ingestion_speed,
            )
        except (
            TokenAuthError,
            WritePolicyError,
            HumanizerLifecycleError,
            DenylistedChatError,
            ChatNotAllowedError,
            ValueError,
        ) as exc:
            raise _to_write_tool_error(exc) from exc

    async def leave_chat(
        self,
        target_chat_id: int,
        *,
        after_sec: float = 0.0,
        offline_delay_sec: float | None = None,
    ) -> LeaveChatResponse:
        claims = get_current_claims()
        owner_id = self._owner_id()
        try:
            authorize_mode(claims, "rw")
            authorize_chat(claims, target_chat_id, owner_user_id=owner_id)
            if self.humanizer is None:
                raise ToolError("Humanizer is not configured for viewport control")
            return await self.humanizer.leave_chat(
                target_chat_id,
                after_sec=after_sec,
                offline_delay_sec=offline_delay_sec,
            )
        except (
            TokenAuthError,
            WritePolicyError,
            HumanizerLifecycleError,
            DenylistedChatError,
            ChatNotAllowedError,
            ValueError,
        ) as exc:
            raise _to_write_tool_error(exc) from exc

    async def cancel_outbound_jobs(
        self,
        target_chat_id: int,
        *,
        reason: str | None = None,
        required_mode: TokenMode = "control",
    ) -> CancelOutboundJobsResponse:
        claims = get_current_claims()
        owner_id = self._owner_id()
        try:
            authorize_mode(claims, required_mode)
            if isinstance(target_chat_id, bool) or not isinstance(target_chat_id, int):
                raise ToolError(f"chat_id must be an integer, got {target_chat_id!r}")
            authorize_chat(claims, target_chat_id, owner_user_id=owner_id)
            if target_chat_id <= 0 or is_denylisted_chat_id(
                target_chat_id,
                owner_user_id=owner_id,
                denylisted_chat_ids=self.settings.denylisted_chat_ids,
            ):
                raise DenylistedChatError(
                    f"chat_id={target_chat_id} is on the denylist or not a private chat"
                )
            if (
                self.settings.allowed_chat_ids is not None
                and target_chat_id not in self.settings.allowed_chat_ids
            ):
                raise ChatNotAllowedError(
                    f"chat_id={target_chat_id} is not in ALLOWED_CHAT_IDS"
                )
            if self.humanizer is not None:
                return await self.humanizer.cancel_outbound_jobs(
                    target_chat_id,
                    reason=reason,
                )

            if reason is not None and not isinstance(reason, str):
                raise ValueError("reason must be a string or None")
            cleaned_reason = reason.strip() if isinstance(reason, str) else None
            error_msg = (
                f"Cancelled outbound jobs: {cleaned_reason}"
                if cleaned_reason
                else "Cancelled via cancel_outbound_jobs"
            )
            cancelled = await self.store.cancel_active_outbound_jobs(
                chat_id=target_chat_id,
                status="cancelled",
                error=error_msg,
            )
            return CancelOutboundJobsResponse(
                status="cancelled",
                chat_id=target_chat_id,
                cancelled_jobs=len(cancelled),
                closed_viewport=False,
            )
        except (
            TokenAuthError,
            WritePolicyError,
            HumanizerLifecycleError,
            DenylistedChatError,
            ChatNotAllowedError,
            ValueError,
        ) as exc:
            raise _to_write_tool_error(exc) from exc

    def _emit_daemon_activity_best_effort(
        self,
        chat_id: int,
        *,
        latest_msg_id: int,
    ) -> None:
        try:
            if self.webhook_dispatcher is not None:
                self.webhook_dispatcher.schedule_daemon_activity(
                    chat_id,
                    latest_msg_id=latest_msg_id,
                )
            elif self.humanizer is not None:
                self.humanizer.notify_daemon_activity(
                    chat_id,
                    latest_msg_id=latest_msg_id,
                )
        except Exception:
            logger.warning(
                "Best-effort daemon_activity webhook failed for chat_id=%s latest_msg_id=%s",
                chat_id,
                latest_msg_id,
                exc_info=True,
            )

    async def send_human_message(
        self,
        chat_id: int,
        *,
        text: str,
        reply_to_msg_id: int | None = None,
        mark_read: bool = True,
        suppress_takeover_cooldown: bool = True,
    ) -> SendHumanMessageResponse:
        """Execute control-surface synchronous owner send (Cadence Protocol v1.5 §4.1)."""
        claims = get_current_claims()
        owner_id = self._owner_id()
        try:
            authorize_mode(claims, "control")
            if isinstance(chat_id, bool) or not isinstance(chat_id, int):
                raise ValueError(f"chat_id must be an integer, got {chat_id!r}")
            if claims.chats != "*" and chat_id not in claims.chats:
                raise TokenAuthError(f"Token is not authorized for chat_id={chat_id}")
            if chat_id <= 0 or is_denylisted_chat_id(
                chat_id,
                owner_user_id=owner_id,
                denylisted_chat_ids=self.settings.denylisted_chat_ids,
            ):
                raise DenylistedChatError(
                    f"chat_id={chat_id} is on the denylist or not a private chat"
                )
            if (
                self.settings.allowed_chat_ids is not None
                and chat_id not in self.settings.allowed_chat_ids
            ):
                raise ChatNotAllowedError(
                    f"chat_id={chat_id} is not in ALLOWED_CHAT_IDS"
                )
            if not isinstance(text, str) or not text.strip():
                raise ValueError("text must be a non-empty string")
            if reply_to_msg_id is not None and (
                isinstance(reply_to_msg_id, bool)
                or not isinstance(reply_to_msg_id, int)
                or reply_to_msg_id <= 0
            ):
                raise ValueError("reply_to_msg_id must be a positive integer")
            if not isinstance(mark_read, bool):
                raise ValueError("mark_read must be a boolean")
            if not isinstance(suppress_takeover_cooldown, bool):
                raise ValueError("suppress_takeover_cooldown must be a boolean")

            if self.settings.read_only_mode:
                raise WritePolicyError(
                    chat_id,
                    "read_only_mode",
                    "Global READ_ONLY_MODE is enabled; outbound writes are disabled",
                )

            contact = await self.store.get_contact(chat_id)
            if contact is None:
                raise WritePolicyError(
                    chat_id,
                    "contact_not_found",
                    f"Contact chat_id={chat_id} does not exist; writes fail closed",
                )

            if self.adapter is None:
                raise ToolError("Telegram adapter is not available for send_human_message")
            _ = self.adapter.client

            if self.humanizer is not None:
                cancel_result = await self.humanizer.cancel_outbound_jobs(
                    chat_id,
                    reason="Manual human send via send_human_message",
                )
                cancelled_jobs = cancel_result.cancelled_jobs
            else:
                cancelled = await self.store.cancel_active_outbound_jobs(
                    chat_id=chat_id,
                    status="cancelled",
                    error="Cancelled via send_human_message",
                )
                cancelled_jobs = len(cancelled)

            record = await self.adapter.send_human_message(
                chat_id,
                text,
                reply_to_msg_id=reply_to_msg_id,
                mark_read=mark_read,
                suppress_takeover_cooldown=suppress_takeover_cooldown,
            )
        except (
            TokenAuthError,
            WritePolicyError,
            HumanizerLifecycleError,
            DenylistedChatError,
            ChatNotAllowedError,
            ValueError,
            RPCError,
            RuntimeError,
        ) as exc:
            raise _to_write_tool_error(exc) from exc

        self._emit_daemon_activity_best_effort(chat_id, latest_msg_id=record.msg_id)
        return SendHumanMessageResponse(
            status="sent",
            chat_id=chat_id,
            msg_id=record.msg_id,
            timestamp=record.timestamp,
            origin="human",
            cancelled_jobs=cancelled_jobs,
        )

    def authorize_multi_chat(self, chat_id: int) -> int:
        claims = get_current_claims()
        owner_id = self._owner_id()
        try:
            authorize_chat(claims, chat_id, owner_user_id=owner_id)
        except TokenAuthError as exc:
            raise ToolError(str(exc)) from exc
        if chat_id in self.settings.denylisted_chat_ids:
            raise ToolError(f"[denylisted_chat] chat_id={chat_id} is denylisted")
        if (
            self.settings.allowed_chat_ids is not None
            and chat_id not in self.settings.allowed_chat_ids
        ):
            raise ToolError(f"[chat_not_allowed] chat_id={chat_id} is not in ALLOWED_CHAT_IDS")
        return chat_id

    def bind_dialog_chat(self) -> int:
        claims = get_current_claims()
        owner_id = self._owner_id()
        try:
            return bind_dialog_chat_id(
                claims,
                owner_user_id=owner_id,
                denylisted_chat_ids=self.settings.denylisted_chat_ids,
                allowed_chat_ids=self.settings.allowed_chat_ids,
            )
        except TokenAuthError as exc:
            raise ToolError(str(exc)) from exc

    async def get_message_media(
        self,
        target_chat_id: int,
        *,
        msg_id: int,
        thumb_only: bool = False,
    ) -> list[TextContent | ImageContent | AudioContent | EmbeddedResource]:
        if isinstance(msg_id, bool) or not isinstance(msg_id, int) or msg_id < 1:
            raise ToolError("msg_id must be a positive integer")
        if not isinstance(thumb_only, bool):
            raise ToolError("thumb_only must be a boolean")
        if self.adapter is None:
            raise ToolError("[media_unavailable] Telegram adapter is not available")

        try:
            media = await self.adapter.download_message_media(
                target_chat_id,
                msg_id,
                max_bytes=self.settings.media_mcp_max_bytes,
                thumb_only=thumb_only,
            )
        except MediaDownloadError as exc:
            raise ToolError(f"[{exc.reason}] {exc.detail}") from exc
        except DenylistedChatError as exc:
            raise ToolError(f"[denylisted_chat] {exc}") from exc
        except ChatNotAllowedError as exc:
            raise ToolError(f"[chat_not_allowed] {exc}") from exc
        except (RuntimeError, RPCError) as exc:
            raise ToolError(f"[media_unavailable] {exc}") from exc
        except ValueError as exc:
            raise ToolError(str(exc)) from exc

        meta_json = json.dumps(
            {
                "chat_id": media.chat_id,
                "msg_id": media.msg_id,
                "media_type": media.media_type,
                "mime_type": media.mime_type,
                "file_name": media.file_name,
                "size_bytes": media.size_bytes,
                "is_thumb": media.is_thumb,
            },
            separators=(",", ":"),
            ensure_ascii=False,
        )
        meta_block = TextContent(type="text", text=meta_json)
        b64_data = base64.b64encode(media.data).decode("ascii")
        mime_lower = media.mime_type.lower()
        if mime_lower.startswith("image/"):
            payload_block: ImageContent | AudioContent | EmbeddedResource = ImageContent(
                type="image",
                data=b64_data,
                mimeType=media.mime_type,
            )
        elif mime_lower.startswith("audio/"):
            payload_block = AudioContent(
                type="audio",
                data=b64_data,
                mimeType=media.mime_type,
            )
        else:
            payload_block = EmbeddedResource(
                type="resource",
                resource=BlobResourceContents(
                    uri=f"tg-cadence://media/{media.chat_id}/{media.msg_id}",
                    mimeType=media.mime_type,
                    blob=b64_data,
                ),
            )
        return [meta_block, payload_block]


_MEDIA_ERROR_STATUS: dict[MediaDownloadErrorReason, int] = {
    "denylisted_chat": 403,
    "chat_not_allowed": 403,
    "message_not_found": 404,
    "message_deleted": 404,
    "no_media": 404,
    "media_unavailable": 404,
    "sticker_not_found": 404,
    "media_too_large": 413,
    "media_type_unsupported": 415,
}

_MAX_STICKER_ID_LEN = 256


def _validate_sticker_id(raw: str) -> str:
    if (
        not isinstance(raw, str)
        or not raw
        or len(raw) > _MAX_STICKER_ID_LEN
        or any(
            ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F or ch in ("/", "\\")
            for ch in raw
        )
    ):
        raise ValueError(
            f"sticker_id must be a non-blank opaque identifier (1-{_MAX_STICKER_ID_LEN} chars, no whitespace or slashes)"
        )
    return raw


def _parse_thumb_only_query(request: Request) -> bool:
    if "thumb_only" not in request.query_params:
        return False
    raw = request.query_params["thumb_only"].strip().lower()
    if raw in ("true", "1"):
        return True
    if raw in ("false", "0"):
        return False
    raise ValueError("thumb_only query parameter must be 'true' or 'false'")


def _sanitize_content_disposition(file_name: str | None) -> str | None:
    if not file_name:
        return None
    base = file_name.replace("\\", "/").rsplit("/", 1)[-1]
    cleaned = "".join(
        ch for ch in base if ord(ch) >= 0x20 and ord(ch) != 0x7F and ch not in ('"', "\\", ";")
    ).strip()
    if not cleaned or cleaned in (".", ".."):
        return None
    ascii_fallback = cleaned.encode("ascii", "ignore").decode("ascii").strip()
    if not ascii_fallback:
        ascii_fallback = "attachment"
    elif ascii_fallback.startswith("."):
        ascii_fallback = f"attachment{ascii_fallback}"
    if ascii_fallback == cleaned:
        return f'inline; filename="{ascii_fallback}"'
    encoded = urllib.parse.quote(cleaned, safe="")
    return f"inline; filename=\"{ascii_fallback}\"; filename*=UTF-8''{encoded}"


async def _serve_media_http(
    service: _McpServiceContext,
    chat_id: int,
    msg_id: int,
    request: Request,
) -> Response:
    if msg_id < 1:
        return JSONResponse(
            {"error": "invalid_request", "detail": "msg_id must be a positive integer"},
            status_code=400,
        )
    try:
        thumb_only = _parse_thumb_only_query(request)
    except ValueError as exc:
        return JSONResponse(
            {"error": "invalid_request", "detail": str(exc)},
            status_code=400,
        )

    if service.adapter is None:
        return JSONResponse(
            {"error": "adapter_unavailable", "detail": "Telegram adapter is not available"},
            status_code=503,
        )

    try:
        media = await service.adapter.download_message_media(
            chat_id,
            msg_id,
            max_bytes=service.settings.media_max_bytes,
            thumb_only=thumb_only,
        )
    except MediaDownloadError as exc:
        return JSONResponse(
            {"error": exc.reason, "detail": exc.detail},
            status_code=_MEDIA_ERROR_STATUS.get(exc.reason, 500),
        )
    except DenylistedChatError as exc:
        return JSONResponse(
            {"error": "denylisted_chat", "detail": str(exc)},
            status_code=403,
        )
    except ChatNotAllowedError as exc:
        return JSONResponse(
            {"error": "chat_not_allowed", "detail": str(exc)},
            status_code=403,
        )
    except (RuntimeError, RPCError) as exc:
        return JSONResponse(
            {"error": "adapter_unavailable", "detail": str(exc)},
            status_code=503,
        )

    headers = {
        "Cache-Control": "private, no-store",
        "X-Tg-Cadence-Media-Type": media.media_type,
        "X-Tg-Cadence-Thumb": "true" if media.is_thumb else "false",
    }
    disposition = _sanitize_content_disposition(media.file_name)
    if disposition is not None:
        headers["Content-Disposition"] = disposition

    return Response(
        content=media.data,
        status_code=200,
        media_type=media.mime_type,
        headers=headers,
    )


async def _serve_sticker_media_http(
    service: _McpServiceContext,
    sticker_id: str,
    request: Request,
) -> Response:
    try:
        cleaned_sticker_id = _validate_sticker_id(sticker_id)
        thumb_only = _parse_thumb_only_query(request)
    except ValueError as exc:
        return JSONResponse(
            {"error": "invalid_request", "detail": str(exc)},
            status_code=400,
        )

    if service.adapter is None:
        return JSONResponse(
            {"error": "adapter_unavailable", "detail": "Telegram adapter is not available"},
            status_code=503,
        )

    try:
        media = await service.adapter.download_sticker_media(
            cleaned_sticker_id,
            max_bytes=service.settings.media_max_bytes,
            thumb_only=thumb_only,
        )
    except MediaDownloadError as exc:
        return JSONResponse(
            {"error": exc.reason, "detail": exc.detail},
            status_code=_MEDIA_ERROR_STATUS.get(exc.reason, 500),
        )
    except ValueError as exc:
        return JSONResponse(
            {"error": "invalid_request", "detail": str(exc)},
            status_code=400,
        )
    except (RuntimeError, RPCError) as exc:
        return JSONResponse(
            {"error": "adapter_unavailable", "detail": str(exc)},
            status_code=503,
        )

    headers = {
        "Cache-Control": "private, max-age=86400",
        "X-Tg-Cadence-Media-Type": "sticker",
        "X-Tg-Cadence-Thumb": "true" if media.is_thumb else "false",
    }
    return Response(
        content=media.data,
        status_code=200,
        media_type=media.mime_type,
        headers=headers,
    )


def _register_multi_chat_read_tools(server: MCPServer, service: _McpServiceContext) -> None:
    @server.tool(annotations=ToolAnnotations(read_only_hint=True))
    async def get_inbox_status(
        limit: StrictInt = 20,
        cursor: str | None = None,
        unread_only: bool = False,
        chat_ids: list[StrictInt] | None = None,
        since: StrictInt | None = None,
        include_preview: bool = True,
        preview_chars: StrictInt = 120,
        volume_window_days: StrictInt | None = None,
    ) -> InboxStatusResponse:
        """Return cursor-paginated inbox summary across authorized private dialogs."""
        return await service.get_inbox_status(
            limit=limit,
            cursor=cursor,
            unread_only=unread_only,
            chat_ids=list(chat_ids) if chat_ids is not None else None,
            since=since,
            include_preview=include_preview,
            preview_chars=preview_chars,
            volume_window_days=volume_window_days,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=True))
    async def read_chat(
        chat_id: StrictInt,
        limit: StrictInt = 30,
        before_msg_id: StrictInt | None = None,
        around_msg_id: StrictInt | None = None,
        after_msg_id: StrictInt | None = None,
    ) -> ReadChatResponse:
        """Read ordered messages and state for an authorized chat_id without read receipts."""
        target_chat_id = service.authorize_multi_chat(chat_id)
        return await service.read_chat(
            target_chat_id,
            limit=limit,
            before_msg_id=before_msg_id,
            around_msg_id=around_msg_id,
            after_msg_id=after_msg_id,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=True))
    async def search_chat_history(
        chat_id: StrictInt,
        query: str,
        limit: StrictInt = 10,
    ) -> SearchChatHistoryResponse:
        """Search mirrored messages strictly within an authorized chat_id."""
        target_chat_id = service.authorize_multi_chat(chat_id)
        return await service.search_chat_history(target_chat_id, query=query, limit=limit)

    @server.tool(annotations=ToolAnnotations(read_only_hint=True))
    async def get_job_status(job_id: str) -> OutboundJobRecord:
        """Return outbound job status if the job belongs to an authorized chat_id."""
        return await service.get_job_status(job_id)

    @server.tool(annotations=ToolAnnotations(read_only_hint=True))
    async def get_style_profile(
        chat_id: StrictInt,
        lookback_days: StrictInt | None = None,
        max_candidates: StrictInt | None = 40,
        max_prompt_gap_sec: StrictInt | None = 1800,
        max_exchange_turns: StrictInt | None = 6,
    ) -> StyleProfile | None:
        """Return per-dialog mechanical StyleProfile for chat_id, or null on cold start."""
        # Cadence Protocol v1.7 / v1.8 §4.2 & ADR 0003 §2: Registered only on /mcp and /mcp/ro; omitted from /mcp/dialog and read_chat.
        target_chat_id = service.authorize_multi_chat(chat_id)
        return await service.get_style_profile(
            target_chat_id,
            lookback_days=lookback_days,
            max_candidates=max_candidates,
            max_prompt_gap_sec=max_prompt_gap_sec,
            max_exchange_turns=max_exchange_turns,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=True))
    async def get_message_media(
        chat_id: StrictInt,
        msg_id: StrictInt,
        thumb_only: bool = False,
    ) -> list[TextContent | ImageContent | AudioContent | EmbeddedResource]:
        """Download raw media bytes (or JPEG thumbnail) for an authorized chat_id and msg_id."""
        target_chat_id = service.authorize_multi_chat(chat_id)
        return await service.get_message_media(
            target_chat_id,
            msg_id=msg_id,
            thumb_only=thumb_only,
        )


def _register_ro_only_tools(server: MCPServer, service: _McpServiceContext) -> None:
    # Cadence Protocol v1.4 / v1.8 / v1.9 §4.2: get_pacing_history and get_sticker_emoji_context are strictly registered on /mcp/ro only.
    @server.tool(annotations=ToolAnnotations(read_only_hint=True))
    async def get_pacing_history(
        chat_ids: list[StrictInt] | None = None,
        since: StrictInt | None = None,
        until: StrictInt | None = None,
        max_chats: StrictInt = 25,
        max_messages_per_chat: StrictInt = 500,
        max_total_messages: StrictInt = 10000,
    ) -> PacingHistoryResponse:
        """Return bounded, privacy-safe chronological timing history for pacing curve calibration."""
        return await service.get_pacing_history(
            chat_ids=list(chat_ids) if chat_ids is not None else None,
            since=since,
            until=until,
            max_chats=max_chats,
            max_messages_per_chat=max_messages_per_chat,
            max_total_messages=max_total_messages,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=True))
    async def get_sticker_emoji_context(
        chat_id: StrictInt,
        lookback_days: StrictInt | None = 180,
        max_stickers: StrictInt = 15,
        max_emojis: StrictInt = 10,
        max_reactions: StrictInt = 10,
        samples_per_item: StrictInt = 3,
        context_messages_before: StrictInt = 4,
    ) -> StickerEmojiContextResponse:
        """Return entity-grouped authentic owner sticker, recurring inline-emoji, and reaction usage with surrounding context."""
        target_chat_id = service.authorize_multi_chat(chat_id)
        return await service.get_sticker_emoji_context(
            target_chat_id,
            lookback_days=lookback_days,
            max_stickers=max_stickers,
            max_emojis=max_emojis,
            max_reactions=max_reactions,
            samples_per_item=samples_per_item,
            context_messages_before=context_messages_before,
        )


def _register_multi_chat_write_tools(server: MCPServer, service: _McpServiceContext) -> None:
    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def send_message(
        chat_id: StrictInt,
        bubbles: Annotated[list[OutboundBubble], Field(min_length=1)],
        mark_read: bool = True,
        patience: PatienceFloat | None = None,
        hold_in_chat_sec: NonNegativeFiniteFloat | None = None,
        offline_delay_sec: NonNegativeFiniteFloat | None = None,
        typing_credit_sec: NonNegativeFiniteFloat | None = None,
        reading_pause_sec: NonNegativeFiniteFloat | None = None,
        media_ingestion_speed: PositiveFiniteFloat | None = None,
    ) -> OutboundJobQueuedResponse:
        """Enqueue a humanized single- or multi-bubble outbound message (requires rw/control mode)."""
        target_chat_id = service.authorize_multi_chat(chat_id)
        return await service.send_message(
            target_chat_id,
            bubbles=bubbles,
            mark_read=mark_read,
            patience=patience,
            hold_in_chat_sec=hold_in_chat_sec,
            offline_delay_sec=offline_delay_sec,
            typing_credit_sec=typing_credit_sec,
            reading_pause_sec=reading_pause_sec,
            media_ingestion_speed=media_ingestion_speed,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def mark_as_read(
        chat_id: StrictInt,
        up_to_msg_id: StrictInt,
        hold_in_chat_sec: NonNegativeFiniteFloat | None = None,
        offline_delay_sec: NonNegativeFiniteFloat | None = None,
        start_typing: bool = False,
        typing_delay_sec: NonNegativeFiniteFloat | None = None,
        media_ingestion_speed: PositiveFiniteFloat | None = None,
    ) -> OutboundJobQueuedResponse:
        """Enqueue an explicit humanized read acknowledgement up to up_to_msg_id (requires rw/control mode)."""
        target_chat_id = service.authorize_multi_chat(chat_id)
        return await service.mark_as_read(
            target_chat_id,
            up_to_msg_id=up_to_msg_id,
            hold_in_chat_sec=hold_in_chat_sec,
            offline_delay_sec=offline_delay_sec,
            start_typing=start_typing,
            typing_delay_sec=typing_delay_sec,
            media_ingestion_speed=media_ingestion_speed,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def edit_message(
        chat_id: StrictInt,
        msg_id: StrictInt,
        text: str,
    ) -> OutboundJobQueuedResponse:
        """Enqueue a humanized edit of a recent daemon-sent message (requires rw/control mode)."""
        target_chat_id = service.authorize_multi_chat(chat_id)
        return await service.edit_message(
            target_chat_id,
            msg_id=msg_id,
            text=text,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def delete_message(
        chat_id: StrictInt,
        msg_id: StrictInt,
    ) -> OutboundJobQueuedResponse:
        """Enqueue a humanized delete (revoke=True) of a recent daemon-sent message (requires rw/control mode)."""
        target_chat_id = service.authorize_multi_chat(chat_id)
        return await service.delete_message(
            target_chat_id,
            msg_id=msg_id,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def send_reaction(
        chat_id: StrictInt,
        msg_id: StrictInt,
        emoji: str | None,
        mark_read: bool = True,
        patience: PatienceFloat | None = None,
        hold_in_chat_sec: NonNegativeFiniteFloat | None = None,
        offline_delay_sec: NonNegativeFiniteFloat | None = None,
        reading_pause_sec: NonNegativeFiniteFloat | None = None,
        media_ingestion_speed: PositiveFiniteFloat | None = None,
    ) -> OutboundJobQueuedResponse:
        """Enqueue a humanized reaction (or clear when emoji is None/empty) on msg_id (requires rw/control mode)."""
        target_chat_id = service.authorize_multi_chat(chat_id)
        return await service.send_reaction(
            target_chat_id,
            msg_id=msg_id,
            emoji=emoji,
            mark_read=mark_read,
            patience=patience,
            hold_in_chat_sec=hold_in_chat_sec,
            offline_delay_sec=offline_delay_sec,
            reading_pause_sec=reading_pause_sec,
            media_ingestion_speed=media_ingestion_speed,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def send_sticker(
        chat_id: StrictInt,
        sticker_id: str,
        reply_to_msg_id: StrictInt | None = None,
        mark_read: bool = True,
        patience: PatienceFloat | None = None,
        hold_in_chat_sec: NonNegativeFiniteFloat | None = None,
        offline_delay_sec: NonNegativeFiniteFloat | None = None,
        reading_pause_sec: NonNegativeFiniteFloat | None = None,
        media_ingestion_speed: PositiveFiniteFloat | None = None,
    ) -> OutboundJobQueuedResponse:
        """Enqueue a humanized sticker send with zero typing delay (requires rw/control mode)."""
        target_chat_id = service.authorize_multi_chat(chat_id)
        return await service.send_sticker(
            target_chat_id,
            sticker_id=sticker_id,
            reply_to_msg_id=reply_to_msg_id,
            mark_read=mark_read,
            patience=patience,
            hold_in_chat_sec=hold_in_chat_sec,
            offline_delay_sec=offline_delay_sec,
            reading_pause_sec=reading_pause_sec,
            media_ingestion_speed=media_ingestion_speed,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def leave_chat(
        chat_id: StrictInt,
        after_sec: NonNegativeFiniteFloat = 0.0,
        offline_delay_sec: NonNegativeFiniteFloat | None = None,
    ) -> LeaveChatResponse:
        """Trim or close an active viewport hold for chat_id (requires rw/control mode)."""
        target_chat_id = service.authorize_multi_chat(chat_id)
        return await service.leave_chat(
            target_chat_id,
            after_sec=after_sec,
            offline_delay_sec=offline_delay_sec,
        )


def _register_multi_chat_control_tools(server: MCPServer, service: _McpServiceContext) -> None:
    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def mint_dialog_token(
        chat_id: StrictInt,
        mode: Literal["ro", "rw"] = "ro",
        ttl_sec: StrictInt | None = None,
    ) -> MintedDialogTokenResponse:
        """Mint a short-lived single-dialog token and URL for an existing visible contact (requires control mode)."""
        return await service.mint_dialog_token(
            chat_id,
            mode=mode,
            ttl_sec=ttl_sec,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def cancel_outbound_jobs(
        chat_id: StrictInt,
        reason: str | None = None,
    ) -> CancelOutboundJobsResponse:
        """Drain queued jobs, abort any active job, and close any open viewport hold for chat_id (requires control mode)."""
        return await service.cancel_outbound_jobs(
            chat_id,
            reason=reason,
            required_mode="control",
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def send_human_message(
        chat_id: StrictInt,
        text: str,
        reply_to_msg_id: StrictInt | None = None,
        mark_read: bool = True,
        suppress_takeover_cooldown: bool = True,
    ) -> SendHumanMessageResponse:
        """Send an immediate synchronous origin='human' message on the control surface without motor delays (requires control mode)."""
        return await service.send_human_message(
            chat_id,
            text=text,
            reply_to_msg_id=reply_to_msg_id,
            mark_read=mark_read,
            suppress_takeover_cooldown=suppress_takeover_cooldown,
        )


def _register_dialog_tools(server: MCPServer, service: _McpServiceContext) -> None:
    # ADR 0003 §2B: zero tools on /mcp/dialog expose a chat_id parameter; chat_id comes from token.
    @server.tool(annotations=ToolAnnotations(read_only_hint=True))
    async def read_chat(
        limit: StrictInt = 30,
        before_msg_id: StrictInt | None = None,
        around_msg_id: StrictInt | None = None,
        after_msg_id: StrictInt | None = None,
    ) -> ReadChatResponse:
        """Read ordered messages and state for the token-bound private dialog."""
        bound_chat_id = service.bind_dialog_chat()
        return await service.read_chat(
            bound_chat_id,
            limit=limit,
            before_msg_id=before_msg_id,
            around_msg_id=around_msg_id,
            after_msg_id=after_msg_id,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=True))
    async def search_chat_history(
        query: str,
        limit: StrictInt = 10,
    ) -> SearchChatHistoryResponse:
        """Search mirrored messages strictly within the token-bound private dialog."""
        bound_chat_id = service.bind_dialog_chat()
        return await service.search_chat_history(bound_chat_id, query=query, limit=limit)

    @server.tool(annotations=ToolAnnotations(read_only_hint=True))
    async def get_job_status(job_id: str) -> OutboundJobRecord:
        """Return outbound job status only when the job belongs to the token-bound dialog."""
        bound_chat_id = service.bind_dialog_chat()
        return await service.get_job_status(job_id, bound_chat_id=bound_chat_id)

    @server.tool(annotations=ToolAnnotations(read_only_hint=True))
    async def get_message_media(
        msg_id: StrictInt,
        thumb_only: bool = False,
    ) -> list[TextContent | ImageContent | AudioContent | EmbeddedResource]:
        """Download raw media bytes (or JPEG thumbnail) for msg_id in the token-bound dialog."""
        bound_chat_id = service.bind_dialog_chat()
        return await service.get_message_media(
            bound_chat_id,
            msg_id=msg_id,
            thumb_only=thumb_only,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def send_message(
        bubbles: Annotated[list[OutboundBubble], Field(min_length=1)],
        mark_read: bool = True,
        patience: PatienceFloat | None = None,
        hold_in_chat_sec: NonNegativeFiniteFloat | None = None,
        offline_delay_sec: NonNegativeFiniteFloat | None = None,
        typing_credit_sec: NonNegativeFiniteFloat | None = None,
        reading_pause_sec: NonNegativeFiniteFloat | None = None,
        media_ingestion_speed: PositiveFiniteFloat | None = None,
    ) -> OutboundJobQueuedResponse:
        """Enqueue a humanized outbound message for the token-bound dialog (requires rw/control mode)."""
        bound_chat_id = service.bind_dialog_chat()
        return await service.send_message(
            bound_chat_id,
            bubbles=bubbles,
            mark_read=mark_read,
            patience=patience,
            hold_in_chat_sec=hold_in_chat_sec,
            offline_delay_sec=offline_delay_sec,
            typing_credit_sec=typing_credit_sec,
            reading_pause_sec=reading_pause_sec,
            media_ingestion_speed=media_ingestion_speed,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def mark_as_read(
        up_to_msg_id: StrictInt,
        hold_in_chat_sec: NonNegativeFiniteFloat | None = None,
        offline_delay_sec: NonNegativeFiniteFloat | None = None,
        start_typing: bool = False,
        typing_delay_sec: NonNegativeFiniteFloat | None = None,
        media_ingestion_speed: PositiveFiniteFloat | None = None,
    ) -> OutboundJobQueuedResponse:
        """Enqueue an explicit humanized read acknowledgement for the token-bound dialog (requires rw/control mode)."""
        bound_chat_id = service.bind_dialog_chat()
        return await service.mark_as_read(
            bound_chat_id,
            up_to_msg_id=up_to_msg_id,
            hold_in_chat_sec=hold_in_chat_sec,
            offline_delay_sec=offline_delay_sec,
            start_typing=start_typing,
            typing_delay_sec=typing_delay_sec,
            media_ingestion_speed=media_ingestion_speed,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def edit_message(
        msg_id: StrictInt,
        text: str,
    ) -> OutboundJobQueuedResponse:
        """Enqueue a humanized edit of a recent daemon-sent message for the token-bound dialog (requires rw/control mode)."""
        bound_chat_id = service.bind_dialog_chat()
        return await service.edit_message(
            bound_chat_id,
            msg_id=msg_id,
            text=text,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def delete_message(
        msg_id: StrictInt,
    ) -> OutboundJobQueuedResponse:
        """Enqueue a humanized delete (revoke=True) of a recent daemon-sent message for the token-bound dialog (requires rw/control mode)."""
        bound_chat_id = service.bind_dialog_chat()
        return await service.delete_message(
            bound_chat_id,
            msg_id=msg_id,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def send_reaction(
        msg_id: StrictInt,
        emoji: str | None,
        mark_read: bool = True,
        patience: PatienceFloat | None = None,
        hold_in_chat_sec: NonNegativeFiniteFloat | None = None,
        offline_delay_sec: NonNegativeFiniteFloat | None = None,
        reading_pause_sec: NonNegativeFiniteFloat | None = None,
        media_ingestion_speed: PositiveFiniteFloat | None = None,
    ) -> OutboundJobQueuedResponse:
        """Enqueue a humanized reaction (or clear when emoji is None/empty) for the token-bound dialog (requires rw/control mode)."""
        bound_chat_id = service.bind_dialog_chat()
        return await service.send_reaction(
            bound_chat_id,
            msg_id=msg_id,
            emoji=emoji,
            mark_read=mark_read,
            patience=patience,
            hold_in_chat_sec=hold_in_chat_sec,
            offline_delay_sec=offline_delay_sec,
            reading_pause_sec=reading_pause_sec,
            media_ingestion_speed=media_ingestion_speed,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def send_sticker(
        sticker_id: str,
        reply_to_msg_id: StrictInt | None = None,
        mark_read: bool = True,
        patience: PatienceFloat | None = None,
        hold_in_chat_sec: NonNegativeFiniteFloat | None = None,
        offline_delay_sec: NonNegativeFiniteFloat | None = None,
        reading_pause_sec: NonNegativeFiniteFloat | None = None,
        media_ingestion_speed: PositiveFiniteFloat | None = None,
    ) -> OutboundJobQueuedResponse:
        """Enqueue a humanized sticker send with zero typing delay for the token-bound dialog (requires rw/control mode)."""
        bound_chat_id = service.bind_dialog_chat()
        return await service.send_sticker(
            bound_chat_id,
            sticker_id=sticker_id,
            reply_to_msg_id=reply_to_msg_id,
            mark_read=mark_read,
            patience=patience,
            hold_in_chat_sec=hold_in_chat_sec,
            offline_delay_sec=offline_delay_sec,
            reading_pause_sec=reading_pause_sec,
            media_ingestion_speed=media_ingestion_speed,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def leave_chat(
        after_sec: NonNegativeFiniteFloat = 0.0,
        offline_delay_sec: NonNegativeFiniteFloat | None = None,
    ) -> LeaveChatResponse:
        """Trim or close an active viewport hold for the token-bound dialog (requires rw/control mode)."""
        bound_chat_id = service.bind_dialog_chat()
        return await service.leave_chat(
            bound_chat_id,
            after_sec=after_sec,
            offline_delay_sec=offline_delay_sec,
        )

    @server.tool(annotations=ToolAnnotations(read_only_hint=False))
    async def cancel_outbound_jobs(
        reason: str | None = None,
    ) -> CancelOutboundJobsResponse:
        """Drain queued jobs, abort any active job, and close any open viewport hold for the token-bound dialog (requires rw/control mode)."""
        bound_chat_id = service.bind_dialog_chat()
        return await service.cancel_outbound_jobs(
            bound_chat_id,
            reason=reason,
            required_mode="rw",
        )


def create_asgi_app(
    settings: Settings,
    store: SqliteStore,
    adapter: TelegramAdapter | None = None,
    humanizer: Humanizer | None = None,
    webhook_dispatcher: WebhookDispatcher | None = None,
    host: str | None = None,
    port: int | None = None,
) -> Starlette:
    """Create the authenticated Starlette ASGI app serving /mcp, /mcp/ro, and /mcp/dialog."""
    secret_bytes = settings.require_mcp_secret()
    service = _McpServiceContext(
        settings,
        store,
        adapter,
        humanizer=humanizer,
        webhook_dispatcher=webhook_dispatcher,
        host=host,
        port=port,
    )

    multi_server = MCPServer("tg-cadence")
    _register_multi_chat_read_tools(multi_server, service)
    _register_multi_chat_write_tools(multi_server, service)
    _register_multi_chat_control_tools(multi_server, service)

    ro_server = MCPServer("tg-cadence-ro")
    _register_multi_chat_read_tools(ro_server, service)
    _register_ro_only_tools(ro_server, service)

    dialog_server = MCPServer("tg-cadence-dialog")
    _register_dialog_tools(dialog_server, service)

    # Mandatory HMAC Bearer authentication protects every surface regardless of Host header.
    transport_security = TransportSecuritySettings(enable_dns_rebinding_protection=False)
    effective_host = host if host is not None else settings.mcp_host
    multi_server.streamable_http_app(
        streamable_http_path="/mcp",
        transport_security=transport_security,
        host=effective_host,
    )
    ro_server.streamable_http_app(
        streamable_http_path="/mcp/ro",
        transport_security=transport_security,
        host=effective_host,
    )
    dialog_server.streamable_http_app(
        streamable_http_path="/mcp/dialog",
        transport_security=transport_security,
        host=effective_host,
    )

    multi_endpoint: Any = StreamableHTTPASGIApp(multi_server.session_manager)
    ro_endpoint: Any = StreamableHTTPASGIApp(ro_server.session_manager)
    dialog_endpoint: Any = StreamableHTTPASGIApp(dialog_server.session_manager)

    async def media_dialog_endpoint(request: Request) -> Response:
        msg_id = int(request.path_params["msg_id"])
        claims = get_current_claims()
        owner_id = service._owner_id()
        try:
            bound_chat_id = bind_dialog_chat_id(
                claims,
                owner_user_id=owner_id,
                denylisted_chat_ids=settings.denylisted_chat_ids,
                allowed_chat_ids=settings.allowed_chat_ids,
            )
        except TokenAuthError as exc:
            return JSONResponse({"error": "forbidden", "detail": str(exc)}, status_code=403)
        return await _serve_media_http(service, bound_chat_id, msg_id, request)

    async def media_chat_endpoint(request: Request) -> Response:
        chat_id = int(request.path_params["chat_id"])
        msg_id = int(request.path_params["msg_id"])
        claims = get_current_claims()
        owner_id = service._owner_id()
        if chat_id <= 0 or is_denylisted_chat_id(
            chat_id,
            owner_user_id=owner_id,
            denylisted_chat_ids=settings.denylisted_chat_ids,
        ):
            return JSONResponse(
                {"error": "denylisted_chat", "detail": f"chat_id={chat_id} is denylisted"},
                status_code=403,
            )
        if settings.allowed_chat_ids is not None and chat_id not in settings.allowed_chat_ids:
            return JSONResponse(
                {"error": "chat_not_allowed", "detail": f"chat_id={chat_id} is not in ALLOWED_CHAT_IDS"},
                status_code=403,
            )
        try:
            authorize_chat(
                claims,
                chat_id,
                owner_user_id=owner_id,
                denylisted_chat_ids=settings.denylisted_chat_ids,
                allowed_chat_ids=settings.allowed_chat_ids,
            )
        except TokenAuthError as exc:
            return JSONResponse({"error": "forbidden", "detail": str(exc)}, status_code=403)
        return await _serve_media_http(service, chat_id, msg_id, request)

    async def media_sticker_endpoint(request: Request) -> Response:
        claims = get_current_claims()
        # Read-only cross-chat sticker retrieval requires a wildcard 'ro' or 'control' token (ADR 0003 §2C).
        if claims.chats != "*" or claims.mode not in ("ro", "control"):
            return JSONResponse(
                {
                    "error": "forbidden",
                    "detail": "Sticker media route requires a wildcard ('*') token with mode 'ro' or 'control'",
                },
                status_code=403,
            )
        sticker_id = str(request.path_params.get("sticker_id", ""))
        return await _serve_sticker_media_http(service, sticker_id, request)

    @contextlib.asynccontextmanager
    async def lifespan(_app: Starlette) -> AsyncIterator[None]:
        async with contextlib.AsyncExitStack() as stack:
            await stack.enter_async_context(multi_server.session_manager.run())
            await stack.enter_async_context(ro_server.session_manager.run())
            await stack.enter_async_context(dialog_server.session_manager.run())
            yield

    return Starlette(
        routes=[
            Route("/mcp", endpoint=multi_endpoint),
            Route("/mcp/", endpoint=multi_endpoint),
            Route("/mcp/ro", endpoint=ro_endpoint),
            Route("/mcp/ro/", endpoint=ro_endpoint),
            Route("/mcp/dialog", endpoint=dialog_endpoint),
            Route("/mcp/dialog/", endpoint=dialog_endpoint),
            Route("/media/dialog/{msg_id:int}", endpoint=media_dialog_endpoint, methods=["GET"]),
            Route("/media/sticker/", endpoint=media_sticker_endpoint, methods=["GET"]),
            Route("/media/sticker/{sticker_id:str}", endpoint=media_sticker_endpoint, methods=["GET"]),
            Route("/media/{chat_id:int}/{msg_id:int}", endpoint=media_chat_endpoint, methods=["GET"]),
        ],
        middleware=[
            Middleware(
                _BearerAuthMiddleware,
                secret_bytes=secret_bytes,
                settings=settings,
                store=store,
                adapter=adapter,
            )
        ],
        lifespan=lifespan,
    )
