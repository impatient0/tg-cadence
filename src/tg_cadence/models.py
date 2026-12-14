"""Domain models, MCP input/output schemas, and immutable safety guards."""

from __future__ import annotations

import math
from collections.abc import Collection, Iterable
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    StrictInt,
    field_validator,
    model_validator,
)

# ADR 0002 §2: Telegram service and login-code accounts are permanently blocked.
IMMUTABLE_DENYLIST_CHAT_IDS: frozenset[int] = frozenset({777000, 42777})

TokenMode = Literal["ro", "rw", "control"]
MessageOrigin = Literal["human", "daemon", "peer", "unknown"]
# Cadence Protocol v1.5 / v1.10 §3.4 & §6: live motor-phase telemetry enum.
MotorPhase = Literal[
    "idle",
    "reading_pause",
    "pre_typing_delay",
    "typing",
    "choosing_sticker",
    "inter_bubble_pause",
    "yielding_to_peer_typing",
    "viewport_hold",
    "offline_teardown",
]
OutboundJobType = Literal[
    "send_message",
    "mark_as_read",
    "send_reaction",
    "send_sticker",
    "edit_message",
    "delete_message",
]
OutboundJobStatus = Literal[
    "queued",
    "in_progress",
    "sent",
    "completed",
    "aborted_new_message",
    "aborted_human_takeover",
    "cancelled",
    "failed",
]


def _reject_bool_patience(value: Any) -> Any:
    if isinstance(value, bool):
        raise ValueError("typing_patience must be a finite number in [0.0, 1.0], not a boolean")
    return value


PatienceFloat = Annotated[
    float,
    Field(ge=0.0, le=1.0, allow_inf_nan=False),
    BeforeValidator(_reject_bool_patience),
]


def validate_patience(value: Any, *, field_name: str = "typing_patience") -> float:
    """Validate that a Python-level patience value is a finite non-bool number in [0.0, 1.0]."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field_name} must be a finite number between 0.0 and 1.0")
    result = float(value)
    if not math.isfinite(result) or result < 0.0 or result > 1.0:
        raise ValueError(f"{field_name} must be finite and between 0.0 and 1.0")
    return result


def is_denylisted_chat_id(
    chat_id: int,
    *,
    owner_user_id: int | None = None,
    denylisted_chat_ids: Iterable[int] = (),
) -> bool:
    """Return True if chat_id is on the immutable denylist, Saved Messages, or DENYLISTED_CHAT_IDS (ADR 0002 §2, ADR 0006 §2)."""
    if chat_id in IMMUTABLE_DENYLIST_CHAT_IDS:
        return True
    if owner_user_id is not None and chat_id == owner_user_id:
        return True
    if chat_id in denylisted_chat_ids:
        return True
    return False


def is_chat_visible(
    chat_id: int,
    *,
    owner_user_id: int | None = None,
    denylisted_chat_ids: Iterable[int] = (),
    allowed_chat_ids: Collection[int] | None = None,
) -> bool:
    """Return True iff chat_id passes denylists and optional ALLOWED_CHAT_IDS (ADR 0006 §2)."""
    if is_denylisted_chat_id(
        chat_id,
        owner_user_id=owner_user_id,
        denylisted_chat_ids=denylisted_chat_ids,
    ):
        return False
    if allowed_chat_ids is not None and chat_id not in allowed_chat_ids:
        return False
    return True


class TokenClaims(BaseModel):
    """Stateless HMAC capability token payload schema governed by ADR 0003 §1."""

    model_config = ConfigDict(extra="forbid")

    chats: Literal["*"] | list[StrictInt]
    mode: TokenMode
    exp: StrictInt | None = None

    @field_validator("chats")
    @classmethod
    def _validate_chats(cls, value: Literal["*"] | list[int]) -> Literal["*"] | list[int]:
        if value == "*":
            return value
        if len(value) == 0:
            raise ValueError("Token chats list must not be empty")
        deduped: list[int] = []
        for chat_id in value:
            if chat_id in IMMUTABLE_DENYLIST_CHAT_IDS:
                raise ValueError(
                    f"Token cannot grant access to denylisted service account {chat_id}"
                )
            if chat_id not in deduped:
                deduped.append(chat_id)
        return deduped


class MediaMetadata(BaseModel):
    """Metadata-only media representation stored in messages.media_meta_json (ADR 0002 §5, Cadence Protocol v1.8)."""

    model_config = ConfigDict(extra="allow")

    duration_sec: int | float | None = None
    file_name: str | None = None
    mime_type: str | None = None
    sticker_emoji: str | None = None
    sticker_id: str | None = None
    sticker_set_name: str | None = None
    sticker_animated: bool | None = None
    size_bytes: StrictInt | None = Field(default=None, ge=0)

    def format_placeholder(self, media_type: str) -> str:
        """Render concise placeholder text such as '[voice, 14s]' for read_chat / previews."""
        details: list[str] = [media_type]
        if self.sticker_emoji:
            details.append(self.sticker_emoji)
        if self.file_name:
            details.append(self.file_name)
        if self.duration_sec is not None:
            secs = int(round(self.duration_sec))
            details.append(f"{secs}s")
        return f"[{', '.join(details)}]"


MediaDownloadErrorReason = Literal[
    "denylisted_chat",
    "chat_not_allowed",
    "message_not_found",
    "message_deleted",
    "no_media",
    "media_type_unsupported",
    "media_too_large",
    "media_unavailable",
    "sticker_not_found",
]


class MediaDownloadError(Exception):
    """Raised when on-demand media download fails policy, metadata, or MTProto checks (ADR 0002 §5)."""

    def __init__(
        self,
        chat_id: int,
        msg_id: int,
        reason: MediaDownloadErrorReason,
        detail: str,
    ) -> None:
        super().__init__(detail)
        self.chat_id = chat_id
        self.msg_id = msg_id
        self.reason: MediaDownloadErrorReason = reason
        self.detail = detail


# Cadence Protocol v1.8 §6 & ADR 0003 §2: canonical write-policy failure reason codes.
WritePolicyReason = Literal[
    "read_only_mode",
    "denylisted_chat",
    "chat_not_allowed",
    "contact_not_found",
    "human_takeover_active",
    "message_not_found",
    "message_already_deleted",
    "message_not_daemon_origin",
    "mutation_window_expired",
    "sticker_not_found",
]


class HumanizerError(Exception):
    """Base exception for humanizer scheduling, policy, and execution failures."""


class WritePolicyError(HumanizerError):
    """Raised when a write tool fails the deterministic Python write firewall (ADR 0002, ADR 0003, Cadence Protocol v1.8 §6)."""

    def __init__(self, chat_id: int, reason: WritePolicyReason, detail: str) -> None:
        super().__init__(detail)
        self.chat_id = chat_id
        self.reason: WritePolicyReason = reason
        self.detail = detail


class DownloadedMedia(BaseModel):
    """On-demand downloaded media payload and resolved metadata (ADR 0002 §5)."""

    chat_id: int
    msg_id: int
    media_type: str
    mime_type: str
    file_name: str | None = None
    size_bytes: StrictInt = Field(ge=0)
    is_thumb: bool = False
    data: bytes


class ContactRecord(BaseModel):
    """Pure Telegram contact mirror record governed by ADR 0002 §3–4 and ADR 0006 §1."""

    chat_id: int
    username: str | None = None
    display_name: str
    read_inbox_max_id: int = 0
    last_human_activity_at: int | None = None
    last_human_message_at: int | None = None
    created_at: int
    updated_at: int


class StickerRecord(BaseModel):
    """Internal SQLite sticker descriptor row storing private Telegram delivery fields (Cadence Protocol v1.8)."""

    sticker_id: str = Field(min_length=1)
    document_id: StrictInt
    access_hash: StrictInt
    file_reference: bytes = b""
    sticker_set_id: StrictInt | None = None
    sticker_set_name: str | None = None
    sticker_emoji: str | None = None
    mime_type: str | None = None
    animated: bool = False
    source_chat_id: StrictInt | None = None
    source_msg_id: StrictInt | None = None
    updated_at: StrictInt = Field(ge=0)


class MessageReaction(BaseModel):
    """Single emoji reaction aggregate on a mirrored message (ADR 0002 §4)."""

    emoji: str = Field(min_length=1)
    count: int = Field(default=1, ge=1)
    chosen: bool = False


class MessageRecord(BaseModel):
    """Mirrored private conversation message governed by ADR 0002 §4–5."""

    chat_id: int
    msg_id: int
    sender_id: int | None = None
    is_outgoing: bool
    origin: MessageOrigin = "unknown"
    text: str | None = None
    media_type: str | None = None
    media_meta: MediaMetadata | None = None
    reply_to_msg_id: int | None = None
    timestamp: int
    edited_at: int | None = None
    deleted_at: int | None = None
    reactions: list[MessageReaction] = Field(default_factory=list)
    ingested_at: int

    def rendered_text(self) -> str:
        """Return text with media placeholder when media_type is present."""
        placeholder = (
            (self.media_meta or MediaMetadata()).format_placeholder(self.media_type)
            if self.media_type
            else ""
        )
        if placeholder and self.text:
            return f"{placeholder} {self.text}"
        if placeholder:
            return placeholder
        return self.text or ""


class OutboundBubble(BaseModel):
    """Single structured outbound message bubble with optional per-bubble quote-reply target (Cadence Protocol v1.6)."""

    model_config = ConfigDict(extra="forbid")

    text: str
    reply_to_msg_id: StrictInt | None = Field(default=None, gt=0)

    @field_validator("text")
    @classmethod
    def _validate_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Bubble text must be a non-empty string")
        return value


class OutboundJobRecord(BaseModel):
    """Persisted humanized outbound job row governed by ADR 0002 §4, ADR 0004 §2, and Cadence Protocol v1.6."""

    job_id: str
    chat_id: int
    job_type: OutboundJobType
    bubbles: list[OutboundBubble] | None = None
    payload: dict[str, Any] | None = None
    up_to_msg_id: int | None = None
    mark_read: bool = True
    patience: PatienceFloat | None = None
    status: OutboundJobStatus
    sent_msg_ids: list[int] = Field(default_factory=list)
    error: str | None = None
    created_at: int
    updated_at: int

    @model_validator(mode="after")
    def _validate_job_payload(self) -> OutboundJobRecord:
        if self.job_type == "send_message" and not self.bubbles:
            raise ValueError("send_message job requires non-empty bubbles")
        return self


class OutboundJobQueuedResponse(BaseModel):
    """Immediate queue receipt returned by send_message and mark_as_read (ADR 0004 §3)."""

    status: Literal["queued"] = "queued"
    job_id: str
    queue_position: StrictInt = Field(ge=1)


class AbortedDraftSummary(BaseModel):
    """Summary of sent vs. unsent bubbles from an aborted outbound job (ADR 0003 §2, ADR 0004 §3)."""

    job_id: str
    status: OutboundJobStatus
    sent_bubbles: list[str] = Field(default_factory=list)
    unsent_bubbles: list[str] = Field(default_factory=list)


class InboxDialogSummary(BaseModel):
    """Per-dialog summary item in get_inbox_status (ADR 0003 §2A, ADR 0006 §4, Cadence Protocol v1.5 §5)."""

    chat_id: int
    display_name: str
    username: str | None = None
    online_status: str = "unknown"
    last_seen: int | None = None
    is_typing: bool = False
    unread_count: int = 0
    has_pending_outbound: bool = False
    human_active_in_chat_recently: bool = False
    last_human_message_at: int | None = None
    last_message_at: int | None = None
    last_message_outgoing: bool | None = None
    last_message_origin: MessageOrigin | None = None
    last_message_preview: str | None = None
    volume_chars: StrictInt | None = Field(default=None, ge=0)
    volume_min_msg_id: StrictInt | None = None


class InboxStatusResponse(BaseModel):
    """Response payload for get_inbox_status on /mcp and /mcp/ro (ADR 0003 §2A)."""

    owner_status: str = "unknown"
    owner_active_recently: bool = False
    last_human_activity_at: int | None = None
    dialogs: list[InboxDialogSummary] = Field(default_factory=list)
    next_cursor: str | None = None


def _reject_bool_non_neg_float(value: Any) -> Any:
    if isinstance(value, bool):
        raise ValueError("value must be a finite non-negative number, not a boolean")
    return value


NonNegativeFiniteFloat = Annotated[
    float,
    Field(ge=0.0, allow_inf_nan=False),
    BeforeValidator(_reject_bool_non_neg_float),
]


def _reject_bool_positive_float(value: Any) -> Any:
    if isinstance(value, bool):
        raise ValueError("value must be a finite positive number, not a boolean")
    return value


PositiveFiniteFloat = Annotated[
    float,
    Field(gt=0.0, allow_inf_nan=False),
    BeforeValidator(_reject_bool_positive_float),
]


class ReadChatResponse(BaseModel):
    """Response payload for read_chat across /mcp, /mcp/ro, and /mcp/dialog (ADR 0003 §2, ADR 0006 §4, Cadence Protocol v1.6)."""

    chat_id: int
    display_name: str
    username: str | None = None
    online_status: str = "unknown"
    last_seen: int | None = None
    is_typing: bool = False
    unread_count: int = 0
    human_active_in_chat_recently: bool = False
    human_takeover_until: int | None = None
    last_human_message_at: int | None = None
    daemon_in_chat: bool = False
    last_daemon_in_chat_at: int | None = None
    daemon_typing: bool = False
    motor_phase: MotorPhase = "idle"
    viewport_hold_remaining_sec: NonNegativeFiniteFloat | None = None
    active_outbound_job: OutboundJobRecord | None = None
    last_aborted_draft: AbortedDraftSummary | None = None
    messages: list[MessageRecord] = Field(default_factory=list)
    has_more: bool = False
    next_before_msg_id: int | None = None
    next_after_msg_id: int | None = None


class SearchMatch(BaseModel):
    """Single message match returned by search_chat_history (ADR 0003 §2)."""

    msg_id: int
    timestamp: int
    origin: MessageOrigin
    is_outgoing: bool
    text: str | None = None
    snippet: str


class SearchChatHistoryResponse(BaseModel):
    """Response payload for search_chat_history (ADR 0003 §2)."""

    chat_id: int
    query: str
    matches: list[SearchMatch] = Field(default_factory=list)


# Cadence Protocol v1.7 / v1.9 §4.2: candidate snippet kind enum including v1.9 pure reaction-only turns.
StyleCandidateKind = Literal[
    "reply",
    "owner_initiated",
    "quote_reply",
    "reaction_or_short",
    "reaction",
]
StyleMessageRole = Literal["peer", "owner"]


class StyleMetrics(BaseModel):
    """Deterministic numeric summary of authentic owner style habits (Cadence Protocol v1.7 §5)."""

    mean_bubbles: float
    median_bubble_chars: int | float
    lowercase_frac: float
    trailing_period_frac: float
    emoji_rate: float
    sticker_share: float
    reaction_rate: float


class StyleCandidateMessage(BaseModel):
    """Single verbatim message inside a StyleProfile or StickerEmojiContextResponse snippet (Cadence Protocol v1.7 / v1.8 §5)."""

    msg_id: int
    role: StyleMessageRole
    timestamp: int
    text: str | None = None
    reply_to_msg_id: int | None = None
    media_type: str | None = None
    sticker_emoji: str | None = None
    sticker_id: str | None = None
    sticker_set_name: str | None = None
    sticker_animated: bool | None = None
    reactions: list[MessageReaction] = Field(default_factory=list)


class StyleCandidateSnippet(BaseModel):
    """Gap-bounded multi-turn conversation snippet for style grounding (Cadence Protocol v1.7 §5)."""

    snippet_id: str
    kind: StyleCandidateKind
    messages: list[StyleCandidateMessage] = Field(default_factory=list)


class MintedDialogTokenResponse(BaseModel):
    """Minted single-dialog token bundle returned by control mint_dialog_token (ADR 0003 §1, ADR 0006 §3)."""

    chat_id: int
    mode: Literal["ro", "rw"]
    exp: int
    dialog_mcp_url: str
    dialog_mcp_token: str


class StyleProfile(BaseModel):
    """Per-dialog authentic owner style profile for persona grounding (Cadence Protocol v1.7 / v1.8 §5, ADR 0003 §2)."""

    sample_size_turns: int
    latest_owner_msg_id: int | None = None
    top_emojis: list[str] = Field(default_factory=list)
    top_reactions: list[str] = Field(default_factory=list)
    metrics: StyleMetrics
    candidates: list[StyleCandidateSnippet] = Field(default_factory=list)


class StickerEmojiContextSample(BaseModel):
    """Single surrounding-context window for an owner sticker or emoji usage (Cadence Protocol v1.8 §5)."""

    messages: list[StyleCandidateMessage] = Field(default_factory=list)


class StickerContextItem(BaseModel):
    """Entity-grouped authentic owner sticker entry with usage samples (Cadence Protocol v1.8 §5)."""

    sticker_id: str = Field(min_length=1)
    sticker_set_name: str | None = None
    sticker_emoji: str | None = None
    animated: bool = False
    owner_send_count: StrictInt = Field(ge=1)
    sample_msg_id: StrictInt = Field(gt=0)
    samples: list[StickerEmojiContextSample] = Field(default_factory=list)


class EmojiContextItem(BaseModel):
    """Entity-grouped recurring authentic owner inline-emoji entry with usage samples (Cadence Protocol v1.8 §5)."""

    emoji: str = Field(min_length=1)
    owner_send_count: StrictInt = Field(ge=1)
    samples: list[StickerEmojiContextSample] = Field(default_factory=list)


class ReactionContextItem(BaseModel):
    """Entity-grouped authentic owner reaction entry with usage samples (Cadence Protocol v1.9 §5)."""

    emoji: str = Field(min_length=1)
    owner_reaction_count: StrictInt = Field(ge=1)
    samples: list[StickerEmojiContextSample] = Field(default_factory=list)


class StickerEmojiContextResponse(BaseModel):
    """Response payload for /mcp/ro get_sticker_emoji_context (Cadence Protocol v1.8 / v1.9 §4.2, §5)."""

    chat_id: StrictInt = Field(gt=0)
    sample_size_sticker_msgs: StrictInt = Field(ge=0)
    sample_size_reaction_msgs: StrictInt = Field(default=0, ge=0)
    latest_owner_msg_id: StrictInt | None = None
    stickers: list[StickerContextItem] = Field(default_factory=list)
    emojis: list[EmojiContextItem] = Field(default_factory=list)
    reactions: list[ReactionContextItem] = Field(default_factory=list)


class PacingHistoryMessage(BaseModel):
    """Privacy-safe message timing entry for get_pacing_history (Cadence Protocol v1.4 / v1.11 §5)."""

    msg_id: int
    is_outgoing: bool
    origin: MessageOrigin
    timestamp: int
    char_len: StrictInt = Field(ge=0)
    ends_with_question: bool
    media_type: str | None = None
    media_duration_sec: NonNegativeFiniteFloat | None = None


class PacingHistoryChat(BaseModel):
    """Per-chat timing history block in PacingHistoryResponse (Cadence Protocol v1.4 §5)."""

    chat_id: int
    display_name: str
    total_messages_in_window: StrictInt = Field(ge=0)
    truncated: bool = False
    messages: list[PacingHistoryMessage] = Field(default_factory=list)


class PacingHistoryResponse(BaseModel):
    """Response payload for /mcp/ro get_pacing_history (Cadence Protocol v1.4 §4.2, §5)."""

    since: int | None = None
    until: int | None = None
    truncated: bool = False
    chats: list[PacingHistoryChat] = Field(default_factory=list)


class LeaveChatResponse(BaseModel):
    """Response returned by runner-internal leave_chat viewport-hold control (ADR 0005 §2)."""

    status: Literal["scheduled", "closed"]
    chat_id: int
    in_chat: bool


class CancelOutboundJobsResponse(BaseModel):
    """Response returned by mechanical cancel_outbound_jobs (ADR 0006 §4, Cadence Protocol v1.2 §5)."""

    status: Literal["cancelled"] = "cancelled"
    chat_id: int
    cancelled_jobs: StrictInt = Field(ge=0)
    closed_viewport: bool


class SendHumanMessageResponse(BaseModel):
    """Response returned by control-surface send_human_message (Cadence Protocol v1.5 §4.1, §5)."""

    status: Literal["sent"] = "sent"
    chat_id: StrictInt = Field(gt=0)
    msg_id: StrictInt = Field(gt=0)
    timestamp: StrictInt = Field(ge=0)
    origin: Literal["human"] = "human"
    cancelled_jobs: StrictInt = Field(ge=0)


class WebhookPeerMessage(BaseModel):
    """Single incoming peer message entry in a peer_message webhook (ADR 0005 §1)."""

    msg_id: int
    text: str | None = None
    reply_to_msg_id: int | None = None
    media_type: str | None = None
    media_meta: MediaMetadata | None = None
    timestamp: str
    edited: bool = False
    previous_text: str | None = None


class PeerMessageWebhookPayload(BaseModel):
    """Signed peer_message webhook payload emitted immediately on peer message/edit (ADR 0005 §1, ADR 0006 §4)."""

    event: Literal["peer_message"] = "peer_message"
    chat_id: int
    display_name: str
    username: str | None = None
    unread_count: StrictInt = Field(default=0, ge=0)
    daemon_in_chat: bool = False
    last_daemon_in_chat_at: int | None = None
    message: WebhookPeerMessage
    aborted_draft: AbortedDraftSummary | None = None


class PeerTypingWebhookPayload(BaseModel):
    """Signed peer_typing webhook payload emitted on typing state edges and refreshes (ADR 0005 §1)."""

    event: Literal["peer_typing"] = "peer_typing"
    chat_id: int
    typing: bool
    expires_in_sec: NonNegativeFiniteFloat


class HumanTakeoverWebhookPayload(BaseModel):
    """Signed human_takeover webhook payload emitted on manual owner activity (ADR 0005 §1, Cadence Protocol v1.6 §3.3)."""

    event: Literal["human_takeover"] = "human_takeover"
    chat_id: int
    trigger_reason: str
    last_human_activity_at: int
    human_takeover_until: int | None = None


class DaemonActivityWebhookPayload(BaseModel):
    """Signed daemon_activity webhook payload emitted on motor/viewport/job transitions (Cadence Protocol v1.5 §3.4)."""

    event: Literal["daemon_activity"] = "daemon_activity"
    chat_id: StrictInt = Field(gt=0)
    daemon_in_chat: bool = False
    daemon_typing: bool = False
    motor_phase: MotorPhase = "idle"
    viewport_hold_remaining_sec: NonNegativeFiniteFloat | None = None
    last_daemon_in_chat_at: int | None = None
    active_outbound_job: OutboundJobRecord | None = None
    latest_msg_id: StrictInt | None = Field(default=None, gt=0)
    timestamp: StrictInt = Field(ge=0)
