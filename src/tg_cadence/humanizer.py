"""Per-chat FIFO humanized outbound state machine, write firewall, and takeover guard (ADR 0004)."""

from __future__ import annotations

import asyncio
import inspect
import logging
import math
import random
import time
import uuid
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Literal

from telethon import errors
from telethon.tl.functions.account import UpdateStatusRequest
from telethon.tl.functions.messages import (
    ReadMessageContentsRequest,
    SendReactionRequest,
    SetTypingRequest,
)
from telethon.tl.types import (
    ReactionEmoji,
    SendMessageCancelAction,
    SendMessageChooseStickerAction,
    SendMessageTypingAction,
)

from tg_cadence.config import Settings
from tg_cadence.db import ChatNotAllowedError, DenylistedChatError, SqliteStore
from tg_cadence.models import (
    CancelOutboundJobsResponse,
    ContactRecord,
    DaemonActivityWebhookPayload,
    HumanizerError,
    LeaveChatResponse,
    MessageReaction,
    MessageRecord,
    MotorPhase,
    OutboundBubble,
    OutboundJobQueuedResponse,
    OutboundJobRecord,
    OutboundJobStatus,
    OutboundJobType,
    WritePolicyError,
    WritePolicyReason,
    is_denylisted_chat_id,
    validate_patience,
)
from tg_cadence.tg_client import MAX_FLOOD_WAIT_RETRIES, TelegramAdapter

__all__ = [
    "CONSECUTIVE_ABORT_DECAY_BASE",
    "CONSECUTIVE_ABORT_RESET_SEC",
    "DEFAULT_MEDIA_INGESTION_SPEED",
    "DELETE_PAUSE_MAX_SEC",
    "DELETE_PAUSE_MIN_SEC",
    "DaemonChatTelemetry",
    "EDIT_PAUSE_MAX_SEC",
    "EDIT_PAUSE_MIN_SEC",
    "FloodWaitExhaustedError",
    "HOLD_TYPING_POLL_SEC",
    "Humanizer",
    "HumanizerError",
    "HumanizerLifecycleError",
    "IN_JOB_WAIT_DECAY_FLOOR",
    "IN_JOB_WAIT_DECAY_WINDOW_SEC",
    "INTER_BUBBLE_LONG_MAX_SEC",
    "INTER_BUBBLE_LONG_MIN_SEC",
    "INTER_BUBBLE_SHORT_MAX_SEC",
    "INTER_BUBBLE_SHORT_MIN_SEC",
    "INTER_BUBBLE_SHORT_THRESHOLD",
    "INTER_JOB_PAUSE_MAX_SEC",
    "INTER_JOB_PAUSE_MIN_SEC",
    "JobContext",
    "JobHandler",
    "LISTEN_COOLDOWN_JITTER_MAX_SEC",
    "LISTEN_COOLDOWN_JITTER_MIN_SEC",
    "LISTEN_TAP_PLAY_MAX_SEC",
    "LISTEN_TAP_PLAY_MIN_SEC",
    "MAX_HOLD_IN_CHAT_SEC",
    "MOTOR_COMMIT_WINDOW_SEC",
    "OFFLINE_TEARDOWN_MAX_SEC",
    "OFFLINE_TEARDOWN_MIN_SEC",
    "OutboundExecutionError",
    "REACTION_PAUSE_MAX_SEC",
    "REACTION_PAUSE_MIN_SEC",
    "READING_CHARS_PER_SEC_MAX",
    "READING_CHARS_PER_SEC_MIN",
    "READING_EXTRA_MAX_SEC",
    "READING_EXTRA_MIN_SEC",
    "READING_PAUSE_MAX_SEC",
    "READING_PAUSE_MIN_SEC",
    "REACTIVE_READ_ACK_MAX_SEC",
    "REACTIVE_READ_ACK_MIN_SEC",
    "STICKER_CHOOSE_MAX_SEC",
    "STICKER_CHOOSE_MIN_SEC",
    "STICKER_COMMIT_WINDOW_MAX_SEC",
    "STICKER_COMMIT_WINDOW_MIN_SEC",
    "TYPING_CHARS_PER_MIN_MAX",
    "TYPING_CHARS_PER_MIN_MIN",
    "TYPING_DURATION_MAX_SEC",
    "TYPING_DURATION_MIN_SEC",
    "TYPING_REFRESH_INTERVAL_SEC",
    "TYPING_YIELD_MAX_SEC",
    "TYPING_YIELD_TICK_MAX_SEC",
    "TYPING_YIELD_TICK_MIN_SEC",
    "WritePolicyError",
    "WritePolicyReason",
    "compute_inter_bubble_pause",
    "compute_peer_abort_probability",
    "compute_reading_pause",
    "compute_typing_duration",
    "compute_typing_yield_probability",
    "normalize_bubbles",
    "resolve_effective_patience",
]

logger = logging.getLogger(__name__)

# ADR 0004 §3 & ADR 0005 §2: Motor-only outbound timing bounds, patience decay, and viewport-hold safety cap.
MAX_HOLD_IN_CHAT_SEC = 300.0
HOLD_TYPING_POLL_SEC = 2.0
MAX_TYPING_CREDIT_SEC = 30.0
TYPING_OVERLAP_MIN_FLOOR_SEC = 0.3
PRE_SEND_TYPING_BEAT_SEC = 0.5
_LEAVE_PROTECTED_JOB_TYPES: frozenset[OutboundJobType] = frozenset(
    {"send_message", "send_reaction", "send_sticker"}
)
# Cadence Protocol v1.10: All interruptible outbound write job types (strictly excluding mark_as_read).
_INTERRUPTIBLE_WRITE_JOB_TYPES: frozenset[OutboundJobType] = frozenset(
    {
        "send_message",
        "send_sticker",
        "send_reaction",
        "edit_message",
        "delete_message",
    }
)

READING_CHARS_PER_SEC_MIN = 15.0
READING_CHARS_PER_SEC_MAX = 25.0
READING_EXTRA_MIN_SEC = 1.0
READING_EXTRA_MAX_SEC = 3.0
READING_PAUSE_MIN_SEC = 1.5
READING_PAUSE_MAX_SEC = 15.0

TYPING_YIELD_TICK_MIN_SEC = 1.5
TYPING_YIELD_TICK_MAX_SEC = 3.0
TYPING_YIELD_MAX_SEC = 12.0

TYPING_CHARS_PER_MIN_MIN = 380.0
TYPING_CHARS_PER_MIN_MAX = 520.0
TYPING_DURATION_MIN_SEC = 0.6
TYPING_DURATION_MAX_SEC = 20.0
TYPING_REFRESH_INTERVAL_SEC = 4.0
MOTOR_COMMIT_WINDOW_SEC = 1.0
REACTIVE_READ_ACK_MIN_SEC = 0.1
REACTIVE_READ_ACK_MAX_SEC = 0.3

INTER_BUBBLE_SHORT_THRESHOLD = 20
INTER_BUBBLE_SHORT_MIN_SEC = 0.4
INTER_BUBBLE_SHORT_MAX_SEC = 1.2
INTER_BUBBLE_LONG_MIN_SEC = 1.0
INTER_BUBBLE_LONG_MAX_SEC = 2.5

OFFLINE_TEARDOWN_MIN_SEC = 15.0
OFFLINE_TEARDOWN_MAX_SEC = 40.0

EDIT_PAUSE_MIN_SEC = 1.0
EDIT_PAUSE_MAX_SEC = 3.0
DELETE_PAUSE_MIN_SEC = 1.0
DELETE_PAUSE_MAX_SEC = 2.5

# Cadence Protocol v1.10: Sticker-choosing, reaction tap, and inter-job pacing bounds.
STICKER_CHOOSE_MIN_SEC = 1.0
STICKER_CHOOSE_MAX_SEC = 3.0
STICKER_COMMIT_WINDOW_MIN_SEC = 0.5
STICKER_COMMIT_WINDOW_MAX_SEC = 1.0
REACTION_PAUSE_MIN_SEC = 0.4
REACTION_PAUSE_MAX_SEC = 1.2
INTER_JOB_PAUSE_MIN_SEC = 0.4
INTER_JOB_PAUSE_MAX_SEC = 1.2

# Cadence Protocol v1.11: Connector-native async listen-receipt timing bounds.
DEFAULT_MEDIA_INGESTION_SPEED = 1.25
LISTEN_TAP_PLAY_MIN_SEC = 0.6
LISTEN_TAP_PLAY_MAX_SEC = 1.4
LISTEN_COOLDOWN_JITTER_MIN_SEC = 0.2
LISTEN_COOLDOWN_JITTER_MAX_SEC = 0.6

CONSECUTIVE_ABORT_DECAY_BASE = 0.7
CONSECUTIVE_ABORT_RESET_SEC = 120.0
IN_JOB_WAIT_DECAY_WINDOW_SEC = 24.0
IN_JOB_WAIT_DECAY_FLOOR = 0.5


class HumanizerLifecycleError(HumanizerError):
    """Raised when enqueue or control operations are invoked on a stopped/closing Humanizer."""


class OutboundExecutionError(HumanizerError):
    """Raised when an outbound MTProto operation fails terminally."""


class FloodWaitExhaustedError(OutboundExecutionError):
    """Raised when Telethon FloodWaitError retries are exhausted on an outbound RPC."""

    def __init__(self, chat_id: int, wait_seconds: float, attempts: int) -> None:
        super().__init__(
            f"FloodWaitError retries exhausted for chat_id={chat_id} "
            f"(wait={wait_seconds:.1f}s after {attempts} attempts)"
        )
        self.chat_id = chat_id
        self.wait_seconds = wait_seconds
        self.attempts = attempts


class _JobAborted(Exception):
    """Internal control-flow signal when a running outbound job is aborted or cancelled."""

    def __init__(self, status: OutboundJobStatus, error: str | None = None) -> None:
        super().__init__(error or status)
        self.status: OutboundJobStatus = status
        self.error = error


JobHandler = Callable[["JobContext"], Awaitable[OutboundJobStatus]]


def _validate_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer")
    return value


def _validate_non_negative_sec(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite non-negative number")
    numeric = float(value)
    if not math.isfinite(numeric) or numeric < 0.0:
        raise ValueError(f"{name} must be a finite non-negative number")
    return numeric


def _validate_positive_finite_float(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite positive number")
    numeric = float(value)
    if not math.isfinite(numeric) or numeric <= 0.0:
        raise ValueError(f"{name} must be a finite positive number")
    return numeric


def _datetime_to_unix(value: Any, fallback: int) -> int:
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return int(value)
    return fallback


def normalize_bubbles(
    bubbles: Sequence[OutboundBubble | Mapping[str, Any]],
) -> list[OutboundBubble]:
    """Validate structured outbound bubbles with optional per-bubble reply_to_msg_id (Cadence Protocol v1.6)."""
    if (
        isinstance(bubbles, (str, bytes, bytearray, Mapping))
        or not isinstance(bubbles, Sequence)
    ):
        raise ValueError("bubbles must be a non-empty sequence of {text, reply_to_msg_id?} objects")

    raw_bubbles = list(bubbles)
    if not raw_bubbles:
        raise ValueError("bubbles must contain at least one non-empty bubble")

    normalized: list[OutboundBubble] = []
    for idx, item in enumerate(raw_bubbles):
        if isinstance(item, OutboundBubble):
            normalized.append(item)
        elif isinstance(item, Mapping):
            try:
                normalized.append(OutboundBubble.model_validate(item))
            except Exception as exc:
                raise ValueError(f"Bubble at index {idx} is invalid: {exc}") from exc
        else:
            raise ValueError(f"Bubble at index {idx} must be a {{text, reply_to_msg_id?}} object")
    return normalized


def resolve_effective_patience(
    job_patience: float | None,
    default_patience: float,
) -> float:
    """Resolve effective patience: job ?? settings.default_typing_patience (ADR 0006 §1)."""
    if job_patience is not None:
        return validate_patience(job_patience, field_name="patience")
    return validate_patience(default_patience, field_name="default_typing_patience")


def compute_typing_yield_probability(
    effective_patience: float,
    elapsed_sec: float,
    *,
    max_yield_sec: float = TYPING_YIELD_MAX_SEC,
) -> float:
    """Compute peer-typing wait probability with linear time decay for 0 < p < 1 (ADR 0004 §3)."""
    if effective_patience <= 0.0:
        return 0.0
    if elapsed_sec >= max_yield_sec:
        return 0.0
    if effective_patience >= 1.0:
        return 1.0
    return effective_patience * max(0.0, 1.0 - (max(0.0, elapsed_sec) / max_yield_sec))


def compute_peer_abort_probability(
    effective_patience: float,
    *,
    elapsed_wait_sec: float,
    consecutive_peer_aborts: int,
) -> float:
    """Compute incoming-message abort probability with wait/repetition decay for 0 < p < 1 (ADR 0004 §3)."""
    if effective_patience <= 0.0:
        return 0.0
    if effective_patience >= 1.0:
        return 1.0
    abort_factor = CONSECUTIVE_ABORT_DECAY_BASE ** max(0, consecutive_peer_aborts)
    time_factor = max(
        IN_JOB_WAIT_DECAY_FLOOR,
        1.0 - (max(0.0, elapsed_wait_sec) / IN_JOB_WAIT_DECAY_WINDOW_SEC),
    )
    return effective_patience * abort_factor * time_factor


def compute_reading_pause(unread_chars: int, rng: random.Random) -> float:
    """Compute length-scaled reading/thinking pause clamped to 1.5–15.0s (ADR 0004 §3 Step 4)."""
    chars_per_sec = rng.uniform(READING_CHARS_PER_SEC_MIN, READING_CHARS_PER_SEC_MAX)
    raw = (max(0, unread_chars) / chars_per_sec) + rng.uniform(
        READING_EXTRA_MIN_SEC, READING_EXTRA_MAX_SEC
    )
    return max(READING_PAUSE_MIN_SEC, min(READING_PAUSE_MAX_SEC, raw))


def compute_typing_duration(
    bubble_text: str,
    rng: random.Random,
    *,
    cpm_min: float = TYPING_CHARS_PER_MIN_MIN,
    cpm_max: float = TYPING_CHARS_PER_MIN_MAX,
) -> float:
    """Compute bubble typing duration (~380–520 chars/min + Gaussian jitter, 0.6–20.0s; ADR 0004 §3)."""
    if not (math.isfinite(cpm_min) and math.isfinite(cpm_max)) or cpm_min <= 0.0 or cpm_min > cpm_max:
        raise ValueError(
            f"cpm_min ({cpm_min}) and cpm_max ({cpm_max}) must be finite positive numbers with cpm_min <= cpm_max"
        )
    chars_per_min = rng.uniform(cpm_min, cpm_max)
    base = len(bubble_text) / (chars_per_min / 60.0)
    sigma = max(0.15, base * 0.1)
    raw = base + rng.gauss(0.0, sigma)
    return max(TYPING_DURATION_MIN_SEC, min(TYPING_DURATION_MAX_SEC, raw))


def compute_inter_bubble_pause(next_bubble: str, rng: random.Random) -> float:
    """Compute length-aware pause before the next bubble (ADR 0004 §3 Step 5)."""
    if len(next_bubble) < INTER_BUBBLE_SHORT_THRESHOLD:
        return rng.uniform(INTER_BUBBLE_SHORT_MIN_SEC, INTER_BUBBLE_SHORT_MAX_SEC)
    return rng.uniform(INTER_BUBBLE_LONG_MIN_SEC, INTER_BUBBLE_LONG_MAX_SEC)


@dataclass(frozen=True, slots=True)
class DaemonChatTelemetry:
    """Point-in-time live motor and viewport telemetry snapshot (Cadence Protocol v1.5)."""

    daemon_in_chat: bool = False
    last_daemon_in_chat_at: int | None = None
    daemon_typing: bool = False
    motor_phase: MotorPhase = "idle"
    viewport_hold_remaining_sec: float | None = None
    active_outbound_job: OutboundJobRecord | None = None


@dataclass
class _ChatWorkerState:
    """Per-chat FIFO queue, interrupt signals, viewport focus, and abort-decay state."""

    chat_id: int
    queue: deque[OutboundJobRecord] = field(default_factory=deque)
    queue_ready: asyncio.Event = field(default_factory=asyncio.Event)
    active_job: OutboundJobRecord | None = None
    active_ctx: JobContext | None = None
    active_job_done: asyncio.Event = field(default_factory=asyncio.Event)
    worker_task: asyncio.Task[None] | None = None
    in_non_cancellable_rpc: bool = False

    # ADR 0004 §3 & ADR 0005 §2: per-chat live viewport focus, post-job hold, & reactive instant read-ack state.
    in_chat: bool = False
    last_in_chat_at: int | None = None
    in_chat_mark_read: bool = False
    last_peer_msg_id: int | None = None
    latest_in_chat_peer_msg_id: int | None = None
    reactive_ack_task: asyncio.Task[None] | None = None
    reactive_ack_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    media_ingestion_speed: float = DEFAULT_MEDIA_INGESTION_SPEED
    listen_receipt_queue: deque[tuple[int, float]] = field(default_factory=deque)
    listen_receipt_enqueued_ids: set[int] = field(default_factory=set)
    listen_receipt_task: asyncio.Task[None] | None = None
    hold_task: asyncio.Task[None] | None = None
    hold_deadline_mono: float | None = None
    hold_seq: int = 0
    pending_leave_override: tuple[float, float | None] | None = None
    is_typing_active: bool = False
    is_choosing_sticker_active: bool = False
    pre_send_typing_task: asyncio.Task[None] | None = None
    pre_send_typing_active: bool = False
    in_pre_typing_delay: bool = False
    active_motor_phase: MotorPhase | None = None
    inter_job_wake_event: asyncio.Event = field(default_factory=asyncio.Event)

    hard_interrupt_status: OutboundJobStatus | None = None
    hard_interrupt_error: str | None = None
    hard_interrupt_event: asyncio.Event = field(default_factory=asyncio.Event)

    peer_msg_seq: int = 0
    peer_msg_event: asyncio.Event = field(default_factory=asyncio.Event)

    consecutive_peer_aborts: int = 0
    last_peer_abort_mono: float | None = None

    def __post_init__(self) -> None:
        self.active_job_done.set()

    def trigger_hard_interrupt(
        self,
        status: OutboundJobStatus,
        *,
        error: str | None = None,
    ) -> None:
        # Never emit reactive read acks once takeover, pause, or shutdown fires.
        self.in_chat_mark_read = False
        self.latest_in_chat_peer_msg_id = None
        # Preserve aborted_human_takeover over generic cancelled if both occur simultaneously.
        if self.hard_interrupt_status != "aborted_human_takeover":
            self.hard_interrupt_status = status
            self.hard_interrupt_error = error
        self.hard_interrupt_event.set()
        self.inter_job_wake_event.set()

    def clear_hard_interrupt(self) -> None:
        self.hard_interrupt_status = None
        self.hard_interrupt_error = None
        self.hard_interrupt_event.clear()

    def record_peer_message(self) -> None:
        self.peer_msg_seq += 1
        self.peer_msg_event.set()


@dataclass(slots=True)
class _JobPresenceOptions:
    hold_in_chat_sec: float | None = None
    offline_delay_sec: float | None = None
    start_typing: bool = False
    typing_delay_sec: float | None = None
    typing_credit_sec: float | None = None
    reading_pause_sec: float | None = None
    media_ingestion_speed: float | None = None


class JobContext:
    """Execution context passed to modular job_type handlers inside a per-chat FIFO worker."""

    def __init__(
        self,
        humanizer: Humanizer,
        state: _ChatWorkerState,
        job: OutboundJobRecord,
        contact: ContactRecord,
        *,
        effective_patience: float,
        snapshot_msg_id: int | None,
        unread_chars: int,
        seen_peer_seq: int,
        consecutive_peer_aborts: int,
        hold_in_chat_sec: float | None = None,
        typing_credit_sec: float | None = None,
        reading_pause_sec: float | None = None,
    ) -> None:
        self.humanizer = humanizer
        self._state = state
        self.job = job
        self.contact = contact
        self.effective_patience = effective_patience
        self.snapshot_msg_id = snapshot_msg_id
        self.unread_chars = unread_chars
        self.seen_peer_seq = seen_peer_seq
        self.consecutive_peer_aborts = consecutive_peer_aborts
        self.hold_in_chat_sec: float | None = hold_in_chat_sec
        self.typing_credit_sec: float | None = typing_credit_sec
        self.reading_pause_sec: float | None = reading_pause_sec

        self.sent_msg_ids: list[int] = list(job.sent_msg_ids)
        self.elapsed_wait_sec: float = 0.0
        # ADR 0004 §3 Step 5: armed before bubble 1; not re-armed on later bubbles unless a peer message arrives.
        self.typing_yield_armed: bool = True

    @property
    def chat_id(self) -> int:
        return self.job.chat_id

    @property
    def rng(self) -> random.Random:
        return self.humanizer._rng

    def check_hard_interrupt(self) -> None:
        """Raise _JobAborted immediately if human takeover, pause, or shutdown fired."""
        if self._state.hard_interrupt_status is not None:
            raise _JobAborted(
                self._state.hard_interrupt_status,
                self._state.hard_interrupt_error,
            )

    def evaluate_pending_peer_messages(self) -> None:
        """Roll abort probability once per unseen incoming peer message (ADR 0004 §3 Step 6)."""
        self.check_hard_interrupt()
        while self._state.peer_msg_seq > self.seen_peer_seq:
            self.seen_peer_seq += 1
            p_abort = compute_peer_abort_probability(
                self.effective_patience,
                elapsed_wait_sec=self.elapsed_wait_sec,
                consecutive_peer_aborts=self.consecutive_peer_aborts,
            )
            if p_abort >= 1.0 or (p_abort > 0.0 and self.rng.random() < p_abort):
                raise _JobAborted("aborted_new_message")
            # Peer message arrived and we chose not to abort: re-arm typing yield for subsequent bubbles.
            self.typing_yield_armed = True

    async def _sleep_segment(
        self,
        duration: float,
        *,
        race_peer_msg: bool,
        count_as_wait: bool,
    ) -> None:
        if duration <= 0.0:
            self.check_hard_interrupt()
            if race_peer_msg:
                self.evaluate_pending_peer_messages()
            return

        remaining = duration
        while remaining > 0.0:
            self.check_hard_interrupt()
            if race_peer_msg:
                self.evaluate_pending_peer_messages()

            start_mono = self.humanizer._monotonic()
            sleep_task = asyncio.create_task(self.humanizer._sleep(remaining))
            hard_task = asyncio.create_task(self._state.hard_interrupt_event.wait())
            wait_tasks: list[asyncio.Task[Any]] = [sleep_task, hard_task]

            peer_task: asyncio.Task[Any] | None = None
            if race_peer_msg:
                # Clear stale signal only after confirming seen_peer_seq caught up above.
                if self._state.peer_msg_seq == self.seen_peer_seq:
                    self._state.peer_msg_event.clear()
                peer_task = asyncio.create_task(self._state.peer_msg_event.wait())
                wait_tasks.append(peer_task)

            try:
                done, pending = await asyncio.wait(
                    wait_tasks,
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                for task in wait_tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*wait_tasks, return_exceptions=True)

            elapsed = max(0.0, self.humanizer._monotonic() - start_mono)
            if sleep_task in done and elapsed == 0.0:
                # Support instantaneous test sleep stubs that do not advance monotonic().
                elapsed = remaining
            if count_as_wait:
                self.elapsed_wait_sec += min(elapsed, remaining)

            if hard_task in done or self._state.hard_interrupt_status is not None:
                self.check_hard_interrupt()

            if peer_task is not None and peer_task in done:
                self._state.peer_msg_event.clear()
                self.evaluate_pending_peer_messages()

            if sleep_task in done:
                return

            remaining = max(0.0, remaining - elapsed)

    async def sleep_interruptible(
        self,
        duration: float,
        *,
        allow_peer_abort: bool = True,
        motor_commit_window: float = 0.0,
        count_as_wait: bool = True,
    ) -> None:
        """Sleep while racing hard interrupts and (outside motor-commit) peer messages."""
        if duration <= 0.0:
            self.check_hard_interrupt()
            if allow_peer_abort and motor_commit_window <= 0.0:
                self.evaluate_pending_peer_messages()
            return

        if allow_peer_abort and motor_commit_window > 0.0:
            # ADR 0004 §3 Step 6: two-phase typing split enforces deterministic 1.0s motor-commit inertia.
            interruptible_part = max(0.0, duration - motor_commit_window)
            commit_part = min(duration, motor_commit_window)
            if interruptible_part > 0.0:
                await self._sleep_segment(
                    interruptible_part,
                    race_peer_msg=True,
                    count_as_wait=count_as_wait,
                )
            if commit_part > 0.0:
                await self._sleep_segment(
                    commit_part,
                    race_peer_msg=False,
                    count_as_wait=False,
                )
            return

        await self._sleep_segment(
            duration,
            race_peer_msg=allow_peer_abort,
            count_as_wait=count_as_wait,
        )

    async def yield_for_peer_typing(self) -> None:
        """Pause while peer is actively typing using time-decaying patience (ADR 0004 §3 Step 5)."""
        self.check_hard_interrupt()
        self.evaluate_pending_peer_messages()

        if not self.typing_yield_armed:
            return
        if not self.humanizer.adapter.is_typing(self.chat_id):
            self.typing_yield_armed = False
            return

        yield_elapsed = 0.0
        try:
            while (
                self.humanizer.adapter.is_typing(self.chat_id)
                and yield_elapsed < TYPING_YIELD_MAX_SEC
            ):
                p_wait = compute_typing_yield_probability(self.effective_patience, yield_elapsed)
                if p_wait <= 0.0:
                    break
                if p_wait < 1.0 and self.rng.random() >= p_wait:
                    break
                tick = min(
                    self.rng.uniform(TYPING_YIELD_TICK_MIN_SEC, TYPING_YIELD_TICK_MAX_SEC),
                    TYPING_YIELD_MAX_SEC - yield_elapsed,
                )
                if self._state.active_motor_phase != "yielding_to_peer_typing":
                    self._state.active_motor_phase = "yielding_to_peer_typing"
                    self.humanizer._notify_activity(self._state)
                await self.sleep_interruptible(tick, allow_peer_abort=True, count_as_wait=True)
                yield_elapsed += tick
        finally:
            if self._state.active_motor_phase == "yielding_to_peer_typing":
                self._state.active_motor_phase = None

        # Once a turn passes or completes its typing yield, later bubbles do not re-roll unless a peer message arrives.
        self.typing_yield_armed = False

    async def go_online(self) -> None:
        """Transition Telegram account online via UpdateStatusRequest(offline=False)."""
        self.check_hard_interrupt()
        await self.humanizer._call_mtproto(
            self.chat_id,
            self.humanizer.adapter.client,
            UpdateStatusRequest(offline=False),
        )

    async def enter_in_chat(
        self,
        *,
        allow_peer_abort: bool = True,
        ack_up_to_msg_id: int | None = None,
        mark_read: bool | None = None,
    ) -> None:
        """Enter in_chat focus immediately (no noticing delay; ADR 0005 §2): online -> live viewport & initial ack."""
        del allow_peer_abort
        self.check_hard_interrupt()
        effective_mark_read = self.job.mark_read if mark_read is None else mark_read
        was_empty = len(self.humanizer.open_chats) == 0
        self.humanizer.open_chats.add(self.chat_id)
        await self.humanizer._cancel_offline_teardown()
        if was_empty:
            await self.go_online()

        # ADR 0005 §2: Envoy owns entry timing; tg-cadence opens in_chat immediately without NOTICING_DELAY.
        entered = False
        if not self._state.in_chat:
            self._state.in_chat = True
            entered = True

        # Keep reactive live-viewport acks active during send/reaction and during held mark_as_read (early_read_before_llm).
        wants_hold = (self.hold_in_chat_sec or 0.0) > 0.0
        self._state.in_chat_mark_read = effective_mark_read and (
            ack_up_to_msg_id is None or wants_hold
        )
        if entered:
            self.humanizer._notify_activity(self._state)
        if effective_mark_read:
            if ack_up_to_msg_id is not None:
                target_id: int | None = ack_up_to_msg_id
            else:
                latest = max(self.snapshot_msg_id or 0, self._state.last_peer_msg_id or 0)
                target_id = latest if latest > 0 else None
            if target_id is not None:
                await self.ack_read(target_id)

    async def exit_in_chat(self, *, force_close: bool = False) -> None:
        """Close chat_id viewport focus unless retained by queued work or an Envoy post-job hold (ADR 0005 §2)."""
        effective_hold = (
            self._state.pending_leave_override[0]
            if self._state.pending_leave_override is not None
            else (self.hold_in_chat_sec or 0.0)
        )
        should_close = (
            force_close
            or (not self._state.queue and effective_hold <= 0.0)
            or self._state.hard_interrupt_status is not None
            or self.humanizer._closing
            or self.humanizer._has_other_focus_waiter(self.chat_id)
        )
        if not should_close:
            return
        await self.humanizer._close_in_chat(self._state)

    async def _cancel_typing_on_abort(self) -> None:
        """Best-effort SendMessageCancelAction when aborting mid-typing or mid-sticker-choosing (ADR 0004 §3, Cadence Protocol v1.10)."""
        if not (self._state.is_typing_active or self._state.is_choosing_sticker_active):
            return
        self._state.is_typing_active = False
        self._state.is_choosing_sticker_active = False
        if self._state.active_motor_phase == "choosing_sticker":
            self._state.active_motor_phase = None
        self.humanizer._notify_activity(self._state)
        try:
            res = self.humanizer.adapter.client(
                SetTypingRequest(peer=self.chat_id, action=SendMessageCancelAction())
            )
            if inspect.isawaitable(res):
                await res
        except (errors.RPCError, RuntimeError, OSError) as exc:
            logger.warning(
                "Failed to send SetTypingRequest(cancel) for chat_id=%s during abort cleanup: %s",
                self.chat_id,
                exc,
            )

    async def maybe_reading_pause(self) -> None:
        """Apply Envoy-supplied reading_pause_sec or legacy length-scaled fallback when unread_chars > 0 (ADR 0005 §2, Cadence Protocol v1.11)."""
        if self.reading_pause_sec is not None:
            if self.reading_pause_sec <= 0.0:
                return
            reading_pause = self.reading_pause_sec
        else:
            if self.unread_chars <= 0:
                return
            reading_pause = compute_reading_pause(self.unread_chars, self.rng)
        self._state.active_motor_phase = "reading_pause"
        self.humanizer._notify_activity(self._state)
        try:
            await self.sleep_interruptible(
                reading_pause, allow_peer_abort=True, count_as_wait=True
            )
        finally:
            if self._state.active_motor_phase == "reading_pause":
                self._state.active_motor_phase = None

    async def _send_chat_action_with_retry(
        self,
        action: Any,
        *,
        allow_peer_abort: bool,
        retries: int = 0,
    ) -> int:
        """Send SetTypingRequest(action) with bounded interruptible FloodWaitError retries."""
        while True:
            self.check_hard_interrupt()
            try:
                res = self.humanizer.adapter.client(
                    SetTypingRequest(peer=self.chat_id, action=action)
                )
                if inspect.isawaitable(res):
                    await res
                return retries
            except errors.FloodWaitError as exc:
                if retries >= MAX_FLOOD_WAIT_RETRIES:
                    raise FloodWaitExhaustedError(
                        self.chat_id,
                        float(getattr(exc, "seconds", 0) or 0),
                        retries + 1,
                    ) from exc
                retries += 1
                base_wait = max(0.0, float(getattr(exc, "seconds", 0) or 0))
                if self._state.active_motor_phase is not None:
                    self._state.active_motor_phase = None
                    self.humanizer._notify_activity(self._state)
                await self.sleep_interruptible(
                    base_wait + self.rng.uniform(0.5, 2.0),
                    allow_peer_abort=allow_peer_abort,
                    count_as_wait=True,
                )

    @asynccontextmanager
    async def in_chat(
        self,
        *,
        allow_peer_abort: bool = True,
        ack_up_to_msg_id: int | None = None,
        mark_read: bool | None = None,
    ) -> AsyncIterator[None]:
        """Unified in_chat focus lifecycle shared across send_message, mark_as_read, and M4.2/M4.3 handlers."""
        try:
            await self.enter_in_chat(
                allow_peer_abort=allow_peer_abort,
                ack_up_to_msg_id=ack_up_to_msg_id,
                mark_read=mark_read,
            )
            yield
            if (
                self._state.in_chat
                and self._state.in_chat_mark_read
                and self._state.hard_interrupt_status is None
            ):
                await self.humanizer._flush_reactive_read_ack(self._state)
        except _JobAborted as aborted:
            await self._cancel_typing_on_abort()
            if aborted.status == "aborted_new_message":
                if (
                    self._state.in_chat
                    and self._state.in_chat_mark_read
                    and self._state.hard_interrupt_status is None
                ):
                    await self.humanizer._flush_reactive_read_ack(self._state)
                await self.exit_in_chat(force_close=not self._state.queue)
            else:
                await self.humanizer._cancel_reactive_ack_task(self._state, clear_pending=True)
                await self.exit_in_chat(force_close=True)
            raise
        except BaseException:
            await self._cancel_typing_on_abort()
            await self.humanizer._cancel_reactive_ack_task(self._state, clear_pending=True)
            await self.exit_in_chat(force_close=True)
            raise
        else:
            await self.exit_in_chat(force_close=False)

    async def ack_read(self, target_max_id: int | None) -> bool:
        """Send an explicit read receipt and advance contacts.read_inbox_max_id safely."""
        self.check_hard_interrupt()
        if target_max_id is None or target_max_id <= 0:
            return False
        if target_max_id <= self.contact.read_inbox_max_id:
            return False

        # ADR 0004 §1: pre-register daemon read-ack marker BEFORE the RPC so fast UpdateReadHistoryInbox
        # callbacks can never misclassify the daemon's own read receipt as a manual human takeover.
        prev_read_max_id = self.contact.read_inbox_max_id
        self._state.in_non_cancellable_rpc = True
        try:
            self.humanizer.adapter.record_daemon_read_ack(self.chat_id, target_max_id)
            await self.humanizer._call_mtproto(
                self.chat_id,
                self.humanizer.adapter.client.send_read_acknowledge,
                self.chat_id,
                max_id=target_max_id,
            )
            updated_contact = await self.humanizer.store.advance_read_inbox_max_id(
                self.chat_id,
                target_max_id,
                now=self.humanizer._now_ts(),
            )
            if updated_contact is not None:
                self.contact = updated_contact
        finally:
            self._state.in_non_cancellable_rpc = False

        if (
            self._state.in_chat
            and not self.humanizer._closing
            and self._state.hard_interrupt_status is None
        ):
            playable = await self.humanizer.store.list_playable_media_in_range(
                self.chat_id,
                after_msg_id=prev_read_max_id,
                up_to_msg_id=target_max_id,
            )
            self.humanizer._enqueue_listen_receipts(self._state, playable)
        return True

    async def send_text_bubble(
        self,
        bubble_text: str,
        *,
        reply_to: int | None = None,
    ) -> int:
        """Send one text bubble atomically, stamp origin='daemon', and persist sent_msg_ids."""
        self.check_hard_interrupt()
        self._state.in_non_cancellable_rpc = True
        try:
            sent_msg = await self.humanizer._call_mtproto(
                self.chat_id,
                self.humanizer.adapter.client.send_message,
                self.chat_id,
                bubble_text,
                reply_to=reply_to,
            )
            # Telegram clears typing automatically upon message delivery; no SendMessageCancelAction needed.
            self._state.is_typing_active = False
            msg_id = getattr(sent_msg, "id", None)
            if isinstance(msg_id, bool) or not isinstance(msg_id, int):
                raise OutboundExecutionError(
                    f"client.send_message returned invalid message id {msg_id!r} for chat_id={self.chat_id}"
                )

            # ADR 0004 §3 Step 5: record daemon_sent_msg_ids synchronously before any await.
            self.humanizer.adapter.record_daemon_sent(self.chat_id, msg_id)

            now_ts = self.humanizer._now_ts()
            msg_ts = _datetime_to_unix(getattr(sent_msg, "date", None), now_ts)
            sender_id = getattr(sent_msg, "sender_id", None)
            if isinstance(sender_id, bool) or not isinstance(sender_id, int):
                sender_id = self.humanizer.adapter.owner_user_id

            record = MessageRecord(
                chat_id=self.chat_id,
                msg_id=msg_id,
                sender_id=sender_id,
                is_outgoing=True,
                origin="daemon",
                text=bubble_text,
                reply_to_msg_id=reply_to,
                timestamp=msg_ts,
                ingested_at=now_ts,
            )
            await self.humanizer.store.upsert_message(record)

            self.sent_msg_ids.append(msg_id)
            updated_job = await self.humanizer.store.update_outbound_job(
                self.job.job_id,
                sent_msg_ids=self.sent_msg_ids,
                updated_at=now_ts,
            )
            if updated_job is not None:
                self.job = updated_job
                if self._state.active_job is not None and self._state.active_job.job_id == updated_job.job_id:
                    self._state.active_job = updated_job

            # Delivering any authentic daemon bubble resets consecutive peer-abort decay.
            self._state.consecutive_peer_aborts = 0
            self._state.last_peer_abort_mono = None
            self.consecutive_peer_aborts = 0
            self.humanizer._notify_activity(self._state, latest_msg_id=msg_id)
            return msg_id
        finally:
            self._state.in_non_cancellable_rpc = False

    async def type_and_send_bubble(
        self,
        bubble_text: str,
        *,
        reply_to: int | None = None,
        has_more_bubbles: bool,
        typing_credit_sec: float | None = None,
    ) -> int:
        """Simulate sticky length-scaled typing (4.0s refresh, 1.0s motor-commit inertia) and send one bubble."""
        duration = compute_typing_duration(
            bubble_text,
            self.rng,
            cpm_min=self.humanizer.settings.typing_cpm_min,
            cpm_max=self.humanizer.settings.typing_cpm_max,
        )
        # Cadence Protocol v1.1: credit in-chat LLM-latency typing overlap on bubble 0 down to 0.3s motor floor.
        if typing_credit_sec is not None and typing_credit_sec > 0.0:
            duration = max(TYPING_OVERLAP_MIN_FLOOR_SEC, duration - typing_credit_sec)
        retries = 0

        # ADR 0004 §3: Sticky SetTypingRequest at start and refreshed every ~4.0s without inter-bubble cancel flicker.
        retries = await self._send_chat_action_with_retry(
            SendMessageTypingAction(),
            allow_peer_abort=(duration > MOTOR_COMMIT_WINDOW_SEC),
            retries=retries,
        )
        self._state.is_typing_active = True
        self._state.active_motor_phase = None
        self.humanizer._notify_activity(self._state)

        remaining = duration
        since_refresh = 0.0
        while remaining > 0.0:
            if since_refresh >= TYPING_REFRESH_INTERVAL_SEC:
                retries = await self._send_chat_action_with_retry(
                    SendMessageTypingAction(),
                    allow_peer_abort=(remaining > MOTOR_COMMIT_WINDOW_SEC),
                    retries=retries,
                )
                since_refresh = 0.0
            chunk = min(remaining, TYPING_REFRESH_INTERVAL_SEC - since_refresh)
            if remaining > MOTOR_COMMIT_WINDOW_SEC:
                step = min(chunk, remaining - MOTOR_COMMIT_WINDOW_SEC)
                await self._sleep_segment(step, race_peer_msg=True, count_as_wait=False)
            else:
                step = chunk
                await self._sleep_segment(step, race_peer_msg=False, count_as_wait=False)
            remaining = max(0.0, remaining - step)
            since_refresh += step

        # Final hard-interrupt check right before committing the MTProto send RPC.
        self.check_hard_interrupt()
        msg_id = await self.send_text_bubble(bubble_text, reply_to=reply_to)

        # After the committed bubble lands, check hard takeover and (if more bubbles remain) pending peer messages.
        if has_more_bubbles:
            self.check_hard_interrupt()
            self.evaluate_pending_peer_messages()
        return msg_id

    async def send_reaction(self, msg_id: int, emoji: str | None) -> None:
        """Set or clear a reaction via SendReactionRequest and update local SQLite reactions."""
        self.check_hard_interrupt()
        self._state.in_non_cancellable_rpc = True
        try:
            reaction_list = [ReactionEmoji(emoticon=emoji)] if emoji else []
            await self.humanizer._call_mtproto(
                self.chat_id,
                self.humanizer.adapter.client,
                SendReactionRequest(
                    peer=self.chat_id,
                    msg_id=msg_id,
                    reaction=reaction_list,
                ),
            )
            await self.humanizer._apply_local_reaction_update(self.chat_id, msg_id, emoji)
        finally:
            self._state.in_non_cancellable_rpc = False

    async def send_sticker(
        self,
        sticker_id: str,
        *,
        reply_to_msg_id: int | None = None,
    ) -> int:
        """Send one sticker via TelegramAdapter, persist sent_msg_ids, and emit daemon_activity."""
        self.check_hard_interrupt()
        self._state.in_non_cancellable_rpc = True
        try:
            msg_id = await self.humanizer.adapter.send_sticker(
                self.chat_id,
                sticker_id,
                reply_to_msg_id=reply_to_msg_id,
            )
            # Telegram clears sticker-choosing status automatically upon sticker delivery; no SendMessageCancelAction needed.
            self._state.is_choosing_sticker_active = False
            if self._state.active_motor_phase == "choosing_sticker":
                self._state.active_motor_phase = None
            now_ts = self.humanizer._now_ts()
            self.sent_msg_ids.append(msg_id)
            updated_job = await self.humanizer.store.update_outbound_job(
                self.job.job_id,
                sent_msg_ids=self.sent_msg_ids,
                updated_at=now_ts,
            )
            if updated_job is not None:
                self.job = updated_job
                if (
                    self._state.active_job is not None
                    and self._state.active_job.job_id == updated_job.job_id
                ):
                    self._state.active_job = updated_job

            # Delivering an authentic daemon sticker resets consecutive peer-abort decay.
            self._state.consecutive_peer_aborts = 0
            self._state.last_peer_abort_mono = None
            self.consecutive_peer_aborts = 0
            self.humanizer._notify_activity(self._state, latest_msg_id=msg_id)
            return msg_id
        finally:
            self._state.in_non_cancellable_rpc = False


class Humanizer:
    """Single-process per-chat FIFO outbound scheduler, write firewall, and presence manager."""

    def __init__(
        self,
        settings: Settings,
        store: SqliteStore,
        adapter: TelegramAdapter,
        *,
        sleep_fn: Callable[[float], Awaitable[Any]] = asyncio.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
        wall_time_fn: Callable[[], float] = time.time,
        rng: random.Random | None = None,
    ) -> None:
        self.settings = settings
        self.store = store
        self.adapter = adapter
        self._sleep = sleep_fn
        self._monotonic = monotonic_fn
        self._wall_time = wall_time_fn
        self._rng = rng if rng is not None else random.Random()

        self._chats: dict[int, _ChatWorkerState] = {}
        self.open_chats: set[int] = set()
        # ADR 0004 §3: Global single-focus viewport serialization state (len(open_chats) <= 1).
        self._focus_owner_chat_id: int | None = None
        self._focus_waiters: deque[tuple[int, asyncio.Future[None]]] = deque()
        self._handlers: dict[str, JobHandler] = {}
        self._job_presence_opts: dict[str, _JobPresenceOptions] = {}
        self._job_enqueued_peer_seq: dict[str, int] = {}
        self._pending_offline_delay_sec: float | None = None
        self._teardown_task: asyncio.Task[None] | None = None
        self._teardown_chat_id: int | None = None
        self._started = False
        self._closing = False
        self._callbacks_registered = False
        self._daemon_activity_callbacks: list[
            Callable[[DaemonActivityWebhookPayload], Any]
        ] = []
        self._activity_callback_tasks: set[asyncio.Task[None]] = set()
        self._last_emitted_activity_key: dict[int, tuple[Any, ...]] = {}

        self.register_handler("send_message", self._handle_send_message)
        self.register_handler("mark_as_read", self._handle_mark_as_read)
        self.register_handler("send_reaction", self._handle_send_reaction)
        self.register_handler("send_sticker", self._handle_send_sticker)
        self.register_handler("edit_message", self._handle_edit_message)
        self.register_handler("delete_message", self._handle_delete_message)

    async def __aenter__(self) -> Humanizer:
        await self.start()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    @property
    def is_started(self) -> bool:
        return self._started and not self._closing

    def register_handler(self, job_type: str, handler: JobHandler) -> None:
        """Register a modular outbound job handler for job_type (extensible for M4.2/M4.3)."""
        if not isinstance(job_type, str) or not job_type.strip():
            raise ValueError("job_type must be a non-empty string")
        self._handlers[job_type] = handler

    def on_daemon_activity(
        self, callback: Callable[[DaemonActivityWebhookPayload], Any]
    ) -> None:
        """Register a sync or async callback invoked on daemon motor/viewport/job transitions."""
        self._daemon_activity_callbacks.append(callback)

    def notify_daemon_activity(
        self,
        chat_id: int,
        *,
        latest_msg_id: int | None = None,
    ) -> None:
        """Emit a best-effort daemon_activity notification for chat_id (e.g. after control-surface send)."""
        self._notify_activity_for_chat(chat_id, latest_msg_id=latest_msg_id)

    def _now_ts(self) -> int:
        return int(self._wall_time())

    def get_daemon_chat_focus(self, chat_id: int) -> tuple[bool, int | None]:
        """Return (daemon_in_chat, last_daemon_in_chat_at) for chat_id without allocating state (ADR 0004 §3)."""
        state = self._chats.get(chat_id)
        if state is None:
            return (False, None)
        return (state.in_chat, state.last_in_chat_at)

    @staticmethod
    def _resolve_active_outbound_job(state: _ChatWorkerState) -> OutboundJobRecord | None:
        """Select active/queued job matching db.read_chat precedence without DB I/O."""
        candidates: list[OutboundJobRecord] = []
        if state.active_job is not None and state.active_job.status in ("queued", "in_progress"):
            candidates.append(state.active_job)
        for queued_job in state.queue:
            if queued_job.status in ("queued", "in_progress"):
                candidates.append(queued_job)
        if not candidates:
            return None
        candidates.sort(
            key=lambda job: (
                0 if job.job_type == "send_message" else 1,
                0 if job.status == "in_progress" else 1,
                job.created_at,
            )
        )
        return candidates[0].model_copy(deep=True)

    def _is_teardown_active_for(self, chat_id: int) -> bool:
        return (
            self._teardown_chat_id == chat_id
            and self._teardown_task is not None
            and not self._teardown_task.done()
        )

    def _resolve_motor_phase(self, state: _ChatWorkerState) -> MotorPhase:
        if state.active_job is not None:
            if state.is_typing_active:
                return "typing"
            if state.active_motor_phase is not None:
                return state.active_motor_phase
            return "idle"
        if state.pre_send_typing_active:
            return "typing"
        if (
            state.in_pre_typing_delay
            and state.pre_send_typing_task is not None
            and not state.pre_send_typing_task.done()
        ):
            return "pre_typing_delay"
        if state.in_chat and state.hold_task is not None and not state.hold_task.done():
            return "viewport_hold"
        if not state.in_chat and self._is_teardown_active_for(state.chat_id):
            return "offline_teardown"
        return "idle"

    def get_daemon_chat_telemetry(self, chat_id: int) -> DaemonChatTelemetry:
        """Return live motor, typing, viewport-hold, and job telemetry for chat_id without allocating state."""
        state = self._chats.get(chat_id)
        if state is None:
            motor_phase: MotorPhase = (
                "offline_teardown" if self._is_teardown_active_for(chat_id) else "idle"
            )
            return DaemonChatTelemetry(
                daemon_in_chat=False,
                last_daemon_in_chat_at=None,
                daemon_typing=False,
                motor_phase=motor_phase,
                viewport_hold_remaining_sec=None,
                active_outbound_job=None,
            )
        hold_remaining: float | None = None
        if (
            state.in_chat
            and state.hold_task is not None
            and not state.hold_task.done()
            and state.hold_deadline_mono is not None
        ):
            hold_remaining = max(0.0, float(state.hold_deadline_mono - self._monotonic()))
        return DaemonChatTelemetry(
            daemon_in_chat=state.in_chat,
            last_daemon_in_chat_at=state.last_in_chat_at,
            daemon_typing=state.is_typing_active or state.pre_send_typing_active,
            motor_phase=self._resolve_motor_phase(state),
            viewport_hold_remaining_sec=hold_remaining,
            active_outbound_job=self._resolve_active_outbound_job(state),
        )

    def _notify_activity(
        self,
        state: _ChatWorkerState,
        *,
        latest_msg_id: int | None = None,
    ) -> None:
        self._notify_activity_for_chat(state.chat_id, latest_msg_id=latest_msg_id)

    def _notify_activity_for_chat(
        self,
        chat_id: int,
        *,
        latest_msg_id: int | None = None,
    ) -> None:
        if self._closing:
            return
        if isinstance(chat_id, bool) or not isinstance(chat_id, int) or chat_id <= 0:
            return
        telemetry = self.get_daemon_chat_telemetry(chat_id)
        state = self._chats.get(chat_id)
        active_hold_seq = (
            state.hold_seq
            if (
                state is not None
                and telemetry.viewport_hold_remaining_sec is not None
            )
            else None
        )
        active_job = telemetry.active_outbound_job
        job_key = (
            (active_job.job_id, active_job.status, tuple(active_job.sent_msg_ids), active_job.error)
            if active_job is not None
            else None
        )
        dedup_key = (
            telemetry.daemon_in_chat,
            telemetry.daemon_typing,
            telemetry.motor_phase,
            active_hold_seq,
            telemetry.last_daemon_in_chat_at,
            job_key,
        )
        if latest_msg_id is None and self._last_emitted_activity_key.get(chat_id) == dedup_key:
            return
        self._last_emitted_activity_key[chat_id] = dedup_key
        if not self._daemon_activity_callbacks:
            return

        payload = DaemonActivityWebhookPayload(
            event="daemon_activity",
            chat_id=chat_id,
            daemon_in_chat=telemetry.daemon_in_chat,
            daemon_typing=telemetry.daemon_typing,
            motor_phase=telemetry.motor_phase,
            viewport_hold_remaining_sec=telemetry.viewport_hold_remaining_sec,
            last_daemon_in_chat_at=telemetry.last_daemon_in_chat_at,
            active_outbound_job=active_job,
            latest_msg_id=latest_msg_id,
            timestamp=self._now_ts(),
        )
        self._dispatch_daemon_activity(payload)

    def _dispatch_daemon_activity(self, payload: DaemonActivityWebhookPayload) -> None:
        async def _run_async_cb(coro: Awaitable[Any]) -> None:
            try:
                await coro
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "Error in async daemon_activity callback for chat_id=%s",
                    payload.chat_id,
                )

        for callback in list(self._daemon_activity_callbacks):
            try:
                result = callback(payload)
                if inspect.isawaitable(result):
                    task = asyncio.create_task(_run_async_cb(result))
                    self._activity_callback_tasks.add(task)
                    task.add_done_callback(self._activity_callback_tasks.discard)
            except Exception:
                logger.exception(
                    "Error in daemon_activity callback for chat_id=%s",
                    payload.chat_id,
                )

    async def _cancel_hold_task(self, state: _ChatWorkerState) -> None:
        task = state.hold_task
        state.hold_task = None
        state.hold_deadline_mono = None
        if task is not None and task is not asyncio.current_task() and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def _cancel_pre_send_typing(
        self,
        state: _ChatWorkerState,
        *,
        send_cancel_action: bool,
        notify: bool = True,
    ) -> None:
        """Stop any pre-send typing refresh loop and optionally emit best-effort SendMessageCancelAction."""
        task = state.pre_send_typing_task
        state.pre_send_typing_task = None
        if task is not None and task is not asyncio.current_task() and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        was_active = state.pre_send_typing_active
        was_delay = state.in_pre_typing_delay
        state.pre_send_typing_active = False
        state.in_pre_typing_delay = False
        if send_cancel_action and was_active:
            try:
                res = self.adapter.client(
                    SetTypingRequest(peer=state.chat_id, action=SendMessageCancelAction())
                )
                if inspect.isawaitable(res):
                    await res
            except Exception:
                logger.debug(
                    "Best-effort SendMessageCancelAction for pre-send typing failed for chat_id=%s",
                    state.chat_id,
                    exc_info=True,
                )
        if notify and (was_active or was_delay):
            self._notify_activity(state)

    def _start_pre_send_typing(
        self,
        state: _ChatWorkerState,
        *,
        typing_delay_sec: float | None = None,
        notify: bool = True,
    ) -> None:
        """Start sticky typing refresh during an active mark_as_read hold (in-chat LLM overlap)."""
        old_task = state.pre_send_typing_task
        if old_task is not None and old_task is not asyncio.current_task() and not old_task.done():
            old_task.cancel()
        effective_delay = (
            PRE_SEND_TYPING_BEAT_SEC if typing_delay_sec is None else typing_delay_sec
        )
        state.in_pre_typing_delay = effective_delay > 0.0
        state.pre_send_typing_task = asyncio.create_task(
            self._run_pre_send_typing(state, typing_delay_sec=typing_delay_sec)
        )
        if notify:
            self._notify_activity(state)

    async def _run_pre_send_typing(
        self,
        state: _ChatWorkerState,
        *,
        typing_delay_sec: float | None = None,
    ) -> None:
        current = asyncio.current_task()
        # Cadence Protocol v1.3 §4.3 & §6: wait caller-specified typing_delay_sec (default 0.5s; 0.0 immediate).
        effective_delay = (
            PRE_SEND_TYPING_BEAT_SEC if typing_delay_sec is None else typing_delay_sec
        )
        try:
            if effective_delay > 0.0:
                await self._sleep(effective_delay)
            state.in_pre_typing_delay = False
            while (
                not self._closing
                and state.in_chat
                and state.active_job is None
                and not state.queue
                and state.hard_interrupt_status is None
            ):
                try:
                    res = self.adapter.client(
                        SetTypingRequest(peer=state.chat_id, action=SendMessageTypingAction())
                    )
                    if inspect.isawaitable(res):
                        await res
                    was_typing = state.pre_send_typing_active
                    state.pre_send_typing_active = True
                    if not was_typing:
                        self._notify_activity(state)
                except Exception:
                    self._notify_activity(state)
                    logger.debug(
                        "Best-effort pre-send SetTypingRequest failed for chat_id=%s",
                        state.chat_id,
                        exc_info=True,
                    )
                    break
                await self._sleep(TYPING_REFRESH_INTERVAL_SEC)
        except asyncio.CancelledError:
            raise
        finally:
            if state.pre_send_typing_task is current:
                state.pre_send_typing_task = None
                state.in_pre_typing_delay = False

    def _start_viewport_hold(
        self,
        state: _ChatWorkerState,
        *,
        hold_sec: float,
        offline_delay_sec: float | None,
        notify: bool = True,
    ) -> None:
        old_task = state.hold_task
        if old_task is not None and old_task is not asyncio.current_task() and not old_task.done():
            old_task.cancel()
        clamped_hold = min(max(0.0, hold_sec), MAX_HOLD_IN_CHAT_SEC)
        state.hold_deadline_mono = self._monotonic() + clamped_hold
        state.hold_seq += 1
        state.hold_task = asyncio.create_task(
            self._run_viewport_hold(
                state,
                hold_sec=clamped_hold,
                offline_delay_sec=offline_delay_sec,
            )
        )
        if notify:
            self._notify_activity(state)

    async def _run_viewport_hold(
        self,
        state: _ChatWorkerState,
        *,
        hold_sec: float,
        offline_delay_sec: float | None,
    ) -> None:
        """Hold in_chat viewport open post-job, pausing while peer types up to MAX_HOLD_IN_CHAT_SEC (ADR 0005 §2)."""
        current = asyncio.current_task()
        try:
            started_mono = self._monotonic()
            accumulated = 0.0
            if hold_sec > 0.0:
                await self._sleep(hold_sec)
                elapsed = max(0.0, self._monotonic() - started_mono)
                accumulated = max(elapsed, hold_sec)

            while (
                not self._closing
                and state.in_chat
                and state.active_job is None
                and state.hard_interrupt_status is None
                and self.adapter.is_typing(state.chat_id)
            ):
                elapsed = max(accumulated, max(0.0, self._monotonic() - started_mono))
                remaining_cap = MAX_HOLD_IN_CHAT_SEC - elapsed
                if remaining_cap <= 0.0:
                    break
                step = min(HOLD_TYPING_POLL_SEC, remaining_cap)
                step_start = self._monotonic()
                state.hold_deadline_mono = step_start + step
                state.hold_seq += 1
                self._notify_activity(state)
                await self._sleep(step)
                step_elapsed = max(0.0, self._monotonic() - step_start)
                accumulated += step if step_elapsed == 0.0 else step_elapsed

            if (
                not self._closing
                and state.in_chat
                and state.active_job is None
                and state.hold_task is current
            ):
                await self._close_in_chat(state)
                if (
                    not self._closing
                    and not self.open_chats
                    and not self._has_any_active_or_queued_jobs()
                ):
                    self._schedule_offline_teardown(
                        delay_sec=offline_delay_sec,
                        chat_id=state.chat_id,
                    )
        except asyncio.CancelledError:
            raise
        finally:
            if state.hold_task is current:
                state.hold_task = None
                state.hold_deadline_mono = None

    async def _close_in_chat(self, state: _ChatWorkerState, *, notify: bool = True) -> None:
        """Clear in_chat viewport state and stamp last_in_chat_at on True -> False transitions (ADR 0004 §3)."""
        was_in_chat = state.in_chat
        state.in_chat_mark_read = False
        state.in_chat = False
        state.media_ingestion_speed = DEFAULT_MEDIA_INGESTION_SPEED
        if was_in_chat:
            state.last_in_chat_at = self._now_ts()
        await self._cancel_listen_receipt_task(state)
        await self._cancel_pre_send_typing(state, send_cancel_action=True, notify=False)
        await self._cancel_hold_task(state)
        await self._cancel_reactive_ack_task(state, clear_pending=True)
        self.open_chats.discard(state.chat_id)
        if notify and was_in_chat:
            self._notify_activity(state)

    def _get_or_create_chat(self, chat_id: int) -> _ChatWorkerState:
        state = self._chats.get(chat_id)
        if state is None:
            state = _ChatWorkerState(chat_id=chat_id)
            self._chats[chat_id] = state
        return state

    def _has_any_active_or_queued_jobs(self) -> bool:
        return any(
            state.active_job is not None or len(state.queue) > 0
            for state in self._chats.values()
        )

    def _effective_consecutive_peer_aborts(self, state: _ChatWorkerState) -> int:
        if state.consecutive_peer_aborts <= 0:
            return 0
        if state.last_peer_abort_mono is not None:
            if (self._monotonic() - state.last_peer_abort_mono) >= CONSECUTIVE_ABORT_RESET_SEC:
                state.consecutive_peer_aborts = 0
                state.last_peer_abort_mono = None
                return 0
        return state.consecutive_peer_aborts

    async def start(self) -> list[OutboundJobRecord]:
        """Cancel orphaned startup jobs and bind TelegramAdapter live callbacks."""
        if self._started and not self._closing:
            return []

        self._closing = False
        # Cancel orphaned queued/in_progress jobs left behind by a previous process crash/restart.
        cancelled_orphans = await self.store.cancel_active_outbound_jobs(
            chat_id=None,
            status="cancelled",
            error="Cancelled orphaned outbound job on daemon startup",
            updated_at=self._now_ts(),
        )
        if not self._callbacks_registered:
            self.adapter.on_peer_message(self.on_peer_message)
            self.adapter.on_peer_message_edited(self.on_peer_message_edited)
            self.adapter.on_human_takeover(self.on_human_takeover)
            self._callbacks_registered = True

        self._started = True
        return cancelled_orphans

    async def close(self) -> None:
        """Gracefully cancel pending teardown, drain queued jobs, and stop all chat workers."""
        if self._closing and not self._started:
            return

        self._closing = True
        self._started = False
        await self._cancel_offline_teardown()

        worker_tasks: list[asyncio.Task[None]] = []
        for state in list(self._chats.values()):
            await self._drain_queued_jobs(
                state,
                status="cancelled",
                error="Cancelled during humanizer shutdown",
            )
            if state.active_job is not None:
                state.trigger_hard_interrupt(
                    "cancelled",
                    error="Cancelled during humanizer shutdown",
                )
            state.inter_job_wake_event.set()
            state.queue_ready.set()
            if state.worker_task is not None:
                worker_tasks.append(state.worker_task)

        if worker_tasks:
            await asyncio.gather(*worker_tasks, return_exceptions=True)

        for state in list(self._chats.values()):
            await self._close_in_chat(state, notify=False)
        self.open_chats.clear()
        self._focus_owner_chat_id = None
        self._focus_waiters.clear()

        cb_tasks = [t for t in self._activity_callback_tasks if not t.done()]
        for task in cb_tasks:
            task.cancel()
        if cb_tasks:
            await asyncio.gather(*cb_tasks, return_exceptions=True)
        self._activity_callback_tasks.clear()
        self._last_emitted_activity_key.clear()

        # Final defensive sweep in case any job raced shutdown.
        await self.store.cancel_active_outbound_jobs(
            chat_id=None,
            status="cancelled",
            error="Cancelled during humanizer shutdown",
            updated_at=self._now_ts(),
        )

    def _require_started(self) -> None:
        if not self._started or self._closing:
            raise HumanizerLifecycleError("Humanizer is not running; call start() first")

    def _resolve_owner_user_id(self) -> int | None:
        if self.adapter.owner_user_id is not None:
            return self.adapter.owner_user_id
        if self.store.owner_user_id is not None:
            return self.store.owner_user_id
        return self.settings.owner_user_id

    def _assert_visible_chat(self, chat_id: int) -> int:
        """Validate chat_id against immutable/configured denylists and ALLOWED_CHAT_IDS (ADR 0006 §2)."""
        target_chat_id = _validate_int(chat_id, "chat_id")
        if target_chat_id <= 0 or is_denylisted_chat_id(
            target_chat_id,
            owner_user_id=self._resolve_owner_user_id(),
            denylisted_chat_ids=self.settings.denylisted_chat_ids,
        ):
            raise WritePolicyError(
                target_chat_id,
                "denylisted_chat",
                f"chat_id={target_chat_id} is on the denylist or not a private chat",
            )
        if (
            self.settings.allowed_chat_ids is not None
            and target_chat_id not in self.settings.allowed_chat_ids
        ):
            raise WritePolicyError(
                target_chat_id,
                "chat_not_allowed",
                f"chat_id={target_chat_id} is not in ALLOWED_CHAT_IDS",
            )
        return target_chat_id

    async def check_write_policy(self, chat_id: int) -> ContactRecord:
        """Fail-closed Python write firewall checking visibility, READ_ONLY_MODE, mirror existence, and takeover (ADR 0006 §2, §4)."""
        target_chat_id = self._assert_visible_chat(chat_id)
        # ADR 0006 §2: Global READ_ONLY_MODE fails closed on all outbound write tools.
        if self.settings.read_only_mode:
            raise WritePolicyError(
                target_chat_id,
                "read_only_mode",
                "Global READ_ONLY_MODE is enabled; outbound writes are disabled",
            )

        try:
            contact = await self.store.get_contact(target_chat_id)
        except DenylistedChatError as exc:
            raise WritePolicyError(target_chat_id, "denylisted_chat", str(exc)) from exc
        except ChatNotAllowedError as exc:
            raise WritePolicyError(target_chat_id, "chat_not_allowed", str(exc)) from exc

        # Fail closed when a chat has never been mirrored.
        if contact is None:
            raise WritePolicyError(
                target_chat_id,
                "contact_not_found",
                f"Contact chat_id={target_chat_id} does not exist; writes fail closed",
            )

        now_ts = self._now_ts()
        db_active = (
            contact.last_human_activity_at is not None
            and (now_ts - contact.last_human_activity_at) < self.settings.human_takeover_cooldown_sec
        )
        adapter_active = self.adapter.human_active_in_chat_recently(
            target_chat_id,
            persisted_last_human_activity_at=contact.last_human_activity_at,
        )
        if db_active or adapter_active:
            raise WritePolicyError(
                target_chat_id,
                "human_takeover_active",
                f"Human takeover cooldown is active for chat_id={target_chat_id}",
            )

        return contact

    async def check_mutation_policy(
        self,
        chat_id: int,
        msg_id: int,
    ) -> tuple[ContactRecord, MessageRecord]:
        """Fail-closed ownership and recency firewall for edit_message / delete_message (ADR 0004 §3)."""
        target_msg_id = _validate_int(msg_id, "msg_id")
        if target_msg_id <= 0:
            raise ValueError("msg_id must be a positive integer")

        contact = await self.check_write_policy(chat_id)
        message = await self.store.get_message(contact.chat_id, target_msg_id)
        if message is None:
            raise WritePolicyError(
                contact.chat_id,
                "message_not_found",
                f"Message msg_id={target_msg_id} in chat_id={contact.chat_id} was not found",
            )
        if message.deleted_at is not None:
            raise WritePolicyError(
                contact.chat_id,
                "message_already_deleted",
                f"Message msg_id={target_msg_id} in chat_id={contact.chat_id} is already deleted",
            )
        if message.origin != "daemon":
            raise WritePolicyError(
                contact.chat_id,
                "message_not_daemon_origin",
                f"Message msg_id={target_msg_id} in chat_id={contact.chat_id} has origin={message.origin!r}; "
                "only 'daemon' messages may be mutated",
            )

        # Handle slight forward server clock skew safely while failing closed once age exceeds window.
        now_ts = self._now_ts()
        age_sec = max(0, now_ts - message.timestamp)
        if age_sec > self.settings.daemon_mutation_window_sec:
            raise WritePolicyError(
                contact.chat_id,
                "mutation_window_expired",
                f"Message msg_id={target_msg_id} in chat_id={contact.chat_id} is outside "
                f"daemon_mutation_window_sec ({age_sec}s > {self.settings.daemon_mutation_window_sec}s)",
            )
        return contact, message

    async def enqueue_job(
        self,
        chat_id: int,
        job_type: OutboundJobType,
        *,
        bubbles: list[OutboundBubble] | None = None,
        payload: dict[str, Any] | None = None,
        up_to_msg_id: int | None = None,
        mark_read: bool = True,
        patience: float | None = None,
        hold_in_chat_sec: float | None = None,
        offline_delay_sec: float | None = None,
        start_typing: bool = False,
        typing_delay_sec: float | None = None,
        typing_credit_sec: float | None = None,
        reading_pause_sec: float | None = None,
        media_ingestion_speed: float | None = None,
    ) -> OutboundJobQueuedResponse:
        """Validate write firewall, persist a queued outbound_jobs row, and schedule on chat FIFO."""
        self._require_started()
        if job_type not in self._handlers:
            raise ValueError(f"No outbound job handler registered for job_type={job_type!r}")
        if not isinstance(mark_read, bool):
            raise ValueError("mark_read must be a boolean")
        if not isinstance(start_typing, bool):
            raise ValueError("start_typing must be a boolean")
        validated_patience = (
            validate_patience(patience, field_name="patience") if patience is not None else None
        )
        validated_hold: float | None = None
        if hold_in_chat_sec is not None:
            validated_hold = min(
                _validate_non_negative_sec(hold_in_chat_sec, "hold_in_chat_sec"),
                MAX_HOLD_IN_CHAT_SEC,
            )
        validated_offline_delay: float | None = None
        if offline_delay_sec is not None:
            validated_offline_delay = _validate_non_negative_sec(
                offline_delay_sec, "offline_delay_sec"
            )
        validated_typing_delay: float | None = None
        if typing_delay_sec is not None:
            validated_typing_delay = _validate_non_negative_sec(
                typing_delay_sec, "typing_delay_sec"
            )
        validated_typing_credit: float | None = None
        if typing_credit_sec is not None:
            validated_typing_credit = min(
                _validate_non_negative_sec(typing_credit_sec, "typing_credit_sec"),
                MAX_TYPING_CREDIT_SEC,
            )
        validated_reading_pause: float | None = None
        if reading_pause_sec is not None:
            validated_reading_pause = _validate_non_negative_sec(
                reading_pause_sec, "reading_pause_sec"
            )
        validated_media_speed: float | None = None
        if media_ingestion_speed is not None:
            validated_media_speed = _validate_positive_finite_float(
                media_ingestion_speed, "media_ingestion_speed"
            )
        if up_to_msg_id is not None:
            up_to_msg_id = _validate_int(up_to_msg_id, "up_to_msg_id")
            if up_to_msg_id <= 0:
                raise ValueError("up_to_msg_id must be a positive integer")

        existing_state = self._chats.get(chat_id)
        enqueued_peer_seq = existing_state.peer_msg_seq if existing_state is not None else 0

        await self.check_write_policy(chat_id)

        now_ts = self._now_ts()
        job = OutboundJobRecord(
            job_id=str(uuid.uuid4()),
            chat_id=chat_id,
            job_type=job_type,
            bubbles=bubbles,
            payload=payload,
            up_to_msg_id=up_to_msg_id,
            mark_read=mark_read,
            patience=validated_patience,
            status="queued",
            sent_msg_ids=[],
            error=None,
            created_at=now_ts,
            updated_at=now_ts,
        )
        await self.store.create_outbound_job(job)
        if (
            validated_hold is not None
            or validated_offline_delay is not None
            or start_typing
            or validated_typing_delay is not None
            or validated_typing_credit is not None
            or validated_reading_pause is not None
            or validated_media_speed is not None
        ):
            self._job_presence_opts[job.job_id] = _JobPresenceOptions(
                hold_in_chat_sec=validated_hold,
                offline_delay_sec=validated_offline_delay,
                start_typing=start_typing,
                typing_delay_sec=validated_typing_delay,
                typing_credit_sec=validated_typing_credit,
                reading_pause_sec=validated_reading_pause,
                media_ingestion_speed=validated_media_speed,
            )

        state = self._get_or_create_chat(chat_id)
        if state.active_job is None and not state.queue:
            state.clear_hard_interrupt()
        if job.job_type in _INTERRUPTIBLE_WRITE_JOB_TYPES:
            # Cadence Protocol v1.10: track enqueue-time peer_msg_seq across all interruptible write types.
            self._job_enqueued_peer_seq[job.job_id] = enqueued_peer_seq
        state.queue.append(job)
        queue_position = len(state.queue) + (1 if state.active_job is not None else 0)
        state.queue_ready.set()
        self._ensure_worker(state)
        await self._cancel_offline_teardown()
        self._notify_activity(state)

        return OutboundJobQueuedResponse(
            status="queued",
            job_id=job.job_id,
            queue_position=queue_position,
        )

    async def enqueue_send_message(
        self,
        chat_id: int,
        bubbles: Sequence[OutboundBubble | Mapping[str, Any]],
        *,
        mark_read: bool = True,
        patience: float | None = None,
        hold_in_chat_sec: float | None = None,
        offline_delay_sec: float | None = None,
        typing_credit_sec: float | None = None,
        reading_pause_sec: float | None = None,
        media_ingestion_speed: float | None = None,
    ) -> OutboundJobQueuedResponse:
        """Validate and enqueue a humanized send_message job with structured per-bubble quote-replies (Cadence Protocol v1.6)."""
        normalized_bubbles = normalize_bubbles(bubbles)
        return await self.enqueue_job(
            chat_id,
            "send_message",
            bubbles=normalized_bubbles,
            mark_read=mark_read,
            patience=patience,
            hold_in_chat_sec=hold_in_chat_sec,
            offline_delay_sec=offline_delay_sec,
            typing_credit_sec=typing_credit_sec,
            reading_pause_sec=reading_pause_sec,
            media_ingestion_speed=media_ingestion_speed,
        )

    async def enqueue_mark_as_read(
        self,
        chat_id: int,
        up_to_msg_id: int,
        *,
        hold_in_chat_sec: float | None = None,
        offline_delay_sec: float | None = None,
        start_typing: bool = False,
        typing_delay_sec: float | None = None,
        media_ingestion_speed: float | None = None,
    ) -> OutboundJobQueuedResponse:
        """Validate and enqueue a humanized mark_as_read job."""
        validated_id = _validate_int(up_to_msg_id, "up_to_msg_id")
        if validated_id <= 0:
            raise ValueError("up_to_msg_id must be a positive integer")
        return await self.enqueue_job(
            chat_id,
            "mark_as_read",
            up_to_msg_id=validated_id,
            mark_read=True,
            hold_in_chat_sec=hold_in_chat_sec,
            offline_delay_sec=offline_delay_sec,
            start_typing=start_typing,
            typing_delay_sec=typing_delay_sec,
            media_ingestion_speed=media_ingestion_speed,
        )

    async def enqueue_edit_message(
        self,
        chat_id: int,
        msg_id: int,
        text: str,
    ) -> OutboundJobQueuedResponse:
        """Validate ownership/recency firewall and enqueue a humanized edit_message job."""
        self._require_started()
        validated_msg_id = _validate_int(msg_id, "msg_id")
        if validated_msg_id <= 0:
            raise ValueError("msg_id must be a positive integer")
        if not isinstance(text, str) or not text.strip():
            raise ValueError("text must be a non-empty string")
        await self.check_mutation_policy(chat_id, validated_msg_id)
        return await self.enqueue_job(
            chat_id,
            "edit_message",
            payload={"msg_id": validated_msg_id, "text": text},
            mark_read=True,
        )

    async def enqueue_delete_message(
        self,
        chat_id: int,
        msg_id: int,
    ) -> OutboundJobQueuedResponse:
        """Validate ownership/recency firewall and enqueue a humanized delete_message job."""
        self._require_started()
        validated_msg_id = _validate_int(msg_id, "msg_id")
        if validated_msg_id <= 0:
            raise ValueError("msg_id must be a positive integer")
        await self.check_mutation_policy(chat_id, validated_msg_id)
        return await self.enqueue_job(
            chat_id,
            "delete_message",
            payload={"msg_id": validated_msg_id, "revoke": True},
            mark_read=True,
        )

    async def enqueue_send_reaction(
        self,
        chat_id: int,
        msg_id: int,
        emoji: str | None,
        *,
        mark_read: bool = True,
        patience: float | None = None,
        hold_in_chat_sec: float | None = None,
        offline_delay_sec: float | None = None,
        reading_pause_sec: float | None = None,
        media_ingestion_speed: float | None = None,
    ) -> OutboundJobQueuedResponse:
        """Validate and enqueue a humanized send_reaction job (set or clear reaction)."""
        validated_msg_id = _validate_int(msg_id, "msg_id")
        if validated_msg_id <= 0:
            raise ValueError("msg_id must be a positive integer")
        if emoji is not None and not isinstance(emoji, str):
            raise ValueError("emoji must be a string or None")
        cleaned_emoji: str | None = None
        if isinstance(emoji, str):
            stripped = emoji.strip()
            if stripped:
                cleaned_emoji = stripped
        return await self.enqueue_job(
            chat_id,
            "send_reaction",
            payload={"msg_id": validated_msg_id, "emoji": cleaned_emoji},
            mark_read=mark_read,
            patience=patience,
            hold_in_chat_sec=hold_in_chat_sec,
            offline_delay_sec=offline_delay_sec,
            reading_pause_sec=reading_pause_sec,
            media_ingestion_speed=media_ingestion_speed,
        )

    async def enqueue_send_sticker(
        self,
        chat_id: int,
        sticker_id: str,
        *,
        reply_to_msg_id: int | None = None,
        mark_read: bool = True,
        patience: float | None = None,
        hold_in_chat_sec: float | None = None,
        offline_delay_sec: float | None = None,
        reading_pause_sec: float | None = None,
        media_ingestion_speed: float | None = None,
    ) -> OutboundJobQueuedResponse:
        """Validate sticker presence and write firewall, then enqueue a humanized send_sticker job (Cadence Protocol v1.8 / v1.10)."""
        self._require_started()
        if not isinstance(sticker_id, str) or not sticker_id.strip():
            raise ValueError("sticker_id must be a non-empty string")
        cleaned_sticker_id = sticker_id.strip()

        validated_reply_to: int | None = None
        if reply_to_msg_id is not None:
            validated_reply_to = _validate_int(reply_to_msg_id, "reply_to_msg_id")
            if validated_reply_to <= 0:
                raise ValueError("reply_to_msg_id must be a positive integer")

        if not isinstance(mark_read, bool):
            raise ValueError("mark_read must be a boolean")
        if patience is not None:
            validate_patience(patience, field_name="patience")
        if hold_in_chat_sec is not None:
            _validate_non_negative_sec(hold_in_chat_sec, "hold_in_chat_sec")
        if offline_delay_sec is not None:
            _validate_non_negative_sec(offline_delay_sec, "offline_delay_sec")
        if reading_pause_sec is not None:
            _validate_non_negative_sec(reading_pause_sec, "reading_pause_sec")
        if media_ingestion_speed is not None:
            _validate_positive_finite_float(media_ingestion_speed, "media_ingestion_speed")

        await self.check_write_policy(chat_id)
        sticker = await self.store.get_sticker(cleaned_sticker_id)
        if sticker is None:
            raise WritePolicyError(
                chat_id,
                "sticker_not_found",
                f"Sticker sticker_id={cleaned_sticker_id!r} was not found in mirrored sticker store",
            )

        return await self.enqueue_job(
            chat_id,
            "send_sticker",
            payload={"sticker_id": cleaned_sticker_id, "reply_to_msg_id": validated_reply_to},
            mark_read=mark_read,
            patience=patience,
            hold_in_chat_sec=hold_in_chat_sec,
            offline_delay_sec=offline_delay_sec,
            reading_pause_sec=reading_pause_sec,
            media_ingestion_speed=media_ingestion_speed,
        )

    async def leave_chat(
        self,
        chat_id: int,
        *,
        after_sec: float = 0.0,
        offline_delay_sec: float | None = None,
    ) -> LeaveChatResponse:
        """Trim or close an active viewport hold for chat_id (ADR 0005 §2; safe no-op when not held open)."""
        self._require_started()
        target_chat_id = self._assert_visible_chat(chat_id)
        clamped_after = min(
            _validate_non_negative_sec(after_sec, "after_sec"),
            MAX_HOLD_IN_CHAT_SEC,
        )
        validated_offline: float | None = None
        if offline_delay_sec is not None:
            validated_offline = _validate_non_negative_sec(
                offline_delay_sec, "offline_delay_sec"
            )

        state = self._chats.get(target_chat_id)
        if state is not None and self._has_leave_protected_job(state):
            # ADR 0004 & ADR 0005 §2: Never let a stale leave_chat clobber active/queued send or reaction holds.
            return LeaveChatResponse(
                status="scheduled", chat_id=target_chat_id, in_chat=state.in_chat
            )

        if state is None or (not state.in_chat and state.active_job is None):
            if (
                validated_offline is not None
                and not self._closing
                and not self.open_chats
                and not self._has_any_active_or_queued_jobs()
            ):
                self._schedule_offline_teardown(
                    delay_sec=validated_offline,
                    chat_id=target_chat_id,
                )
            return LeaveChatResponse(status="closed", chat_id=target_chat_id, in_chat=False)

        if state.active_job is not None:
            if state.active_job.job_type == "mark_as_read":
                state.pending_leave_override = (clamped_after, validated_offline)
            return LeaveChatResponse(
                status="scheduled", chat_id=target_chat_id, in_chat=state.in_chat
            )

        if clamped_after <= 0.0:
            await self._close_in_chat(state)
            if (
                not self._closing
                and not self.open_chats
                and not self._has_any_active_or_queued_jobs()
            ):
                self._schedule_offline_teardown(
                    delay_sec=validated_offline,
                    chat_id=target_chat_id,
                )
            return LeaveChatResponse(status="closed", chat_id=target_chat_id, in_chat=False)

        await self._cancel_pre_send_typing(state, send_cancel_action=True, notify=False)
        if self._closing or not state.in_chat:
            return LeaveChatResponse(status="closed", chat_id=target_chat_id, in_chat=False)
        if self._has_leave_protected_job(state) or state.active_job is not None:
            return LeaveChatResponse(
                status="scheduled", chat_id=target_chat_id, in_chat=state.in_chat
            )
        self._start_viewport_hold(
            state,
            hold_sec=clamped_after,
            offline_delay_sec=validated_offline,
            notify=True,
        )
        return LeaveChatResponse(status="scheduled", chat_id=target_chat_id, in_chat=True)

    @staticmethod
    def _has_leave_protected_job(state: _ChatWorkerState) -> bool:
        if state.active_job is not None and state.active_job.job_type in _LEAVE_PROTECTED_JOB_TYPES:
            return True
        return any(job.job_type in _LEAVE_PROTECTED_JOB_TYPES for job in state.queue)

    async def cancel_outbound_jobs(
        self,
        chat_id: int,
        reason: str | None = None,
    ) -> CancelOutboundJobsResponse:
        """Drain queued jobs, abort any active job, and close any open viewport without mutating policy (ADR 0006 §4)."""
        target_chat_id = self._assert_visible_chat(chat_id)
        if reason is not None and not isinstance(reason, str):
            raise ValueError("reason must be a string or None")
        cleaned_reason = reason.strip() if isinstance(reason, str) else None
        error_msg = (
            f"Cancelled outbound jobs: {cleaned_reason}"
            if cleaned_reason
            else "Cancelled via cancel_outbound_jobs"
        )
        cancelled_jobs, closed_viewport = await self._cancel_chat_jobs_with_stats(
            target_chat_id,
            status="cancelled",
            error=error_msg,
            wait_for_active=True,
        )
        if (
            closed_viewport
            and not self._closing
            and not self.open_chats
            and not self._has_any_active_or_queued_jobs()
        ):
            self._schedule_offline_teardown(chat_id=target_chat_id)
        return CancelOutboundJobsResponse(
            status="cancelled",
            chat_id=target_chat_id,
            cancelled_jobs=cancelled_jobs,
            closed_viewport=closed_viewport,
        )

    async def _cancel_chat_jobs_with_stats(
        self,
        chat_id: int,
        *,
        status: OutboundJobStatus = "cancelled",
        error: str | None = None,
        wait_for_active: bool = True,
    ) -> tuple[int, bool]:
        state = self._chats.get(chat_id)
        if state is None:
            cancelled = await self.store.cancel_active_outbound_jobs(
                chat_id=chat_id,
                status=status,
                error=error,
                updated_at=self._now_ts(),
            )
            return len(cancelled), False

        had_viewport = (
            state.in_chat or state.hold_task is not None or chat_id in self.open_chats
        )
        # Cadence Protocol v1.11: cancel pending async listen receipts immediately on takeover or cancel.
        await self._cancel_listen_receipt_task(state)
        drained = await self._drain_queued_jobs(state, status=status, error=error)
        cancelled_count = len(drained)
        active_job = state.active_job
        if active_job is not None:
            active_job_id = active_job.job_id
            state.trigger_hard_interrupt(status, error=error)
            if wait_for_active and not state.in_non_cancellable_rpc:
                await state.active_job_done.wait()
            updated_active = await self.store.get_outbound_job(active_job_id)
            if updated_active is not None and updated_active.status == status:
                cancelled_count += 1
        else:
            extra_cancelled = await self.store.cancel_active_outbound_jobs(
                chat_id=chat_id,
                status=status,
                error=error,
                updated_at=self._now_ts(),
            )
            cancelled_count += len(extra_cancelled)

        if state.active_job is None and (
            state.in_chat or state.hold_task is not None or chat_id in self.open_chats
        ):
            # ADR 0005 §2 & ADR 0006 §4: Immediately preempt any open viewport hold.
            await self._close_in_chat(state)
        elif state.active_job is None and drained:
            self._notify_activity(state)

        closed_viewport = (
            had_viewport
            and not state.in_chat
            and state.hold_task is None
            and chat_id not in self.open_chats
        )
        return cancelled_count, closed_viewport

    async def cancel_chat_jobs(
        self,
        chat_id: int,
        *,
        status: OutboundJobStatus = "cancelled",
        error: str | None = None,
        wait_for_active: bool = True,
    ) -> None:
        """Drain queued jobs and abort any active job in chat_id with the given terminal status."""
        await self._cancel_chat_jobs_with_stats(
            chat_id,
            status=status,
            error=error,
            wait_for_active=wait_for_active,
        )

    async def _record_peer_message_and_abort_stale_queued(
        self,
        state: _ChatWorkerState,
    ) -> None:
        """Advance peer_msg_seq and deterministically abort stale queued interruptible write jobs (ADR 0004, Cadence Protocol v1.10)."""
        state.record_peer_message()
        if not state.queue:
            return

        now_ts = self._now_ts()
        aborted_any = False
        while not self._closing and state.hard_interrupt_status is None:
            stale_job: OutboundJobRecord | None = None
            for idx, queued_job in enumerate(state.queue):
                if queued_job.job_type in _INTERRUPTIBLE_WRITE_JOB_TYPES:
                    enqueued_seq = self._job_enqueued_peer_seq.get(queued_job.job_id)
                    if enqueued_seq is not None and state.peer_msg_seq > enqueued_seq:
                        del state.queue[idx]
                        self._job_enqueued_peer_seq.pop(queued_job.job_id, None)
                        self._job_presence_opts.pop(queued_job.job_id, None)
                        stale_job = queued_job
                        break
            if stale_job is None:
                break
            await self.store.update_outbound_job(
                stale_job.job_id,
                status="aborted_new_message",
                sent_msg_ids=[],
                updated_at=now_ts,
            )
            aborted_any = True
        if aborted_any:
            state.inter_job_wake_event.set()
            self._notify_activity(state)

    async def _drain_trailing_interruptible_jobs_on_new_message(
        self,
        state: _ChatWorkerState,
    ) -> bool:
        """Drain trailing queued interruptible write jobs when an active job exits with aborted_new_message (Cadence Protocol v1.10)."""
        if not state.queue:
            return False

        now_ts = self._now_ts()
        aborted_any = False
        while not self._closing and state.hard_interrupt_status is None:
            trailing_job: OutboundJobRecord | None = None
            for idx, queued_job in enumerate(state.queue):
                if queued_job.job_type in _INTERRUPTIBLE_WRITE_JOB_TYPES:
                    del state.queue[idx]
                    self._job_enqueued_peer_seq.pop(queued_job.job_id, None)
                    self._job_presence_opts.pop(queued_job.job_id, None)
                    trailing_job = queued_job
                    break
            if trailing_job is None:
                break
            await self.store.update_outbound_job(
                trailing_job.job_id,
                status="aborted_new_message",
                sent_msg_ids=[],
                updated_at=now_ts,
            )
            aborted_any = True
        if aborted_any:
            state.inter_job_wake_event.set()
        return aborted_any

    async def on_peer_message(self, chat_id: int, message: MessageRecord) -> None:
        """TelegramAdapter callback notifying active per-chat workers and live viewports of a peer message."""
        state = self._chats.get(chat_id)
        if state is None:
            return
        if not message.is_outgoing and message.msg_id > 0:
            if state.active_job is not None:
                state.last_peer_msg_id = max(state.last_peer_msg_id or 0, message.msg_id)
            if (
                state.in_chat
                and state.in_chat_mark_read
                and state.hard_interrupt_status is None
                and not self._closing
            ):
                # ADR 0004 §3: Live viewport schedules near-instant (0.1-0.3s) read receipt on incoming peer msg.
                state.latest_in_chat_peer_msg_id = max(
                    state.latest_in_chat_peer_msg_id or 0,
                    message.msg_id,
                )
                self._ensure_reactive_ack_task(state)
        await self._record_peer_message_and_abort_stale_queued(state)

    async def on_peer_message_edited(
        self,
        chat_id: int,
        message: MessageRecord,
        previous_text: str | None = None,
    ) -> None:
        """TelegramAdapter callback notifying active per-chat workers of an on-screen peer edit."""
        del message, previous_text
        state = self._chats.get(chat_id)
        if state is None:
            return
        await self._record_peer_message_and_abort_stale_queued(state)

    async def on_human_takeover(self, chat_id: int, trigger_reason: str) -> None:
        """TelegramAdapter callback unconditionally aborting active/queued jobs on owner activity."""
        await self.cancel_chat_jobs(
            chat_id,
            status="aborted_human_takeover",
            error=f"Aborted by human takeover ({trigger_reason})",
            wait_for_active=True,
        )

    async def _drain_queued_jobs(
        self,
        state: _ChatWorkerState,
        *,
        status: OutboundJobStatus,
        error: str | None = None,
    ) -> list[OutboundJobRecord]:
        drained: list[OutboundJobRecord] = []
        now_ts = self._now_ts()
        while state.queue:
            queued_job = state.queue.popleft()
            self._job_presence_opts.pop(queued_job.job_id, None)
            self._job_enqueued_peer_seq.pop(queued_job.job_id, None)
            updated = await self.store.update_outbound_job(
                queued_job.job_id,
                status=status,
                error=error,
                updated_at=now_ts,
            )
            if updated is not None:
                drained.append(updated)
        if drained:
            state.inter_job_wake_event.set()
        return drained

    def _ensure_worker(self, state: _ChatWorkerState) -> None:
        if state.worker_task is not None and not state.worker_task.done():
            return
        state.worker_task = asyncio.create_task(self._run_chat_worker(state))

    async def _sleep_inter_job_beat(
        self,
        state: _ChatWorkerState,
        *,
        pending_offline_delay_sec: float | None = None,
    ) -> None:
        """Pause briefly and interruptibly between consecutive queued outbound write jobs (Cadence Protocol v1.10)."""
        beat = self._rng.uniform(INTER_JOB_PAUSE_MIN_SEC, INTER_JOB_PAUSE_MAX_SEC)
        if beat > 0.0:
            seen_peer_seq = state.peer_msg_seq
            remaining = beat
            while remaining > 0.0:
                if (
                    self._closing
                    or state.hard_interrupt_status is not None
                    or not state.queue
                    or state.queue[0].job_type == "mark_as_read"
                ):
                    break
                state.inter_job_wake_event.clear()
                if state.peer_msg_seq == seen_peer_seq:
                    state.peer_msg_event.clear()

                start_mono = self._monotonic()
                sleep_task = asyncio.create_task(self._sleep(remaining))
                hard_task = asyncio.create_task(state.hard_interrupt_event.wait())
                wake_task = asyncio.create_task(state.inter_job_wake_event.wait())
                peer_task = asyncio.create_task(state.peer_msg_event.wait())
                wait_tasks = [sleep_task, hard_task, wake_task, peer_task]
                try:
                    done, _ = await asyncio.wait(
                        wait_tasks,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    for task in wait_tasks:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*wait_tasks, return_exceptions=True)

                elapsed = max(0.0, self._monotonic() - start_mono)
                if sleep_task in done and elapsed == 0.0:
                    elapsed = remaining

                if self._closing or state.hard_interrupt_status is not None or not state.queue:
                    break

                if peer_task in done:
                    state.peer_msg_event.clear()
                    seen_peer_seq = state.peer_msg_seq
                    if not state.queue:
                        break

                if sleep_task in done:
                    break
                remaining = max(0.0, remaining - elapsed)

        # If all queued writes drained during the inter-job beat while in_chat stayed open,
        # flush any reactive read ack and close in_chat cleanly so viewport never strands open.
        if (
            not self._closing
            and not state.queue
            and state.in_chat
            and state.hold_task is None
        ):
            if state.in_chat_mark_read and state.hard_interrupt_status is None:
                await self._flush_reactive_read_ack(state)
            await self._close_in_chat(state)
            if pending_offline_delay_sec is not None:
                self._pending_offline_delay_sec = pending_offline_delay_sec

    async def _run_chat_worker(self, state: _ChatWorkerState) -> None:
        try:
            while not self._closing:
                if not state.queue:
                    state.queue_ready.clear()
                    if self._closing:
                        break
                    await state.queue_ready.wait()
                    continue

                self._pending_offline_delay_sec = None
                job = state.queue.popleft()
                final_status, effective_offline_delay_sec = await self._execute_job(state, job)
                # Cadence Protocol v1.10: brief interruptible inter-job beat between consecutive batched writes,
                # skipping mark_as_read transitions to preserve early_read_before_llm handoff invariants.
                if (
                    not self._closing
                    and state.queue
                    and job.job_type != "mark_as_read"
                    and state.queue[0].job_type != "mark_as_read"
                    and final_status in ("sent", "completed")
                    and state.hard_interrupt_status is None
                ):
                    await self._sleep_inter_job_beat(
                        state,
                        pending_offline_delay_sec=effective_offline_delay_sec,
                    )
                if (
                    not self._closing
                    and not self.open_chats
                    and not self._has_any_active_or_queued_jobs()
                ):
                    delay_override = self._pending_offline_delay_sec
                    self._pending_offline_delay_sec = None
                    self._schedule_offline_teardown(
                        delay_sec=delay_override,
                        chat_id=state.chat_id,
                    )
        finally:
            if state.worker_task is asyncio.current_task():
                state.worker_task = None

    async def _snapshot_unread(
        self,
        chat_id: int,
        read_inbox_max_id: int,
    ) -> tuple[int | None, int]:
        """Return (latest_unread_incoming_msg_id, total_unread_chars) for chat_id (ADR 0004 §3 Step 1)."""
        conn = self.store.connection
        # ADR 0002 §4: Ignore soft-deleted unread messages so they do not skew ack id or reading pause.
        async with conn.execute(
            """
            SELECT
                MAX(msg_id) AS max_unread_msg_id,
                COALESCE(SUM(LENGTH(COALESCE(text, ''))), 0) AS unread_chars
            FROM messages
            WHERE chat_id = ?
              AND is_outgoing = 0
              AND msg_id > ?
              AND deleted_at IS NULL
            """,
            (chat_id, read_inbox_max_id),
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            return None, 0
        max_id = row["max_unread_msg_id"]
        unread_chars = int(row["unread_chars"] or 0)
        return (int(max_id) if max_id is not None else None), unread_chars

    def _has_other_focus_waiter(self, chat_id: int) -> bool:
        """Return True if another chat is actively waiting for the global viewport focus lock."""
        return any(
            waiter_chat_id != chat_id and not waiter_fut.done()
            for waiter_chat_id, waiter_fut in self._focus_waiters
        )

    async def _acquire_focus(
        self,
        state: _ChatWorkerState,
        *,
        abort_on_peer_seq: int | None = None,
    ) -> None:
        """Acquire global single-focus viewport lock fairly, racing hard interrupts (ADR 0004 §3)."""
        if self._closing:
            raise _JobAborted("cancelled", "Cancelled during humanizer shutdown")
        if state.hard_interrupt_status is not None:
            raise _JobAborted(state.hard_interrupt_status, state.hard_interrupt_error)
        if abort_on_peer_seq is not None and state.peer_msg_seq > abort_on_peer_seq:
            raise _JobAborted("aborted_new_message")

        while self._focus_waiters and self._focus_waiters[0][1].done():
            self._focus_waiters.popleft()

        if self._focus_owner_chat_id is None and not self._focus_waiters:
            self._focus_owner_chat_id = state.chat_id
        else:
            loop = asyncio.get_running_loop()
            waiter_fut: asyncio.Future[None] = loop.create_future()
            entry = (state.chat_id, waiter_fut)
            self._focus_waiters.append(entry)
            hard_task = asyncio.create_task(state.hard_interrupt_event.wait())
            wait_tasks: list[asyncio.Task[Any] | asyncio.Future[None]] = [waiter_fut, hard_task]
            peer_task: asyncio.Task[Any] | None = None
            if abort_on_peer_seq is not None:
                if state.peer_msg_seq <= abort_on_peer_seq:
                    state.peer_msg_event.clear()
                peer_task = asyncio.create_task(state.peer_msg_event.wait())
                wait_tasks.append(peer_task)
            try:
                await asyncio.wait(
                    wait_tasks,
                    return_when=asyncio.FIRST_COMPLETED,
                )
            except BaseException:
                if (
                    waiter_fut.done()
                    and not waiter_fut.cancelled()
                    and self._focus_owner_chat_id == state.chat_id
                ):
                    self._release_focus(state.chat_id)
                else:
                    if not waiter_fut.done():
                        waiter_fut.cancel()
                    try:
                        self._focus_waiters.remove(entry)
                    except ValueError:
                        pass
                raise
            finally:
                for task in (hard_task, peer_task):
                    if task is not None and not task.done():
                        task.cancel()
                to_gather = [t for t in (hard_task, peer_task) if t is not None]
                if to_gather:
                    await asyncio.gather(*to_gather, return_exceptions=True)

            acquired = (
                waiter_fut.done()
                and not waiter_fut.cancelled()
                and self._focus_owner_chat_id == state.chat_id
            )
            if not acquired:
                if not waiter_fut.done():
                    waiter_fut.cancel()
                try:
                    self._focus_waiters.remove(entry)
                except ValueError:
                    pass

            if self._closing or state.hard_interrupt_status is not None:
                if acquired:
                    self._release_focus(state.chat_id)
                if state.hard_interrupt_status is not None:
                    raise _JobAborted(state.hard_interrupt_status, state.hard_interrupt_error)
                raise _JobAborted("cancelled", "Cancelled during humanizer shutdown")

            if abort_on_peer_seq is not None and state.peer_msg_seq > abort_on_peer_seq:
                if acquired:
                    self._release_focus(state.chat_id)
                raise _JobAborted("aborted_new_message")

            if not acquired:
                raise _JobAborted("cancelled", "Failed to acquire global viewport focus")

        # Belt-and-suspenders: ensure no foreign chat remains in open_chats before entering focus.
        for other_id in list(self.open_chats):
            if other_id != state.chat_id:
                other_state = self._chats.get(other_id)
                if other_state is not None:
                    await self._close_in_chat(other_state)
                else:
                    self.open_chats.discard(other_id)

    def _release_focus(self, chat_id: int) -> None:
        """Release global viewport focus and wake the next waiting chat in FIFO order (ADR 0004 §3)."""
        if self._focus_owner_chat_id != chat_id:
            return
        while self._focus_waiters:
            next_chat_id, waiter_fut = self._focus_waiters.popleft()
            if waiter_fut.done():
                continue
            self._focus_owner_chat_id = next_chat_id
            waiter_fut.set_result(None)
            return
        self._focus_owner_chat_id = None

    async def _execute_job(
        self,
        state: _ChatWorkerState,
        job: OutboundJobRecord,
    ) -> tuple[OutboundJobStatus, float | None]:
        state.clear_hard_interrupt()
        state.pending_leave_override = None
        state.active_job = job
        state.active_job_done.clear()
        presence_opts = self._job_presence_opts.pop(job.job_id, _JobPresenceOptions())
        enqueued_peer_seq = self._job_enqueued_peer_seq.pop(job.job_id, None)
        hold_in_chat_sec = presence_opts.hold_in_chat_sec
        offline_delay_sec = presence_opts.offline_delay_sec
        start_typing = presence_opts.start_typing
        typing_delay_sec = presence_opts.typing_delay_sec
        typing_credit_sec = presence_opts.typing_credit_sec
        reading_pause_sec = presence_opts.reading_pause_sec
        media_ingestion_speed = presence_opts.media_ingestion_speed

        final_status: OutboundJobStatus = "failed"
        final_error: str | None = None
        sent_msg_ids = list(job.sent_msg_ids)
        focus_acquired = False
        policy_passed = False
        effective_offline_delay_sec = offline_delay_sec

        try:
            try:
                if self._closing:
                    raise _JobAborted("cancelled", "Cancelled during humanizer shutdown")
                if state.hard_interrupt_status is not None:
                    raise _JobAborted(state.hard_interrupt_status, state.hard_interrupt_error)
                # ADR 0004 & Cadence Protocol v1.10: Queued interruptible outbound write jobs that have not started
                # yet abort deterministically if any peer message arrived after enqueue, never entering in_chat.
                if (
                    job.job_type in _INTERRUPTIBLE_WRITE_JOB_TYPES
                    and enqueued_peer_seq is not None
                    and state.peer_msg_seq > enqueued_peer_seq
                ):
                    raise _JobAborted("aborted_new_message")

                # Hand off seamlessly to send_message without cancel flicker unless an explicit reading pause delays typing;
                # cancel pre-send typing for other job types or when reading_pause_sec > 0 (Cadence Protocol v1.11).
                should_cancel_pre_typing = (
                    job.job_type != "send_message"
                    or (reading_pause_sec is not None and reading_pause_sec > 0.0)
                )
                await self._cancel_pre_send_typing(
                    state,
                    send_cancel_action=should_cancel_pre_typing,
                    notify=False,
                )
                # Cancel any prior idle post-job hold timer for this chat so it cannot close in_chat mid-job.
                await self._cancel_hold_task(state)
                # ADR 0004 §3 & Cadence Protocol v1.10: Serialize cross-chat viewport focus before transitioning to in_progress.
                abort_on_peer_seq = (
                    enqueued_peer_seq
                    if job.job_type in _INTERRUPTIBLE_WRITE_JOB_TYPES and enqueued_peer_seq is not None
                    else None
                )
                await self._acquire_focus(state, abort_on_peer_seq=abort_on_peer_seq)
                focus_acquired = True
                await self._cancel_offline_teardown()

                # Re-verify write firewall and queued peer_msg_seq after acquiring global focus.
                contact = await self.check_write_policy(job.chat_id)
                if self._closing:
                    raise _JobAborted("cancelled", "Cancelled during humanizer shutdown")
                if state.hard_interrupt_status is not None:
                    raise _JobAborted(state.hard_interrupt_status, state.hard_interrupt_error)
                if (
                    job.job_type in _INTERRUPTIBLE_WRITE_JOB_TYPES
                    and enqueued_peer_seq is not None
                    and state.peer_msg_seq > enqueued_peer_seq
                ):
                    raise _JobAborted("aborted_new_message")
                policy_passed = True
                if media_ingestion_speed is not None:
                    state.media_ingestion_speed = media_ingestion_speed
            except _JobAborted as aborted:
                final_status = aborted.status
                final_error = aborted.error
                await self.store.update_outbound_job(
                    job.job_id,
                    status=final_status,
                    error=final_error,
                    updated_at=self._now_ts(),
                )
                if final_status == "aborted_new_message":
                    # Cadence Protocol v1.10: drain trailing queued interruptible writes on aborted_new_message.
                    await self._drain_trailing_interruptible_jobs_on_new_message(state)
                return final_status, effective_offline_delay_sec
            except WritePolicyError as exc:
                final_status = (
                    "aborted_human_takeover"
                    if exc.reason == "human_takeover_active"
                    else "cancelled"
                )
                final_error = exc.detail
                await self.store.update_outbound_job(
                    job.job_id,
                    status=final_status,
                    error=final_error,
                    updated_at=self._now_ts(),
                )
                return final_status, effective_offline_delay_sec

            updated_job = await self.store.update_outbound_job(
                job.job_id,
                status="in_progress",
                updated_at=self._now_ts(),
            )
            if updated_job is not None:
                job = updated_job
                state.active_job = updated_job
            self._notify_activity(state)

            snapshot_msg_id, unread_chars = await self._snapshot_unread(
                job.chat_id, contact.read_inbox_max_id
            )
            state.last_peer_msg_id = snapshot_msg_id
            effective_patience = resolve_effective_patience(
                job.patience,
                self.settings.default_typing_patience,
            )
            ctx = JobContext(
                self,
                state,
                job,
                contact,
                effective_patience=effective_patience,
                snapshot_msg_id=snapshot_msg_id,
                unread_chars=unread_chars,
                seen_peer_seq=state.peer_msg_seq,
                consecutive_peer_aborts=self._effective_consecutive_peer_aborts(state),
                hold_in_chat_sec=hold_in_chat_sec,
                typing_credit_sec=typing_credit_sec,
                reading_pause_sec=reading_pause_sec,
            )
            state.active_ctx = ctx

            handler = self._handlers.get(job.job_type)
            if handler is None:
                raise OutboundExecutionError(f"Unsupported job_type={job.job_type!r}")

            try:
                final_status = await handler(ctx)
                sent_msg_ids = ctx.sent_msg_ids
            except _JobAborted as aborted:
                final_status = aborted.status
                final_error = aborted.error
                sent_msg_ids = ctx.sent_msg_ids
                if final_status == "aborted_new_message":
                    state.consecutive_peer_aborts += 1
                    state.last_peer_abort_mono = self._monotonic()
            except WritePolicyError as exc:
                final_status = (
                    "aborted_human_takeover"
                    if exc.reason == "human_takeover_active"
                    else "cancelled"
                )
                final_error = exc.detail
                sent_msg_ids = ctx.sent_msg_ids
            except (OutboundExecutionError, errors.RPCError, RuntimeError, ValueError) as exc:
                final_status = "failed"
                final_error = str(exc)
                sent_msg_ids = ctx.sent_msg_ids

            await self.store.update_outbound_job(
                job.job_id,
                status=final_status,
                sent_msg_ids=sent_msg_ids,
                error=final_error,
                updated_at=self._now_ts(),
            )
            if final_status == "aborted_new_message":
                # Cadence Protocol v1.10: drain trailing queued interruptible writes so orphaned stickers/reactions/edits never fire.
                await self._drain_trailing_interruptible_jobs_on_new_message(state)
            return final_status, effective_offline_delay_sec
        finally:
            leave_override = state.pending_leave_override
            state.pending_leave_override = None
            state.active_job = None
            state.active_ctx = None
            state.is_typing_active = False
            state.is_choosing_sticker_active = False
            state.active_motor_phase = None
            state.last_peer_msg_id = None

            effective_hold_sec = (
                leave_override[0] if leave_override is not None else (hold_in_chat_sec or 0.0)
            )
            effective_offline_delay_sec = (
                leave_override[1] if leave_override is not None else offline_delay_sec
            )
            can_hold = (
                policy_passed
                and final_status in ("sent", "completed")
                and state.in_chat
                and effective_hold_sec > 0.0
                and not state.queue
                and state.hard_interrupt_status is None
                and not self._closing
                and not self._has_other_focus_waiter(state.chat_id)
            )
            if can_hold:
                # ADR 0005 §2: Keep in_chat open post-job under bounded hold; reactive acks stay active if mark_read.
                state.in_chat_mark_read = bool(job.mark_read)
                self._start_viewport_hold(
                    state,
                    hold_sec=effective_hold_sec,
                    offline_delay_sec=effective_offline_delay_sec,
                    notify=False,
                )
                if start_typing and job.job_type == "mark_as_read":
                    self._start_pre_send_typing(
                        state,
                        typing_delay_sec=typing_delay_sec,
                        notify=False,
                    )
            elif (
                not policy_passed
                or not state.queue
                or state.hard_interrupt_status is not None
                or self._closing
                or self._has_other_focus_waiter(state.chat_id)
            ):
                await self._close_in_chat(state, notify=False)
                if effective_offline_delay_sec is not None:
                    self._pending_offline_delay_sec = effective_offline_delay_sec
            self._notify_activity(state)
            if focus_acquired:
                self._release_focus(state.chat_id)
            state.clear_hard_interrupt()
            state.active_job_done.set()

    async def _handle_mark_as_read(self, ctx: JobContext) -> OutboundJobStatus:
        """Execute mark_as_read inside the unified in_chat focus lifecycle (ADR 0004 §3)."""
        # New peer messages do not invalidate acknowledging up_to_msg_id, only hard interrupts do.
        async with ctx.in_chat(
            allow_peer_abort=False,
            ack_up_to_msg_id=ctx.job.up_to_msg_id,
        ):
            return "completed"

    async def _apply_local_reaction_update(
        self,
        chat_id: int,
        msg_id: int,
        emoji: str | None,
    ) -> None:
        existing = await self.store.get_message(chat_id, msg_id)
        if existing is None:
            return
        updated: list[MessageReaction] = []
        for item in existing.reactions:
            if item.chosen:
                if item.count > 1:
                    updated.append(
                        MessageReaction(emoji=item.emoji, count=item.count - 1, chosen=False)
                    )
            else:
                updated.append(item)
        if emoji is not None:
            matched = False
            for idx, item in enumerate(updated):
                if item.emoji == emoji:
                    updated[idx] = MessageReaction(
                        emoji=emoji,
                        count=item.count + 1,
                        chosen=True,
                    )
                    matched = True
                    break
            if not matched:
                updated.append(MessageReaction(emoji=emoji, count=1, chosen=True))
        await self.store.update_message_reactions(chat_id, msg_id, updated)

    async def _handle_send_reaction(self, ctx: JobContext) -> OutboundJobStatus:
        """Execute send_reaction inside unified in_chat focus lifecycle with reading pause and tap beat (ADR 0004 §3, Cadence Protocol v1.10)."""
        payload = ctx.job.payload or {}
        raw_msg_id = payload.get("msg_id")
        if isinstance(raw_msg_id, bool) or not isinstance(raw_msg_id, int) or raw_msg_id <= 0:
            raise OutboundExecutionError(
                f"Job {ctx.job.job_id} has invalid send_reaction msg_id={raw_msg_id!r}"
            )
        raw_emoji = payload.get("emoji")
        if raw_emoji is not None and not isinstance(raw_emoji, str):
            raise OutboundExecutionError(
                f"Job {ctx.job.job_id} has invalid send_reaction emoji={raw_emoji!r}"
            )
        cleaned_emoji = raw_emoji.strip() if isinstance(raw_emoji, str) and raw_emoji.strip() else None

        async with ctx.in_chat(allow_peer_abort=True):
            # Cadence Protocol v1.10: length-scaled reading_pause when unread_chars > 0 plus brief interruptible tap beat (no typing/sticker RPCs).
            await ctx.maybe_reading_pause()
            tap_beat = ctx.rng.uniform(REACTION_PAUSE_MIN_SEC, REACTION_PAUSE_MAX_SEC)
            await ctx.sleep_interruptible(
                tap_beat,
                allow_peer_abort=True,
                count_as_wait=True,
            )
            await ctx.send_reaction(raw_msg_id, cleaned_emoji)

        return "completed"

    async def _handle_send_sticker(self, ctx: JobContext) -> OutboundJobStatus:
        """Execute humanized send_sticker with reading_pause, peer-typing yield, and choosing_sticker cadence (Cadence Protocol v1.10)."""
        payload = ctx.job.payload or {}
        raw_sticker_id = payload.get("sticker_id")
        if not isinstance(raw_sticker_id, str) or not raw_sticker_id.strip():
            raise OutboundExecutionError(
                f"Job {ctx.job.job_id} has invalid send_sticker sticker_id={raw_sticker_id!r}"
            )
        cleaned_sticker_id = raw_sticker_id.strip()

        raw_reply_to = payload.get("reply_to_msg_id")
        if raw_reply_to is not None and (
            isinstance(raw_reply_to, bool)
            or not isinstance(raw_reply_to, int)
            or raw_reply_to <= 0
        ):
            raise OutboundExecutionError(
                f"Job {ctx.job.job_id} has invalid send_sticker reply_to_msg_id={raw_reply_to!r}"
            )

        async with ctx.in_chat(allow_peer_abort=True):
            # Cadence Protocol v1.10: reading_pause gated on unread_chars > 0, peer-typing yield, then choosing_sticker status.
            await ctx.maybe_reading_pause()
            await ctx.yield_for_peer_typing()

            choose_duration = ctx.rng.uniform(STICKER_CHOOSE_MIN_SEC, STICKER_CHOOSE_MAX_SEC)
            commit_window = min(
                choose_duration,
                ctx.rng.uniform(STICKER_COMMIT_WINDOW_MIN_SEC, STICKER_COMMIT_WINDOW_MAX_SEC),
            )
            await ctx._send_chat_action_with_retry(
                SendMessageChooseStickerAction(),
                allow_peer_abort=(choose_duration > commit_window),
            )
            ctx._state.is_choosing_sticker_active = True
            ctx._state.active_motor_phase = "choosing_sticker"
            self._notify_activity(ctx._state)

            await ctx.sleep_interruptible(
                choose_duration,
                allow_peer_abort=True,
                motor_commit_window=commit_window,
                count_as_wait=False,
            )
            ctx.check_hard_interrupt()
            await ctx.send_sticker(cleaned_sticker_id, reply_to_msg_id=raw_reply_to)

        return "sent"

    async def _handle_send_message(self, ctx: JobContext) -> OutboundJobStatus:
        """Execute send_message inside unified in_chat focus lifecycle (ADR 0004 §3)."""
        bubbles = ctx.job.bubbles or []
        if not bubbles:
            raise OutboundExecutionError(f"Job {ctx.job.job_id} has no bubbles to send")

        # Steps 2–3: Enter in_chat (go online if needed, live viewport & initial ack; no noticing delay).
        async with ctx.in_chat(allow_peer_abort=True):
            # Step 4 (ADR 0005 §2): Gate reading pause strictly on unread_chars > 0 at job entry;
            # skip when messages were already read via early_read_before_llm or an open live viewport.
            await ctx.maybe_reading_pause()

            # Step 5: Sequential bubble delivery (Cadence Protocol v1.6: per-bubble reply_to_msg_id).
            total = len(bubbles)
            for idx, bubble in enumerate(bubbles):
                has_more = idx < (total - 1)
                await ctx.yield_for_peer_typing()
                await ctx.type_and_send_bubble(
                    bubble.text,
                    reply_to=bubble.reply_to_msg_id,
                    has_more_bubbles=has_more,
                    typing_credit_sec=ctx.typing_credit_sec if idx == 0 else None,
                )
                if has_more:
                    inter_pause = compute_inter_bubble_pause(bubbles[idx + 1].text, ctx.rng)
                    ctx._state.active_motor_phase = "inter_bubble_pause"
                    self._notify_activity(ctx._state)
                    try:
                        await ctx.sleep_interruptible(
                            inter_pause,
                            allow_peer_abort=True,
                            count_as_wait=True,
                        )
                    finally:
                        if ctx._state.active_motor_phase == "inter_bubble_pause":
                            ctx._state.active_motor_phase = None

        return "sent"

    @staticmethod
    def _extract_mutation_msg_id(payload: dict[str, Any] | None, job_id: str) -> int:
        if not isinstance(payload, dict):
            raise OutboundExecutionError(f"Job {job_id} is missing mutation payload")
        raw_msg_id = payload.get("msg_id")
        if isinstance(raw_msg_id, bool) or not isinstance(raw_msg_id, int) or raw_msg_id <= 0:
            raise OutboundExecutionError(f"Job {job_id} has invalid msg_id={raw_msg_id!r}")
        return raw_msg_id

    async def _handle_edit_message(self, ctx: JobContext) -> OutboundJobStatus:
        """Execute humanized edit_message with pre-in_chat and pre-RPC firewall checks (ADR 0004 §3)."""
        msg_id = self._extract_mutation_msg_id(ctx.job.payload, ctx.job.job_id)
        new_text = (ctx.job.payload or {}).get("text")
        if not isinstance(new_text, str) or not new_text.strip():
            raise OutboundExecutionError(f"Job {ctx.job.job_id} has invalid edit text")

        # Re-verify ownership & recency firewall before entering in_chat.
        await self.check_mutation_policy(ctx.chat_id, msg_id)

        async with ctx.in_chat(allow_peer_abort=True):
            pause = ctx.rng.uniform(EDIT_PAUSE_MIN_SEC, EDIT_PAUSE_MAX_SEC)
            await ctx.sleep_interruptible(pause, allow_peer_abort=True, count_as_wait=True)

            # Re-verify ownership & recency firewall immediately before MTProto execution.
            _, latest_msg = await self.check_mutation_policy(ctx.chat_id, msg_id)

            ctx.check_hard_interrupt()
            ctx._state.in_non_cancellable_rpc = True
            try:
                edited_msg = await self._call_mtproto(
                    ctx.chat_id,
                    self.adapter.client.edit_message,
                    ctx.chat_id,
                    msg_id,
                    new_text,
                )
                self.adapter.record_daemon_sent(ctx.chat_id, msg_id)
                now_ts = self._now_ts()
                edited_at = _datetime_to_unix(getattr(edited_msg, "edit_date", None), now_ts)
                updated_record = latest_msg.model_copy(
                    update={
                        "text": new_text,
                        "edited_at": edited_at,
                        "origin": "daemon",
                        "ingested_at": now_ts,
                    }
                )
                await self.store.upsert_message(updated_record)
                self._notify_activity(ctx._state, latest_msg_id=msg_id)
            finally:
                ctx._state.in_non_cancellable_rpc = False

        return "completed"

    async def _handle_delete_message(self, ctx: JobContext) -> OutboundJobStatus:
        """Execute humanized delete_message (revoke=True) with pre-in_chat and pre-RPC firewall checks."""
        msg_id = self._extract_mutation_msg_id(ctx.job.payload, ctx.job.job_id)
        revoke = bool((ctx.job.payload or {}).get("revoke", True))

        # Re-verify ownership & recency firewall before entering in_chat.
        await self.check_mutation_policy(ctx.chat_id, msg_id)

        async with ctx.in_chat(allow_peer_abort=True):
            pause = ctx.rng.uniform(DELETE_PAUSE_MIN_SEC, DELETE_PAUSE_MAX_SEC)
            await ctx.sleep_interruptible(pause, allow_peer_abort=True, count_as_wait=True)

            # Re-verify ownership & recency firewall immediately before MTProto execution.
            await self.check_mutation_policy(ctx.chat_id, msg_id)

            ctx.check_hard_interrupt()
            ctx._state.in_non_cancellable_rpc = True
            try:
                await self._call_mtproto(
                    ctx.chat_id,
                    self.adapter.client.delete_messages,
                    ctx.chat_id,
                    [msg_id],
                    revoke=revoke,
                )
                await self.store.mark_messages_deleted(
                    [msg_id],
                    chat_id=ctx.chat_id,
                    deleted_at=self._now_ts(),
                )
            finally:
                ctx._state.in_non_cancellable_rpc = False

        return "completed"

    def _ensure_reactive_ack_task(self, state: _ChatWorkerState) -> None:
        if state.reactive_ack_task is not None and not state.reactive_ack_task.done():
            return
        state.reactive_ack_task = asyncio.create_task(self._run_reactive_ack_loop(state))

    async def _cancel_reactive_ack_task(
        self,
        state: _ChatWorkerState,
        *,
        clear_pending: bool,
    ) -> None:
        if clear_pending:
            state.latest_in_chat_peer_msg_id = None
        task = state.reactive_ack_task
        state.reactive_ack_task = None
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def _run_reactive_ack_loop(self, state: _ChatWorkerState) -> None:
        try:
            while (
                not self._closing
                and state.in_chat
                and state.in_chat_mark_read
                and state.hard_interrupt_status is None
            ):
                delay = self._rng.uniform(REACTIVE_READ_ACK_MIN_SEC, REACTIVE_READ_ACK_MAX_SEC)
                await self._sleep(delay)
                if (
                    self._closing
                    or not state.in_chat
                    or not state.in_chat_mark_read
                    or state.hard_interrupt_status is not None
                ):
                    return
                target_id = state.latest_in_chat_peer_msg_id
                if target_id is None:
                    return
                try:
                    await self._perform_reactive_read_ack(state, target_id)
                except (OutboundExecutionError, errors.RPCError, RuntimeError) as exc:
                    logger.warning(
                        "Reactive in-chat read ack failed for chat_id=%s msg_id=%s: %s",
                        state.chat_id,
                        target_id,
                        exc,
                    )
                    return
                if (
                    state.latest_in_chat_peer_msg_id is None
                    or state.latest_in_chat_peer_msg_id <= target_id
                ):
                    state.latest_in_chat_peer_msg_id = None
                    return
        except asyncio.CancelledError:
            raise
        finally:
            if state.reactive_ack_task is asyncio.current_task():
                state.reactive_ack_task = None

    async def _perform_reactive_read_ack(
        self,
        state: _ChatWorkerState,
        target_max_id: int,
    ) -> bool:
        async with state.reactive_ack_lock:
            if (
                self._closing
                or not state.in_chat
                or not state.in_chat_mark_read
                or state.hard_interrupt_status is not None
            ):
                return False
            contact = await self.store.get_contact(state.chat_id)
            if contact is None or target_max_id <= contact.read_inbox_max_id:
                return False
            if (
                self._closing
                or not state.in_chat
                or not state.in_chat_mark_read
                or state.hard_interrupt_status is not None
            ):
                return False
            prev_read_max_id = contact.read_inbox_max_id
            state.in_non_cancellable_rpc = True
            try:
                self.adapter.record_daemon_read_ack(state.chat_id, target_max_id)
                await self._call_mtproto(
                    state.chat_id,
                    self.adapter.client.send_read_acknowledge,
                    state.chat_id,
                    max_id=target_max_id,
                )
                updated_contact = await self.store.advance_read_inbox_max_id(
                    state.chat_id,
                    target_max_id,
                    now=self._now_ts(),
                )
                if updated_contact is not None and state.active_ctx is not None:
                    state.active_ctx.contact = updated_contact
            finally:
                state.in_non_cancellable_rpc = False

            if (
                not self._closing
                and state.in_chat
                and state.hard_interrupt_status is None
            ):
                playable = await self.store.list_playable_media_in_range(
                    state.chat_id,
                    after_msg_id=prev_read_max_id,
                    up_to_msg_id=target_max_id,
                )
                self._enqueue_listen_receipts(state, playable)
            return True

    async def _flush_reactive_read_ack(self, state: _ChatWorkerState) -> None:
        """Flush any unacknowledged live-viewport peer messages before closing in_chat."""
        async with state.reactive_ack_lock:
            pass
        await self._cancel_reactive_ack_task(state, clear_pending=False)
        target_id = state.latest_in_chat_peer_msg_id
        state.latest_in_chat_peer_msg_id = None
        if (
            target_id is not None
            and not self._closing
            and state.in_chat
            and state.in_chat_mark_read
            and state.hard_interrupt_status is None
        ):
            try:
                await self._perform_reactive_read_ack(state, target_id)
            except (OutboundExecutionError, errors.RPCError, RuntimeError) as exc:
                logger.warning(
                    "Flush of reactive in-chat read ack failed for chat_id=%s msg_id=%s: %s",
                    state.chat_id,
                    target_id,
                    exc,
                )

    def _enqueue_listen_receipts(
        self,
        state: _ChatWorkerState,
        items: Sequence[tuple[int, float]],
    ) -> None:
        """Schedule sequential async ReadMessageContents receipts for newly read voice/video_note messages (Cadence Protocol v1.11)."""
        if (
            not items
            or self._closing
            or not state.in_chat
            or state.hard_interrupt_status is not None
        ):
            return
        added = False
        for msg_id, duration_sec in items:
            if msg_id <= 0 or msg_id in state.listen_receipt_enqueued_ids:
                continue
            state.listen_receipt_enqueued_ids.add(msg_id)
            state.listen_receipt_queue.append((msg_id, max(0.0, float(duration_sec))))
            added = True
        if added and (state.listen_receipt_task is None or state.listen_receipt_task.done()):
            state.listen_receipt_task = asyncio.create_task(self._run_listen_receipt_loop(state))

    async def _cancel_listen_receipt_task(self, state: _ChatWorkerState) -> None:
        """Immediately cancel and clear any pending listen-receipt tasks for chat_id (Cadence Protocol v1.11)."""
        state.listen_receipt_queue.clear()
        state.listen_receipt_enqueued_ids.clear()
        task = state.listen_receipt_task
        state.listen_receipt_task = None
        if task is not None and task is not asyncio.current_task() and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def _run_listen_receipt_loop(self, state: _ChatWorkerState) -> None:
        """Execute sequential per-chat ReadMessageContentsRequest playback with tap-play jitter and cooldown."""
        current = asyncio.current_task()
        first_item = True
        try:
            while (
                not self._closing
                and state.in_chat
                and state.hard_interrupt_status is None
                and state.listen_receipt_queue
            ):
                msg_id, duration_sec = state.listen_receipt_queue.popleft()
                speed = (
                    state.media_ingestion_speed
                    if state.media_ingestion_speed > 0.0
                    else DEFAULT_MEDIA_INGESTION_SPEED
                )
                if first_item:
                    first_item = False
                    tap_jitter = (
                        self._rng.uniform(LISTEN_TAP_PLAY_MIN_SEC, LISTEN_TAP_PLAY_MAX_SEC)
                        / speed
                    )
                    if tap_jitter > 0.0:
                        await self._sleep(tap_jitter)
                    if (
                        self._closing
                        or not state.in_chat
                        or state.hard_interrupt_status is not None
                    ):
                        return
                    speed = (
                        state.media_ingestion_speed
                        if state.media_ingestion_speed > 0.0
                        else DEFAULT_MEDIA_INGESTION_SPEED
                    )

                try:
                    await self._call_mtproto(
                        state.chat_id,
                        self.adapter.client,
                        ReadMessageContentsRequest(id=[msg_id]),
                    )
                except (OutboundExecutionError, errors.RPCError, RuntimeError, OSError) as exc:
                    logger.warning(
                        "Async listen receipt (ReadMessageContents) failed for chat_id=%s msg_id=%s: %s",
                        state.chat_id,
                        msg_id,
                        exc,
                    )
                    return

                if (
                    self._closing
                    or not state.in_chat
                    or state.hard_interrupt_status is not None
                ):
                    return

                speed = (
                    state.media_ingestion_speed
                    if state.media_ingestion_speed > 0.0
                    else DEFAULT_MEDIA_INGESTION_SPEED
                )
                if state.listen_receipt_queue or duration_sec > 0.0:
                    cooldown = (max(0.0, duration_sec) / speed) + self._rng.uniform(
                        LISTEN_COOLDOWN_JITTER_MIN_SEC,
                        LISTEN_COOLDOWN_JITTER_MAX_SEC,
                    )
                    if cooldown > 0.0:
                        await self._sleep(cooldown)
        except asyncio.CancelledError:
            raise
        finally:
            if state.listen_receipt_task is current:
                state.listen_receipt_task = None

    async def _call_mtproto(
        self,
        chat_id: int,
        fn: Callable[..., Any],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        try:
            return await self.adapter.call_rpc(fn, *args, **kwargs)
        except errors.FloodWaitError as exc:
            wait_seconds = float(getattr(exc, "seconds", 0) or 0)
            raise FloodWaitExhaustedError(
                chat_id,
                wait_seconds,
                MAX_FLOOD_WAIT_RETRIES + 1,
            ) from exc

    async def _cancel_offline_teardown(self) -> None:
        task = self._teardown_task
        prev_chat_id = self._teardown_chat_id
        self._teardown_task = None
        self._teardown_chat_id = None
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        if prev_chat_id is not None and not self._closing:
            self._notify_activity_for_chat(prev_chat_id)

    def _schedule_offline_teardown(
        self,
        *,
        delay_sec: float | None = None,
        chat_id: int | None = None,
    ) -> None:
        if self._closing:
            return
        old_task = self._teardown_task
        old_chat_id = self._teardown_chat_id
        self._teardown_task = None
        self._teardown_chat_id = None
        if old_task is not None and not old_task.done():
            old_task.cancel()
        if old_chat_id is not None and old_chat_id != chat_id:
            self._notify_activity_for_chat(old_chat_id)
        delay = (
            max(0.0, delay_sec)
            if delay_sec is not None
            else self._rng.uniform(OFFLINE_TEARDOWN_MIN_SEC, OFFLINE_TEARDOWN_MAX_SEC)
        )
        self._teardown_chat_id = chat_id
        self._teardown_task = asyncio.create_task(self._run_offline_teardown(delay))
        if chat_id is not None:
            self._notify_activity_for_chat(chat_id)

    async def _run_offline_teardown(self, delay: float) -> None:
        try:
            if delay > 0.0:
                await self._sleep(delay)
            if self._closing:
                return
            # ADR 0004 §3 Step 6: never send offline=True while owner_active_recently, open_chats non-empty, or jobs exist.
            if self.adapter.owner_active_recently:
                return
            if self.open_chats:
                return
            if self._has_any_active_or_queued_jobs():
                return
            try:
                await self.adapter.call_rpc(
                    self.adapter.client,
                    UpdateStatusRequest(offline=True),
                )
            except (errors.RPCError, RuntimeError) as exc:
                logger.warning("Conditional offline teardown failed: %s", exc)
        except asyncio.CancelledError:
            raise
        finally:
            if self._teardown_task is asyncio.current_task():
                prev_chat_id = self._teardown_chat_id
                self._teardown_task = None
                self._teardown_chat_id = None
                if prev_chat_id is not None and not self._closing:
                    self._notify_activity_for_chat(prev_chat_id)
