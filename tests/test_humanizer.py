"""Deterministic fake-clock tests for tg_cadence.humanizer (ADR 0004)."""

from __future__ import annotations

import asyncio
import random
from collections.abc import Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest
from telethon import errors
from telethon.tl import types
from telethon.tl.functions.account import UpdateStatusRequest
from telethon.tl.functions.messages import (
    ReadMessageContentsRequest,
    SendReactionRequest,
    SetTypingRequest,
)

from _clock import VirtualClock as FakeClock
from tg_cadence.config import Settings
from tg_cadence.db import SqliteStore
from tg_cadence.humanizer import (
    DEFAULT_MEDIA_INGESTION_SPEED,
    HOLD_TYPING_POLL_SEC,
    INTER_BUBBLE_LONG_MAX_SEC,
    INTER_BUBBLE_LONG_MIN_SEC,
    INTER_BUBBLE_SHORT_MAX_SEC,
    INTER_BUBBLE_SHORT_MIN_SEC,
    INTER_JOB_PAUSE_MAX_SEC,
    INTER_JOB_PAUSE_MIN_SEC,
    LISTEN_COOLDOWN_JITTER_MAX_SEC,
    LISTEN_COOLDOWN_JITTER_MIN_SEC,
    LISTEN_TAP_PLAY_MAX_SEC,
    LISTEN_TAP_PLAY_MIN_SEC,
    MAX_HOLD_IN_CHAT_SEC,
    OFFLINE_TEARDOWN_MAX_SEC,
    OFFLINE_TEARDOWN_MIN_SEC,
    REACTION_PAUSE_MAX_SEC,
    REACTION_PAUSE_MIN_SEC,
    REACTIVE_READ_ACK_MAX_SEC,
    REACTIVE_READ_ACK_MIN_SEC,
    READING_PAUSE_MAX_SEC,
    READING_PAUSE_MIN_SEC,
    STICKER_CHOOSE_MAX_SEC,
    STICKER_CHOOSE_MIN_SEC,
    STICKER_COMMIT_WINDOW_MAX_SEC,
    STICKER_COMMIT_WINDOW_MIN_SEC,
    TYPING_CHARS_PER_MIN_MAX,
    TYPING_CHARS_PER_MIN_MIN,
    TYPING_DURATION_MAX_SEC,
    TYPING_DURATION_MIN_SEC,
    TYPING_REFRESH_INTERVAL_SEC,
    TYPING_YIELD_MAX_SEC,
    Humanizer,
    HumanizerLifecycleError,
    JobContext,
    WritePolicyError,
    compute_inter_bubble_pause,
    compute_peer_abort_probability,
    compute_reading_pause,
    compute_typing_duration,
    compute_typing_yield_probability,
    normalize_bubbles,
    resolve_effective_patience,
)
from tg_cadence.models import (
    DaemonActivityWebhookPayload,
    MediaMetadata,
    MessageReaction,
    MessageRecord,
    OutboundBubble,
    OutboundJobRecord,
    StickerRecord,
)
from tg_cadence.tg_client import TelegramAdapter

OWNER_ID = 999001
PEER_ID = 100101
PEER_ID_2 = 100202


class ScriptedRandom(random.Random):
    """Deterministic RNG allowing exact uniform/gauss/random outputs when needed."""

    def __init__(
        self,
        *,
        random_values: list[float] | None = None,
        uniform_midpoint: bool = True,
        gauss_value: float = 0.0,
    ) -> None:
        super().__init__(0)
        self._random_values = list(random_values or [])
        self._uniform_midpoint = uniform_midpoint
        self._gauss_value = gauss_value

    def random(self) -> float:
        if self._random_values:
            return self._random_values.pop(0)
        return 0.5

    def uniform(self, a: float, b: float) -> float:
        if self._uniform_midpoint:
            return (a + b) / 2.0
        return super().uniform(a, b)

    def gauss(self, mu: float = 0.0, sigma: float = 1.0) -> float:
        del sigma
        return mu + self._gauss_value


@dataclass
class FakeTelethonClient:
    """In-memory Telethon client stub recording all outbound MTProto actions with virtual timestamps."""

    clock: FakeClock
    owner_id: int = OWNER_ID
    next_msg_id: int = 500
    status_calls: list[tuple[bool, float]] = field(default_factory=list)
    read_acks: list[tuple[int, int, float]] = field(default_factory=list)
    read_contents_calls: list[tuple[list[int], float]] = field(default_factory=list)
    typing_events: list[tuple[str, int, float]] = field(default_factory=list)
    sent_messages: list[dict[str, Any]] = field(default_factory=list)
    sent_files: list[dict[str, Any]] = field(default_factory=list)
    reaction_calls: list[dict[str, Any]] = field(default_factory=list)
    edited_messages: list[dict[str, Any]] = field(default_factory=list)
    deleted_messages: list[dict[str, Any]] = field(default_factory=list)
    handlers: list[tuple[Callable[..., Any], Any]] = field(default_factory=list)
    send_message_errors: list[Exception] = field(default_factory=list)
    send_file_errors: list[Exception] = field(default_factory=list)
    typing_enter_errors: list[Exception] = field(default_factory=list)
    reaction_errors: list[Exception] = field(default_factory=list)
    echo_read_ack_callback: Callable[[int, int], Any] | None = None
    echo_new_message_callback: Callable[[Any], Any] | None = None

    async def connect(self) -> None:
        return None

    async def disconnect(self) -> None:
        return None

    async def is_user_authorized(self) -> bool:
        return True

    async def get_me(self) -> Any:
        return SimpleNamespace(
            id=self.owner_id,
            first_name="Owner",
            last_name="User",
            username="owner",
            status=types.UserStatusOffline(
                was_online=datetime.fromtimestamp(self.clock.wall_time() - 600, tz=timezone.utc)
            ),
        )

    async def add_event_handler(self, callback: Callable[..., Any], builder: Any) -> None:
        self.handlers.append((callback, builder))

    async def remove_event_handler(self, callback: Callable[..., Any], builder: Any) -> None:
        self.handlers = [(cb, b) for cb, b in self.handlers if cb is not callback]

    async def __call__(self, request: Any) -> Any:
        if isinstance(request, UpdateStatusRequest):
            self.status_calls.append((bool(request.offline), self.clock.now_mono))
            return True
        if isinstance(request, SetTypingRequest):
            if self.typing_enter_errors:
                raise self.typing_enter_errors.pop(0)
            if isinstance(request.action, types.SendMessageTypingAction):
                kind = "typing"
            elif isinstance(request.action, types.SendMessageCancelAction):
                kind = "cancel"
            else:
                kind = type(request.action).__name__
            self.typing_events.append((kind, int(request.peer), self.clock.now_mono))
            return True
        if isinstance(request, SendReactionRequest):
            if self.reaction_errors:
                raise self.reaction_errors.pop(0)
            self.reaction_calls.append(
                {
                    "chat_id": int(request.peer),
                    "msg_id": int(request.msg_id),
                    "reaction": list(request.reaction or []),
                    "mono": self.clock.now_mono,
                }
            )
            return True
        if isinstance(request, ReadMessageContentsRequest):
            self.read_contents_calls.append((list(request.id), self.clock.now_mono))
            return SimpleNamespace(pts=1, pts_count=len(request.id))
        raise AssertionError(f"Unexpected TL request: {request!r}")

    async def send_read_acknowledge(self, chat_id: int, max_id: int = 0) -> bool:
        self.read_acks.append((chat_id, max_id, self.clock.now_mono))
        if self.echo_read_ack_callback is not None:
            res = self.echo_read_ack_callback(chat_id, max_id)
            if asyncio.iscoroutine(res):
                await res
        return True

    @asynccontextmanager
    async def action(self, chat_id: int, action_name: str):
        if self.typing_enter_errors:
            raise self.typing_enter_errors.pop(0)
        self.typing_events.append((f"{action_name}_start", chat_id, self.clock.now_mono))
        try:
            yield self
        finally:
            self.typing_events.append((f"{action_name}_end", chat_id, self.clock.now_mono))

    async def send_message(
        self,
        chat_id: int,
        text: str,
        *,
        reply_to: int | None = None,
    ) -> Any:
        if self.send_message_errors:
            raise self.send_message_errors.pop(0)
        self.next_msg_id += 1
        msg_id = self.next_msg_id
        msg_date = datetime.fromtimestamp(self.clock.wall_time(), tz=timezone.utc)
        self.sent_messages.append(
            {
                "chat_id": chat_id,
                "msg_id": msg_id,
                "text": text,
                "reply_to": reply_to,
                "mono": self.clock.now_mono,
            }
        )
        msg = SimpleNamespace(
            id=msg_id,
            chat_id=chat_id,
            sender_id=self.owner_id,
            out=True,
            raw_text=text,
            text=text,
            date=msg_date,
            reply_to_msg_id=reply_to,
            media=None,
            peer_id=types.PeerUser(user_id=chat_id),
        )
        if self.echo_new_message_callback is not None:
            res = self.echo_new_message_callback(msg)
            if asyncio.iscoroutine(res):
                await res
        return msg

    async def send_file(
        self,
        chat_id: int,
        file: Any,
        *,
        reply_to: int | None = None,
    ) -> Any:
        if self.send_file_errors:
            raise self.send_file_errors.pop(0)
        self.next_msg_id += 1
        msg_id = self.next_msg_id
        msg_date = datetime.fromtimestamp(self.clock.wall_time(), tz=timezone.utc)
        self.sent_files.append(
            {
                "chat_id": chat_id,
                "msg_id": msg_id,
                "file": file,
                "reply_to": reply_to,
                "mono": self.clock.now_mono,
            }
        )
        return SimpleNamespace(
            id=msg_id,
            chat_id=chat_id,
            sender_id=self.owner_id,
            out=True,
            date=msg_date,
            reply_to_msg_id=reply_to,
            media=None,
            peer_id=types.PeerUser(user_id=chat_id),
        )

    async def edit_message(self, chat_id: int, msg_id: int, text: str) -> Any:
        edit_dt = datetime.fromtimestamp(self.clock.wall_time(), tz=timezone.utc)
        self.edited_messages.append(
            {
                "chat_id": chat_id,
                "msg_id": msg_id,
                "text": text,
                "mono": self.clock.now_mono,
            }
        )
        return SimpleNamespace(id=msg_id, chat_id=chat_id, text=text, edit_date=edit_dt)

    async def delete_messages(
        self, chat_id: int, msg_ids: list[int], *, revoke: bool = True
    ) -> Any:
        self.deleted_messages.append(
            {
                "chat_id": chat_id,
                "msg_ids": list(msg_ids),
                "revoke": revoke,
                "mono": self.clock.now_mono,
            }
        )
        return SimpleNamespace(pts_count=len(msg_ids))


def _make_flood_wait(seconds: int) -> errors.FloodWaitError:
    exc = errors.FloodWaitError(request=None, capture=seconds)
    exc.seconds = seconds
    return exc


async def _build_stack(
    *,
    rng: random.Random | None = None,
    default_typing_patience: float = 0.85,
    owner_active_window_sec: int = 300,
    human_takeover_cooldown_sec: int = 1200,
    typing_cpm_min: float = 380.0,
    typing_cpm_max: float = 520.0,
) -> tuple[FakeClock, FakeTelethonClient, SqliteStore, TelegramAdapter, Humanizer]:
    clock = FakeClock()
    settings = Settings(
        _env_file=None,
        owner_user_id=OWNER_ID,
        db_path=":memory:",
        default_typing_patience=default_typing_patience,
        owner_active_window_sec=owner_active_window_sec,
        human_takeover_cooldown_sec=human_takeover_cooldown_sec,
        typing_cpm_min=typing_cpm_min,
        typing_cpm_max=typing_cpm_max,
    )
    store = SqliteStore.from_settings(settings)
    await store.connect()
    client = FakeTelethonClient(clock=clock)
    adapter = TelegramAdapter(
        settings,
        store,
        client=client,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        wall_time_fn=clock.wall_time,
    )
    await adapter.connect()
    humanizer = Humanizer(
        settings,
        store,
        adapter,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        wall_time_fn=clock.wall_time,
        rng=rng if rng is not None else ScriptedRandom(),
    )
    return clock, client, store, adapter, humanizer


async def _seed_contact(
    store: SqliteStore,
    clock: FakeClock,
    chat_id: int = PEER_ID,
    *,
    read_inbox_max_id: int = 0,
    unread_texts: list[tuple[int, str]] | None = None,
) -> None:
    now_ts = int(clock.wall_time())
    await store.upsert_contact(
        chat_id,
        display_name=f"Peer {chat_id}",
        read_inbox_max_id=read_inbox_max_id,
        now=now_ts,
    )
    for msg_id, text in unread_texts or []:
        await store.upsert_message(
            MessageRecord(
                chat_id=chat_id,
                msg_id=msg_id,
                sender_id=chat_id,
                is_outgoing=False,
                origin="peer",
                text=text,
                timestamp=now_ts,
                ingested_at=now_ts,
            )
        )


async def _emit_peer_message(
    adapter: TelegramAdapter,
    clock: FakeClock,
    chat_id: int,
    msg_id: int,
    text: str,
) -> None:
    event = SimpleNamespace(
        is_private=True,
        is_group=False,
        is_channel=False,
        chat_id=chat_id,
        chat=SimpleNamespace(id=chat_id, first_name=f"Peer {chat_id}", bot=False),
        message=SimpleNamespace(
            id=msg_id,
            sender_id=chat_id,
            out=False,
            raw_text=text,
            text=text,
            date=datetime.fromtimestamp(clock.wall_time(), tz=timezone.utc),
            media=None,
            peer_id=types.PeerUser(user_id=chat_id),
        ),
    )
    await adapter._on_new_message_event(event)


async def _emit_peer_edit(
    adapter: TelegramAdapter,
    clock: FakeClock,
    chat_id: int,
    msg_id: int,
    text: str,
    *,
    orig_ts: float | None = None,
    edit_ts: float | None = None,
) -> None:
    msg_date = clock.wall_time() if orig_ts is None else orig_ts
    edited_date = clock.wall_time() if edit_ts is None else edit_ts
    event = SimpleNamespace(
        is_private=True,
        is_group=False,
        is_channel=False,
        chat_id=chat_id,
        chat=SimpleNamespace(id=chat_id, first_name=f"Peer {chat_id}", bot=False),
        message=SimpleNamespace(
            id=msg_id,
            sender_id=chat_id,
            out=False,
            raw_text=text,
            text=text,
            date=datetime.fromtimestamp(msg_date, tz=timezone.utc),
            edit_date=datetime.fromtimestamp(edited_date, tz=timezone.utc),
            media=None,
            peer_id=types.PeerUser(user_id=chat_id),
        ),
    )
    await adapter._on_message_edited_event(event)


async def _emit_human_outgoing(
    adapter: TelegramAdapter,
    clock: FakeClock,
    chat_id: int,
    msg_id: int,
    text: str,
) -> None:
    event = SimpleNamespace(
        is_private=True,
        is_group=False,
        is_channel=False,
        chat_id=chat_id,
        chat=SimpleNamespace(id=chat_id, first_name=f"Peer {chat_id}", bot=False),
        message=SimpleNamespace(
            id=msg_id,
            sender_id=OWNER_ID,
            out=True,
            raw_text=text,
            text=text,
            date=datetime.fromtimestamp(clock.wall_time(), tz=timezone.utc),
            media=None,
            peer_id=types.PeerUser(user_id=chat_id),
        ),
    )
    await adapter._on_new_message_event(event)


def test_pure_timing_and_patience_helpers() -> None:
    assert normalize_bubbles([{"text": "hello"}]) == [OutboundBubble(text="hello", reply_to_msg_id=None)]
    assert normalize_bubbles([{"text": "one", "reply_to_msg_id": 10}, OutboundBubble(text="two")]) == [
        OutboundBubble(text="one", reply_to_msg_id=10),
        OutboundBubble(text="two", reply_to_msg_id=None),
    ]
    for bad in (
        "",
        "   ",
        [],
        [{"text": "ok"}, {"text": "  "}],
        [{"text": "ok", "reply_to_msg_id": 0}],
        [{"text": "ok", "reply_to_msg_id": -1}],
        ["plain string"],
        123,
    ):
        with pytest.raises(ValueError):
            normalize_bubbles(bad)  # type: ignore[arg-type]

    assert resolve_effective_patience(0.2, 0.85) == pytest.approx(0.2)
    assert resolve_effective_patience(None, 0.85) == pytest.approx(0.85)
    assert resolve_effective_patience(None, 0.0) == pytest.approx(0.0)

    # Typing-yield decay preserves strict 0.0 / 1.0 boundaries and decays linearly for 0 < p < 1.
    assert compute_typing_yield_probability(0.0, 0.0) == 0.0
    assert compute_typing_yield_probability(1.0, 0.0) == 1.0
    assert compute_typing_yield_probability(1.0, 11.9) == 1.0
    assert compute_typing_yield_probability(1.0, TYPING_YIELD_MAX_SEC) == 0.0
    assert compute_typing_yield_probability(0.85, 0.0) == pytest.approx(0.85)
    assert compute_typing_yield_probability(0.85, 6.0) == pytest.approx(0.425)
    assert compute_typing_yield_probability(0.85, 12.0) == 0.0

    # Peer-abort decay preserves 0.0 / 1.0 boundaries and decays across wait time & consecutive aborts.
    assert compute_peer_abort_probability(0.0, elapsed_wait_sec=0.0, consecutive_peer_aborts=0) == 0.0
    assert compute_peer_abort_probability(1.0, elapsed_wait_sec=20.0, consecutive_peer_aborts=5) == 1.0
    assert compute_peer_abort_probability(
        0.85, elapsed_wait_sec=0.0, consecutive_peer_aborts=0
    ) == pytest.approx(0.85)
    assert compute_peer_abort_probability(
        0.85, elapsed_wait_sec=0.0, consecutive_peer_aborts=1
    ) == pytest.approx(0.85 * 0.7)
    assert compute_peer_abort_probability(
        0.85, elapsed_wait_sec=24.0, consecutive_peer_aborts=0
    ) == pytest.approx(0.85 * 0.5)
    assert compute_peer_abort_probability(
        0.85, elapsed_wait_sec=60.0, consecutive_peer_aborts=2
    ) == pytest.approx(0.85 * (0.7**2) * 0.5)

    rng = ScriptedRandom()
    assert READING_PAUSE_MIN_SEC <= compute_reading_pause(0, rng) <= READING_PAUSE_MAX_SEC
    assert compute_reading_pause(400, rng) > compute_reading_pause(5, rng)
    assert compute_reading_pause(5000, rng) == READING_PAUSE_MAX_SEC

    assert TYPING_CHARS_PER_MIN_MIN == 380.0
    assert TYPING_CHARS_PER_MIN_MAX == 520.0
    short_typing = compute_typing_duration("ок", rng)
    long_typing = compute_typing_duration("a" * 500, rng)
    assert short_typing == TYPING_DURATION_MIN_SEC
    assert long_typing == TYPING_DURATION_MAX_SEC
    # Default midpoint 450 CPM (7.5 chars/s): 45 chars -> 6.0s; custom 600 CPM -> 4.5s.
    assert compute_typing_duration("a" * 45, rng) == pytest.approx(6.0)
    assert compute_typing_duration("a" * 45, rng, cpm_min=600.0, cpm_max=600.0) == pytest.approx(4.5)
    with pytest.raises(ValueError):
        compute_typing_duration("hello", rng, cpm_min=500.0, cpm_max=400.0)
    with pytest.raises(ValueError):
        compute_typing_duration("hello", rng, cpm_min=0.0, cpm_max=400.0)

    assert INTER_BUBBLE_SHORT_MIN_SEC <= compute_inter_bubble_pause("ok", rng) <= INTER_BUBBLE_SHORT_MAX_SEC
    assert INTER_BUBBLE_LONG_MIN_SEC <= compute_inter_bubble_pause("x" * 25, rng) <= INTER_BUBBLE_LONG_MAX_SEC


async def test_startup_cancels_orphans_and_lifecycle_guards() -> None:
    clock, _, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID)
        now_ts = int(clock.wall_time())
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="orphan-queued",
                chat_id=PEER_ID,
                job_type="send_message",
                bubbles=[OutboundBubble(text="stale 1")],
                status="queued",
                created_at=now_ts - 60,
                updated_at=now_ts - 60,
            )
        )
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="orphan-in-progress",
                chat_id=PEER_ID,
                job_type="send_message",
                bubbles=[OutboundBubble(text="stale 2")],
                status="in_progress",
                created_at=now_ts - 30,
                updated_at=now_ts - 30,
            )
        )
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="already-sent",
                chat_id=PEER_ID,
                job_type="send_message",
                bubbles=[OutboundBubble(text="done")],
                status="sent",
                sent_msg_ids=[10],
                created_at=now_ts - 90,
                updated_at=now_ts - 90,
            )
        )

        with pytest.raises(HumanizerLifecycleError):
            await humanizer.enqueue_send_message(PEER_ID, [{"text": "before start"}])

        cancelled = await humanizer.start()
        assert [j.job_id for j in cancelled] == ["orphan-queued", "orphan-in-progress"]
        assert all(j.status == "cancelled" for j in cancelled)

        kept = await store.get_outbound_job("already-sent")
        assert kept is not None and kept.status == "sent"

        await humanizer.close()
        with pytest.raises(HumanizerLifecycleError):
            await humanizer.enqueue_send_message(PEER_ID, [{"text": "after close"}])
    finally:
        await adapter.close()
        await store.close()


async def test_write_firewall_fails_closed_at_enqueue_and_pre_execution() -> None:
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await humanizer.start()

        # Denylisted chats
        for blocked in (777000, 42777, OWNER_ID, -100123):
            with pytest.raises(WritePolicyError) as exc_info:
                await humanizer.enqueue_send_message(blocked, [{"text": "nope"}])
            assert exc_info.value.reason == "denylisted_chat"

        # Unknown contact fails closed
        with pytest.raises(WritePolicyError) as exc_info:
            await humanizer.enqueue_send_message(PEER_ID, [{"text": "nope"}])
        assert exc_info.value.reason == "contact_not_found"

        # READ_ONLY_MODE fails closed
        await _seed_contact(store, clock, PEER_ID)
        humanizer.settings = humanizer.settings.model_copy(update={"read_only_mode": True})
        with pytest.raises(WritePolicyError) as exc_info:
            await humanizer.enqueue_send_message(PEER_ID, [{"text": "nope"}])
        assert exc_info.value.reason == "read_only_mode"

        # Pre-execution re-check: job 2 waits behind job 1 while READ_ONLY_MODE is enabled.
        humanizer.settings = humanizer.settings.model_copy(update={"read_only_mode": False})
        r1 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "first"}], mark_read=False)
        r2 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "second"}], mark_read=False)
        assert r1.queue_position == 1
        assert r2.queue_position == 2

        await clock.advance(0.2)
        humanizer.settings = humanizer.settings.model_copy(update={"read_only_mode": True})
        await clock.advance(20.0)

        j1 = await store.get_outbound_job(r1.job_id)
        j2 = await store.get_outbound_job(r2.job_id)
        assert j1 is not None and j1.status == "sent"
        assert j2 is not None and j2.status == "cancelled"
        assert [m["text"] for m in client.sent_messages] == ["first"]
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_send_message_full_cadence_multi_bubble_and_provenance() -> None:
    clock, client, store, adapter, humanizer = await _build_stack()
    # Echo UpdateReadHistoryInbox inline during send_read_acknowledge to prove pre-registration suppresses takeover!
    client.echo_read_ack_callback = lambda cid, mid: adapter._on_read_history_inbox(
        SimpleNamespace(peer=types.PeerUser(user_id=cid), max_id=mid)
    )
    try:
        await _seed_contact(
            store,
            clock,
            PEER_ID,
            unread_texts=[(10, "a" * 200)],
        )
        await humanizer.start()

        receipt = await humanizer.enqueue_send_message(
            PEER_ID,
            [
                {"text": "ок", "reply_to_msg_id": 10},
                {"text": "давай созвонимся завтра в 11"},
            ],
            mark_read=True,
        )
        assert receipt.status == "queued"
        assert receipt.queue_position == 1

        # Wait until job enters in_progress and read_chat exposes active_outbound_job.
        await clock.advance(0.1)
        mid_read = await store.read_chat(PEER_ID, now=int(clock.wall_time()))
        assert mid_read.active_outbound_job is not None
        assert mid_read.active_outbound_job.job_id == receipt.job_id
        assert mid_read.active_outbound_job.status == "in_progress"

        # Let full cadence run (online -> noticing -> read ack -> reading -> typing b1 -> pause -> typing b2).
        await clock.advance_until(lambda: len(client.sent_messages) == 2, max_time=60.0)

        job = await store.get_outbound_job(receipt.job_id)
        assert job is not None
        assert job.status == "sent"
        assert len(job.sent_msg_ids) == 2

        # Verify step order on timeline.
        online_t = client.status_calls[0][1]
        assert client.status_calls[0][0] is False
        assert len(client.read_acks) == 1
        ack_cid, ack_max_id, ack_t = client.read_acks[0]
        assert (ack_cid, ack_max_id) == (PEER_ID, 10)
        # ADR 0005 §2: Zero noticing delay; ack happens immediately upon entering in_chat.
        assert ack_t == pytest.approx(online_t, abs=1e-6)

        b1_start = client.typing_events[0][2]
        assert client.typing_events[0][0] == "typing"
        assert all(ev[0] == "typing" for ev in client.typing_events)
        # Reading pause for 200 chars at midpoint 20 chars/s + 2.0s = 12.0s
        assert (b1_start - ack_t) == pytest.approx(12.0, abs=0.05)

        b1_send = client.sent_messages[0]
        b2_send = client.sent_messages[1]
        assert b1_send["reply_to"] == 10
        assert b2_send["reply_to"] is None
        assert b1_send["text"] == "ок"
        assert b2_send["text"] == "давай созвонимся завтра в 11"

        # Daemon read-ack did NOT falsely trigger human takeover!
        assert not adapter.human_active_in_chat_recently(PEER_ID)
        contact = await store.get_contact(PEER_ID)
        assert contact is not None
        assert contact.read_inbox_max_id == 10
        assert contact.last_human_activity_at is None

        # Provenance stamped synchronously in EphemeralState and SQLite messages table.
        for sent in client.sent_messages:
            assert adapter.ephemeral.is_daemon_sent(PEER_ID, sent["msg_id"])
        final_read = await store.read_chat(PEER_ID, now=int(clock.wall_time()))
        assert final_read.active_outbound_job is None
        assert final_read.last_aborted_draft is None
        daemon_msgs = [m for m in final_read.messages if m.origin == "daemon"]
        assert [m.text for m in daemon_msgs] == ["ок", "давай созвонимся завтра в 11"]
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_mark_as_read_job_and_skip_redundant_rpc() -> None:
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID, read_inbox_max_id=5, unread_texts=[(12, "hi")])
        await humanizer.start()

        r1 = await humanizer.enqueue_mark_as_read(PEER_ID, 12)
        await clock.advance(10.0)
        j1 = await store.get_outbound_job(r1.job_id)
        assert j1 is not None and j1.status == "completed"
        assert len(client.read_acks) == 1
        assert client.read_acks[0][:2] == (PEER_ID, 12)

        # Already read up to 12 -> completes without redundant RPC.
        r2 = await humanizer.enqueue_mark_as_read(PEER_ID, 10)
        await clock.advance(10.0)
        j2 = await store.get_outbound_job(r2.job_id)
        assert j2 is not None and j2.status == "completed"
        assert len(client.read_acks) == 1
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_fifo_per_chat_and_parallel_across_chats() -> None:
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID)
        await _seed_contact(store, clock, PEER_ID_2)
        await humanizer.start()

        a1 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "a1"}], mark_read=False)
        a2 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "a2"}], mark_read=False)
        b1 = await humanizer.enqueue_send_message(PEER_ID_2, [{"text": "b1"}], mark_read=False)
        assert (a1.queue_position, a2.queue_position, b1.queue_position) == (1, 2, 1)

        await clock.advance_until(lambda: len(client.sent_messages) == 3, max_time=40.0)

        by_text = {m["text"]: m for m in client.sent_messages}
        # Strict FIFO per chat and fair per-job interleaving across chats (a1 -> b1 -> a2).
        assert by_text["a1"]["mono"] < by_text["b1"]["mono"] < by_text["a2"]["mono"]
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_peer_typing_yield_decay_and_no_reroll_across_bubbles() -> None:
    # 1. patience=1.0 waits up to 12.0s cap while peer stays typing, then sends both bubbles without re-rolling.
    clock, client, store, adapter, humanizer = await _build_stack(default_typing_patience=1.0)
    try:
        await _seed_contact(store, clock, PEER_ID)
        await humanizer.start()
        adapter.ephemeral.mark_typing(PEER_ID)

        r = await humanizer.enqueue_send_message(PEER_ID, [{"text": "ok"}, {"text": "sure"}], mark_read=False)
        # Keep refreshing peer typing every 3s across the 12s cap (zero noticing/reading delay).
        for _ in range(4):
            await clock.advance(3.0)
            adapter.ephemeral.mark_typing(PEER_ID)

        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=10.0)
        # Re-mark peer typing between bubble 1 and bubble 2 (NO new peer message!): bubble 2 must NOT yield.
        adapter.ephemeral.mark_typing(PEER_ID)
        b1_time = client.sent_messages[0]["mono"]
        await clock.advance_until(lambda: len(client.sent_messages) == 2, max_time=10.0)
        b2_time = client.sent_messages[1]["mono"]
        # Inter-bubble pause (0.8s) + short bubble typing (0.6s) = 1.4s (< 3.0s, proving no extra typing yield).
        assert (b2_time - b1_time) < 2.5

        job = await store.get_outbound_job(r.job_id)
        assert job is not None and job.status == "sent"
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()

    # 2. Intermediate patience=0.85 decays over elapsed typing wait and breaks out before 12s cap.
    # At elapsed=0: p_wait=0.85 > 0.70 (waits 2.25s); at elapsed=2.25: p_wait=0.6906 < 0.70 (stops waiting!).
    rng = ScriptedRandom(random_values=[0.70, 0.70])
    clock2, client2, store2, adapter2, humanizer2 = await _build_stack(rng=rng, default_typing_patience=0.85)
    try:
        await _seed_contact(store2, clock2, PEER_ID)
        await humanizer2.start()
        adapter2.ephemeral.mark_typing(PEER_ID)

        await humanizer2.enqueue_send_message(PEER_ID, [{"text": "hey"}], mark_read=False)
        await clock2.advance_until(lambda: len(client2.sent_messages) == 1, max_time=10.0)

        # Total elapsed from start: 2.25s (1 yield tick) + 0.6s (typing) = 2.85s (zero noticing/reading delay).
        assert (client2.sent_messages[0]["mono"] - 1000.0) == pytest.approx(2.85, abs=0.1)
    finally:
        await humanizer2.close()
        await adapter2.close()
        await store2.close()

    # 3. patience=0.0 never yields even when peer is typing.
    clock3, client3, store3, adapter3, humanizer3 = await _build_stack(default_typing_patience=0.0)
    try:
        await _seed_contact(store3, clock3, PEER_ID)
        await humanizer3.start()
        adapter3.ephemeral.mark_typing(PEER_ID)

        await humanizer3.enqueue_send_message(PEER_ID, [{"text": "now"}], mark_read=False)
        await clock3.advance_until(lambda: len(client3.sent_messages) == 1, max_time=10.0)
        # Typing (0.6s) only, with zero yield/noticing/reading delay.
        assert (client3.sent_messages[0]["mono"] - 1000.0) == pytest.approx(0.6, abs=0.1)
    finally:
        await humanizer3.close()
        await adapter3.close()
        await store3.close()


async def test_motor_commit_inertia_and_probabilistic_peer_abort() -> None:
    # A. Peer message outside final 1.0s aborts before sending bubble 1 (patience=1.0).
    clock, client, store, adapter, humanizer = await _build_stack(default_typing_patience=1.0)
    try:
        await _seed_contact(store, clock, PEER_ID)
        await humanizer.start()
        # 25 chars at 450 cpm (7.5 chars/s) => 3.333s typing (2.333s interruptible + 1.0s motor commit).
        r = await humanizer.enqueue_send_message(PEER_ID, [{"text": "x" * 25}, {"text": "second bubble"}], mark_read=False)

        # Zero noticing/reading delay (unread_chars == 0); advance 0.75s into typing (> 1.0s commit left).
        await clock.advance(0.75)
        assert len(client.typing_events) == 1
        await _emit_peer_message(adapter, clock, PEER_ID, 200, "wait one more thing")
        await clock.flush()

        job = await store.get_outbound_job(r.job_id)
        assert job is not None
        assert job.status == "aborted_new_message"
        assert job.sent_msg_ids == []
        assert client.sent_messages == []
        # SendMessageCancelAction emitted cleanly on mid-typing abort.
        assert [ev[0] for ev in client.typing_events] == ["typing", "cancel"]

        read_resp = await store.read_chat(PEER_ID, now=int(clock.wall_time()))
        assert read_resp.last_aborted_draft is not None
        assert read_resp.last_aborted_draft.sent_bubbles == []
        assert read_resp.last_aborted_draft.unsent_bubbles == ["x" * 25, "second bubble"]
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()

    # B. Peer message INSIDE final 1.0s motor-commit window commits bubble 1, then aborts bubble 2.
    clock2, client2, store2, adapter2, humanizer2 = await _build_stack(default_typing_patience=1.0)
    try:
        await _seed_contact(store2, clock2, PEER_ID)
        await humanizer2.start()
        r2 = await humanizer2.enqueue_send_message(
            PEER_ID, [{"text": "y" * 25}, {"text": "unsent bubble"}], mark_read=False
        )
        # 2.833s into 3.333s typing (0.5s left -> inside 1.0s motor-commit window!).
        await clock2.advance(2.83)
        await _emit_peer_message(adapter2, clock2, PEER_ID, 201, "actually never mind")
        await clock2.advance(2.0)

        job2 = await store2.get_outbound_job(r2.job_id)
        assert job2 is not None
        assert job2.status == "aborted_new_message"
        assert len(job2.sent_msg_ids) == 1
        assert [m["text"] for m in client2.sent_messages] == ["y" * 25]

        read_resp2 = await store2.read_chat(PEER_ID, now=int(clock2.wall_time()))
        assert read_resp2.last_aborted_draft is not None
        assert read_resp2.last_aborted_draft.sent_bubbles == ["y" * 25]
        assert read_resp2.last_aborted_draft.unsent_bubbles == ["unsent bubble"]
    finally:
        await humanizer2.close()
        await adapter2.close()
        await store2.close()

    # C. Single-bubble job receiving a peer message inside final 1.0s completes as 'sent'.
    clock3, client3, store3, adapter3, humanizer3 = await _build_stack(default_typing_patience=1.0)
    try:
        await _seed_contact(store3, clock3, PEER_ID)
        await humanizer3.start()
        r3 = await humanizer3.enqueue_send_message(PEER_ID, [{"text": "z" * 25}], mark_read=False)
        await clock3.advance(2.83)
        await _emit_peer_message(adapter3, clock3, PEER_ID, 202, "late follow-up")
        await clock3.advance(2.0)

        job3 = await store3.get_outbound_job(r3.job_id)
        assert job3 is not None and job3.status == "sent"
        assert len(client3.sent_messages) == 1
    finally:
        await humanizer3.close()
        await adapter3.close()
        await store3.close()


async def test_consecutive_peer_abort_decay_allows_breakthrough_and_resets_on_send() -> None:
    # Draw 0.65 on every peer-abort roll (unread_chars == 0, elapsed_wait = 0.0):
    # Job 1 (consecutive_aborts=0): p_abort = 0.85 * 1.0 = 0.85 > 0.65 -> ABORT!
    # Job 2 (consecutive_aborts=1): p_abort = 0.85 * 0.7 = 0.595 < 0.65 -> BREAK THROUGH!
    # Job 3 (after Job 2 sent, consecutive_aborts reset to 0): p_abort = 0.85 > 0.65 -> ABORT again!
    rng = ScriptedRandom(random_values=[0.65, 0.65, 0.65])
    clock, client, store, adapter, humanizer = await _build_stack(rng=rng, default_typing_patience=0.85)
    try:
        await _seed_contact(store, clock, PEER_ID)
        await humanizer.start()

        # Job 1 aborts on peer message.
        r1 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "a" * 25}], mark_read=False)
        await clock.advance(0.75)
        await _emit_peer_message(adapter, clock, PEER_ID, 301, "msg 1")
        await clock.flush()
        j1 = await store.get_outbound_job(r1.job_id)
        assert j1 is not None and j1.status == "aborted_new_message"

        # Job 2 survives peer message due to consecutive abort decay and sends!
        r2 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "b" * 25}], mark_read=False)
        await clock.advance(0.75)
        await _emit_peer_message(adapter, clock, PEER_ID, 302, "msg 2")
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=15.0)
        j2 = await store.get_outbound_job(r2.job_id)
        assert j2 is not None and j2.status == "sent"

        # Job 3: counter was reset when Job 2 sent, so 0.65 < 0.85 aborts again.
        r3 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "c" * 25}], mark_read=False)
        await clock.advance(0.75)
        await _emit_peer_message(adapter, clock, PEER_ID, 303, "msg 3")
        await clock.flush()
        j3 = await store.get_outbound_job(r3.job_id)
        assert j3 is not None and j3.status == "aborted_new_message"
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_human_takeover_unconditionally_aborts_even_in_motor_commit_and_drains_queue() -> None:
    clock, client, store, adapter, humanizer = await _build_stack(
        human_takeover_cooldown_sec=60, default_typing_patience=0.0
    )
    try:
        # Even with patience=0.0, human takeover must abort unconditionally inside the final 1.0s!
        await _seed_contact(store, clock, PEER_ID)
        await humanizer.start()

        r1 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "m" * 25}], mark_read=False)
        r2 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "queued follow-up"}], mark_read=False)

        # Advance into final 0.5s motor-commit window of job 1 (2.833s into 3.333s typing).
        await clock.advance(2.83)
        await _emit_human_outgoing(adapter, clock, PEER_ID, 401, "I got this on my phone")

        j1 = await store.get_outbound_job(r1.job_id)
        j2 = await store.get_outbound_job(r2.job_id)
        assert j1 is not None and j1.status == "aborted_human_takeover"
        assert j2 is not None and j2.status == "aborted_human_takeover"
        assert client.sent_messages == []

        # Write firewall blocks during cooldown.
        with pytest.raises(WritePolicyError) as exc_info:
            await humanizer.enqueue_send_message(PEER_ID, [{"text": "still blocked"}], mark_read=False)
        assert exc_info.value.reason == "human_takeover_active"

        # After cooldown elapses, autonomous loop recovers automatically.
        await clock.advance(61.0)
        r3 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "back online"}], mark_read=False)
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=15.0)
        j3 = await store.get_outbound_job(r3.job_id)
        assert j3 is not None and j3.status == "sent"
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_cancel_outbound_jobs_cancels_active_and_queued_jobs_without_blocking_future_enqueues() -> None:
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        assert not hasattr(humanizer, "pause_autonomy")
        await _seed_contact(store, clock, PEER_ID)
        await humanizer.start()

        r1 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "p" * 25}], mark_read=False)
        r2 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "queued"}], mark_read=False)
        await clock.advance(3.0)

        res = await humanizer.cancel_outbound_jobs(PEER_ID, "needs owner review")
        assert res.status == "cancelled"
        assert res.cancelled_jobs == 2
        assert res.closed_viewport is True

        j1 = await store.get_outbound_job(r1.job_id)
        j2 = await store.get_outbound_job(r2.job_id)
        assert j1 is not None and j1.status == "cancelled"
        assert j2 is not None and j2.status == "cancelled"
        assert client.sent_messages == []

        # Mechanical cancellation must NOT persist any pause flag blocking subsequent writes.
        r3 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "after cancel"}], mark_read=False)
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=10.0)
        j3 = await store.get_outbound_job(r3.job_id)
        assert j3 is not None and j3.status == "sent"
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_conditional_offline_teardown_fires_supersedes_and_respects_owner_activity() -> None:
    clock, client, store, adapter, humanizer = await _build_stack(owner_active_window_sec=300)
    try:
        await _seed_contact(store, clock, PEER_ID)
        await _seed_contact(store, clock, PEER_ID_2)
        await humanizer.start()

        # 1. Idle teardown fires after 15–40s (midpoint 27.5s) when owner is inactive.
        await humanizer.enqueue_send_message(PEER_ID, [{"text": "hi"}], mark_read=False)
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=10.0)
        done_t = client.sent_messages[0]["mono"]
        assert [s[0] for s in client.status_calls] == [False]

        # Still online before teardown delay.
        await clock.advance(10.0)
        assert len(client.status_calls) == 1

        # Enqueue another job on PEER_ID_2 -> cancels pending teardown!
        await humanizer.enqueue_send_message(PEER_ID_2, [{"text": "second chat"}], mark_read=False)
        await clock.advance_until(lambda: len(client.sent_messages) == 2, max_time=10.0)
        assert all(offline is False for offline, _ in client.status_calls)

        # Now let idle teardown fire cleanly.
        done_t2 = client.sent_messages[1]["mono"]
        await clock.advance(OFFLINE_TEARDOWN_MAX_SEC + 1.0)
        offline_calls = [t for offline, t in client.status_calls if offline is True]
        assert len(offline_calls) == 1
        assert OFFLINE_TEARDOWN_MIN_SEC <= (offline_calls[0] - done_t2) <= OFFLINE_TEARDOWN_MAX_SEC
        assert offline_calls[0] > done_t

        # 2. If owner becomes active before teardown fires, offline=True MUST be suppressed.
        await humanizer.enqueue_send_message(PEER_ID, [{"text": "third"}], mark_read=False)
        await clock.advance_until(lambda: len(client.sent_messages) == 3, max_time=10.0)
        adapter.ephemeral.record_human_activity(PEER_ID_2, wall_ts=int(clock.wall_time()))
        await clock.advance(OFFLINE_TEARDOWN_MAX_SEC + 5.0)
        # Still only 1 offline=True call from before!
        assert len([t for offline, t in client.status_calls if offline is True]) == 1
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_flood_wait_retry_exhaustion_and_custom_handler_spi() -> None:
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID)
        await humanizer.start()

        # 1. Transient FloodWaitError retries and succeeds.
        client.send_message_errors = [_make_flood_wait(5)]
        r_ok = await humanizer.enqueue_send_message(PEER_ID, [{"text": "retry ok"}], mark_read=False)
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=30.0)
        j_ok = await store.get_outbound_job(r_ok.job_id)
        assert j_ok is not None and j_ok.status == "sent"

        # 2. Three consecutive FloodWaitErrors exhaust retries and mark job failed cleanly.
        client.send_message_errors = [_make_flood_wait(2), _make_flood_wait(2), _make_flood_wait(2)]
        r_fail = await humanizer.enqueue_send_message(PEER_ID, [{"text": "too many floods"}], mark_read=False)
        await clock.advance(40.0)
        j_fail = await store.get_outbound_job(r_fail.job_id)
        assert j_fail is not None
        assert j_fail.status == "failed"
        assert j_fail.error is not None and "FloodWaitError retries exhausted" in j_fail.error

        # 3. Worker remains healthy and supports modular custom handler registration (SPI for M4.2/M4.3).
        handled_payloads: list[dict[str, Any] | None] = []

        async def _custom_handler(ctx: JobContext) -> Any:
            handled_payloads.append(ctx.job.payload)
            return "completed"

        humanizer.register_handler("mark_as_read", _custom_handler)
        r_custom = await humanizer.enqueue_job(
            PEER_ID,
            "mark_as_read",
            payload={"emoji": "👍"},
        )
        await clock.advance(1.0)
        j_custom = await store.get_outbound_job(r_custom.job_id)
        assert j_custom is not None and j_custom.status == "completed"
        assert handled_payloads == [{"emoji": "👍"}]

        # 4. Transient FloodWaitError on typing action entry also retries cleanly.
        client.typing_enter_errors = [_make_flood_wait(2)]
        r_typing_retry = await humanizer.enqueue_send_message(PEER_ID, [{"text": "after typing wait"}], mark_read=False)
        await clock.advance_until(lambda: len(client.sent_messages) == 2, max_time=20.0)
        j_typing_retry = await store.get_outbound_job(r_typing_retry.job_id)
        assert j_typing_retry is not None and j_typing_retry.status == "sent"
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_surviving_peer_message_rearms_typing_yield_on_next_bubble() -> None:
    # Draw 0.99 for peer-abort roll (survives 0.85) and 0.10 for re-armed typing yield on bubble 2 (waits 1 tick),
    # then 0.99 on next tick to exit yield and send bubble 2.
    rng = ScriptedRandom(random_values=[0.99, 0.10, 0.99])
    clock, client, store, adapter, humanizer = await _build_stack(rng=rng, default_typing_patience=0.85)
    try:
        await _seed_contact(store, clock, PEER_ID)
        await humanizer.start()

        r = await humanizer.enqueue_send_message(PEER_ID, [{"text": "ok"}, {"text": "second"}], mark_read=False)
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=10.0)
        b1_time = client.sent_messages[0]["mono"]

        # Mid-turn peer message arrives during inter-bubble pause and survives the roll, re-arming typing yield!
        await clock.advance(0.2)
        await _emit_peer_message(adapter, clock, PEER_ID, 601, "quick follow-up")
        adapter.ephemeral.mark_typing(PEER_ID)
        await clock.advance_until(lambda: len(client.sent_messages) == 2, max_time=15.0)
        b2_time = client.sent_messages[1]["mono"]

        # Inter-bubble pause (0.8s) + 1 re-armed typing yield tick (2.25s) + bubble 2 typing (0.6s) = 3.65s.
        assert (b2_time - b1_time) >= 3.0
        job = await store.get_outbound_job(r.job_id)
        assert job is not None and job.status == "sent"
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_manual_read_receipt_takeover_and_graceful_close_cancellation() -> None:
    # 1. Manual UpdateReadHistoryInbox (non-daemon read on phone) aborts active job unconditionally.
    clock, client, store, adapter, humanizer = await _build_stack(default_typing_patience=0.0)
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(15, "ping")])
        await humanizer.start()

        r1 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "r" * 25}], mark_read=False)
        await clock.advance(3.0)
        await adapter._on_read_history_inbox(
            SimpleNamespace(peer=types.PeerUser(user_id=PEER_ID), max_id=15)
        )
        await clock.flush()

        j1 = await store.get_outbound_job(r1.job_id)
        assert j1 is not None and j1.status == "aborted_human_takeover"
        assert client.sent_messages == []
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()

    # 2. Graceful humanizer.close() cancels active + queued jobs cleanly.
    clock2, client2, store2, adapter2, humanizer2 = await _build_stack()
    try:
        await _seed_contact(store2, clock2, PEER_ID)
        await humanizer2.start()

        ra = await humanizer2.enqueue_send_message(PEER_ID, [{"text": "active" * 5}], mark_read=False)
        rb = await humanizer2.enqueue_send_message(PEER_ID, [{"text": "queued"}], mark_read=False)
        await clock2.advance(3.0)
        await humanizer2.close()

        ja = await store2.get_outbound_job(ra.job_id)
        jb = await store2.get_outbound_job(rb.job_id)
        assert ja is not None and ja.status == "cancelled"
        assert jb is not None and jb.status == "cancelled"
        assert client2.sent_messages == []
    finally:
        await adapter2.close()
        await store2.close()


async def test_humanizer_interrupts_on_on_screen_peer_edit_and_ignores_noop_or_offscreen_edits() -> None:
    clock, client, store, adapter, humanizer = await _build_stack(default_typing_patience=1.0)
    try:
        base_wall = clock.wall_time()
        await _seed_contact(
            store,
            clock,
            PEER_ID,
            unread_texts=[(10, "old"), (11, "recent")],
        )
        # Backdate msg 10 outside the default 900s edit_wake_max_age_sec window.
        await store.upsert_message(
            MessageRecord(
                chat_id=PEER_ID,
                msg_id=10,
                sender_id=PEER_ID,
                is_outgoing=False,
                origin="peer",
                text="very old",
                timestamp=int(base_wall) - 1000,
                ingested_at=int(base_wall) - 1000,
            )
        )
        await humanizer.start()

        # 1. No-op edit (identical text/media_type) and off-screen old edit do NOT interrupt active job.
        r1 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "a" * 25}], mark_read=False)
        await clock.advance(3.0)
        await _emit_peer_edit(adapter, clock, PEER_ID, 11, "recent", orig_ts=base_wall)
        await _emit_peer_edit(
            adapter,
            clock,
            PEER_ID,
            10,
            "very old edited",
            orig_ts=base_wall - 1000,
        )
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=15.0)
        j1 = await store.get_outbound_job(r1.job_id)
        assert j1 is not None and j1.status == "sent"

        # 2. On-screen content edit to msg 11 aborts active job with aborted_new_message.
        r2 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "b" * 25}], mark_read=False)
        await clock.advance(3.0)
        await _emit_peer_edit(
            adapter,
            clock,
            PEER_ID,
            11,
            "actually wait",
            orig_ts=base_wall,
        )
        await clock.flush()
        j2 = await store.get_outbound_job(r2.job_id)
        assert j2 is not None and j2.status == "aborted_new_message"
        assert len(client.sent_messages) == 1
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_in_chat_focus_lifecycle_open_chats_and_teardown() -> None:
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await _seed_contact(store, clock, PEER_ID_2, unread_texts=[(20, "hey " * 50)])
        await humanizer.start()

        # Chat 1 enters open_chats -> transitions empty -> non-empty -> online=True, in_chat=True, acks msg 10 immediately.
        r1 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "ok"}], mark_read=True)
        await clock.advance(0.5)
        assert humanizer.open_chats == {PEER_ID}
        assert humanizer._chats[PEER_ID].in_chat is True
        assert [s[0] for s in client.status_calls] == [False]
        assert [(cid, mid) for cid, mid, _ in client.read_acks] == [(PEER_ID, 10)]

        # Chat 2 waits for global viewport focus while Chat 1 holds open_chats (single-focus invariant).
        r2 = await humanizer.enqueue_send_message(PEER_ID_2, [{"text": "sure"}], mark_read=False)
        await clock.advance(0.1)
        assert humanizer.open_chats == {PEER_ID}
        assert humanizer._chats[PEER_ID_2].in_chat is False
        assert len(client.status_calls) == 1

        # Chat 1 finishes -> closes in_chat & hands focus to Chat 2 immediately without emitting offline=True.
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=10.0)
        assert humanizer._chats[PEER_ID].in_chat is False
        assert humanizer.open_chats == {PEER_ID_2}
        assert humanizer._chats[PEER_ID_2].in_chat is True
        assert [(cid, mid) for cid, mid, _ in client.read_acks] == [(PEER_ID, 10)]
        assert all(offline is False for offline, _ in client.status_calls)

        # Still NO offline teardown while Chat 2 remains in open_chats!
        await clock.advance(5.0)
        assert all(offline is False for offline, _ in client.status_calls)

        # Chat 2 finishes -> open_chats becomes empty -> offline teardown runs once after 15-40s.
        await clock.advance_until(lambda: len(client.sent_messages) == 2, max_time=20.0)
        assert humanizer.open_chats == set()
        assert humanizer._chats[PEER_ID_2].in_chat is False
        await clock.advance(OFFLINE_TEARDOWN_MAX_SEC + 1.0)
        offline_flags = [offline for offline, _ in client.status_calls]
        assert offline_flags.count(True) == 1
        assert offline_flags[-1] is True

        j1 = await store.get_outbound_job(r1.job_id)
        j2 = await store.get_outbound_job(r2.job_id)
        assert j1 is not None and j1.status == "sent"
        assert j2 is not None and j2.status == "sent"

        # Two jobs queued in the same chat keep in_chat open (and unread_chars == 0 skips reading pause).
        r3 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "queued 1"}], mark_read=False)
        r4 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "queued 2"}], mark_read=False)
        await clock.advance_until(lambda: len(client.sent_messages) == 3, max_time=10.0)
        assert humanizer._chats[PEER_ID].in_chat is True
        assert PEER_ID in humanizer.open_chats
        b3_t = client.sent_messages[2]["mono"]

        await clock.advance_until(lambda: len(client.sent_messages) == 4, max_time=10.0)
        b4_t = client.sent_messages[3]["mono"]
        # Second job has unread_chars == 0: 0.8s inter-job beat + 1.067s typing (8 chars @ 450 CPM).
        assert (b4_t - b3_t) == pytest.approx(0.8 + len("queued 2") / 7.5, abs=0.1)
        assert humanizer._chats[PEER_ID].in_chat is False
        assert humanizer.open_chats == set()
        j3 = await store.get_outbound_job(r3.job_id)
        j4 = await store.get_outbound_job(r4.job_id)
        assert j3 is not None and j3.status == "sent"
        assert j4 is not None and j4.status == "sent"
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_reactive_in_chat_read_ack_on_continuation_and_abort_and_no_idle_ack() -> None:
    # A. patience=0.0 continuation: peer message mid-turn triggers 0.1-0.3s read ack & finishes send.
    clock, client, store, adapter, humanizer = await _build_stack(default_typing_patience=0.0)
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(40, "hello")])
        await humanizer.start()

        r1 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "a" * 25}], mark_read=True)
        # Immediately in live viewport (in_chat=True); initial ack on msg 40 fired.
        await clock.advance(0.5)
        assert humanizer._chats[PEER_ID].in_chat is True
        assert [(cid, mid) for cid, mid, _ in client.read_acks] == [(PEER_ID, 40)]

        msg_t = clock.now_mono
        await _emit_peer_message(adapter, clock, PEER_ID, 50, "one more thing")
        await clock.advance(0.5)
        assert len(client.read_acks) == 2
        ack_cid, ack_mid, ack_t = client.read_acks[1]
        assert (ack_cid, ack_mid) == (PEER_ID, 50)
        assert REACTIVE_READ_ACK_MIN_SEC <= (ack_t - msg_t) <= REACTIVE_READ_ACK_MAX_SEC
        c1 = await store.get_contact(PEER_ID)
        assert c1 is not None and c1.read_inbox_max_id == 50

        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=15.0)
        j1 = await store.get_outbound_job(r1.job_id)
        assert j1 is not None and j1.status == "sent"
        assert humanizer._chats[PEER_ID].in_chat is False
        assert humanizer.open_chats == set()

        # B. No idle auto-ack after exiting in_chat (even while still in 15-40s online linger window!).
        await clock.advance(2.0)
        await _emit_peer_message(adapter, clock, PEER_ID, 55, "after exit")
        await clock.advance(1.0)
        assert len(client.read_acks) == 2
        c1_after = await store.get_contact(PEER_ID)
        assert c1_after is not None and c1_after.read_inbox_max_id == 50

        # C. aborted_new_message flushes reactive read ack BEFORE closing viewport & sends cancel typing.
        humanizer.settings = humanizer.settings.model_copy(update={"default_typing_patience": 1.0})
        r2 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "b" * 25}], mark_read=True)
        # ~2.5s reading (for "after exit") + 0.5s typing = ~3.0s -> mid-typing!
        await clock.advance(3.0)
        assert humanizer._chats[PEER_ID].in_chat is True
        assert humanizer._chats[PEER_ID].is_typing_active is True

        await _emit_peer_message(adapter, clock, PEER_ID, 60, "actually stop")
        await clock.flush()

        j2 = await store.get_outbound_job(r2.job_id)
        assert j2 is not None and j2.status == "aborted_new_message"
        assert humanizer._chats[PEER_ID].in_chat is False
        assert humanizer.open_chats == set()
        assert client.read_acks[-1][:2] == (PEER_ID, 60)
        c1_abort = await store.get_contact(PEER_ID)
        assert c1_abort is not None and c1_abort.read_inbox_max_id == 60
        assert client.typing_events[-1][0] == "cancel"

        # D. mark_read=False never emits reactive read acks mid-turn.
        ack_count_before = len(client.read_acks)
        r3 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "c" * 25}], mark_read=False)
        await clock.advance(0.5)
        await _emit_peer_message(adapter, clock, PEER_ID, 65, "unread interrupt")
        await clock.flush()
        j3 = await store.get_outbound_job(r3.job_id)
        assert j3 is not None and j3.status == "aborted_new_message"
        assert len(client.read_acks) == ack_count_before
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_no_reactive_read_ack_on_human_takeover_pause_or_shutdown() -> None:
    # A. Human takeover cancels pending 0.1-0.3s reactive ack timer and never acks.
    clock, client, store, adapter, humanizer = await _build_stack(
        human_takeover_cooldown_sec=60, default_typing_patience=0.0
    )
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await humanizer.start()

        r1 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "a" * 25}], mark_read=True)
        await clock.advance(3.0)  # in_chat=True, mid-typing; initial ack for 10 already sent.
        assert [(cid, mid) for cid, mid, _ in client.read_acks] == [(PEER_ID, 10)]

        await _emit_peer_message(adapter, clock, PEER_ID, 20, "new peer msg")
        await clock.advance(0.05)  # Before 0.2s midpoint reactive ack fires!
        await _emit_human_outgoing(adapter, clock, PEER_ID, 21, "owner took over")
        await clock.advance(1.0)

        j1 = await store.get_outbound_job(r1.job_id)
        assert j1 is not None and j1.status == "aborted_human_takeover"
        assert [(cid, mid) for cid, mid, _ in client.read_acks] == [(PEER_ID, 10)]
        assert client.typing_events[-1][0] == "cancel"
        assert humanizer.open_chats == set()
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()

    # B. cancel_outbound_jobs cancels pending reactive ack timer and never acks.
    clock2, client2, store2, adapter2, humanizer2 = await _build_stack(default_typing_patience=0.0)
    try:
        await _seed_contact(store2, clock2, PEER_ID, unread_texts=[(10, "hi")])
        await humanizer2.start()

        r2 = await humanizer2.enqueue_send_message(PEER_ID, [{"text": "b" * 25}], mark_read=True)
        await clock2.advance(3.0)
        await _emit_peer_message(adapter2, clock2, PEER_ID, 30, "new peer msg")
        await clock2.advance(0.05)
        await humanizer2.cancel_outbound_jobs(PEER_ID, "cancelled")
        await clock2.advance(1.0)

        j2 = await store2.get_outbound_job(r2.job_id)
        assert j2 is not None and j2.status == "cancelled"
        assert [(cid, mid) for cid, mid, _ in client2.read_acks] == [(PEER_ID, 10)]
        assert client2.typing_events[-1][0] == "cancel"
        assert humanizer2.open_chats == set()
    finally:
        await humanizer2.close()
        await adapter2.close()
        await store2.close()

    # C. humanizer.close() cancels pending reactive ack timer and never acks.
    clock3, client3, store3, adapter3, humanizer3 = await _build_stack(default_typing_patience=0.0)
    try:
        await _seed_contact(store3, clock3, PEER_ID, unread_texts=[(10, "hi")])
        await humanizer3.start()

        r3 = await humanizer3.enqueue_send_message(PEER_ID, [{"text": "c" * 25}], mark_read=True)
        await clock3.advance(3.0)
        await _emit_peer_message(adapter3, clock3, PEER_ID, 40, "new peer msg")
        await clock3.advance(0.05)
        await humanizer3.close()
        await clock3.advance(1.0)

        j3 = await store3.get_outbound_job(r3.job_id)
        assert j3 is not None and j3.status == "cancelled"
        assert [(cid, mid) for cid, mid, _ in client3.read_acks] == [(PEER_ID, 10)]
        assert client3.typing_events[-1][0] == "cancel"
        assert humanizer3.open_chats == set()
    finally:
        await adapter3.close()
        await store3.close()


async def test_sticky_typing_periodic_refresh_cancel_only_on_abort_and_custom_cpm() -> None:
    # A. 50 chars at 300 CPM (5 chars/s) = 10.0s typing -> emits typing at t=0, +4.0s, +8.0s; NO cancel!
    clock, client, store, adapter, humanizer = await _build_stack(
        typing_cpm_min=300.0,
        typing_cpm_max=300.0,
        default_typing_patience=1.0,
    )
    try:
        await _seed_contact(store, clock, PEER_ID)
        await humanizer.start()

        r1 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "x" * 50}], mark_read=False)
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=25.0)
        j1 = await store.get_outbound_job(r1.job_id)
        assert j1 is not None and j1.status == "sent"

        typing_1 = [ev for ev in client.typing_events]
        assert [ev[0] for ev in typing_1] == ["typing", "typing", "typing"]
        assert (typing_1[1][2] - typing_1[0][2]) == pytest.approx(TYPING_REFRESH_INTERVAL_SEC)
        assert (typing_1[2][2] - typing_1[1][2]) == pytest.approx(TYPING_REFRESH_INTERVAL_SEC)
        assert (client.sent_messages[0]["mono"] - typing_1[0][2]) == pytest.approx(10.0)

        # B. Multi-bubble normal completion emits zero SendMessageCancelAction across inter-bubble pause.
        client.typing_events.clear()
        r2 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "ok"}, {"text": "sure"}], mark_read=False)
        await clock.advance_until(lambda: len(client.sent_messages) == 3, max_time=20.0)
        j2 = await store.get_outbound_job(r2.job_id)
        assert j2 is not None and j2.status == "sent"
        assert [ev[0] for ev in client.typing_events] == ["typing", "typing"]

        # C. RPCError during SendMessageCancelAction cleanup does not mask aborted_new_message persistence.
        client.typing_events.clear()
        r3 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "y" * 25}], mark_read=False)
        await clock.advance(0.5)
        assert len(client.typing_events) == 1
        client.typing_enter_errors = [errors.RPCError(request=None, message="CANCEL_FAILED")]
        await _emit_peer_message(adapter, clock, PEER_ID, 70, "interrupt")
        await clock.flush()
        j3 = await store.get_outbound_job(r3.job_id)
        assert j3 is not None and j3.status == "aborted_new_message"

        # D. Abort during reading pause (unread_chars > 0, before typing started) emits ZERO SetTypingRequest calls.
        client.typing_events.clear()
        r4 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "z" * 25}], mark_read=False)
        await clock.advance(0.5)  # In reading pause (msg 70 is unread -> ~2.45s reading pause)
        await _emit_peer_message(adapter, clock, PEER_ID, 71, "early interrupt")
        await clock.flush()
        j4 = await store.get_outbound_job(r4.job_id)
        assert j4 is not None and j4.status == "aborted_new_message"
        assert client.typing_events == []
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_send_reaction_lifecycle_zero_typing_clear_swap_aborts_and_firewall() -> None:
    # 1. Standard set reaction + mark_read=True -> noticing delay, read ack, SendReactionRequest,
    #    ZERO typing RPCs, local SQLite reactions updated, and offline teardown.
    clock, client, store, adapter, humanizer = await _build_stack(default_typing_patience=0.85)
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await humanizer.start()

        # Validation failures
        with pytest.raises(ValueError, match="positive integer"):
            await humanizer.enqueue_send_reaction(PEER_ID, 0, "👍")
        with pytest.raises(ValueError, match="must be an integer"):
            await humanizer.enqueue_send_reaction(PEER_ID, True, "👍")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="string or None"):
            await humanizer.enqueue_send_reaction(PEER_ID, 10, 123)  # type: ignore[arg-type]

        receipt = await humanizer.enqueue_send_reaction(PEER_ID, 10, "  👍  ", mark_read=True)
        assert receipt.status == "queued"
        assert receipt.queue_position == 1

        # Wait past 2.75s noticing midpoint.
        await clock.advance(3.0)
        assert len(client.reaction_calls) == 1
        assert client.reaction_calls[0]["chat_id"] == PEER_ID
        assert client.reaction_calls[0]["msg_id"] == 10
        assert client.reaction_calls[0]["reaction"] == [types.ReactionEmoji(emoticon="👍")]
        assert client.typing_events == []
        assert [(cid, mid) for cid, mid, _ in client.read_acks] == [(PEER_ID, 10)]
        assert client.status_calls == [(False, 1000.0)]
        assert humanizer.open_chats == set()

        job1 = await store.get_outbound_job(receipt.job_id)
        assert job1 is not None and job1.status == "completed"
        assert job1.payload == {"msg_id": 10, "emoji": "👍"}

        msg10 = await store.get_message(PEER_ID, 10)
        assert msg10 is not None and msg10.reactions == [
            MessageReaction(emoji="👍", count=1, chosen=True)
        ]

        # Teardown sends offline=True after 27.5s midpoint.
        await clock.advance(28.0)
        assert client.status_calls[-1][0] is True

        # 2. Swap reaction when peer also reacted 👍 (count=2, chosen=True) -> decrements 👍 to 1, adds 🔥.
        await store.update_message_reactions(
            PEER_ID,
            10,
            [MessageReaction(emoji="👍", count=2, chosen=True)],
        )
        r_swap = await humanizer.enqueue_send_reaction(PEER_ID, 10, "🔥", mark_read=False)
        await clock.advance(3.0)
        j_swap = await store.get_outbound_job(r_swap.job_id)
        assert j_swap is not None and j_swap.status == "completed"
        msg10_swapped = await store.get_message(PEER_ID, 10)
        assert msg10_swapped is not None and msg10_swapped.reactions == [
            MessageReaction(emoji="👍", count=1, chosen=False),
            MessageReaction(emoji="🔥", count=1, chosen=True),
        ]

        # 3. Clear reaction with whitespace/None -> sends reaction=[], removes chosen 🔥 while keeping 👍.
        r_clear = await humanizer.enqueue_send_reaction(PEER_ID, 10, "   ", mark_read=False)
        await clock.advance(3.0)
        assert client.reaction_calls[-1]["reaction"] == []
        j_clear = await store.get_outbound_job(r_clear.job_id)
        assert j_clear is not None and j_clear.status == "completed"
        assert j_clear.payload == {"msg_id": 10, "emoji": None}
        msg10_cleared = await store.get_message(PEER_ID, 10)
        assert msg10_cleared is not None and msg10_cleared.reactions == [
            MessageReaction(emoji="👍", count=1, chosen=False),
        ]

        # Zero typing RPCs emitted across all reaction jobs.
        assert client.typing_events == []

        # 4. Human takeover drains queued reaction job -> aborted_human_takeover regardless of patience=0.0.
        await humanizer.enqueue_send_message(PEER_ID, [{"text": "holding queue " * 2}], mark_read=False, patience=0.0)
        r_takeover = await humanizer.enqueue_send_reaction(
            PEER_ID, 10, "❤️", mark_read=False, patience=0.0
        )
        await clock.advance(0.5)
        await _emit_human_outgoing(adapter, clock, PEER_ID, 12, "manual msg")
        await clock.flush()
        j_takeover = await store.get_outbound_job(r_takeover.job_id)
        assert j_takeover is not None and j_takeover.status == "aborted_human_takeover"
        assert len(client.reaction_calls) == 3

        # 6. Write firewall rejects when human takeover cooldown active or contact row missing.
        with pytest.raises(WritePolicyError) as exc_info:
            await humanizer.enqueue_send_reaction(PEER_ID, 10, "👍")
        assert exc_info.value.reason == "human_takeover_active"

        with pytest.raises(WritePolicyError) as exc_info2:
            await humanizer.enqueue_send_reaction(PEER_ID_2, 1, "👍")
        assert exc_info2.value.reason == "contact_not_found"

        # 7. FloodWaitError retry succeeds within cap; exhaustion fails job cleanly.
        await _seed_contact(store, clock, PEER_ID_2)
        client.reaction_errors = [errors.FloodWaitError(request=None, capture=2)]
        r_fw_ok = await humanizer.enqueue_send_reaction(PEER_ID_2, 1, "👏", mark_read=False)
        await clock.advance(7.0)
        j_fw_ok = await store.get_outbound_job(r_fw_ok.job_id)
        assert j_fw_ok is not None and j_fw_ok.status == "completed"

        client.reaction_errors = [
            errors.FloodWaitError(request=None, capture=1),
            errors.FloodWaitError(request=None, capture=1),
            errors.FloodWaitError(request=None, capture=1),
        ]
        r_fw_fail = await humanizer.enqueue_send_reaction(PEER_ID_2, 1, "👏", mark_read=False)
        await clock.advance(10.0)
        j_fw_fail = await store.get_outbound_job(r_fw_fail.job_id)
        assert j_fw_fail is not None and j_fw_fail.status == "failed"
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_snapshot_unread_excludes_soft_deleted_messages() -> None:
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        now_ts = int(clock.wall_time())
        await _seed_contact(
            store,
            clock,
            PEER_ID,
            read_inbox_max_id=0,
            unread_texts=[(10, "hello")],
        )
        # Soft-deleted unread peer message with a higher msg_id and large text must be ignored.
        await store.upsert_message(
            MessageRecord(
                chat_id=PEER_ID,
                msg_id=11,
                sender_id=PEER_ID,
                is_outgoing=False,
                origin="peer",
                text="x" * 600,
                timestamp=now_ts + 1,
                deleted_at=now_ts + 2,
                ingested_at=now_ts + 1,
            )
        )

        # Chat where all unread peer messages are soft-deleted returns (None, 0).
        await _seed_contact(store, clock, PEER_ID_2, read_inbox_max_id=0)
        await store.upsert_message(
            MessageRecord(
                chat_id=PEER_ID_2,
                msg_id=20,
                sender_id=PEER_ID_2,
                is_outgoing=False,
                origin="peer",
                text="deleted msg",
                timestamp=now_ts + 1,
                deleted_at=now_ts + 2,
                ingested_at=now_ts + 1,
            )
        )

        assert await humanizer._snapshot_unread(PEER_ID, 0) == (10, 5)
        assert await humanizer._snapshot_unread(PEER_ID_2, 0) == (None, 0)

        # End-to-end verification: Humanizer acks msg_id=10 (not deleted 11),
        # uses unread_chars=5 (not 605) for reading pause, and skips deleted acks in PEER_ID_2.
        await humanizer.start()
        j1 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "hi"}], mark_read=True)
        await clock.advance(15.0)
        expected_read_pause = compute_reading_pause(5, ScriptedRandom())
        inflated_read_pause = compute_reading_pause(605, ScriptedRandom())
        assert expected_read_pause < inflated_read_pause
        assert any(abs(delay - expected_read_pause) < 1e-6 for delay in clock.sleep_calls)
        assert not any(abs(delay - inflated_read_pause) < 1e-6 for delay in clock.sleep_calls)

        j2 = await humanizer.enqueue_send_message(PEER_ID_2, [{"text": "hey"}], mark_read=True)
        await clock.advance(15.0)

        done1 = await store.get_outbound_job(j1.job_id)
        done2 = await store.get_outbound_job(j2.job_id)
        assert done1 is not None and done1.status == "sent"
        assert done2 is not None and done2.status == "sent"
        assert [(cid, mid) for cid, mid, _ in client.read_acks] == [(PEER_ID, 10)]
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_global_single_focus_serializes_typing_and_open_chats_across_chats() -> None:
    clock, client, store, adapter, humanizer = await _build_stack()
    observed_open_counts: list[int] = []
    observed_in_chat_counts: list[int] = []

    orig_sleep = humanizer._sleep

    async def _recording_sleep(delay: float) -> Any:
        observed_open_counts.append(len(humanizer.open_chats))
        observed_in_chat_counts.append(sum(1 for st in humanizer._chats.values() if st.in_chat))
        return await orig_sleep(delay)

    humanizer._sleep = _recording_sleep
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await _seed_contact(store, clock, PEER_ID_2, unread_texts=[(20, "yo")])
        await humanizer.start()

        # Enqueue A1, B1, and A2 concurrently across two chats.
        r_a1 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "first chat msg"}], mark_read=True)
        r_b1 = await humanizer.enqueue_send_message(PEER_ID_2, [{"text": "second chat msg"}], mark_read=True)
        r_a2 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "third chat msg"}], mark_read=False)

        await clock.advance_until(lambda: len(client.sent_messages) == 3, max_time=60.0)
        assert max(observed_open_counts) == 1
        assert max(observed_in_chat_counts) == 1
        assert humanizer.open_chats == set()

        # Fair per-job handoff order: A1 -> B1 -> A2 with zero overlapping typing/send intervals.
        assert [m["chat_id"] for m in client.sent_messages] == [PEER_ID, PEER_ID_2, PEER_ID]
        m_a1, m_b1, m_a2 = client.sent_messages

        typing_by_order = client.typing_events
        assert [ev[1] for ev in typing_by_order] == [PEER_ID, PEER_ID_2, PEER_ID]
        assert typing_by_order[0][2] < m_a1["mono"] < typing_by_order[1][2]
        assert typing_by_order[1][2] < m_b1["mono"] <= typing_by_order[2][2]

        # Switching from Chat A to Chat B keeps the account online (no offline=True flicker between chats),
        # with zero noticing delay and unread_chars == 0 skipping reading pause (ADR 0005 §2).
        assert typing_by_order[1][2] >= m_a1["mono"]
        assert all(offline is False for offline, _ in client.status_calls)

        # After all chats finish, conditional offline teardown fires once after 15-40s.
        await clock.advance(OFFLINE_TEARDOWN_MAX_SEC + 1.0)
        offline_calls = [t for offline, t in client.status_calls if offline is True]
        assert len(offline_calls) == 1
        assert OFFLINE_TEARDOWN_MIN_SEC <= (offline_calls[0] - m_a2["mono"]) <= OFFLINE_TEARDOWN_MAX_SEC

        for job_id in (r_a1.job_id, r_b1.job_id, r_a2.job_id):
            rec = await store.get_outbound_job(job_id)
            assert rec is not None and rec.status == "sent"
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_waiting_chat_aborts_immediately_on_takeover_pause_shutdown_or_policy_change() -> None:
    # 1. Human takeover on waiting Chat B aborts Chat B immediately while Chat A continues uninterrupted.
    clock, client, store, adapter, humanizer = await _build_stack(human_takeover_cooldown_sec=60)
    try:
        await _seed_contact(store, clock, PEER_ID)
        await _seed_contact(store, clock, PEER_ID_2)
        await humanizer.start()

        r_a = await humanizer.enqueue_send_message(PEER_ID, [{"text": "a" * 30}], mark_read=False)
        await clock.advance(0.5)
        r_b1 = await humanizer.enqueue_send_message(PEER_ID_2, [{"text": "waiting 1"}], mark_read=False)
        r_b2 = await humanizer.enqueue_send_message(PEER_ID_2, [{"text": "waiting 2"}], mark_read=False)
        await clock.flush()

        # Chat A holds focus; Chat B is queued/waiting for the focus lock.
        assert humanizer.open_chats == {PEER_ID}
        b1_before = await store.get_outbound_job(r_b1.job_id)
        assert b1_before is not None and b1_before.status == "queued"

        t_before_takeover = clock.now_mono
        await _emit_human_outgoing(adapter, clock, PEER_ID_2, 401, "owner took over chat B")
        await clock.flush()

        # Chat B aborted immediately without waiting for Chat A to finish!
        assert clock.now_mono == t_before_takeover
        j_b1 = await store.get_outbound_job(r_b1.job_id)
        j_b2 = await store.get_outbound_job(r_b2.job_id)
        assert j_b1 is not None and j_b1.status == "aborted_human_takeover"
        assert j_b2 is not None and j_b2.status == "aborted_human_takeover"
        assert humanizer.open_chats == {PEER_ID}

        # Chat A finishes normally.
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=20.0)
        j_a = await store.get_outbound_job(r_a.job_id)
        assert j_a is not None and j_a.status == "sent"
        assert client.sent_messages[0]["chat_id"] == PEER_ID
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()

    # 2. cancel_outbound_jobs on waiting Chat B aborts Chat B immediately while Chat A finishes normally.
    clock2, client2, store2, adapter2, humanizer2 = await _build_stack()
    try:
        await _seed_contact(store2, clock2, PEER_ID)
        await _seed_contact(store2, clock2, PEER_ID_2)
        await humanizer2.start()

        r_a2 = await humanizer2.enqueue_send_message(PEER_ID, [{"text": "a" * 30}], mark_read=False)
        await clock2.advance(0.5)
        r_b_pause = await humanizer2.enqueue_send_message(PEER_ID_2, [{"text": "cancelled while waiting"}], mark_read=False)
        await clock2.flush()

        cancel_res = await humanizer2.cancel_outbound_jobs(PEER_ID_2, "manual hold")
        assert cancel_res.cancelled_jobs == 1
        j_b_pause = await store2.get_outbound_job(r_b_pause.job_id)
        assert j_b_pause is not None and j_b_pause.status == "cancelled"

        await clock2.advance_until(lambda: len(client2.sent_messages) == 1, max_time=20.0)
        j_a2 = await store2.get_outbound_job(r_a2.job_id)
        assert j_a2 is not None and j_a2.status == "sent"
    finally:
        await humanizer2.close()
        await adapter2.close()
        await store2.close()

    # 3. Post-lock check_write_policy fails closed if READ_ONLY_MODE enabled while Chat B waited behind Chat A.
    clock3, client3, store3, adapter3, humanizer3 = await _build_stack()
    try:
        await _seed_contact(store3, clock3, PEER_ID)
        await _seed_contact(store3, clock3, PEER_ID_2, unread_texts=[(25, "unread in B")])
        await humanizer3.start()

        r_a3 = await humanizer3.enqueue_send_message(PEER_ID, [{"text": "ok"}], mark_read=False)
        await clock3.advance(0.5)
        r_b_disabled = await humanizer3.enqueue_send_message(PEER_ID_2, [{"text": "should not send"}], mark_read=True)
        await clock3.flush()

        # Enable READ_ONLY_MODE while Chat B is waiting for focus behind Chat A.
        humanizer3.settings = humanizer3.settings.model_copy(update={"read_only_mode": True})

        await clock3.advance_until(lambda: len(client3.sent_messages) == 1, max_time=15.0)
        await clock3.advance(5.0)

        j_a3 = await store3.get_outbound_job(r_a3.job_id)
        j_b3 = await store3.get_outbound_job(r_b_disabled.job_id)
        assert j_a3 is not None and j_a3.status == "sent"
        assert j_b3 is not None and j_b3.status == "cancelled"
        assert j_b3.error is not None and "READ_ONLY_MODE" in j_b3.error
        # Chat B never entered in_chat, emitted typing, sent messages, or acked reads.
        assert client3.read_acks == []
        assert [ev[1] for ev in client3.typing_events] == [PEER_ID]
        assert len(client3.sent_messages) == 1

        # Account still tears down offline cleanly once Chat A + cancelled Chat B finish.
        await clock3.advance(OFFLINE_TEARDOWN_MAX_SEC + 1.0)
        assert [offline for offline, _ in client3.status_calls] == [False, True]
    finally:
        await humanizer3.close()
        await adapter3.close()
        await store3.close()

    # 4. Humanizer.close() cancels both active Chat A and waiting Chat B without deadlocking.
    clock4, client4, store4, adapter4, humanizer4 = await _build_stack()
    try:
        await _seed_contact(store4, clock4, PEER_ID)
        await _seed_contact(store4, clock4, PEER_ID_2)
        await humanizer4.start()

        r_a4 = await humanizer4.enqueue_send_message(PEER_ID, [{"text": "a" * 30}], mark_read=False)
        await clock4.advance(0.5)
        r_b4 = await humanizer4.enqueue_send_message(PEER_ID_2, [{"text": "b" * 30}], mark_read=False)
        await clock4.flush()

        await humanizer4.close()
        j_a4 = await store4.get_outbound_job(r_a4.job_id)
        j_b4 = await store4.get_outbound_job(r_b4.job_id)
        assert j_a4 is not None and j_a4.status == "cancelled"
        assert j_b4 is not None and j_b4.status == "cancelled"
        assert client4.sent_messages == []
    finally:
        await adapter4.close()
        await store4.close()


async def test_daemon_chat_focus_state_transitions_and_abort_guards() -> None:
    peer_id_3 = 100303
    clock, client, store, adapter, humanizer = await _build_stack(
        rng=ScriptedRandom(uniform_midpoint=True),
    )
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await _seed_contact(store, clock, PEER_ID_2, unread_texts=[(20, "yo")])
        await _seed_contact(store, clock, peer_id_3, unread_texts=[(30, "hey")])
        await humanizer.start()

        # 1. Default (False, None) without allocating internal chat state.
        assert humanizer.get_daemon_chat_focus(PEER_ID) == (False, None)
        assert PEER_ID not in humanizer._chats

        # 2. send_message: enters in_chat immediately (no noticing delay; ADR 0005 §2), then (False, exit_ts) on exit.
        r_send = await humanizer.enqueue_send_message(PEER_ID, [{"text": "hello there"}], mark_read=True)
        await clock.advance(0.5)  # inside reading pause -> in_chat is already True
        assert humanizer.get_daemon_chat_focus(PEER_ID) == (True, None)

        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=20.0)
        send_exit_ts = int(clock.wall_time())
        j_send = await store.get_outbound_job(r_send.job_id)
        assert j_send is not None and j_send.status == "sent"
        assert humanizer.get_daemon_chat_focus(PEER_ID) == (False, send_exit_ts)

        # 3. send_reaction updates last_daemon_in_chat_at on exit (retaining prior exit ts while in_chat).
        await clock.advance(5.0)
        r_react = await humanizer.enqueue_send_reaction(PEER_ID, 10, "👍", mark_read=False)
        await clock.advance_until(lambda: len(client.reaction_calls) == 1, max_time=10.0)
        react_exit_ts = int(clock.wall_time())
        assert react_exit_ts > send_exit_ts
        j_react = await store.get_outbound_job(r_react.job_id)
        assert j_react is not None and j_react.status == "completed"
        assert humanizer.get_daemon_chat_focus(PEER_ID) == (False, react_exit_ts)

        # 4. mark_as_read updates last_daemon_in_chat_at on exit.
        await clock.advance(5.0)
        await _emit_peer_message(adapter, clock, PEER_ID, 11, "another one")
        r_read = await humanizer.enqueue_mark_as_read(PEER_ID, 11)
        await clock.advance_until(
            lambda: any(cid == PEER_ID and mid == 11 for cid, mid, _ in client.read_acks),
            max_time=10.0,
        )
        read_exit_ts = int(clock.wall_time())
        assert read_exit_ts > react_exit_ts
        j_read = await store.get_outbound_job(r_read.job_id)
        assert j_read is not None and j_read.status == "completed"
        assert humanizer.get_daemon_chat_focus(PEER_ID) == (False, read_exit_ts)

        # 5. Job cancelled while waiting on another chat's global focus lock must NOT stamp last_daemon_in_chat_at.
        r_hold = await humanizer.enqueue_send_message(PEER_ID, [{"text": "holding focus"}], mark_read=False)
        await clock.advance(0.5)
        r_wait = await humanizer.enqueue_send_message(peer_id_3, [{"text": "waiting for focus"}], mark_read=False)
        await clock.flush()
        await humanizer.cancel_outbound_jobs(peer_id_3, "cancel while queued")
        j_wait = await store.get_outbound_job(r_wait.job_id)
        assert j_wait is not None and j_wait.status == "cancelled"
        assert humanizer.get_daemon_chat_focus(peer_id_3) == (False, None)

        # Let PEER_ID finish holding focus.
        await clock.advance_until(lambda: len(client.sent_messages) == 2, max_time=20.0)
        j_hold = await store.get_outbound_job(r_hold.job_id)
        assert j_hold is not None and j_hold.status == "sent"

        # 6. Back-to-back queued jobs: Job 1 keeps in_chat=True for queued Job 2, then Job 2 fails
        # check_write_policy before entering ctx.in_chat() -> _execute_job finally still stamps last_in_chat_at.
        await clock.advance(5.0)
        r_b1 = await humanizer.enqueue_send_message(PEER_ID_2, [{"text": "first"}], mark_read=False)
        r_b2 = await humanizer.enqueue_send_message(PEER_ID_2, [{"text": "second"}], mark_read=False)
        await clock.advance(0.5)  # Job 1 is already in_chat=True
        assert humanizer.get_daemon_chat_focus(PEER_ID_2) == (True, None)
        # Enable READ_ONLY_MODE while Job 1 is finishing so Job 2 fails policy after Job 1 leaves in_chat=True.
        humanizer.settings = humanizer.settings.model_copy(update={"read_only_mode": True})
        await clock.advance_until(
            lambda: (
                len(client.sent_messages) == 3
                and humanizer._chats[PEER_ID_2].active_job is None
                and not humanizer._chats[PEER_ID_2].queue
                and not humanizer._chats[PEER_ID_2].in_chat
            ),
            max_time=20.0,
        )
        await clock.flush()
        b2_exit_ts = int(clock.wall_time())
        j_b1 = await store.get_outbound_job(r_b1.job_id)
        j_b2 = await store.get_outbound_job(r_b2.job_id)
        assert j_b1 is not None and j_b1.status == "sent"
        assert j_b2 is not None and j_b2.status == "cancelled"
        assert humanizer.get_daemon_chat_focus(PEER_ID_2) == (False, b2_exit_ts)
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_early_read_hold_skips_reading_pause_and_supports_reactive_ack() -> None:
    """ADR 0005 §2: mark_as_read(hold_in_chat_sec>0) holds live viewport open and send_message skips reading pause."""
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "x" * 200)])
        await humanizer.start()

        # 1. early_read_before_llm: mark_as_read with hold_in_chat_sec=30.0 opens in_chat & acks immediately.
        r_read = await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=30.0, offline_delay_sec=4.0
        )
        await clock.advance(0.1)
        j_read = await store.get_outbound_job(r_read.job_id)
        assert j_read is not None and j_read.status == "completed"
        assert humanizer.get_daemon_chat_focus(PEER_ID) == (True, None)
        assert PEER_ID in humanizer.open_chats
        assert [(cid, mid) for cid, mid, _ in client.read_acks] == [(PEER_ID, 10)]

        # 2. Peer follow-up arriving during LLM inference gets instant 0.1-0.3s reactive read ack!
        msg_t = clock.now_mono
        await _emit_peer_message(adapter, clock, PEER_ID, 11, "and one more detail")
        await clock.advance(0.5)
        assert len(client.read_acks) == 2
        assert client.read_acks[1][:2] == (PEER_ID, 11)
        assert REACTIVE_READ_ACK_MIN_SEC <= (client.read_acks[1][2] - msg_t) <= REACTIVE_READ_ACK_MAX_SEC

        # 3. send_message arrives with unread_chars == 0 -> skips reading pause and starts typing immediately!
        send_enqueued_t = clock.now_mono
        r_send = await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "ок"}], mark_read=True, hold_in_chat_sec=10.0, offline_delay_sec=3.0
        )
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=5.0)
        j_send = await store.get_outbound_job(r_send.job_id)
        assert j_send is not None and j_send.status == "sent"
        # Typing started at send_enqueued_t (zero noticing, zero reading pause) and finished in 0.6s!
        assert client.typing_events[0][2] == pytest.approx(send_enqueued_t, abs=0.05)
        assert (client.sent_messages[0]["mono"] - send_enqueued_t) == pytest.approx(0.6, abs=0.1)

        # 4. Post-send viewport stays held for 10.0s, then closes and goes offline after 3.0s.
        assert humanizer.get_daemon_chat_focus(PEER_ID) == (True, None)
        await clock.advance(9.5)
        assert humanizer.get_daemon_chat_focus(PEER_ID) == (True, None)
        await clock.advance(1.0)
        in_chat, last_at = humanizer.get_daemon_chat_focus(PEER_ID)
        assert in_chat is False and last_at is not None
        assert humanizer.open_chats == set()
        assert all(offline is False for offline, _ in client.status_calls)

        await clock.advance(3.5)
        offline_calls = [t for offline, t in client.status_calls if offline is True]
        assert len(offline_calls) == 1
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_viewport_hold_extends_while_peer_typing_and_respects_safety_cap() -> None:
    """ADR 0005 §2: post-job viewport hold pauses while peer types, bounded by MAX_HOLD_IN_CHAT_SEC."""
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID)
        await humanizer.start()

        # 1. Pass hold_in_chat_sec above MAX_HOLD_IN_CHAT_SEC -> clamped to 300.0s.
        await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "clamped"}], mark_read=False, hold_in_chat_sec=999.0, offline_delay_sec=2.0
        )
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=5.0)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True
        await clock.advance(MAX_HOLD_IN_CHAT_SEC - 1.0)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True
        await clock.advance(2.0)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is False
        await clock.advance(2.5)
        assert len([t for offline, t in client.status_calls if offline is True]) == 1

        # 2. Peer typing extends a shorter hold past hold_in_chat_sec, bounded by MAX_HOLD_IN_CHAT_SEC.
        client.status_calls.clear()
        await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "hey"}], mark_read=False, hold_in_chat_sec=10.0, offline_delay_sec=2.0
        )
        await clock.advance_until(lambda: len(client.sent_messages) == 2, max_time=5.0)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True

        # At t+8s peer starts typing -> hold must stay open past 10.0s!
        await clock.advance(8.0)
        adapter.ephemeral.mark_typing(PEER_ID)
        await clock.advance(4.0)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True

        # Keep refreshing typing past MAX_HOLD_IN_CHAT_SEC -> safety cap forces close!
        elapsed_extra = 0.0
        while elapsed_extra < MAX_HOLD_IN_CHAT_SEC:
            adapter.ephemeral.mark_typing(PEER_ID)
            await clock.advance(HOLD_TYPING_POLL_SEC)
            elapsed_extra += HOLD_TYPING_POLL_SEC
            if not humanizer.get_daemon_chat_focus(PEER_ID)[0]:
                break

        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is False
        assert humanizer.open_chats == set()
        await clock.advance(2.5)
        assert any(offline is True for offline, _ in client.status_calls)
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_viewport_hold_preempted_by_other_chat_takeover_and_pause() -> None:
    """ADR 0005 §2: idle viewport hold yields immediately to other chats, human_takeover, and pause_autonomy."""
    clock, client, store, adapter, humanizer = await _build_stack(human_takeover_cooldown_sec=60)
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await _seed_contact(store, clock, PEER_ID_2)
        await humanizer.start()

        # 1. Chat A holds viewport for 60s; Chat B enqueues -> Chat A closes immediately (len(open_chats) <= 1).
        await humanizer.enqueue_mark_as_read(PEER_ID, 10, hold_in_chat_sec=60.0)
        await clock.advance(0.1)
        assert humanizer.open_chats == {PEER_ID}

        await humanizer.enqueue_send_message(PEER_ID_2, [{"text": "urgent"}], mark_read=False, hold_in_chat_sec=30.0)
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=5.0)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is False
        assert humanizer.get_daemon_chat_focus(PEER_ID_2)[0] is True
        assert humanizer.open_chats == {PEER_ID_2}

        # 2. human_takeover on Chat B immediately closes its idle viewport hold.
        await _emit_human_outgoing(adapter, clock, PEER_ID_2, 50, "got it")
        await clock.flush()
        assert humanizer.get_daemon_chat_focus(PEER_ID_2)[0] is False
        assert humanizer.open_chats == set()

        # 3. cancel_outbound_jobs on Chat A immediately closes an idle viewport hold.
        await humanizer.enqueue_send_message(PEER_ID, [{"text": "ok"}], mark_read=True, hold_in_chat_sec=60.0)
        await clock.advance_until(lambda: len(client.sent_messages) == 2, max_time=5.0)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True
        await humanizer.cancel_outbound_jobs(PEER_ID, "escalated")
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is False
        assert humanizer.open_chats == set()
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_leave_chat_immediate_delayed_and_noop() -> None:
    """ADR 0005 §2: leave_chat trims/closes active viewport holds and is a safe no-op when closed."""
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await humanizer.start()

        # 1. Safe no-op when chat is not held open.
        noop_resp = await humanizer.leave_chat(PEER_ID)
        assert noop_resp.status == "closed"
        assert noop_resp.chat_id == PEER_ID
        assert noop_resp.in_chat is False

        # 2. Immediate leave_chat(after_sec=0.0, offline_delay_sec=2.0) closes hold and schedules offline teardown.
        await humanizer.enqueue_mark_as_read(PEER_ID, 10, hold_in_chat_sec=60.0)
        await clock.advance(0.1)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True

        closed_resp = await humanizer.leave_chat(PEER_ID, after_sec=0.0, offline_delay_sec=2.0)
        assert closed_resp.status == "closed"
        assert closed_resp.in_chat is False
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is False
        assert humanizer.open_chats == set()
        await clock.advance(2.5)
        assert any(offline is True for offline, _ in client.status_calls)

        # 3. Delayed leave_chat(after_sec=4.0, offline_delay_sec=1.0) reschedules active hold.
        client.status_calls.clear()
        await humanizer.enqueue_send_message(PEER_ID, [{"text": "bye"}], mark_read=False, hold_in_chat_sec=60.0)
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=5.0)
        sched_resp = await humanizer.leave_chat(PEER_ID, after_sec=4.0, offline_delay_sec=1.0)
        assert sched_resp.status == "scheduled"
        assert sched_resp.in_chat is True
        await clock.advance(3.5)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True
        await clock.advance(1.0)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is False
        await clock.advance(1.5)
        assert any(offline is True for offline, _ in client.status_calls)

        # 4. Calling leave_chat(after_sec=0.0, offline_delay_sec=2.0) while mark_as_read is active
        #    must preserve offline_delay_sec=2.0 after the active job finishes and closes in_chat!
        client.status_calls.clear()
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(20, "new")], read_inbox_max_id=10)
        read_entered = asyncio.Event()
        read_release = asyncio.Event()

        async def _hold_ack(_cid: int, _max_id: int) -> None:
            read_entered.set()
            await read_release.wait()

        client.echo_read_ack_callback = _hold_ack
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 20, hold_in_chat_sec=60.0, offline_delay_sec=30.0
        )
        await clock.advance_until(read_entered.is_set, max_time=2.0)
        active_leave = await humanizer.leave_chat(PEER_ID, after_sec=0.0, offline_delay_sec=2.0)
        assert active_leave.status == "scheduled"
        assert active_leave.in_chat is True
        done_t = clock.now_mono
        read_release.set()
        client.echo_read_ack_callback = None
        await clock.flush()
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is False
        assert humanizer.open_chats == set()
        await clock.advance(2.5)
        offline_calls = [t for offline, t in client.status_calls if offline is True]
        assert len(offline_calls) == 1
        assert (offline_calls[0] - done_t) == pytest.approx(2.0, abs=0.1)
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_mark_as_read_start_typing_and_leave_chat_cancels_cleanly() -> None:
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await humanizer.start()

        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=30.0, start_typing=True
        )
        await clock.advance(0.2)
        # Reaction beat (0.5s) has not fired typing yet.
        assert client.typing_events == []

        await clock.advance(0.4)
        # Pre-send typing started after the 0.5s beat.
        assert len(client.typing_events) == 1
        assert client.typing_events[0][0] == "typing"

        # Trimming via leave_chat (e.g., noop turn) emits best-effort cancel action.
        await humanizer.leave_chat(PEER_ID, after_sec=0.0, offline_delay_sec=2.0)
        assert any(kind == "cancel" for kind, _, _ in client.typing_events)
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_send_message_typing_credit_overlaps_bubble0_without_cancel_flicker() -> None:
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hey")])
        await humanizer.start()

        # 1. Start in-chat early read + pre-send typing.
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=30.0, start_typing=True
        )
        await clock.advance(1.0)
        assert [kind for kind, _, _ in client.typing_events] == ["typing"]

        # 2. Enqueue send_message with 40-char bubble (~5s raw typing) and 5.0s credit -> hits 0.3s floor!
        send_started = clock.now_mono
        receipt = await humanizer.enqueue_send_message(
            PEER_ID,
            [{"text": "x" * 40}, {"text": "second bubble here!"}],
            mark_read=False,
            hold_in_chat_sec=10.0,
            typing_credit_sec=5.0,
        )
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=2.0)
        first_elapsed = client.sent_messages[0]["mono"] - send_started
        assert first_elapsed == pytest.approx(0.3, abs=0.15)
        # Seamless handoff: zero SendMessageCancelAction flicker between mark_as_read and send_message.
        assert all(kind != "cancel" for kind, _, _ in client.typing_events)

        # 3. Bubble 2 is NOT credited and takes full motor typing time (> 1.5s after bubble 1).
        await clock.advance_until(lambda: len(client.sent_messages) == 2, max_time=10.0)
        second_gap = client.sent_messages[1]["mono"] - client.sent_messages[0]["mono"]
        assert second_gap > 1.5

        job = await store.get_outbound_job(receipt.job_id)
        assert job is not None and job.status == "sent"
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_adr0006_humanizer_static_fuses_and_read_only_mode() -> None:
    clock = FakeClock()
    settings = Settings(
        _env_file=None,
        owner_user_id=OWNER_ID,
        db_path=":memory:",
        denylisted_chat_ids=[501],
        allowed_chat_ids=[PEER_ID, 501],
        read_only_mode=True,
    )
    store = SqliteStore.from_settings(settings)
    await store.connect()
    client = FakeTelethonClient(clock=clock)
    adapter = TelegramAdapter(
        settings,
        store,
        client=client,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        wall_time_fn=clock.wall_time,
    )
    await adapter.connect()
    humanizer = Humanizer(
        settings,
        store,
        adapter,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        wall_time_fn=clock.wall_time,
        rng=ScriptedRandom(),
    )
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await humanizer.start()

        # Denylist takes precedence over allowed_chat_ids.
        with pytest.raises(WritePolicyError) as exc_deny:
            await humanizer.check_write_policy(501)
        assert exc_deny.value.reason == "denylisted_chat"

        # Excluded chat fails closed with chat_not_allowed.
        with pytest.raises(WritePolicyError) as exc_not_allowed:
            await humanizer.check_write_policy(PEER_ID_2)
        assert exc_not_allowed.value.reason == "chat_not_allowed"

        # READ_ONLY_MODE fails closed on visible allowed chat.
        with pytest.raises(WritePolicyError) as exc_ro:
            await humanizer.check_write_policy(PEER_ID)
        assert exc_ro.value.reason == "read_only_mode"
        with pytest.raises(WritePolicyError) as exc_send_ro:
            await humanizer.enqueue_send_message(PEER_ID, [{"text": "blocked"}])
        assert exc_send_ro.value.reason == "read_only_mode"

        # cancel_outbound_jobs works even in READ_ONLY_MODE, and rejects hidden chats.
        res_empty = await humanizer.cancel_outbound_jobs(PEER_ID, reason="noop")
        assert res_empty.status == "cancelled"
        assert res_empty.cancelled_jobs == 0
        assert res_empty.closed_viewport is False
        with pytest.raises(WritePolicyError) as exc_cancel_deny:
            await humanizer.cancel_outbound_jobs(501)
        assert exc_cancel_deny.value.reason == "denylisted_chat"
        with pytest.raises(WritePolicyError) as exc_cancel_na:
            await humanizer.cancel_outbound_jobs(PEER_ID_2)
        assert exc_cancel_na.value.reason == "chat_not_allowed"
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_adr0006_humanizer_cancel_outbound_jobs_drains_aborts_and_closes_viewport() -> None:
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi there")])
        await humanizer.start()

        # 1. Active + queued jobs are aborted/drained, returning accurate count without mutating contact mirror.
        j1 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "first message that takes a moment"}])
        j2 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "second queued message"}])
        await clock.advance(0.2)
        assert PEER_ID in humanizer.open_chats

        cancel_res = await humanizer.cancel_outbound_jobs(PEER_ID, reason="escalated")
        assert cancel_res.status == "cancelled"
        assert cancel_res.chat_id == PEER_ID
        assert cancel_res.cancelled_jobs == 2
        assert cancel_res.closed_viewport is True
        assert PEER_ID not in humanizer.open_chats

        job1 = await store.get_outbound_job(j1.job_id)
        job2 = await store.get_outbound_job(j2.job_id)
        assert job1 is not None and job1.status == "cancelled"
        assert job2 is not None and job2.status == "cancelled"

        contact = await store.get_contact(PEER_ID)
        assert contact is not None

        # 2. Idle held viewport with start_typing=True is preempted cleanly (closed_viewport=True, typing cancel sent).
        client.typing_events.clear()
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=30.0, start_typing=True
        )
        await clock.advance(1.0)
        assert PEER_ID in humanizer.open_chats
        assert [kind for kind, _, _ in client.typing_events] == ["typing"]

        cancel_hold = await humanizer.cancel_outbound_jobs(PEER_ID, reason="pause")
        assert cancel_hold.cancelled_jobs == 0
        assert cancel_hold.closed_viewport is True
        assert PEER_ID not in humanizer.open_chats
        assert any(kind == "cancel" for kind, _, _ in client.typing_events)
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_mark_as_read_typing_delay_sec_default_custom_and_immediate() -> None:
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await humanizer.start()

        # 1. Omitted typing_delay_sec defaults to 0.5s beat when start_typing=True.
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=10.0, start_typing=True
        )
        await clock.advance(0.4)
        assert client.typing_events == []
        await clock.advance(0.2)
        assert [kind for kind, _, _ in client.typing_events] == ["typing"]
        await humanizer.leave_chat(PEER_ID, after_sec=0.0, offline_delay_sec=1.0)

        # 2. Custom typing_delay_sec > 0.5s waits the full delay before typing.
        client.typing_events.clear()
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=10.0, start_typing=True, typing_delay_sec=2.2
        )
        await clock.advance(1.8)
        assert client.typing_events == []
        await clock.advance(0.5)
        assert [kind for kind, _, _ in client.typing_events] == ["typing"]
        await humanizer.leave_chat(PEER_ID, after_sec=0.0, offline_delay_sec=1.0)

        # 3. typing_delay_sec=0.0 starts typing immediately without waiting.
        client.typing_events.clear()
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=10.0, start_typing=True, typing_delay_sec=0.0
        )
        await clock.flush()
        assert [kind for kind, _, _ in client.typing_events] == ["typing"]
        await humanizer.leave_chat(PEER_ID, after_sec=0.0, offline_delay_sec=1.0)

        # 4. start_typing=False ignores typing_delay_sec (including 0.0) and emits zero typing events.
        client.typing_events.clear()
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=5.0, start_typing=False, typing_delay_sec=0.0
        )
        await clock.advance(1.0)
        assert client.typing_events == []
        await humanizer.leave_chat(PEER_ID, after_sec=0.0, offline_delay_sec=1.0)
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


@pytest.mark.parametrize(
    "bad_delay",
    [-0.1, -5.0, True, False, float("nan"), float("inf"), float("-inf")],
)
async def test_mark_as_read_typing_delay_sec_validation_errors(bad_delay: Any) -> None:
    clock, _client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await humanizer.start()
        with pytest.raises(ValueError, match="typing_delay_sec"):
            await humanizer.enqueue_mark_as_read(
                PEER_ID,
                10,
                hold_in_chat_sec=10.0,
                start_typing=True,
                typing_delay_sec=bad_delay,
            )
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_mark_as_read_early_send_message_cancels_pending_typing_delay_without_flicker() -> None:
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hey")])
        await humanizer.start()

        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=30.0, start_typing=True, typing_delay_sec=2.5
        )
        await clock.advance(0.6)
        # Still inside the 2.5s typing_delay_sec window: no typing event yet.
        assert client.typing_events == []

        # Early send_message arrives before 2.5s elapses.
        receipt = await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "on it"}], mark_read=False, hold_in_chat_sec=1.0
        )
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=5.0)
        job = await store.get_outbound_job(receipt.job_id)
        assert job is not None and job.status == "sent"
        # Typing came solely from send_message, with zero SendMessageCancelAction flicker.
        assert [kind for kind, _, _ in client.typing_events] == ["typing"]

        # Advance past original 2.5s typing_delay_sec and hold expiry: no late typing emitted.
        await clock.advance(5.0)
        assert [kind for kind, _, _ in client.typing_events] == ["typing"]
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_mark_as_read_viewport_close_paths_cancel_pending_typing_delay() -> None:
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await _seed_contact(store, clock, PEER_ID_2, unread_texts=[(20, "yo")])
        await humanizer.start()

        # 1. leave_chat during pending typing_delay_sec prevents late typing and avoids cancel flicker.
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=30.0, start_typing=True, typing_delay_sec=2.0
        )
        await clock.advance(0.5)
        assert client.typing_events == []
        await humanizer.leave_chat(PEER_ID, after_sec=0.0, offline_delay_sec=1.0)
        await clock.advance(3.0)
        assert client.typing_events == []

        # 2. cancel_outbound_jobs during pending typing_delay_sec prevents late typing.
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=30.0, start_typing=True, typing_delay_sec=2.0
        )
        await clock.advance(0.5)
        cancel_res = await humanizer.cancel_outbound_jobs(PEER_ID, reason="pause")
        assert cancel_res.closed_viewport is True
        await clock.advance(3.0)
        assert client.typing_events == []

        # 3. human_takeover during pending typing_delay_sec prevents late typing.
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=30.0, start_typing=True, typing_delay_sec=2.0
        )
        await clock.advance(0.5)
        await humanizer.on_human_takeover(PEER_ID, "outgoing_message")
        await clock.advance(3.0)
        assert client.typing_events == []

        # 4. hold_in_chat_sec expiry before typing_delay_sec prevents late typing.
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=0.8, start_typing=True, typing_delay_sec=2.0
        )
        await clock.advance(3.0)
        assert PEER_ID not in humanizer.open_chats
        assert client.typing_events == []

        # 5. Another chat acquiring viewport focus during pending typing_delay_sec prevents late typing.
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=30.0, start_typing=True, typing_delay_sec=2.0
        )
        await clock.advance(0.5)
        assert PEER_ID in humanizer.open_chats
        await humanizer.enqueue_mark_as_read(
            PEER_ID_2, 20, hold_in_chat_sec=1.0, start_typing=False
        )
        await clock.advance(3.0)
        assert all(cid != PEER_ID for _, cid, _ in client.typing_events)
        assert client.typing_events == []
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_leave_chat_does_not_clobber_active_send_message_or_send_reaction_hold() -> None:
    """leave_chat(after_sec=0.0) during active send_message/send_reaction must not overwrite hold_in_chat_sec."""
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await humanizer.start()

        # 1. Active send_message protects its hold_in_chat_sec=20.0 from leave_chat(after_sec=0.0).
        await humanizer.enqueue_send_message(
            PEER_ID,
            [{"text": "x" * 25}],
            mark_read=False,
            hold_in_chat_sec=20.0,
            offline_delay_sec=5.0,
        )
        await clock.advance(0.5)
        resp_msg = await humanizer.leave_chat(PEER_ID, after_sec=0.0, offline_delay_sec=1.0)
        assert resp_msg.status == "scheduled"
        assert resp_msg.in_chat is True
        assert humanizer._chats[PEER_ID].pending_leave_override is None

        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=10.0)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True
        assert PEER_ID in humanizer.open_chats
        await clock.advance(19.0)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True
        await clock.advance(1.5)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is False

        # 2. Active send_reaction protects its hold_in_chat_sec=15.0 from leave_chat(after_sec=0.0).
        react_entered = asyncio.Event()
        react_release = asyncio.Event()

        async def _hold_react_ack(_cid: int, _max_id: int) -> None:
            react_entered.set()
            await react_release.wait()

        client.echo_read_ack_callback = _hold_react_ack
        await humanizer.enqueue_send_reaction(
            PEER_ID,
            10,
            "👍",
            mark_read=True,
            hold_in_chat_sec=15.0,
            offline_delay_sec=2.0,
        )
        await clock.advance_until(react_entered.is_set, max_time=2.0)
        resp_react = await humanizer.leave_chat(PEER_ID, after_sec=0.0, offline_delay_sec=0.5)
        assert resp_react.status == "scheduled"
        assert resp_react.in_chat is True
        assert humanizer._chats[PEER_ID].pending_leave_override is None

        react_release.set()
        client.echo_read_ack_callback = None
        await clock.advance_until(lambda: len(client.reaction_calls) == 1, max_time=10.0)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True
        assert PEER_ID in humanizer.open_chats
        await clock.advance(14.0)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True
        await clock.advance(1.5)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is False
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_leave_chat_does_not_clobber_queued_send_when_mark_as_read_active_or_idle() -> None:
    """leave_chat(after_sec=0.0) must not override mark_as_read or close viewport when send is queued."""
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi"), (11, "yo")])
        await humanizer.start()

        # 1. mark_as_read is active_job and send_message is queued in state.queue.
        ack_entered = asyncio.Event()
        ack_release = asyncio.Event()

        async def _hold_ack(_cid: int, _max_id: int) -> None:
            ack_entered.set()
            await ack_release.wait()

        client.echo_read_ack_callback = _hold_ack
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=30.0, start_typing=True
        )
        await clock.advance_until(ack_entered.is_set, max_time=2.0)
        await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "on my way"}], mark_read=False, hold_in_chat_sec=12.0
        )

        leave_resp = await humanizer.leave_chat(PEER_ID, after_sec=0.0, offline_delay_sec=1.0)
        assert leave_resp.status == "scheduled"
        assert leave_resp.in_chat is True
        assert humanizer._chats[PEER_ID].pending_leave_override is None

        ack_release.set()
        client.echo_read_ack_callback = None
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=10.0)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True
        await clock.advance(11.0)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True
        await clock.advance(1.5)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is False

        # 2. Idle held viewport with a send_reaction queued before worker pops it stays open.
        await humanizer.enqueue_mark_as_read(PEER_ID, 11, hold_in_chat_sec=30.0)
        await clock.advance(0.1)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True
        assert humanizer._chats[PEER_ID].active_job is None

        await humanizer.enqueue_send_reaction(
            PEER_ID, 11, "❤️", mark_read=False, hold_in_chat_sec=10.0
        )
        # Before worker wakes up to pop send_reaction, leave_chat must not close the viewport.
        queued_leave = await humanizer.leave_chat(PEER_ID, after_sec=0.0, offline_delay_sec=1.0)
        assert queued_leave.status == "scheduled"
        assert queued_leave.in_chat is True
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True

        await clock.advance_until(lambda: len(client.reaction_calls) == 1, max_time=2.0)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True
        await clock.advance(9.0)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True
        await clock.advance(1.5)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is False
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_leave_chat_still_overrides_active_mark_as_read_without_queued_send() -> None:
    """leave_chat(after_sec=0.0) still overrides active mark_as_read hold when no send/reaction is queued."""
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await humanizer.start()

        ack_entered = asyncio.Event()
        ack_release = asyncio.Event()

        async def _hold_ack(_cid: int, _max_id: int) -> None:
            ack_entered.set()
            await ack_release.wait()

        client.echo_read_ack_callback = _hold_ack
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=45.0, offline_delay_sec=30.0
        )
        await clock.advance_until(ack_entered.is_set, max_time=2.0)

        resp = await humanizer.leave_chat(PEER_ID, after_sec=0.0, offline_delay_sec=1.5)
        assert resp.status == "scheduled"
        assert resp.in_chat is True
        assert humanizer._chats[PEER_ID].pending_leave_override == (0.0, 1.5)

        ack_release.set()
        client.echo_read_ack_callback = None
        await clock.flush()
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is False
        assert humanizer.open_chats == set()
        await clock.advance(1.6)
        assert any(offline is True for offline, _ in client.status_calls)
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_leave_chat_positive_after_sec_cancels_pre_send_typing_and_restarts_hold() -> None:
    """leave_chat(after_sec > 0.0) on an idle hold cancels pre_send_typing_task and restarts trimmed hold."""
    clock, client, store, adapter, humanizer = await _build_stack()
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await humanizer.start()

        # 1. Active pre-send typing (past typing_delay_sec) emits SendMessageCancelAction and trims hold.
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=30.0, start_typing=True, typing_delay_sec=0.5
        )
        await clock.advance(0.6)
        assert [kind for kind, _, _ in client.typing_events] == ["typing"]
        assert humanizer._chats[PEER_ID].pre_send_typing_task is not None

        resp = await humanizer.leave_chat(PEER_ID, after_sec=3.0, offline_delay_sec=1.0)
        assert resp.status == "scheduled"
        assert resp.in_chat is True
        assert humanizer._chats[PEER_ID].pre_send_typing_task is None
        assert [kind for kind, _, _ in client.typing_events] == ["typing", "cancel"]

        await clock.advance(2.5)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True
        await clock.advance(0.6)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is False
        await clock.advance(1.1)
        assert any(offline is True for offline, _ in client.status_calls)

        # 2. Pending pre-send typing (inside typing_delay_sec) cancels cleanly with zero cancel flicker.
        client.typing_events.clear()
        client.status_calls.clear()
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 10, hold_in_chat_sec=30.0, start_typing=True, typing_delay_sec=2.0
        )
        await clock.advance(0.5)
        assert client.typing_events == []
        assert humanizer._chats[PEER_ID].pre_send_typing_task is not None

        resp_pending = await humanizer.leave_chat(PEER_ID, after_sec=4.0, offline_delay_sec=1.0)
        assert resp_pending.status == "scheduled"
        assert resp_pending.in_chat is True
        assert humanizer._chats[PEER_ID].pre_send_typing_task is None

        await clock.advance(2.5)  # past original 2.0s typing_delay_sec
        assert client.typing_events == []
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is True
        await clock.advance(1.7)
        assert humanizer.get_daemon_chat_focus(PEER_ID)[0] is False
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_queued_send_message_aborts_deterministically_on_peer_message() -> None:
    # Even with patience=0.0, a queued send_message (not yet started) must deterministically abort
    # when a peer message arrives, without starting typing or sending bubbles, while active Job 1 completes.
    clock, client, store, adapter, humanizer = await _build_stack(default_typing_patience=0.0)
    try:
        await _seed_contact(store, clock, PEER_ID)
        await humanizer.start()

        # Job 1: 25 chars at 450 cpm => 3.333s typing, patience=0.0 so Job 1 will complete normally.
        r1 = await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "a" * 25}], mark_read=False, patience=0.0
        )
        await clock.advance(0.75)
        assert len(client.typing_events) == 1

        # Job 2 queued behind active Job 1.
        r2 = await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "queued bubble 1"}, {"text": "queued bubble 2"}], mark_read=False, patience=0.0
        )
        assert r2.queue_position == 2

        # Advance wall_time by +1s while Job 1 is still typing, then peer sends a new message.
        await clock.advance(1.1)
        await _emit_peer_message(adapter, clock, PEER_ID, 200, "Wait, ignore my earlier text")
        await clock.flush()

        # Job 2 aborts immediately on peer message (available immediately for webhook get_last_aborted_draft).
        j2_immediate = await store.get_outbound_job(r2.job_id)
        assert j2_immediate is not None
        assert j2_immediate.status == "aborted_new_message"
        assert j2_immediate.sent_msg_ids == []

        draft_immediate = await store.get_last_aborted_draft(PEER_ID)
        assert draft_immediate is not None
        assert draft_immediate.job_id == r2.job_id
        assert draft_immediate.status == "aborted_new_message"
        assert draft_immediate.sent_bubbles == []
        assert draft_immediate.unsent_bubbles == ["queued bubble 1", "queued bubble 2"]

        # Job 1 finishes its in-progress delivery later with a newer updated_at timestamp.
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=10.0)
        await clock.flush()

        j1 = await store.get_outbound_job(r1.job_id)
        j2 = await store.get_outbound_job(r2.job_id)
        assert j1 is not None and j1.status == "sent"
        assert j2 is not None and j2.status == "aborted_new_message"
        assert j2.sent_msg_ids == []
        assert [m["text"] for m in client.sent_messages] == ["a" * 25]
        # Job 2 never entered typing or sent any bubbles.
        assert [kind for kind, _, _ in client.typing_events] == ["typing"]

        # Already-in_progress Job 1 completing after Job 2 aborted must NOT mask Job 2's aborted draft.
        draft_after = await store.get_last_aborted_draft(PEER_ID)
        assert draft_after is not None
        assert draft_after.job_id == r2.job_id
        assert draft_after.status == "aborted_new_message"
        assert draft_after.sent_bubbles == []
        assert draft_after.unsent_bubbles == ["queued bubble 1", "queued bubble 2"]

        read_resp = await store.read_chat(PEER_ID, now=int(clock.wall_time()))
        assert read_resp.last_aborted_draft == draft_after

        # A subsequent send_message job completing after the abort supersedes last_aborted_draft cleanly.
        r3 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "fresh reply"}], mark_read=False)
        await clock.advance_until(lambda: len(client.sent_messages) == 2, max_time=10.0)
        await clock.flush()
        j3 = await store.get_outbound_job(r3.job_id)
        assert j3 is not None and j3.status == "sent"
        assert await store.get_last_aborted_draft(PEER_ID) is None
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_queued_send_message_dequeue_guard_and_in_progress_patience_regression() -> None:
    # 1. Belt-and-suspenders dequeue guard in _execute_job aborts stale queued send_message
    #    even if peer_msg_seq advances without draining state.queue first.
    clock, client, store, adapter, humanizer = await _build_stack(default_typing_patience=0.0)
    try:
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await humanizer.start()

        # Enqueue Job 1 (mark_as_read) and Job 2 (send_message).
        r1 = await humanizer.enqueue_mark_as_read(PEER_ID, 10)
        r2 = await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "stale queued"}], mark_read=False, patience=0.0
        )
        # Simulate peer_msg_seq advancing directly while Job 2 sits in state.queue.
        humanizer._chats[PEER_ID].record_peer_message()

        await clock.advance_until(
            lambda: (j1 := humanizer._chats[PEER_ID].active_job) is None
            and len(humanizer._chats[PEER_ID].queue) == 0,
            max_time=5.0,
        )
        await clock.flush()

        j1 = await store.get_outbound_job(r1.job_id)
        j2 = await store.get_outbound_job(r2.job_id)
        assert j1 is not None and j1.status == "completed"
        assert j2 is not None and j2.status == "aborted_new_message"
        assert j2.sent_msg_ids == []
        assert client.sent_messages == []
        assert client.typing_events == []
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()

    # 2. Regression: an already-in_progress send_message job continues to use probabilistic patience.
    #    With patience=0.85 and rng roll 0.90 >= 0.85, the active job survives and sends.
    rng = ScriptedRandom(random_values=[0.90])
    clock2, client2, store2, adapter2, humanizer2 = await _build_stack(
        rng=rng, default_typing_patience=0.85
    )
    try:
        await _seed_contact(store2, clock2, PEER_ID)
        await humanizer2.start()

        r_active = await humanizer2.enqueue_send_message(
            PEER_ID, [{"text": "a" * 25}], mark_read=False, patience=0.85
        )
        await clock2.advance(0.75)
        await _emit_peer_message(adapter2, clock2, PEER_ID, 201, "minor interjection")
        await clock2.advance_until(lambda: len(client2.sent_messages) == 1, max_time=10.0)

        active_job = await store2.get_outbound_job(r_active.job_id)
        assert active_job is not None and active_job.status == "sent"
        assert [m["text"] for m in client2.sent_messages] == ["a" * 25]
    finally:
        await humanizer2.close()
        await adapter2.close()
        await store2.close()


async def test_send_message_suspended_in_acquire_focus_or_write_policy_aborts_on_peer_message() -> None:
    # 1. Peer message arriving while PEER_ID_2's send_message job is popped from queue and suspended
    #    in _acquire_focus behind PEER_ID's active job must abort immediately with aborted_new_message.
    clock, client, store, adapter, humanizer = await _build_stack(default_typing_patience=0.0)
    try:
        await _seed_contact(store, clock, PEER_ID)
        await _seed_contact(store, clock, PEER_ID_2)
        await humanizer.start()

        # Chat 1 acquires global viewport focus and starts typing.
        r1 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "a" * 25}], mark_read=False, patience=0.0)
        await clock.advance(0.5)
        assert humanizer.open_chats == {PEER_ID}

        # Chat 2 enqueues send_message; worker pops it and suspends in _acquire_focus (still 'queued').
        r2 = await humanizer.enqueue_send_message(
            PEER_ID_2, [{"text": "waiting behind chat 1"}], mark_read=False, patience=0.0
        )
        await clock.flush()
        assert any(cid == PEER_ID_2 for cid, _ in humanizer._focus_waiters)
        j2_pre = await store.get_outbound_job(r2.job_id)
        assert j2_pre is not None and j2_pre.status == "queued"

        # Peer 2 sends a message while Chat 2 is suspended in _acquire_focus and Chat 1 is still active.
        await _emit_peer_message(adapter, clock, PEER_ID_2, 300, "Never mind")
        await clock.flush()

        # Chat 2 immediately aborted without waiting for Chat 1 to finish, never entered typing/sending.
        j2 = await store.get_outbound_job(r2.job_id)
        assert j2 is not None
        assert j2.status == "aborted_new_message"
        assert j2.sent_msg_ids == []
        assert not any(cid == PEER_ID_2 for cid, _ in humanizer._focus_waiters)
        assert all(cid != PEER_ID_2 for _, cid, _ in client.typing_events)

        draft2 = await store.get_last_aborted_draft(PEER_ID_2)
        assert draft2 is not None
        assert draft2.job_id == r2.job_id
        assert draft2.sent_bubbles == []
        assert draft2.unsent_bubbles == ["waiting behind chat 1"]

        # Chat 1 completes normally; Chat 2 never sends anything.
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=10.0)
        assert [m["chat_id"] for m in client.sent_messages] == [PEER_ID]
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()

    # 2. Peer message arriving during post-focus check_write_policy (before status='in_progress')
    #    must still abort cleanly with aborted_new_message and release global focus.
    clock2, client2, store2, adapter2, humanizer2 = await _build_stack(default_typing_patience=0.0)
    try:
        await _seed_contact(store2, clock2, PEER_ID)
        await _seed_contact(store2, clock2, PEER_ID_2)
        await humanizer2.start()

        orig_check_write_policy = humanizer2.check_write_policy
        injected = False

        async def _check_with_mid_peer_msg(chat_id: int):
            nonlocal injected
            contact = await orig_check_write_policy(chat_id)
            state_ref = humanizer2._chats.get(PEER_ID)
            if not injected and chat_id == PEER_ID and state_ref is not None and state_ref.active_job is not None:
                injected = True
                await _emit_peer_message(adapter2, clock2, PEER_ID, 301, "Interjected during policy check")
            return contact

        humanizer2.check_write_policy = _check_with_mid_peer_msg  # type: ignore[method-assign]
        r_policy = await humanizer2.enqueue_send_message(
            PEER_ID, [{"text": "stale after policy check"}], mark_read=False, patience=0.0
        )
        await clock2.flush()

        job_policy = await store2.get_outbound_job(r_policy.job_id)
        assert job_policy is not None
        assert job_policy.status == "aborted_new_message"
        assert job_policy.sent_msg_ids == []
        assert client2.sent_messages == []
        assert client2.typing_events == []
        assert humanizer2._focus_owner_chat_id is None
    finally:
        await humanizer2.close()
        await adapter2.close()
        await store2.close()


async def test_stale_queued_abort_loop_leaves_no_orphaned_queued_jobs_on_takeover() -> None:
    clock, _client, store, adapter, humanizer = await _build_stack(default_typing_patience=0.0)
    try:
        await _seed_contact(store, clock, PEER_ID)
        await humanizer.start()

        # Job 1 holds active execution; Job 2 and Job 3 are queued behind it.
        r1 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "a" * 25}], mark_read=False, patience=0.0)
        await clock.advance(0.5)
        r2 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "queued 2"}], mark_read=False, patience=0.0)
        r3 = await humanizer.enqueue_send_message(PEER_ID, [{"text": "queued 3"}], mark_read=False, patience=0.0)

        orig_update = store.update_outbound_job
        takeover_fired = False

        async def _update_with_mid_takeover(job_id: str, **kwargs: Any) -> OutboundJobRecord | None:
            nonlocal takeover_fired
            res = await orig_update(job_id, **kwargs)
            if not takeover_fired and job_id == r2.job_id and kwargs.get("status") == "aborted_new_message":
                takeover_fired = True
                asyncio.create_task(humanizer.on_human_takeover(PEER_ID, "outgoing_message"))
                await asyncio.sleep(0)
            return res

        store.update_outbound_job = _update_with_mid_takeover  # type: ignore[method-assign]
        await _emit_peer_message(adapter, clock, PEER_ID, 400, "Peer message triggers stale drain")
        await clock.flush()

        j1 = await store.get_outbound_job(r1.job_id)
        j2 = await store.get_outbound_job(r2.job_id)
        j3 = await store.get_outbound_job(r3.job_id)
        assert j1 is not None and j1.status == "aborted_human_takeover"
        assert j2 is not None and j2.status == "aborted_new_message"
        assert j3 is not None and j3.status == "aborted_human_takeover"
        assert await store.list_active_outbound_jobs(PEER_ID) == []
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_v15_live_motor_telemetry_all_phases_and_daemon_activity_callbacks() -> None:
    from tg_cadence.models import DaemonActivityWebhookPayload

    clock, client, store, adapter, humanizer = await _build_stack(default_typing_patience=1.0)
    events: list[DaemonActivityWebhookPayload] = []
    humanizer.on_daemon_activity(lambda p: events.append(p))
    try:
        await _seed_contact(
            store,
            clock,
            PEER_ID,
            read_inbox_max_id=0,
            unread_texts=[(10, "x" * 120)],
        )
        await humanizer.start()

        # Unknown chat_id telemetry does not allocate internal worker state.
        t_unknown = humanizer.get_daemon_chat_telemetry(999_888)
        assert t_unknown.daemon_in_chat is False
        assert t_unknown.daemon_typing is False
        assert t_unknown.motor_phase == "idle"
        assert t_unknown.viewport_hold_remaining_sec is None
        assert 999_888 not in humanizer._chats

        # Part A: mark_as_read(start_typing=True, typing_delay_sec=1.0, hold_in_chat_sec=6.0)
        # -> pre_typing_delay -> typing -> leave_chat trim (viewport_hold) -> peer typing extend -> close -> offline_teardown -> idle
        r_mark = await humanizer.enqueue_mark_as_read(
            PEER_ID,
            10,
            hold_in_chat_sec=6.0,
            offline_delay_sec=3.0,
            start_typing=True,
            typing_delay_sec=1.0,
        )
        await clock.advance_until(lambda: humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "pre_typing_delay")
        t_pre = humanizer.get_daemon_chat_telemetry(PEER_ID)
        assert t_pre.daemon_in_chat is True
        assert t_pre.daemon_typing is False
        assert t_pre.motor_phase == "pre_typing_delay"
        assert t_pre.viewport_hold_remaining_sec is not None
        assert t_pre.viewport_hold_remaining_sec > 5.0

        await clock.advance(1.1)
        t_pre_typing = humanizer.get_daemon_chat_telemetry(PEER_ID)
        assert t_pre_typing.daemon_in_chat is True
        assert t_pre_typing.daemon_typing is True
        assert t_pre_typing.motor_phase == "typing"
        assert t_pre_typing.viewport_hold_remaining_sec is not None

        # Trim active hold via leave_chat(after_sec=2.0) -> cancels pre-send typing, enters viewport_hold.
        await humanizer.leave_chat(PEER_ID, after_sec=2.0, offline_delay_sec=3.0)
        t_hold = humanizer.get_daemon_chat_telemetry(PEER_ID)
        assert t_hold.daemon_in_chat is True
        assert t_hold.daemon_typing is False
        assert t_hold.motor_phase == "viewport_hold"
        assert t_hold.viewport_hold_remaining_sec is not None
        assert 1.5 <= t_hold.viewport_hold_remaining_sec <= 2.1

        # Advance 1.0s -> remaining decreases; set peer typing so hold extends when 2.0s expires.
        await clock.advance(1.0)
        t_hold_mid = humanizer.get_daemon_chat_telemetry(PEER_ID)
        assert t_hold_mid.viewport_hold_remaining_sec is not None
        assert 0.8 <= t_hold_mid.viewport_hold_remaining_sec <= 1.1

        adapter.ephemeral.mark_typing(PEER_ID)
        await clock.advance(1.2)
        t_extended = humanizer.get_daemon_chat_telemetry(PEER_ID)
        assert t_extended.daemon_in_chat is True
        assert t_extended.motor_phase == "viewport_hold"
        assert t_extended.viewport_hold_remaining_sec is not None

        # Clear peer typing and let hold expire -> offline_teardown -> idle.
        adapter.ephemeral.clear_typing(PEER_ID)
        await clock.advance_until(
            lambda: humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "offline_teardown"
        )
        t_teardown = humanizer.get_daemon_chat_telemetry(PEER_ID)
        assert t_teardown.daemon_in_chat is False
        assert t_teardown.daemon_typing is False
        assert t_teardown.viewport_hold_remaining_sec is None
        assert t_teardown.motor_phase == "offline_teardown"

        await clock.advance(3.5)
        t_idle = humanizer.get_daemon_chat_telemetry(PEER_ID)
        assert t_idle.motor_phase == "idle"
        assert t_idle.daemon_in_chat is False
        assert t_idle.daemon_typing is False

        # Part B: Multi-bubble send_message with unread_chars > 0 and peer typing
        # -> reading_pause -> yielding_to_peer_typing -> typing -> latest_msg_id -> inter_bubble_pause -> typing -> latest_msg_id -> idle
        await _seed_contact(
            store,
            clock,
            PEER_ID,
            read_inbox_max_id=10,
            unread_texts=[(11, "y" * 160)],
        )
        events.clear()
        r_send = await humanizer.enqueue_send_message(
            PEER_ID,
            [{"text": "first bubble reply"}, {"text": "second bubble reply"}],
            mark_read=True,
            patience=1.0,
            hold_in_chat_sec=0.0,
            offline_delay_sec=2.0,
        )
        assert any(
            e.active_outbound_job is not None
            and e.active_outbound_job.job_id == r_send.job_id
            and e.active_outbound_job.status == "queued"
            for e in events
        )

        # Wait until reading_pause starts, then trigger peer typing so yield runs after reading_pause.
        await clock.advance_until(
            lambda: humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "reading_pause"
        )
        t_read = humanizer.get_daemon_chat_telemetry(PEER_ID)
        assert t_read.daemon_in_chat is True
        assert t_read.daemon_typing is False
        assert t_read.viewport_hold_remaining_sec is None

        while humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "reading_pause":
            adapter.ephemeral.mark_typing(PEER_ID)
            await clock.advance(1.0)
        assert humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "yielding_to_peer_typing"
        assert humanizer.get_daemon_chat_telemetry(PEER_ID).daemon_typing is False

        # Stop peer typing -> typing starts for bubble 0.
        adapter.ephemeral.clear_typing(PEER_ID)
        await clock.advance_until(
            lambda: humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "typing"
        )
        t_typing = humanizer.get_daemon_chat_telemetry(PEER_ID)
        assert t_typing.daemon_typing is True
        assert t_typing.daemon_in_chat is True
        assert t_typing.viewport_hold_remaining_sec is None

        # Advance until inter_bubble_pause between bubble 0 and bubble 1.
        await clock.advance_until(
            lambda: humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "inter_bubble_pause"
        )
        t_inter = humanizer.get_daemon_chat_telemetry(PEER_ID)
        assert t_inter.daemon_typing is False
        assert len(client.sent_messages) == 1

        # Finish second bubble and offline teardown.
        await clock.advance_until(lambda: len(client.sent_messages) == 2)
        await clock.advance_until(
            lambda: humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "offline_teardown"
        )
        await clock.advance(2.5)
        assert humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "idle"

        phases_seen = {e.motor_phase for e in events}
        assert {
            "idle",
            "reading_pause",
            "yielding_to_peer_typing",
            "typing",
            "inter_bubble_pause",
            "offline_teardown",
        }.issubset(phases_seen)
        msg_id_events = [e for e in events if e.latest_msg_id is not None]
        assert len(msg_id_events) == 2
        assert all(e.daemon_typing is False for e in msg_id_events)
        assert events[-1].active_outbound_job is None
        assert events[-1].motor_phase == "idle"
        assert r_mark.job_id != r_send.job_id
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_v16_per_bubble_reply_targets_and_draft_preemption() -> None:
    clock, client, store, adapter, humanizer = await _build_stack(
        human_takeover_cooldown_sec=5,
        default_typing_patience=0.0,
    )
    try:
        await _seed_contact(store, clock, PEER_ID)
        await humanizer.start()

        # 1. Per-bubble reply_to_msg_id delivery (bubble 0 -> 10, bubble 1 -> None, bubble 2 -> 12).
        r1 = await humanizer.enqueue_send_message(
            PEER_ID,
            [
                {"text": "first answer", "reply_to_msg_id": 10},
                {"text": "middle thought"},
                {"text": "second answer", "reply_to_msg_id": 12},
            ],
            mark_read=False,
            hold_in_chat_sec=30.0,
        )
        await clock.advance_until(lambda: len(client.sent_messages) == 3, max_time=30.0)
        assert [m["reply_to"] for m in client.sent_messages] == [10, None, 12]
        assert [m["text"] for m in client.sent_messages] == [
            "first answer",
            "middle thought",
            "second answer",
        ]
        job1 = await store.get_outbound_job(r1.job_id)
        assert job1 is not None and job1.status == "sent"
        assert job1.bubbles == [
            OutboundBubble(text="first answer", reply_to_msg_id=10),
            OutboundBubble(text="middle thought", reply_to_msg_id=None),
            OutboundBubble(text="second answer", reply_to_msg_id=12),
        ]
        assert humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "viewport_hold"

        # 2. Empty draft does NOT close viewport hold or activate takeover fuse.
        await adapter._on_draft_message(
            types.UpdateDraftMessage(
                peer=types.PeerUser(PEER_ID),
                draft=types.DraftMessageEmpty(),
            )
        )
        assert humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "viewport_hold"
        assert adapter.human_active_in_chat_recently(PEER_ID) is False

        # 3. Non-empty UpdateDraftMessage immediately closes active viewport hold and activates 5s fuse.
        await adapter._on_draft_message(
            types.UpdateDraftMessage(
                peer=types.PeerUser(PEER_ID),
                draft=types.DraftMessage(message="owner starts typing", date=None),
            )
        )
        assert humanizer.get_daemon_chat_telemetry(PEER_ID).daemon_in_chat is False
        assert adapter.human_active_in_chat_recently(PEER_ID) is True
        with pytest.raises(WritePolicyError) as exc_info:
            await humanizer.enqueue_send_message(PEER_ID, [{"text": "blocked"}])
        assert exc_info.value.reason == "human_takeover_active"

        # 4. After 5s fuse expires, enqueue a long message, then preempt mid-typing with non-empty draft!
        await clock.advance(5.0)
        assert adapter.human_active_in_chat_recently(PEER_ID) is False
        r2 = await humanizer.enqueue_send_message(
            PEER_ID,
            [{"text": "x" * 60}],
            mark_read=False,
        )
        await clock.advance(0.5)
        assert humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "typing"

        await adapter._on_draft_message(
            types.UpdateDraftMessage(
                peer=types.PeerUser(PEER_ID),
                draft=types.DraftMessage(message="nvm I will reply", date=None),
            )
        )
        await clock.advance(0.1)
        job2 = await store.get_outbound_job(r2.job_id)
        assert job2 is not None
        assert job2.status == "aborted_human_takeover"
        assert len(client.sent_messages) == 3  # mid-typing message was NOT sent
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_v18_send_sticker_lifecycle_zero_typing_hold_takeover_and_firewall() -> None:
    clock, client, store, adapter, humanizer = await _build_stack(
        default_typing_patience=0.85,
        human_takeover_cooldown_sec=5,
    )
    activity_events: list[DaemonActivityWebhookPayload] = []
    humanizer.on_daemon_activity(activity_events.append)
    try:
        now_ts = int(clock.wall_time())
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "look at this")])
        await _seed_contact(store, clock, PEER_ID_2, unread_texts=[(1, "hey")])
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_5001",
                document_id=5001,
                access_hash=-4242,
                file_reference=b"ref-5001",
                sticker_set_id=10,
                sticker_set_name="cat_pack",
                sticker_emoji="💀",
                mime_type="image/webp",
                animated=False,
                source_chat_id=PEER_ID,
                source_msg_id=10,
                updated_at=now_ts,
            )
        )
        await humanizer.start()

        # 1. Input validation errors
        for bad_sid in ("", "   ", 123):
            with pytest.raises(ValueError, match="sticker_id"):
                await humanizer.enqueue_send_sticker(PEER_ID, bad_sid)  # type: ignore[arg-type]
        for bad_reply in (0, -5, True):
            with pytest.raises(ValueError, match="reply_to_msg_id"):
                await humanizer.enqueue_send_sticker(
                    PEER_ID, "tg_doc_5001", reply_to_msg_id=bad_reply  # type: ignore[arg-type]
                )
        with pytest.raises(ValueError, match="mark_read"):
            await humanizer.enqueue_send_sticker(PEER_ID, "tg_doc_5001", mark_read="yes")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="patience"):
            await humanizer.enqueue_send_sticker(PEER_ID, "tg_doc_5001", patience=1.5)
        with pytest.raises(ValueError, match="hold_in_chat_sec"):
            await humanizer.enqueue_send_sticker(PEER_ID, "tg_doc_5001", hold_in_chat_sec=-1.0)
        with pytest.raises(ValueError, match="offline_delay_sec"):
            await humanizer.enqueue_send_sticker(PEER_ID, "tg_doc_5001", offline_delay_sec=-0.5)

        # Unknown sticker -> WritePolicyError("sticker_not_found")
        with pytest.raises(WritePolicyError) as exc_missing:
            await humanizer.enqueue_send_sticker(PEER_ID, "tg_doc_missing")
        assert exc_missing.value.reason == "sticker_not_found"

        # 2. Humanized delivery with reading_pause + choosing_sticker (SendMessageChooseStickerAction), mark_read=True, hold_in_chat_sec, offline_delay_sec
        receipt = await humanizer.enqueue_send_sticker(
            PEER_ID,
            "  tg_doc_5001  ",
            reply_to_msg_id=10,
            mark_read=True,
            patience=0.65,
            hold_in_chat_sec=3.0,
            offline_delay_sec=4.0,
        )
        assert receipt.status == "queued"
        assert receipt.queue_position == 1

        # Reading pause (2.6s for 12 unread chars) + choosing_sticker (2.0s midpoint) -> 4.6s total
        await clock.advance_until(lambda: len(client.sent_files) == 1, max_time=10.0)
        await clock.flush()
        assert len(client.sent_files) == 1
        assert client.sent_files[0]["chat_id"] == PEER_ID
        assert client.sent_files[0]["reply_to"] == 10
        assert [ev[0] for ev in client.typing_events] == ["SendMessageChooseStickerAction"]
        assert [(cid, mid) for cid, mid, _ in client.read_acks] == [(PEER_ID, 10)]
        assert client.status_calls == [(False, 1000.0)]

        # Persisted job & mirrored message
        job = await store.get_outbound_job(receipt.job_id)
        assert job is not None
        assert job.job_type == "send_sticker"
        assert job.status == "sent"
        assert job.mark_read is True
        assert job.patience == pytest.approx(0.65)
        assert job.payload == {"sticker_id": "tg_doc_5001", "reply_to_msg_id": 10}
        sent_msg_id = client.sent_files[0]["msg_id"]
        assert job.sent_msg_ids == [sent_msg_id]

        mirrored = await store.get_message(PEER_ID, sent_msg_id)
        assert mirrored is not None
        assert mirrored.origin == "daemon"
        assert mirrored.media_type == "sticker"
        assert mirrored.reply_to_msg_id == 10
        assert mirrored.media_meta is not None
        assert mirrored.media_meta.sticker_id == "tg_doc_5001"
        assert mirrored.media_meta.sticker_set_name == "cat_pack"

        # daemon_activity included latest_msg_id upon delivery and transitioned to viewport_hold
        latest_events = [e for e in activity_events if e.latest_msg_id == sent_msg_id]
        assert len(latest_events) == 1
        assert latest_events[0].active_outbound_job is not None
        assert latest_events[0].active_outbound_job.sent_msg_ids == [sent_msg_id]
        assert humanizer.open_chats == {PEER_ID}
        assert humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "viewport_hold"

        # leave_chat(after_sec=0.0) while another send_sticker is queued must not clobber hold;
        # once hold expires (3.0s) and offline_delay_sec (4.0s) passes, offline=True is sent.
        await clock.advance(3.1)
        assert humanizer.open_chats == set()
        assert client.status_calls[-1][0] is False
        await clock.advance(4.1)
        assert client.status_calls[-1][0] is True

        # 3. Single-focus viewport lock serializes across chats & leave_chat does not clobber queued send_sticker
        await humanizer.enqueue_send_message(
            PEER_ID,
            [{"text": "holding focus in peer 1 for a moment"}],
            mark_read=False,
            patience=0.0,
        )
        r_peer2 = await humanizer.enqueue_send_sticker(
            PEER_ID_2,
            "tg_doc_5001",
            mark_read=False,
            hold_in_chat_sec=2.0,
        )
        await clock.advance(0.1)
        # While PEER_ID holds focus, PEER_ID_2 has not entered open_chats yet.
        assert humanizer.open_chats == {PEER_ID}
        assert len(client.sent_files) == 1
        # leave_chat on PEER_ID_2 while send_sticker is queued does not drop hold.
        await humanizer.leave_chat(PEER_ID_2, after_sec=0.0)
        await clock.advance_until(
            lambda: len(client.sent_files) == 2 and humanizer._chats[PEER_ID_2].active_job is None,
            max_time=20.0,
        )
        await clock.flush()
        j_peer2 = await store.get_outbound_job(r_peer2.job_id)
        assert j_peer2 is not None and j_peer2.status == "sent"
        assert len(client.sent_files) == 2

        # 4. Human takeover aborts queued send_sticker cleanly & blocks new enqueues during cooldown
        await humanizer.enqueue_send_message(
            PEER_ID,
            [{"text": "long typing message " * 3}],
            mark_read=False,
            patience=0.0,
        )
        r_takeover = await humanizer.enqueue_send_sticker(
            PEER_ID,
            "tg_doc_5001",
            mark_read=False,
        )
        await clock.advance(0.3)
        await _emit_human_outgoing(adapter, clock, PEER_ID, 801, "owner manual reply")
        await clock.flush()
        j_takeover = await store.get_outbound_job(r_takeover.job_id)
        assert j_takeover is not None and j_takeover.status == "aborted_human_takeover"
        assert len(client.sent_files) == 2

        with pytest.raises(WritePolicyError) as exc_takeover:
            await humanizer.enqueue_send_sticker(PEER_ID, "tg_doc_5001")
        assert exc_takeover.value.reason == "human_takeover_active"

        # 5. Missing contact & READ_ONLY_MODE fail closed
        with pytest.raises(WritePolicyError) as exc_contact:
            await humanizer.enqueue_send_sticker(999888, "tg_doc_5001")
        assert exc_contact.value.reason == "contact_not_found"

        humanizer.settings = humanizer.settings.model_copy(update={"read_only_mode": True})
        with pytest.raises(WritePolicyError) as exc_ro:
            await humanizer.enqueue_send_sticker(PEER_ID_2, "tg_doc_5001")
        assert exc_ro.value.reason == "read_only_mode"
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_v110_per_chat_fifo_batch_continuity_and_bridge_hold_preemption() -> None:
    """Cadence Protocol v1.10: strict FIFO across mixed write batches, continuous in_chat, and bridge-hold preemption."""
    clock, client, store, adapter, humanizer = await _build_stack(
        rng=ScriptedRandom(uniform_midpoint=True),
        default_typing_patience=0.85,
    )
    activity_events: list[DaemonActivityWebhookPayload] = []
    humanizer.on_daemon_activity(activity_events.append)
    try:
        now_ts = int(clock.wall_time())
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_v110",
                document_id=9110,
                access_hash=-9110,
                file_reference=b"ref-9110",
                sticker_set_id=10,
                sticker_set_name="v110_pack",
                sticker_emoji="🔥",
                mime_type="image/webp",
                animated=False,
                source_chat_id=PEER_ID,
                source_msg_id=10,
                updated_at=now_ts,
            )
        )
        await humanizer.start()

        # 1. Ordered mixed batch: send_reaction -> send_message -> send_sticker -> send_message
        #    with intermediate bridge holds (5.0s) kept open without starting viewport_hold or offline_teardown.
        r1 = await humanizer.enqueue_send_reaction(
            PEER_ID, 10, "👍", mark_read=True, hold_in_chat_sec=5.0, offline_delay_sec=4.0
        )
        r2 = await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "hey!"}], mark_read=True, hold_in_chat_sec=5.0, offline_delay_sec=4.0
        )
        r3 = await humanizer.enqueue_send_sticker(
            PEER_ID, "tg_doc_v110", mark_read=True, hold_in_chat_sec=5.0, offline_delay_sec=4.0
        )
        r4 = await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "lol"}], mark_read=False, hold_in_chat_sec=0.0, offline_delay_sec=2.0
        )
        assert (r1.queue_position, r2.queue_position, r3.queue_position, r4.queue_position) == (1, 2, 3, 4)

        await clock.advance_until(
            lambda: (
                len(client.reaction_calls) == 1
                and len(client.sent_messages) == 2
                and len(client.sent_files) == 1
                and humanizer._chats[PEER_ID].active_job is None
                and not humanizer._chats[PEER_ID].in_chat
            ),
            max_time=30.0,
        )
        await clock.flush()

        # Strict FIFO delivery timestamps with inter-job beats (~0.8s) between consecutive writes.
        t_rxn = client.reaction_calls[0]["mono"]
        t_msg1 = client.sent_messages[0]["mono"]
        t_stk = client.sent_files[0]["mono"]
        t_msg2 = client.sent_messages[1]["mono"]
        assert t_rxn < t_msg1 < t_stk < t_msg2
        assert (t_stk - t_msg1) == pytest.approx(
            ((INTER_JOB_PAUSE_MIN_SEC + INTER_JOB_PAUSE_MAX_SEC) / 2.0)
            + ((STICKER_CHOOSE_MIN_SEC + STICKER_CHOOSE_MAX_SEC) / 2.0),
            abs=0.15,
        )
        # Only one online=False at batch start, zero offline=True during batch, zero intermediate viewport_hold!
        assert [s[0] for s in client.status_calls] == [False]
        assert all(ev.motor_phase != "viewport_hold" for ev in activity_events)
        for jid, expected_status in (
            (r1.job_id, "completed"),
            (r2.job_id, "sent"),
            (r3.job_id, "sent"),
            (r4.job_id, "sent"),
        ):
            job = await store.get_outbound_job(jid)
            assert job is not None and job.status == expected_status

        # 2. Bridge-hold preemption: 5.0s hold after send_message is immediately cancelled when send_sticker queues.
        batch1_exit_ts = humanizer.get_daemon_chat_focus(PEER_ID)[1]
        assert batch1_exit_ts is not None
        await clock.advance(3.0)
        assert any(s[0] is True for s in client.status_calls)
        client.status_calls.clear()
        activity_events.clear()

        await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "first"}], mark_read=False, hold_in_chat_sec=5.0, offline_delay_sec=4.0
        )
        await clock.advance_until(lambda: len(client.sent_messages) == 3, max_time=10.0)
        assert humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "viewport_hold"
        assert humanizer.get_daemon_chat_focus(PEER_ID) == (True, batch1_exit_ts)

        # Enqueue send_sticker 0.2s into the 5.0s bridge hold -> must preempt hold immediately (0 delay penalty).
        await clock.advance(0.2)
        preempt_start = clock.now_mono
        r_stk_preempt = await humanizer.enqueue_send_sticker(
            PEER_ID, "tg_doc_v110", mark_read=False, hold_in_chat_sec=0.0, offline_delay_sec=1.5
        )
        await clock.advance_until(lambda: len(client.sent_files) == 2, max_time=10.0)
        sticker_elapsed = client.sent_files[1]["mono"] - preempt_start
        # Completed in ~2.0s (choosing_sticker midpoint), NOT 4.8s + 2.0s!
        assert sticker_elapsed == pytest.approx(
            (STICKER_CHOOSE_MIN_SEC + STICKER_CHOOSE_MAX_SEC) / 2.0, abs=0.15
        )
        # in_chat remained continuously open across the bridge hold without exiting/re-entering.
        assert [s[0] for s in client.status_calls] == [False]
        j_stk = await store.get_outbound_job(r_stk_preempt.job_id)
        assert j_stk is not None and j_stk.status == "sent"
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_v110_batch_wide_peer_message_interruption_and_trailing_queue_drain() -> None:
    """Cadence Protocol v1.10: batch-wide stale/pre-start aborts and trailing-queue drain excluding mark_as_read."""
    clock, client, store, adapter, humanizer = await _build_stack(
        rng=ScriptedRandom(uniform_midpoint=True),
        default_typing_patience=0.0,
    )
    try:
        now_ts = int(clock.wall_time())
        await _seed_contact(store, clock, PEER_ID, unread_texts=[(10, "hi")])
        await store.upsert_message(
            MessageRecord(
                chat_id=PEER_ID,
                msg_id=50,
                sender_id=OWNER_ID,
                is_outgoing=True,
                origin="daemon",
                text="daemon msg to edit",
                timestamp=now_ts,
                ingested_at=now_ts,
            )
        )
        await store.upsert_message(
            MessageRecord(
                chat_id=PEER_ID,
                msg_id=51,
                sender_id=OWNER_ID,
                is_outgoing=True,
                origin="daemon",
                text="daemon msg to delete",
                timestamp=now_ts,
                ingested_at=now_ts,
            )
        )
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_v110",
                document_id=9110,
                access_hash=-9110,
                file_reference=b"ref-9110",
                updated_at=now_ts,
            )
        )
        await humanizer.start()

        # 1. Stale-queue abort on peer message across ALL interruptible write types (excluding mark_as_read).
        r_active = await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "active bubble holding queue"}], mark_read=False, patience=0.0
        )
        await clock.advance(0.5)
        r_stk = await humanizer.enqueue_send_sticker(PEER_ID, "tg_doc_v110", mark_read=False)
        r_rxn = await humanizer.enqueue_send_reaction(PEER_ID, 10, "👍", mark_read=False)
        r_edit = await humanizer.enqueue_edit_message(PEER_ID, 50, "edited text")
        r_del = await humanizer.enqueue_delete_message(PEER_ID, 51)
        r_read = await humanizer.enqueue_mark_as_read(PEER_ID, 10)

        await _emit_peer_message(adapter, clock, PEER_ID, 101, "new peer message")
        await clock.flush()

        for jid in (r_stk.job_id, r_rxn.job_id, r_edit.job_id, r_del.job_id):
            aborted_job = await store.get_outbound_job(jid)
            assert aborted_job is not None and aborted_job.status == "aborted_new_message"
            assert jid not in humanizer._job_enqueued_peer_seq
        # mark_as_read remains queued while active job finishes, then completes normally.
        assert [j.job_id for j in humanizer._chats[PEER_ID].queue] == [r_read.job_id]

        await clock.advance_until(
            lambda: (
                len(client.sent_messages) == 1
                and humanizer._chats[PEER_ID].active_job is None
                and not humanizer._chats[PEER_ID].queue
            ),
            max_time=15.0,
        )
        assert (await store.get_outbound_job(r_active.job_id)).status == "sent"  # type: ignore[union-attr]
        assert (await store.get_outbound_job(r_read.job_id)).status == "completed"  # type: ignore[union-attr]
        assert client.sent_files == []
        assert client.reaction_calls == []
        assert client.edited_messages == []
        assert client.deleted_messages == []

        # 2. Pre-start _execute_job dequeue guard aborts all interruptible write types (excluding mark_as_read).
        for enqueue_coro in (
            humanizer.enqueue_send_sticker(PEER_ID, "tg_doc_v110", mark_read=False),
            humanizer.enqueue_send_reaction(PEER_ID, 10, "🔥", mark_read=False),
            humanizer.enqueue_edit_message(PEER_ID, 50, "edited again"),
            humanizer.enqueue_delete_message(PEER_ID, 51),
        ):
            r_guard = await enqueue_coro
            humanizer._chats[PEER_ID].record_peer_message()
            await clock.advance_until(
                lambda: (
                    humanizer._chats[PEER_ID].active_job is None
                    and not humanizer._chats[PEER_ID].queue
                ),
                max_time=5.0,
            )
            j_guard = await store.get_outbound_job(r_guard.job_id)
            assert j_guard is not None and j_guard.status == "aborted_new_message"
        assert client.sent_files == []
        assert client.reaction_calls == []
        assert client.edited_messages == []
        assert client.deleted_messages == []

        # mark_as_read survives peer_msg_seq advancing before start.
        r_read2 = await humanizer.enqueue_mark_as_read(PEER_ID, 101)
        humanizer._chats[PEER_ID].record_peer_message()
        await clock.advance_until(
            lambda: (
                humanizer._chats[PEER_ID].active_job is None
                and not humanizer._chats[PEER_ID].queue
            ),
            max_time=5.0,
        )
        assert (await store.get_outbound_job(r_read2.job_id)).status == "completed"  # type: ignore[union-attr]

        # 3. Trailing-queue drain when active job exits with aborted_new_message (including jobs enqueued
        #    during active execution that would otherwise survive an earlier peer_msg_seq).
        humanizer.settings = humanizer.settings.model_copy(update={"default_typing_patience": 1.0})
        r_head = await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "draft that will abort"}], mark_read=False, patience=1.0
        )
        await clock.advance(0.5)
        # Queue trailing writes + a mark_as_read behind the active job, then simulate active job aborting
        # on an incoming peer message before queued items were popped.
        r_trail_stk = await humanizer.enqueue_send_sticker(PEER_ID, "tg_doc_v110", mark_read=False)
        r_trail_rxn = await humanizer.enqueue_send_reaction(PEER_ID, 101, "👍", mark_read=False)
        r_trail_read = await humanizer.enqueue_mark_as_read(PEER_ID, 101)
        # Advance peer_msg_seq directly and set peer_msg_event (as if an active wait woke on peer msg
        # and aborted active job while trailing jobs were queued with same/newer seq).
        state = humanizer._chats[PEER_ID]
        for jid in (r_trail_stk.job_id, r_trail_rxn.job_id):
            humanizer._job_enqueued_peer_seq[jid] = state.peer_msg_seq + 1
        state.record_peer_message()
        await clock.advance_until(
            lambda: state.active_job is None and not state.queue and not state.in_chat,
            max_time=10.0,
        )
        await clock.flush()

        assert (await store.get_outbound_job(r_head.job_id)).status == "aborted_new_message"  # type: ignore[union-attr]
        assert (await store.get_outbound_job(r_trail_stk.job_id)).status == "aborted_new_message"  # type: ignore[union-attr]
        assert (await store.get_outbound_job(r_trail_rxn.job_id)).status == "aborted_new_message"  # type: ignore[union-attr]
        assert (await store.get_outbound_job(r_trail_read.job_id)).status == "completed"  # type: ignore[union-attr]
        assert r_trail_stk.job_id not in humanizer._job_enqueued_peer_seq
        assert r_trail_rxn.job_id not in humanizer._job_enqueued_peer_seq
        assert client.sent_files == []
        assert client.reaction_calls == []
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_v110_sticker_reaction_and_inter_job_motor_cadence() -> None:
    """Cadence Protocol v1.10: choosing_sticker telemetry/commit-window/cancel, reaction pause, and inter-job beat."""
    clock, client, store, adapter, humanizer = await _build_stack(
        rng=ScriptedRandom(uniform_midpoint=True),
        default_typing_patience=1.0,
    )
    events: list[DaemonActivityWebhookPayload] = []
    humanizer.on_daemon_activity(events.append)
    try:
        now_ts = int(clock.wall_time())
        await _seed_contact(
            store, clock, PEER_ID, read_inbox_max_id=0, unread_texts=[(10, "x" * 100)]
        )
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_v110",
                document_id=9110,
                access_hash=-9110,
                file_reference=b"ref-9110",
                updated_at=now_ts,
            )
        )
        await humanizer.start()

        # 1. send_sticker with unread_chars > 0 + peer typing -> reading_pause -> yielding_to_peer_typing -> choosing_sticker -> sent
        adapter.ephemeral.mark_typing(PEER_ID)
        r_stk = await humanizer.enqueue_send_sticker(PEER_ID, "tg_doc_v110", mark_read=True)
        await clock.advance_until(
            lambda: humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "reading_pause"
        )
        assert humanizer.get_daemon_chat_telemetry(PEER_ID).daemon_typing is False

        while humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "reading_pause":
            adapter.ephemeral.mark_typing(PEER_ID)
            await clock.advance(1.0)
        assert humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "yielding_to_peer_typing"
        adapter.ephemeral.clear_typing(PEER_ID)

        await clock.advance_until(
            lambda: humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "choosing_sticker"
        )
        t_choose = humanizer.get_daemon_chat_telemetry(PEER_ID)
        assert t_choose.daemon_in_chat is True
        assert t_choose.daemon_typing is False
        assert client.typing_events == [("SendMessageChooseStickerAction", PEER_ID, client.typing_events[0][2])]

        await clock.advance_until(lambda: len(client.sent_files) == 1, max_time=10.0)
        await clock.flush()
        assert (await store.get_outbound_job(r_stk.job_id)).status == "sent"  # type: ignore[union-attr]
        # Normal sticker delivery clears status automatically without SendMessageCancelAction.
        assert [ev[0] for ev in client.typing_events] == ["SendMessageChooseStickerAction"]

        # 2. send_sticker with unread_chars == 0 skips reading_pause and protects 0.75s motor-commit window.
        events.clear()
        client.typing_events.clear()
        r_commit = await humanizer.enqueue_send_sticker(
            PEER_ID, "tg_doc_v110", mark_read=False, patience=1.0
        )
        await clock.advance_until(
            lambda: humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "choosing_sticker"
        )
        assert all(e.motor_phase != "reading_pause" for e in events)
        # Advance 1.5s into 2.0s choosing_sticker (inside final 0.75s motor-commit window) -> peer message does NOT abort!
        await clock.advance(1.5)
        await _emit_peer_message(adapter, clock, PEER_ID, 201, "late interjection")
        await clock.advance_until(lambda: len(client.sent_files) == 2, max_time=5.0)
        assert (await store.get_outbound_job(r_commit.job_id)).status == "sent"  # type: ignore[union-attr]

        # 3. Abort BEFORE motor-commit window during choosing_sticker emits SendMessageCancelAction.
        client.typing_events.clear()
        r_abort_stk = await humanizer.enqueue_send_sticker(
            PEER_ID, "tg_doc_v110", mark_read=True, patience=1.0
        )
        await clock.advance_until(
            lambda: humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "choosing_sticker"
        )
        await clock.advance(0.2)  # Before final 0.75s commit window
        await _emit_peer_message(adapter, clock, PEER_ID, 202, "wait!")
        await clock.flush()
        assert (await store.get_outbound_job(r_abort_stk.job_id)).status == "aborted_new_message"  # type: ignore[union-attr]
        assert [ev[0] for ev in client.typing_events] == [
            "SendMessageChooseStickerAction",
            "cancel",
        ]
        assert len(client.sent_files) == 2

        # 4. send_reaction: reading_pause when unread_chars > 0 + tap beat; skipped when unread_chars == 0; zero typing/sticker RPCs.
        client.typing_events.clear()
        await _emit_peer_message(adapter, clock, PEER_ID, 203, "unread text")
        react_start = clock.now_mono
        r_rxn_unread = await humanizer.enqueue_send_reaction(PEER_ID, 203, "🔥", mark_read=True)
        await clock.advance_until(
            lambda: humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "reading_pause"
        )
        await clock.advance_until(lambda: len(client.reaction_calls) == 1, max_time=10.0)
        rxn_unread_elapsed = client.reaction_calls[0]["mono"] - react_start
        expected_read = compute_reading_pause(len("unread text"), ScriptedRandom(uniform_midpoint=True))
        expected_tap = (REACTION_PAUSE_MIN_SEC + REACTION_PAUSE_MAX_SEC) / 2.0
        assert rxn_unread_elapsed == pytest.approx(expected_read + expected_tap, abs=0.1)
        assert (await store.get_outbound_job(r_rxn_unread.job_id)).status == "completed"  # type: ignore[union-attr]

        react_read_start = clock.now_mono
        r_rxn_read = await humanizer.enqueue_send_reaction(PEER_ID, 203, "👍", mark_read=False)
        await clock.advance_until(lambda: len(client.reaction_calls) == 2, max_time=5.0)
        assert (client.reaction_calls[1]["mono"] - react_read_start) == pytest.approx(
            expected_tap, abs=0.1
        )
        assert (await store.get_outbound_job(r_rxn_read.job_id)).status == "completed"  # type: ignore[union-attr]
        assert client.typing_events == []

        # 5. Inter-job beat is interruptible between batched writes and flushes reactive ack + closes in_chat.
        r_batch_1 = await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "ok"}], mark_read=True, patience=1.0, offline_delay_sec=2.0
        )
        r_batch_2 = await humanizer.enqueue_send_sticker(
            PEER_ID, "tg_doc_v110", mark_read=False, patience=1.0
        )
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=10.0)
        # Now inside the 0.8s inter-job beat before send_sticker starts!
        assert humanizer._chats[PEER_ID].in_chat is True
        assert humanizer._chats[PEER_ID].active_job is None
        assert len(humanizer._chats[PEER_ID].queue) == 1
        await clock.advance(0.2)
        await _emit_peer_message(adapter, clock, PEER_ID, 204, "stop before sticker")
        await clock.advance(0.4)  # Allows reactive read ack (0.1-0.3s) & close_in_chat
        assert (await store.get_outbound_job(r_batch_1.job_id)).status == "sent"  # type: ignore[union-attr]
        assert (await store.get_outbound_job(r_batch_2.job_id)).status == "aborted_new_message"  # type: ignore[union-attr]
        assert humanizer._chats[PEER_ID].in_chat is False
        assert any(cid == PEER_ID and mid == 204 for cid, mid, _ in client.read_acks)
        assert len(client.sent_files) == 2

        # 6. early_read_before_llm preservation: back-to-back mark_as_read -> send_message has ZERO inter-job beat.
        await _emit_peer_message(adapter, clock, PEER_ID, 205, "fresh question")
        await humanizer.enqueue_mark_as_read(PEER_ID, 205, hold_in_chat_sec=10.0)
        t_seq_start = clock.now_mono
        await humanizer.enqueue_send_message(PEER_ID, [{"text": "ок"}], mark_read=False)
        await clock.advance_until(lambda: len(client.sent_messages) == 2, max_time=5.0)
        # 0.6s typing only (no 0.8s inter-job beat after mark_as_read!).
        assert (client.sent_messages[1]["mono"] - t_seq_start) == pytest.approx(0.6, abs=0.1)
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_v111_reading_pause_sec_override_skip_fallback_and_pre_send_typing_cancel() -> None:
    """Cadence Protocol v1.11: reading_pause_sec override, 0.0 skip, legacy fallback, and pre_send_typing non-double-counting."""
    clock, client, store, adapter, humanizer = await _build_stack(
        rng=ScriptedRandom(uniform_midpoint=True),
        default_typing_patience=1.0,
    )
    events: list[DaemonActivityWebhookPayload] = []
    humanizer.on_daemon_activity(events.append)
    try:
        now_ts = int(clock.wall_time())
        await _seed_contact(store, clock, PEER_ID, read_inbox_max_id=0)
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_v111",
                document_id=9111,
                access_hash=-9111,
                file_reference=b"ref-9111",
                updated_at=now_ts,
            )
        )
        await humanizer.start()

        # Validation: rejects negative, NaN, inf, bool on send_message / send_reaction / send_sticker.
        for bad_val in (-0.1, float("nan"), float("inf"), float("-inf"), True):
            with pytest.raises(ValueError, match="reading_pause_sec"):
                await humanizer.enqueue_send_message(
                    PEER_ID, [{"text": "hi"}], reading_pause_sec=bad_val
                )
            with pytest.raises(ValueError, match="reading_pause_sec"):
                await humanizer.enqueue_send_reaction(
                    PEER_ID, 1, "👍", reading_pause_sec=bad_val
                )
            with pytest.raises(ValueError, match="reading_pause_sec"):
                await humanizer.enqueue_send_sticker(
                    PEER_ID, "tg_doc_v111", reading_pause_sec=bad_val
                )

        # 1. Explicit reading_pause_sec > 0 executes exact reading_pause even when unread_chars == 0.
        events.clear()
        t_start = clock.now_mono
        r1 = await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "ок"}], mark_read=False, reading_pause_sec=3.0
        )
        await clock.advance_until(
            lambda: humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "reading_pause"
        )
        await clock.advance_until(lambda: len(client.sent_messages) == 1, max_time=10.0)
        assert (await store.get_outbound_job(r1.job_id)).status == "sent"  # type: ignore[union-attr]
        assert any(e.motor_phase == "reading_pause" for e in events)
        # 3.0s reading_pause + 0.6s min typing duration = 3.6s
        assert (client.sent_messages[0]["mono"] - t_start) == pytest.approx(3.6, abs=0.05)

        # 2. Explicit reading_pause_sec=0.0 skips reading_pause even when unread_chars > 0 (send_message, send_reaction, send_sticker).
        await _emit_peer_message(adapter, clock, PEER_ID, 300, "x" * 120)
        events.clear()
        t_skip_msg = clock.now_mono
        r2 = await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "ок"}], mark_read=False, reading_pause_sec=0.0
        )
        await clock.advance_until(lambda: len(client.sent_messages) == 2, max_time=5.0)
        assert (await store.get_outbound_job(r2.job_id)).status == "sent"  # type: ignore[union-attr]
        assert all(e.motor_phase != "reading_pause" for e in events)
        assert (client.sent_messages[1]["mono"] - t_skip_msg) == pytest.approx(0.6, abs=0.05)

        events.clear()
        t_skip_rxn = clock.now_mono
        r3 = await humanizer.enqueue_send_reaction(
            PEER_ID, 300, "🔥", mark_read=False, reading_pause_sec=0.0
        )
        await clock.advance_until(lambda: len(client.reaction_calls) == 1, max_time=5.0)
        assert (await store.get_outbound_job(r3.job_id)).status == "completed"  # type: ignore[union-attr]
        assert all(e.motor_phase != "reading_pause" for e in events)
        expected_tap = (REACTION_PAUSE_MIN_SEC + REACTION_PAUSE_MAX_SEC) / 2.0
        assert (client.reaction_calls[0]["mono"] - t_skip_rxn) == pytest.approx(expected_tap, abs=0.05)

        events.clear()
        t_skip_stk = clock.now_mono
        r4 = await humanizer.enqueue_send_sticker(
            PEER_ID, "tg_doc_v111", mark_read=False, reading_pause_sec=0.0
        )
        await clock.advance_until(lambda: len(client.sent_files) == 1, max_time=5.0)
        assert (await store.get_outbound_job(r4.job_id)).status == "sent"  # type: ignore[union-attr]
        assert all(e.motor_phase != "reading_pause" for e in events)
        expected_choose = (STICKER_CHOOSE_MIN_SEC + STICKER_CHOOSE_MAX_SEC) / 2.0
        assert (client.sent_files[0]["mono"] - t_skip_stk) == pytest.approx(expected_choose, abs=0.05)

        # 3. Legacy fallback when reading_pause_sec is omitted (None) still uses compute_reading_pause.
        events.clear()
        t_fallback = clock.now_mono
        r5 = await humanizer.enqueue_send_reaction(PEER_ID, 300, "👍", mark_read=True)
        await clock.advance_until(lambda: len(client.reaction_calls) == 2, max_time=15.0)
        assert (await store.get_outbound_job(r5.job_id)).status == "completed"  # type: ignore[union-attr]
        assert any(e.motor_phase == "reading_pause" for e in events)
        expected_fallback = compute_reading_pause(120, ScriptedRandom(uniform_midpoint=True))
        assert (client.reaction_calls[1]["mono"] - t_fallback) == pytest.approx(
            expected_fallback + expected_tap, abs=0.05
        )

        # 4. Pending pre_send_typing delay from mark_as_read is cancelled when send_message(..., reading_pause_sec=...) starts (no double-counting).
        await _emit_peer_message(adapter, clock, PEER_ID, 301, "long incoming")
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 301, hold_in_chat_sec=15.0, start_typing=True, typing_delay_sec=4.0
        )
        await clock.advance_until(
            lambda: humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "pre_typing_delay"
        )
        client.typing_events.clear()
        await clock.advance(0.5)
        t_msg_start = clock.now_mono
        r_nodup = await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "ок"}], mark_read=False, reading_pause_sec=2.0
        )
        await clock.advance_until(lambda: len(client.sent_messages) == 3, max_time=10.0)
        assert (await store.get_outbound_job(r_nodup.job_id)).status == "sent"  # type: ignore[union-attr]
        # Total time from enqueue is exactly 2.0s reading_pause + 0.6s typing = 2.6s (not 3.5s + 2.6s!).
        assert (client.sent_messages[2]["mono"] - t_msg_start) == pytest.approx(2.6, abs=0.05)
        # pre_send_typing was still in delay (not typing yet), so no spurious cancel before typing started.
        assert [ev[0] for ev in client.typing_events] == ["typing"]

        # 5. If pre_send_typing WAS already active and reading_pause_sec > 0 runs, cancel is emitted so typing stops during reading_pause.
        await _emit_peer_message(adapter, clock, PEER_ID, 302, "another msg")
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 302, hold_in_chat_sec=15.0, start_typing=True, typing_delay_sec=0.1
        )
        await clock.advance_until(
            lambda: any(ev[0] == "typing" for ev in client.typing_events[1:]), max_time=5.0
        )
        client.typing_events.clear()
        r_cancel_pre = await humanizer.enqueue_send_message(
            PEER_ID, [{"text": "ок"}], mark_read=False, reading_pause_sec=1.5
        )
        await clock.advance_until(lambda: len(client.sent_messages) == 4, max_time=10.0)
        assert (await store.get_outbound_job(r_cancel_pre.job_id)).status == "sent"  # type: ignore[union-attr]
        assert [ev[0] for ev in client.typing_events] == ["cancel", "typing"]
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


async def test_v111_async_listen_receipts_and_media_ingestion_speed() -> None:
    """Cadence Protocol v1.11: media_ingestion_speed validation, tap-play jitter, sequential cooldown, reactive ack memory, and safety cancellations."""
    clock, client, store, adapter, humanizer = await _build_stack(
        rng=ScriptedRandom(uniform_midpoint=True),
        default_typing_patience=1.0,
    )
    try:
        now_ts = int(clock.wall_time())
        await _seed_contact(store, clock, PEER_ID, read_inbox_max_id=0)
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_v111_media",
                document_id=9112,
                access_hash=-9112,
                file_reference=b"ref-9112",
                updated_at=now_ts,
            )
        )
        await humanizer.start()

        # 1. Validation: media_ingestion_speed rejects 0, negative, NaN, Inf, bool across tools.
        for bad_speed in (0.0, -1.0, float("nan"), float("inf"), float("-inf"), True):
            with pytest.raises(ValueError, match="media_ingestion_speed"):
                await humanizer.enqueue_mark_as_read(
                    PEER_ID, 1, media_ingestion_speed=bad_speed
                )
            with pytest.raises(ValueError, match="media_ingestion_speed"):
                await humanizer.enqueue_send_message(
                    PEER_ID, [{"text": "hi"}], media_ingestion_speed=bad_speed
                )
            with pytest.raises(ValueError, match="media_ingestion_speed"):
                await humanizer.enqueue_send_reaction(
                    PEER_ID, 1, "👍", media_ingestion_speed=bad_speed
                )
            with pytest.raises(ValueError, match="media_ingestion_speed"):
                await humanizer.enqueue_send_sticker(
                    PEER_ID, "tg_doc_v111_media", media_ingestion_speed=bad_speed
                )

        # Seed two playable peer messages (voice + video_note) and one non-playable photo.
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=PEER_ID,
                    msg_id=10,
                    sender_id=PEER_ID,
                    is_outgoing=False,
                    origin="peer",
                    media_type="voice",
                    media_meta=MediaMetadata(duration_sec=4.0),
                    timestamp=now_ts,
                    ingested_at=now_ts,
                ),
                MessageRecord(
                    chat_id=PEER_ID,
                    msg_id=11,
                    sender_id=PEER_ID,
                    is_outgoing=False,
                    origin="peer",
                    media_type="photo",
                    timestamp=now_ts + 1,
                    ingested_at=now_ts + 1,
                ),
                MessageRecord(
                    chat_id=PEER_ID,
                    msg_id=12,
                    sender_id=PEER_ID,
                    is_outgoing=False,
                    origin="peer",
                    media_type="video_note",
                    media_meta=MediaMetadata(duration_sec=6.0),
                    timestamp=now_ts + 2,
                    ingested_at=now_ts + 2,
                ),
            ]
        )

        # 2. mark_as_read with media_ingestion_speed=2.0 and long hold executes sequential ReadMessageContentsRequest.
        tap_mid = (LISTEN_TAP_PLAY_MIN_SEC + LISTEN_TAP_PLAY_MAX_SEC) / 2.0  # 1.0s
        jitter_mid = (LISTEN_COOLDOWN_JITTER_MIN_SEC + LISTEN_COOLDOWN_JITTER_MAX_SEC) / 2.0  # 0.4s
        t0 = clock.now_mono
        await humanizer.enqueue_mark_as_read(
            PEER_ID, 12, hold_in_chat_sec=20.0, media_ingestion_speed=2.0
        )
        await clock.advance_until(lambda: len(client.read_contents_calls) == 1, max_time=5.0)
        assert client.read_contents_calls[0][0] == [10]
        assert (client.read_contents_calls[0][1] - t0) == pytest.approx(tap_mid / 2.0, abs=0.05)

        # Next queued item (msg 12) waits duration(4.0)/2.0 + 0.4 = 2.4s before ReadMessageContentsRequest([12]).
        await clock.advance(2.0)
        assert len(client.read_contents_calls) == 1
        await clock.advance_until(lambda: len(client.read_contents_calls) == 2, max_time=5.0)
        assert client.read_contents_calls[1][0] == [12]
        assert (client.read_contents_calls[1][1] - client.read_contents_calls[0][1]) == pytest.approx(
            (4.0 / 2.0) + jitter_mid, abs=0.05
        )

        # 3. Reactive live-viewport ack during the same in_chat hold remembers media_ingestion_speed=2.0!
        # Wait for msg 12's 6.0/2.0 + 0.4 = 3.4s cooldown to complete cleanly first.
        await clock.advance(4.0)
        reactive_voice = MessageRecord(
            chat_id=PEER_ID,
            msg_id=13,
            sender_id=PEER_ID,
            is_outgoing=False,
            origin="peer",
            media_type="voice",
            media_meta=MediaMetadata(duration_sec=2.0),
            timestamp=now_ts + 10,
            ingested_at=now_ts + 10,
        )
        await store.upsert_message(reactive_voice)
        t_reactive = clock.now_mono
        await humanizer.on_peer_message(PEER_ID, reactive_voice)
        await clock.advance_until(lambda: len(client.read_contents_calls) == 3, max_time=5.0)
        assert client.read_contents_calls[2][0] == [13]
        reactive_ack_mid = (REACTIVE_READ_ACK_MIN_SEC + REACTIVE_READ_ACK_MAX_SEC) / 2.0
        assert (client.read_contents_calls[2][1] - t_reactive) == pytest.approx(
            reactive_ack_mid + (tap_mid / 2.0), abs=0.05
        )

        # 4. Mandatory cancellation on leave_chat (and verify speed resets to default 1.25 next session).
        await clock.advance(2.0)
        voice_leave = MessageRecord(
            chat_id=PEER_ID,
            msg_id=14,
            sender_id=PEER_ID,
            is_outgoing=False,
            origin="peer",
            media_type="voice",
            media_meta=MediaMetadata(duration_sec=5.0),
            timestamp=now_ts + 15,
            ingested_at=now_ts + 15,
        )
        await store.upsert_message(voice_leave)
        await humanizer.on_peer_message(PEER_ID, voice_leave)
        # Let reactive ack fire (0.2s), enqueueing listen receipt [14], then close immediately via leave_chat before tap_jitter completes!
        await clock.advance(0.25)
        assert any(cid == PEER_ID and mid == 14 for cid, mid, _ in client.read_acks)
        assert len(client.read_contents_calls) == 3
        await humanizer.leave_chat(PEER_ID, after_sec=0.0)
        await clock.advance(5.0)
        assert len(client.read_contents_calls) == 3
        assert humanizer._chats[PEER_ID].media_ingestion_speed == DEFAULT_MEDIA_INGESTION_SPEED

        # 5. Mandatory cancellation on viewport hold expiry (omitted speed defaults to 1.25).
        await store.upsert_message(
            MessageRecord(
                chat_id=PEER_ID,
                msg_id=15,
                sender_id=PEER_ID,
                is_outgoing=False,
                origin="peer",
                media_type="voice",
                media_meta=MediaMetadata(duration_sec=3.0),
                timestamp=now_ts + 20,
                ingested_at=now_ts + 20,
            )
        )
        # Hold is 0.4s, while tap_jitter at default speed 1.25 is 1.0/1.25 = 0.8s -> hold expires first!
        await humanizer.enqueue_mark_as_read(PEER_ID, 15, hold_in_chat_sec=0.4)
        await clock.advance(2.0)
        assert humanizer._chats[PEER_ID].in_chat is False
        assert len(client.read_contents_calls) == 3

        # 6. Mandatory cancellation on human_takeover.
        await store.upsert_message(
            MessageRecord(
                chat_id=PEER_ID,
                msg_id=16,
                sender_id=PEER_ID,
                is_outgoing=False,
                origin="peer",
                media_type="voice",
                media_meta=MediaMetadata(duration_sec=4.0),
                timestamp=now_ts + 25,
                ingested_at=now_ts + 25,
            )
        )
        await humanizer.enqueue_mark_as_read(PEER_ID, 16, hold_in_chat_sec=10.0)
        await clock.advance(0.2)
        await humanizer.on_human_takeover(PEER_ID, "outgoing_message")
        await clock.advance(5.0)
        assert len(client.read_contents_calls) == 3

        # 7. Mandatory cancellation on cancel_outbound_jobs (pause_autonomy).
        await store.upsert_message(
            MessageRecord(
                chat_id=PEER_ID,
                msg_id=17,
                sender_id=PEER_ID,
                is_outgoing=False,
                origin="peer",
                media_type="video_note",
                media_meta=MediaMetadata(duration_sec=4.0),
                timestamp=now_ts + 30,
                ingested_at=now_ts + 30,
            )
        )
        await humanizer.enqueue_mark_as_read(PEER_ID, 17, hold_in_chat_sec=10.0)
        await clock.advance(0.2)
        await humanizer.cancel_outbound_jobs(PEER_ID, reason="pause_autonomy")
        await clock.advance(5.0)
        assert len(client.read_contents_calls) == 3
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()
