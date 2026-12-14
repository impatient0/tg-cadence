"""Unit tests for M1.1c SQLite WAL + trigram FTS5 store and `contact` CLI commands."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from pathlib import Path

import pytest

from tg_cadence.cli import main
from tg_cadence.config import Settings
from tg_cadence.db import ChatNotAllowedError, DenylistedChatError, SqliteStore
from tg_cadence.models import (
    IMMUTABLE_DENYLIST_CHAT_IDS,
    MediaMetadata,
    MessageReaction,
    MessageRecord,
    OutboundBubble,
    OutboundJobRecord,
    StickerRecord,
)


def _msg(
    chat_id: int,
    msg_id: int,
    *,
    is_outgoing: bool = False,
    origin: str = "peer",
    text: str | None = "hello",
    media_type: str | None = None,
    media_meta: MediaMetadata | None = None,
    reply_to_msg_id: int | None = None,
    timestamp: int = 1_700_000_000,
    ingested_at: int | None = None,
) -> MessageRecord:
    return MessageRecord(
        chat_id=chat_id,
        msg_id=msg_id,
        sender_id=chat_id if not is_outgoing else 999,
        is_outgoing=is_outgoing,
        origin=origin,  # type: ignore[arg-type]
        text=text,
        media_type=media_type,
        media_meta=media_meta,
        reply_to_msg_id=reply_to_msg_id,
        timestamp=timestamp,
        ingested_at=timestamp if ingested_at is None else ingested_at,
    )


async def test_schema_pragmas_parent_dir_creation_and_idempotency(tmp_path: Path) -> None:
    db_file = tmp_path / "nested" / "state" / "messages.db"
    async with SqliteStore(db_file) as store:
        assert db_file.is_file()
        async with store.connection.execute("PRAGMA journal_mode;") as cur:
            row = await cur.fetchone()
            assert row is not None and str(row[0]).lower() == "wal"
        async with store.connection.execute("PRAGMA foreign_keys;") as cur:
            row = await cur.fetchone()
            assert row is not None and row[0] == 1
        async with store.connection.execute("PRAGMA busy_timeout;") as cur:
            row = await cur.fetchone()
            assert row is not None and row[0] == 5000

        async with store.connection.execute(
            "SELECT name FROM sqlite_master WHERE type IN ('table', 'index', 'trigger')"
        ) as cur:
            objects = {r[0] for r in await cur.fetchall()}
        assert {
            "contacts",
            "messages",
            "messages_fts",
            "outbound_jobs",
            "idx_messages_chat_msgid",
            "idx_messages_chat_ts",
            "idx_messages_ts",
            "idx_outbound_jobs_chat_status",
            "messages_ai",
            "messages_ad",
            "messages_au",
        }.issubset(objects)

        await store.upsert_contact(101, display_name="Alice", now=100)

    # Re-opening existing DB is idempotent and preserves rows + connection PRAGMAs.
    async with SqliteStore(db_file) as store2:
        contact = await store2.get_contact(101)
        assert contact is not None
        assert contact.display_name == "Alice"
        async with store2.connection.execute("PRAGMA foreign_keys;") as cur:
            assert (await cur.fetchone())[0] == 1


async def test_fts5_trigger_sync_across_insert_conflict_update_and_delete() -> None:
    async with SqliteStore(":memory:") as store:
        await store.upsert_contact(101, display_name="Alice", now=100)
        await store.upsert_message(
            _msg(101, 1, text="Первое сообщение о встрече", origin="daemon", is_outgoing=True, timestamp=100)
        )
        await store.upsert_message(
            _msg(
                101,
                2,
                text=None,
                media_type="voice",
                media_meta=MediaMetadata(duration_sec=14, size_bytes=4096),
                timestamp=101,
            )
        )

        # Conflict update preserving known origin when backfill passes origin='unknown'
        await store.upsert_message(
            _msg(101, 1, text="Обновленное сообщение про договор", origin="unknown", is_outgoing=True, timestamp=100)
        )
        # Replacing NULL text with caption and vice versa
        await store.upsert_message(
            _msg(
                101,
                2,
                text="Добавлена подпись к голосу",
                media_type="voice",
                media_meta=MediaMetadata(duration_sec=14, size_bytes=4096),
                timestamp=101,
            )
        )
        await store.upsert_message(
            _msg(
                101,
                2,
                text=None,
                media_type="voice",
                media_meta=MediaMetadata(duration_sec=14, size_bytes=4096),
                timestamp=101,
            )
        )

        chat = await store.read_chat(101)
        assert chat.messages[0].origin == "daemon"
        assert chat.messages[0].text == "Обновленное сообщение про договор"
        assert chat.messages[1].media_meta == MediaMetadata(duration_sec=14, size_bytes=4096)

        old_hits = await store.search_chat_history(101, "встрече")
        assert old_hits.matches == []
        new_hits = await store.search_chat_history(101, "договор")
        assert [m.msg_id for m in new_hits.matches] == [1]

        # Delete from messages and verify FTS5 trigger cleanup + SQLite FTS5 integrity-check
        await store.connection.execute("DELETE FROM messages WHERE chat_id = ? AND msg_id = ?", (101, 1))
        await store.connection.commit()

        after_delete = await store.search_chat_history(101, "договор")
        assert after_delete.matches == []
        await store.connection.execute("INSERT INTO messages_fts(messages_fts) VALUES('integrity-check')")


async def test_search_cyrillic_latin_fts5_short_like_special_chars_and_chat_isolation() -> None:
    async with SqliteStore(":memory:") as store:
        await store.upsert_contact(101, display_name="Alice", now=100)
        await store.upsert_contact(202, display_name="Other", now=100)

        await store.upsert_messages(
            [
                _msg(101, 1, text="Привет, давай встретимся в четверг!", timestamp=100),
                _msg(101, 2, text="Ёжик любит кофе", timestamp=101),
                _msg(101, 3, text="Hello World from Berlin", timestamp=102),
                _msg(101, 4, text='Special "quoted" foo-bar: (AND/OR/NOT) *test* --- NEAR', timestamp=103),
                _msg(101, 5, text="100% pass_rate and path\\file", timestamp=104),
                _msg(101, 6, text="OK!", timestamp=105),
                # Other chat containing overlapping terms (must never leak to chat 101)
                _msg(202, 1, text="Привет из секретного чата 202!", timestamp=106),
            ]
        )

        # >= 3 char Cyrillic FTS5 trigram substring + case-insensitive
        res_ru = await store.search_chat_history(101, "четв")
        assert [m.msg_id for m in res_ru.matches] == [1]
        assert "четверг" in res_ru.matches[0].snippet

        res_yo = await store.search_chat_history(101, "ЁЖИ")
        assert [m.msg_id for m in res_yo.matches] == [2]

        # >= 3 char Latin FTS5 trigram
        res_en = await store.search_chat_history(101, "WORL")
        assert [m.msg_id for m in res_en.matches] == [3]

        # FTS5 syntax / punctuation / NUL safety
        for tricky in ('"quoted"', "foo-bar:", "(AND/OR/NOT)", "*test*", "---", "NEAR"):
            res_special = await store.search_chat_history(101, tricky)
            assert [m.msg_id for m in res_special.matches] == [4]

        assert (await store.search_chat_history(101, "foo\x00bar")).matches == []
        assert (await store.search_chat_history(101, "   ")).matches == []

        # < 3 char Cyrillic + Latin case-insensitive LIKE fallback (via SQLite casefold UDF)
        res_short_ru = await store.search_chat_history(101, "пр")
        assert [m.msg_id for m in res_short_ru.matches] == [1]
        res_short_ru_upper = await store.search_chat_history(101, "  ПР  ")
        assert [m.msg_id for m in res_short_ru_upper.matches] == [1]
        res_short_yo = await store.search_chat_history(101, "ёж")
        assert [m.msg_id for m in res_short_yo.matches] == [2]
        res_short_en = await store.search_chat_history(101, "ok")
        assert [m.msg_id for m in res_short_en.matches] == [6]

        # LIKE wildcards (%, _, \) must be escaped cleanly
        assert [m.msg_id for m in (await store.search_chat_history(101, "%")).matches] == [5]
        assert [m.msg_id for m in (await store.search_chat_history(101, "_")).matches] == [5]
        assert [m.msg_id for m in (await store.search_chat_history(101, "\\")).matches] == [5]

        # Strict per-chat isolation
        res_other = await store.search_chat_history(202, "Привет")
        assert [m.msg_id for m in res_other.matches] == [1]
        res_101_secret = await store.search_chat_history(101, "секретного")
        assert res_101_secret.matches == []


@pytest.mark.parametrize("blocked_id", [*sorted(IMMUTABLE_DENYLIST_CHAT_IDS), 999888777])
async def test_denylist_guards_across_writes_reads_and_multi_chat_queries(blocked_id: int) -> None:
    owner_id = 999888777
    async with SqliteStore(":memory:", owner_user_id=owner_id) as store:
        await store.upsert_contact(101, display_name="Safe Contact", now=100)
        await store.upsert_message(_msg(101, 1, text="safe", timestamp=100))

        with pytest.raises(DenylistedChatError):
            await store.upsert_contact(blocked_id, display_name="Blocked")
        with pytest.raises(DenylistedChatError):
            await store.upsert_message(_msg(blocked_id, 1, text="OTP 12345"))
        # Batch reject is atomic: safe message 2 must not persist alongside blocked_id
        with pytest.raises(DenylistedChatError):
            await store.upsert_messages([_msg(101, 2, text="batch"), _msg(blocked_id, 1, text="OTP")])
        assert len((await store.read_chat(101)).messages) == 1

        with pytest.raises(DenylistedChatError):
            await store.create_outbound_job(
                OutboundJobRecord(
                    job_id="job-bad",
                    chat_id=blocked_id,
                    job_type="mark_as_read",
                    status="queued",
                    created_at=100,
                    updated_at=100,
                )
            )
        with pytest.raises(DenylistedChatError):
            await store.advance_read_inbox_max_id(blocked_id, 5)
        with pytest.raises(DenylistedChatError):
            await store.record_human_activity(blocked_id, 100)

        with pytest.raises(DenylistedChatError):
            await store.get_contact(blocked_id)
        with pytest.raises(DenylistedChatError):
            await store.read_chat(blocked_id)
        with pytest.raises(DenylistedChatError):
            await store.search_chat_history(blocked_id, "123")
        with pytest.raises(DenylistedChatError):
            await store.list_active_outbound_jobs(chat_id=blocked_id)

        # Even if a denylisted row were manually planted via raw SQL, targeted & list queries block it.
        await store.connection.execute(
            """
            INSERT INTO contacts (chat_id, display_name, created_at, updated_at)
            VALUES (?, 'Planted', 100, 100)
            """,
            (blocked_id,),
        )
        await store.connection.execute(
            """
            INSERT INTO outbound_jobs (
                job_id, chat_id, job_type, status, created_at, updated_at
            ) VALUES ('planted-job', ?, 'mark_as_read', 'queued', 100, 100)
            """,
            (blocked_id,),
        )
        await store.connection.commit()

        with pytest.raises(DenylistedChatError):
            await store.get_outbound_job("planted-job")
        with pytest.raises(DenylistedChatError):
            await store.update_outbound_job("planted-job", status="cancelled")

        listed_contacts = await store.list_contacts()
        assert [c.chat_id for c in listed_contacts] == [101]
        active_jobs = await store.list_active_outbound_jobs()
        assert active_jobs == []
        inbox = await store.get_inbox_status(chat_ids=[blocked_id, 101])
        assert [d.chat_id for d in inbox.dialogs] == [101]


async def test_contact_crud_policy_preservation_and_human_activity() -> None:
    async with SqliteStore(":memory:", human_takeover_cooldown_sec=1200) as store:
        c1 = await store.upsert_contact(101, display_name="Alice", username="alice_s", read_inbox_max_id=10, now=100)
        assert c1.username == "alice_s"
        assert c1.read_inbox_max_id == 10
        assert c1.last_human_activity_at is None
        assert c1.last_human_message_at is None

        # Subsequent sync upsert updates profile & monotonically keeps read_inbox_max_id without clearing username
        c1 = await store.upsert_contact(101, display_name="Alice Smith", read_inbox_max_id=5, now=300)
        assert c1.display_name == "Alice Smith"
        assert c1.username == "alice_s"
        assert c1.read_inbox_max_id == 10

        c2 = await store.upsert_contact(202, display_name="Bob", now=450)
        assert [c.chat_id for c in await store.list_contacts()] == [101, 202]

        # record_human_activity tracks monotonic timestamp and optional human message timestamp
        c1 = await store.record_human_activity(101, 500, is_human_message=True, now=501)
        assert c1 is not None
        assert c1.last_human_activity_at == 500
        assert c1.last_human_message_at == 500
        c1_back = await store.record_human_activity(101, 450, is_human_message=True, now=502)
        assert c1_back is not None
        assert c1_back.last_human_activity_at == 500
        assert c1_back.last_human_message_at == 500
        assert c2.chat_id == 202


async def test_unread_count_read_chat_pagination_and_outbound_draft_context() -> None:
    async with SqliteStore(":memory:", human_takeover_cooldown_sec=1200) as store:
        await store.upsert_contact(101, display_name="Alice", read_inbox_max_id=3, now=100)
        await store.record_human_activity(101, 1000, now=1000)

        # Insert 10 messages (1..10): outgoing msgs must never count as unread
        msgs = [
            _msg(
                101,
                i,
                is_outgoing=(i % 3 == 0),
                origin="daemon" if i % 3 == 0 else "peer",
                text=f"msg {i}",
                timestamp=900 + i,
            )
            for i in range(1, 11)
        ]
        await store.upsert_messages(msgs)

        # Ingest never advances read_inbox_max_id
        contact = await store.get_contact(101)
        assert contact is not None and contact.read_inbox_max_id == 3

        # Incoming msgs with msg_id > 3 are: 4, 5, 7, 8, 10 -> 5 unread
        latest = await store.read_chat(101, limit=4, now=1500)
        assert latest.unread_count == 5
        assert latest.human_active_in_chat_recently is True
        assert [m.msg_id for m in latest.messages] == [7, 8, 9, 10]
        assert latest.has_more is True
        assert latest.next_before_msg_id == 7
        assert latest.next_after_msg_id is None

        # Cooldown boundary: at 1000 + 1200 = 2200, human_active_in_chat_recently expires
        expired = await store.read_chat(101, limit=4, now=2200)
        assert expired.human_active_in_chat_recently is False

        # Page backwards through full history without skips or duplicates
        page2 = await store.read_chat(101, limit=4, before_msg_id=latest.next_before_msg_id)
        assert [m.msg_id for m in page2.messages] == [3, 4, 5, 6]
        assert page2.has_more is True
        assert page2.next_before_msg_id == 3
        assert page2.next_after_msg_id is None

        page3 = await store.read_chat(101, limit=4, before_msg_id=page2.next_before_msg_id)
        assert [m.msg_id for m in page3.messages] == [1, 2]
        assert page3.has_more is False
        assert page3.next_before_msg_id is None
        assert page3.next_after_msg_id is None

        # Advance read watermark monotonically
        await store.advance_read_inbox_max_id(101, 8, now=1510)
        await store.advance_read_inbox_max_id(101, 5, now=1511)  # ignored regression
        assert (await store.read_chat(101, limit=2)).unread_count == 1  # only msg 10

        # around_msg_id middle, start edge, end edge
        around_mid = await store.read_chat(101, limit=5, around_msg_id=6)
        assert [m.msg_id for m in around_mid.messages] == [4, 5, 6, 7, 8]
        assert around_mid.has_more is True
        assert around_mid.next_before_msg_id == 4
        assert around_mid.next_after_msg_id is None

        around_start = await store.read_chat(101, limit=5, around_msg_id=1)
        assert [m.msg_id for m in around_start.messages] == [1, 2, 3, 4, 5]
        assert around_start.has_more is False
        assert around_start.next_before_msg_id is None
        assert around_start.next_after_msg_id is None

        around_end = await store.read_chat(101, limit=5, around_msg_id=10)
        assert [m.msg_id for m in around_end.messages] == [6, 7, 8, 9, 10]
        assert around_end.has_more is True
        assert around_end.next_after_msg_id is None

        # Validation checks
        with pytest.raises(ValueError):
            await store.read_chat(101, limit=0)
        with pytest.raises(ValueError):
            await store.read_chat(101, before_msg_id=5, around_msg_id=5)

        # Outbound jobs: aborted draft splitting + active job + suppression after newer delivery
        aborted_job = OutboundJobRecord(
            job_id="job-aborted",
            chat_id=101,
            job_type="send_message",
            bubbles=[OutboundBubble(text="First bubble"), OutboundBubble(text="Second bubble"), OutboundBubble(text="Third bubble")],
            status="aborted_new_message",
            sent_msg_ids=[9001],
            created_at=2000,
            updated_at=2005,
        )
        await store.create_outbound_job(aborted_job)
        await store.upsert_message(
            _msg(101, 9001, is_outgoing=True, origin="daemon", text="First bubble", timestamp=2005)
        )
        queued_job = OutboundJobRecord(
            job_id="job-queued",
            chat_id=101,
            job_type="send_message",
            bubbles=[OutboundBubble(text="Retry bubble")],
            status="queued",
            created_at=2006,
            updated_at=2006,
        )
        await store.create_outbound_job(queued_job)

        with_draft = await store.read_chat(101)
        assert with_draft.active_outbound_job is not None
        assert with_draft.active_outbound_job.job_id == "job-queued"
        assert with_draft.last_aborted_draft is not None
        assert with_draft.last_aborted_draft.job_id == "job-aborted"
        assert with_draft.last_aborted_draft.sent_bubbles == ["First bubble"]
        assert with_draft.last_aborted_draft.unsent_bubbles == ["Second bubble", "Third bubble"]

        # Completing the queued job as 'sent' clears active_outbound_job and supersedes last_aborted_draft
        await store.update_outbound_job("job-queued", status="sent", sent_msg_ids=[9002], updated_at=2010)
        after_sent = await store.read_chat(101)
        assert after_sent.active_outbound_job is None
        assert after_sent.last_aborted_draft is None


async def test_get_inbox_status_filters_media_preview_and_cursor_pagination() -> None:
    async with SqliteStore(":memory:", human_takeover_cooldown_sec=1200) as store:
        await store.upsert_contact(101, display_name="Alice", now=100)
        await store.upsert_contact(102, display_name="Bob", now=100)
        await store.upsert_contact(103, display_name="Charlie", now=100)
        await store.upsert_contact(105, display_name="No Messages", now=100)

        # Same timestamp tie on 101 and 102 -> chat_id DESC orders 102 before 101
        await store.upsert_message(
            _msg(
                101,
                10,
                is_outgoing=False,
                origin="peer",
                text=None,
                media_type="voice",
                media_meta=MediaMetadata(duration_sec=14.2),
                timestamp=2000,
            )
        )
        await store.upsert_message(_msg(102, 20, is_outgoing=True, origin="human", text="Sent reply", timestamp=2000))
        await store.upsert_message(_msg(103, 30, is_outgoing=False, origin="peer", text="Earlier note", timestamp=1500))

        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="job-101",
                chat_id=101,
                job_type="mark_as_read",
                status="in_progress",
                created_at=2001,
                updated_at=2001,
            )
        )

        # Page through all dialogs with limit=2 (4 dialogs total: 102, 101, 103, 105)
        page1 = await store.get_inbox_status(limit=2, preview_chars=120)
        assert [d.chat_id for d in page1.dialogs] == [102, 101]
        assert page1.next_cursor is not None
        assert page1.dialogs[1].last_message_preview == "[voice, 14s]"
        assert page1.dialogs[1].has_pending_outbound is True
        assert page1.dialogs[1].unread_count == 1
        assert page1.dialogs[0].unread_count == 0

        page2 = await store.get_inbox_status(limit=2, cursor=page1.next_cursor)
        assert [d.chat_id for d in page2.dialogs] == [103, 105]
        assert page2.next_cursor is None
        assert page2.dialogs[1].last_message_preview is None

        # Filters: unread_only, chat_ids, since, include_preview=False
        unread = await store.get_inbox_status(unread_only=True)
        assert [d.chat_id for d in unread.dialogs] == [101, 103]

        no_preview = await store.get_inbox_status(include_preview=False)
        assert [d.chat_id for d in no_preview.dialogs] == [102, 101, 103, 105]
        assert all(d.last_message_preview is None for d in no_preview.dialogs)

        since_1800 = await store.get_inbox_status(since=1800)
        assert [d.chat_id for d in since_1800.dialogs] == [102, 101]

        scoped = await store.get_inbox_status(chat_ids=[103, 105])
        assert [d.chat_id for d in scoped.dialogs] == [103, 105]

        short_preview = await store.get_inbox_status(chat_ids=[103], preview_chars=10)
        assert short_preview.dialogs[0].last_message_preview == "Earlier..."

        for bad_cursor in ("", "not-valid-base64!", "A", "eyJiYWQiOjF9"):
            with pytest.raises(ValueError, match="cursor"):
                await store.get_inbox_status(cursor=bad_cursor)

        # read_chat without a pre-existing contact row returns empty summary
        unknown_chat = await store.read_chat(777888)
        assert unknown_chat.display_name == "777888"
        assert unknown_chat.messages == []
        assert unknown_chat.has_more is False
        assert unknown_chat.next_after_msg_id is None


async def test_read_chat_after_msg_id_forward_pagination_and_validation() -> None:
    async with SqliteStore(":memory:", owner_user_id=999000) as store:
        await store.upsert_contact(101, display_name="Alice", now=100)
        await store.upsert_contact(102, display_name="Empty", now=100)
        await store.upsert_messages([_msg(101, i, text=f"msg {i}", timestamp=1000 + i) for i in range(1, 11)])

        # Multi-page forward catch-up strictly ascending from after_msg_id=0
        p1 = await store.read_chat(101, limit=3, after_msg_id=0)
        assert [m.msg_id for m in p1.messages] == [1, 2, 3]
        assert p1.has_more is True
        assert p1.next_after_msg_id == 3
        assert p1.next_before_msg_id is None

        p2 = await store.read_chat(101, limit=3, after_msg_id=p1.next_after_msg_id)
        assert [m.msg_id for m in p2.messages] == [4, 5, 6]
        assert p2.has_more is True
        assert p2.next_after_msg_id == 6
        assert p2.next_before_msg_id is None

        p3 = await store.read_chat(101, limit=3, after_msg_id=p2.next_after_msg_id)
        assert [m.msg_id for m in p3.messages] == [7, 8, 9]
        assert p3.has_more is True
        assert p3.next_after_msg_id == 9
        assert p3.next_before_msg_id is None

        p4 = await store.read_chat(101, limit=3, after_msg_id=p3.next_after_msg_id)
        assert [m.msg_id for m in p4.messages] == [10]
        assert p4.has_more is False
        assert p4.next_after_msg_id is None
        assert p4.next_before_msg_id is None

        # Exact page boundary (remaining == limit) yields has_more=False and next_after_msg_id=None
        exact = await store.read_chat(101, limit=4, after_msg_id=6)
        assert [m.msg_id for m in exact.messages] == [7, 8, 9, 10]
        assert exact.has_more is False
        assert exact.next_after_msg_id is None
        assert exact.next_before_msg_id is None

        # Empty delta (at latest, past latest, and empty chat)
        for chat_id, cursor in ((101, 10), (101, 999), (102, 0)):
            empty = await store.read_chat(chat_id, limit=5, after_msg_id=cursor)
            assert empty.messages == []
            assert empty.has_more is False
            assert empty.next_after_msg_id is None
            assert empty.next_before_msg_id is None

        # Mutual exclusivity across all combinations
        for kwargs in (
            {"before_msg_id": 5, "after_msg_id": 5},
            {"around_msg_id": 5, "after_msg_id": 5},
            {"before_msg_id": 5, "around_msg_id": 5, "after_msg_id": 5},
        ):
            with pytest.raises(ValueError):
                await store.read_chat(101, **kwargs)

        # Bool and non-integer after_msg_id rejection
        for bad_after in (True, False, "5", 5.5):
            with pytest.raises(ValueError, match="after_msg_id must be an integer"):
                await store.read_chat(101, after_msg_id=bad_after)  # type: ignore[arg-type]

        # Denylist enforcement still applies
        for blocked in (*sorted(IMMUTABLE_DENYLIST_CHAT_IDS), 999000):
            with pytest.raises(DenylistedChatError):
                await store.read_chat(blocked, after_msg_id=0)


async def test_outbound_job_crud_and_fifo_ordering() -> None:
    async with SqliteStore(":memory:") as store:
        j1 = OutboundJobRecord(
            job_id="j1",
            chat_id=101,
            job_type="send_message",
            bubbles=[OutboundBubble(text="one"), OutboundBubble(text="two")],
            status="queued",
            created_at=100,
            updated_at=100,
        )
        j2 = OutboundJobRecord(
            job_id="j2",
            chat_id=101,
            job_type="mark_as_read",
            up_to_msg_id=50,
            status="in_progress",
            created_at=100,
            updated_at=101,
        )
        j3 = OutboundJobRecord(
            job_id="j3",
            chat_id=202,
            job_type="send_message",
            bubbles=[OutboundBubble(text="hi")],
            status="queued",
            created_at=102,
            updated_at=102,
        )
        await store.create_outbound_job(j1)
        await store.create_outbound_job(j2)
        await store.create_outbound_job(j3)

        assert [j.job_id for j in await store.list_active_outbound_jobs()] == ["j1", "j2", "j3"]
        assert [j.job_id for j in await store.list_active_outbound_jobs(chat_id=101)] == ["j1", "j2"]

        updated = await store.update_outbound_job(
            "j1",
            status="aborted_human_takeover",
            sent_msg_ids=[700],
            error="owner replied",
            updated_at=110,
        )
        assert updated is not None
        assert updated.status == "aborted_human_takeover"
        assert updated.sent_msg_ids == [700]
        assert updated.error == "owner replied"

        fetched = await store.get_outbound_job("j1")
        assert fetched == updated
        assert await store.get_outbound_job("missing") is None
        assert [j.job_id for j in await store.list_active_outbound_jobs(chat_id=101)] == ["j2"]


def test_cli_contact_list_and_error_safety(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.chdir(tmp_path)
    for key in ("DB_PATH", "MCP_SECRET", "OWNER_USER_ID", "TG_CADENCE_CONFIG_TOML"):
        monkeypatch.delenv(key, raising=False)

    db_path = tmp_path / "db" / "cadence.db"
    env_file = tmp_path / "test.env"
    env_file.write_text(
        f"DB_PATH={db_path}\nOWNER_USER_ID=555666\nMCP_SECRET={'s' * 32}\n",
        encoding="utf-8",
    )

    # List on uninitialized DB prints human message & empty JSON array without creating DB file
    assert main(["--env-file", str(env_file), "contact", "list"]) == 0
    assert "No contacts found" in capsys.readouterr().out
    assert main(["--env-file", str(env_file), "contact", "list", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == []
    assert not db_path.exists()

    # Retired 'contact set' and '--include-ignored' flag are rejected cleanly.
    with pytest.raises(SystemExit) as set_exc:
        main(["--env-file", str(env_file), "contact", "set", "123456", "--display-name", "Alice"])
    assert set_exc.value.code != 0
    with pytest.raises(SystemExit) as ign_exc:
        main(["--env-file", str(env_file), "contact", "list", "--include-ignored"])
    assert ign_exc.value.code != 0
    capsys.readouterr()

    # Populate pure-mirror contacts via SqliteStore
    async def _seed() -> None:
        async with SqliteStore(db_path, owner_user_id=555666) as store:
            await store.upsert_contact(
                123456, display_name="Alice Smith", username="alice_s", read_inbox_max_id=12, now=100
            )
            await store.record_human_activity(123456, 250, is_human_message=True, now=250)
            await store.upsert_contact(999, display_name="Bob", now=100)

    asyncio.run(_seed())

    assert main(["--env-file", str(env_file), "contact", "list"]) == 0
    table_out = capsys.readouterr().out
    assert "999" in table_out
    assert "Alice Smith" in table_out
    for retired_tok in ("allow_write=", "ignored=", "paused=", "tags=", "peer_id=", "typing_patience="):
        assert retired_tok not in table_out

    assert main(["--env-file", str(env_file), "contact", "list", "--json"]) == 0
    listed = {c["chat_id"]: c for c in json.loads(capsys.readouterr().out)}
    assert set(listed.keys()) == {999, 123456}
    assert set(listed[123456].keys()) == {
        "chat_id",
        "username",
        "display_name",
        "read_inbox_max_id",
        "last_human_activity_at",
        "last_human_message_at",
        "created_at",
        "updated_at",
    }
    assert listed[123456]["last_human_message_at"] == 250

    # Secret validation error never leaks secret value to stderr or stdout
    short_secret = "do-not-leak-this-secret"
    bad_env = tmp_path / "bad.env"
    bad_env.write_text(f"DB_PATH={db_path}\nMCP_SECRET={short_secret}\n", encoding="utf-8")
    assert main(["--env-file", str(bad_env), "contact", "list"]) != 0
    cap_bad = capsys.readouterr()
    assert cap_bad.out == ""
    assert short_secret not in cap_bad.err
    assert "32 bytes" in cap_bad.err


async def test_fresh_schema_has_pure_mirror_contacts_and_open_job_type() -> None:
    async with SqliteStore(":memory:") as store:
        async with store.connection.execute("PRAGMA table_info(contacts)") as cur:
            contact_cols = {row["name"] for row in await cur.fetchall()}
        assert contact_cols == {
            "chat_id",
            "username",
            "display_name",
            "read_inbox_max_id",
            "last_human_activity_at",
            "last_human_message_at",
            "created_at",
            "updated_at",
        }

        async with store.connection.execute("PRAGMA table_info(outbound_jobs)") as cur:
            job_cols = {row["name"] for row in await cur.fetchall()}
        assert {"patience", "payload_json"}.issubset(job_cols)
        assert "abort_on_new_message" not in job_cols

        async with store.connection.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'outbound_jobs'"
        ) as cur:
            table_sql = (await cur.fetchone())["sql"]
        assert "job_type IN" not in table_sql

        # Open job_type accepts future action types at SQLite layer without table rebuild.
        await store.connection.execute(
            """
            INSERT INTO outbound_jobs (
                job_id, chat_id, job_type, payload_json, patience, status, created_at, updated_at
            ) VALUES ('future-1', 101, 'reaction', '{"emoji":"👍"}', 0.5, 'queued', 100, 100)
            """
        )
        await store.connection.commit()


async def test_m1_schema_migration_preserves_rows_and_is_idempotent(tmp_path: Path) -> None:
    db_file = tmp_path / "m1_legacy.db"
    m1_schema = """
    CREATE TABLE contacts (
        chat_id                INTEGER PRIMARY KEY,
        username               TEXT,
        display_name           TEXT NOT NULL,
        tags_json              TEXT NOT NULL DEFAULT '[]',
        external_peer_id       TEXT,
        ignored                INTEGER NOT NULL DEFAULT 0 CHECK (ignored IN (0, 1)),
        allow_write            INTEGER NOT NULL DEFAULT 0 CHECK (allow_write IN (0, 1)),
        autonomy_paused        INTEGER NOT NULL DEFAULT 0 CHECK (autonomy_paused IN (0, 1)),
        autonomy_paused_reason TEXT,
        read_inbox_max_id      INTEGER NOT NULL DEFAULT 0,
        last_human_activity_at INTEGER,
        created_at             INTEGER NOT NULL,
        updated_at             INTEGER NOT NULL
    );
    CREATE TABLE outbound_jobs (
        job_id               TEXT PRIMARY KEY,
        chat_id              INTEGER NOT NULL,
        job_type             TEXT NOT NULL CHECK (job_type IN ('send_message', 'mark_as_read')),
        bubbles_json         TEXT,
        up_to_msg_id         INTEGER,
        mark_read            INTEGER NOT NULL DEFAULT 1 CHECK (mark_read IN (0, 1)),
        abort_on_new_message INTEGER NOT NULL DEFAULT 1 CHECK (abort_on_new_message IN (0, 1)),
        reply_to_msg_id      INTEGER,
        status               TEXT NOT NULL CHECK (status IN (
                                 'queued', 'in_progress', 'sent', 'completed',
                                 'aborted_new_message', 'aborted_human_takeover',
                                 'cancelled', 'failed'
                             )),
        sent_msg_ids_json    TEXT NOT NULL DEFAULT '[]',
        error                TEXT,
        created_at           INTEGER NOT NULL,
        updated_at           INTEGER NOT NULL
    );
    CREATE INDEX idx_outbound_jobs_chat_status ON outbound_jobs (chat_id, status, created_at DESC);
    """
    raw_conn = sqlite3.connect(db_file)
    try:
        raw_conn.executescript(m1_schema)
        raw_conn.execute(
            """
            INSERT INTO contacts (
                chat_id, username, display_name, tags_json, allow_write, read_inbox_max_id, last_human_activity_at, created_at, updated_at
            ) VALUES (101, 'alice', 'Alice', '["vip"]', 1, 7, 50, 10, 20)
            """
        )
        raw_conn.execute(
            """
            INSERT INTO outbound_jobs (
                job_id, chat_id, job_type, bubbles_json, mark_read, abort_on_new_message,
                status, sent_msg_ids_json, error, created_at, updated_at
            ) VALUES
                ('legacy-0', 101, 'send_message', '["hello"]', 1, 0, 'queued', '[]', NULL, 100, 100),
                ('legacy-1', 101, 'send_message', '["world"]', 0, 1, 'sent', '[55]', 'note', 101, 102)
            """
        )
        raw_conn.commit()
    finally:
        raw_conn.close()

    async with SqliteStore(db_file) as store:
        async with store.connection.execute("PRAGMA table_info(contacts)") as cur:
            contact_cols = {row["name"] for row in await cur.fetchall()}
        assert contact_cols == {
            "chat_id",
            "username",
            "display_name",
            "read_inbox_max_id",
            "last_human_activity_at",
            "last_human_message_at",
            "created_at",
            "updated_at",
        }

        contact = await store.get_contact(101)
        assert contact is not None
        assert contact.username == "alice"
        assert contact.display_name == "Alice"
        assert contact.read_inbox_max_id == 7
        assert contact.last_human_activity_at == 50
        assert contact.last_human_message_at is None
        assert contact.created_at == 10
        assert contact.updated_at == 20

        j0 = await store.get_outbound_job("legacy-0")
        j1 = await store.get_outbound_job("legacy-1")
        assert j0 is not None
        assert j0.patience == 0.0
        assert j0.payload is None
        assert j0.bubbles == [OutboundBubble(text="hello")]
        assert j1 is not None
        assert j1.patience is None
        assert j1.payload is None
        assert j1.mark_read is False
        assert j1.sent_msg_ids == [55]
        assert j1.error == "note"

        async with store.connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'idx_outbound_jobs_chat_status'"
        ) as cur:
            assert await cur.fetchone() is not None

        async with store.connection.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'outbound_jobs'"
        ) as cur:
            migrated_sql = (await cur.fetchone())["sql"]
        assert "job_type IN" not in migrated_sql
        assert "abort_on_new_message" not in migrated_sql

        # Open job_type works post-migration
        await store.connection.execute(
            """
            INSERT INTO outbound_jobs (
                job_id, chat_id, job_type, status, created_at, updated_at
            ) VALUES ('future-post-mig', 101, 'sticker', 'queued', 200, 200)
            """
        )
        await store.connection.commit()

    # Re-opening migrated DB is a safe no-op and preserves all migrated rows
    async with SqliteStore(db_file) as store2:
        assert (await store2.get_contact(101)) == contact
        assert (await store2.get_outbound_job("legacy-0")).patience == 0.0  # type: ignore[union-attr]
        assert (await store2.get_outbound_job("legacy-1")).patience is None  # type: ignore[union-attr]


async def test_outbound_job_patience_payload_and_cancel_active_outbound_jobs() -> None:
    owner_id = 999888777
    async with SqliteStore(":memory:", owner_user_id=owner_id) as store:
        j1 = OutboundJobRecord(
            job_id="j1",
            chat_id=101,
            job_type="send_message",
            bubbles=[OutboundBubble(text="one")],
            payload={"kind": "text", "attempt": 1},
            patience=0.25,
            status="queued",
            created_at=100,
            updated_at=100,
        )
        j2 = OutboundJobRecord(
            job_id="j2",
            chat_id=101,
            job_type="mark_as_read",
            up_to_msg_id=42,
            patience=0.0,
            status="in_progress",
            created_at=101,
            updated_at=101,
        )
        j3 = OutboundJobRecord(
            job_id="j3",
            chat_id=101,
            job_type="send_message",
            bubbles=[OutboundBubble(text="already sent")],
            patience=1.0,
            status="sent",
            sent_msg_ids=[800],
            created_at=99,
            updated_at=99,
        )
        j4 = OutboundJobRecord(
            job_id="j4",
            chat_id=202,
            job_type="send_message",
            bubbles=[OutboundBubble(text="other chat")],
            patience=0.9,
            status="queued",
            created_at=102,
            updated_at=102,
        )
        for job in (j1, j2, j3, j4):
            await store.create_outbound_job(job)

        fetched = await store.get_outbound_job("j1")
        assert fetched is not None
        assert fetched.patience == 0.25
        assert fetched.payload == {"kind": "text", "attempt": 1}

        updated_j1 = await store.update_outbound_job("j1", error="transient", updated_at=105)
        assert updated_j1 is not None
        assert updated_j1.patience == 0.25
        assert updated_j1.payload == {"kind": "text", "attempt": 1}

        # Plant a denylisted job row via SQL to ensure global cancel ignores denylisted rows
        await store.connection.execute(
            """
            INSERT INTO outbound_jobs (
                job_id, chat_id, job_type, status, created_at, updated_at
            ) VALUES ('planted-deny', 777000, 'mark_as_read', 'queued', 50, 50)
            """
        )
        await store.connection.commit()

        # Single-chat cancel updates only chat 101 active jobs in FIFO order, preserving j3 and j4
        cancelled_101 = await store.cancel_active_outbound_jobs(
            101,
            status="aborted_human_takeover",
            error="owner took over",
            updated_at=200,
        )
        assert [j.job_id for j in cancelled_101] == ["j1", "j2"]
        assert all(j.status == "aborted_human_takeover" for j in cancelled_101)
        assert all(j.error == "owner took over" for j in cancelled_101)
        assert all(j.updated_at == 200 for j in cancelled_101)
        assert cancelled_101[0].payload == {"kind": "text", "attempt": 1}
        assert cancelled_101[0].patience == 0.25

        assert (await store.get_outbound_job("j3")).status == "sent"  # type: ignore[union-attr]
        assert (await store.get_outbound_job("j4")).status == "queued"  # type: ignore[union-attr]

        # Global startup orphan cancel clears remaining non-denylisted active jobs without clobbering error=None
        cancelled_all = await store.cancel_active_outbound_jobs(
            status="cancelled",
            error="daemon restart",
            updated_at=300,
        )
        assert [j.job_id for j in cancelled_all] == ["j4"]
        assert cancelled_all[0].status == "cancelled"
        assert cancelled_all[0].error == "daemon restart"
        assert cancelled_all[0].updated_at == 300
        assert await store.list_active_outbound_jobs() == []

        # Second call returns empty list
        assert await store.cancel_active_outbound_jobs(updated_at=301) == []

        # Denylisted chat_id and invalid target statuses fail cleanly
        with pytest.raises(DenylistedChatError):
            await store.cancel_active_outbound_jobs(777000)
        with pytest.raises(DenylistedChatError):
            await store.cancel_active_outbound_jobs(owner_id)
        for bad_status in ("queued", "in_progress", "sent", "completed"):
            with pytest.raises(ValueError):
                await store.cancel_active_outbound_jobs(status=bad_status)  # type: ignore[arg-type]


async def test_get_unread_count_and_last_aborted_draft_helpers(tmp_path: Path) -> None:
    db_path = tmp_path / "helpers.db"
    async with SqliteStore(db_path, owner_user_id=999_000) as store:
        await store.upsert_contact(101, display_name="Alice", read_inbox_max_id=10, now=100)
        await store.upsert_messages(
            [
                _msg(101, 10, is_outgoing=False, origin="peer", text="read", timestamp=101),
                _msg(101, 11, is_outgoing=False, origin="peer", text="unread 1", timestamp=102),
                _msg(101, 12, is_outgoing=True, origin="daemon", text="out", timestamp=103),
                _msg(101, 13, is_outgoing=False, origin="peer", text="unread 2", timestamp=104),
            ]
        )
        assert await store.get_unread_count(101) == 2
        assert await store.get_unread_count(101, read_inbox_max_id=11) == 1
        assert await store.get_last_aborted_draft(101) is None

        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="aborted-1",
                chat_id=101,
                job_type="send_message",
                bubbles=[OutboundBubble(text="Part 1"), OutboundBubble(text="Part 2")],
                status="aborted_new_message",
                sent_msg_ids=[12],
                created_at=105,
                updated_at=105,
            )
        )
        draft = await store.get_last_aborted_draft(101)
        assert draft is not None
        assert draft.job_id == "aborted-1"
        assert draft.sent_bubbles == ["Part 1"]
        assert draft.unsent_bubbles == ["Part 2"]

        with pytest.raises(DenylistedChatError):
            await store.get_unread_count(777000)
        with pytest.raises(DenylistedChatError):
            await store.get_last_aborted_draft(999_000)


async def test_messages_edited_at_migration_get_message_and_count_after(tmp_path: Path) -> None:
    legacy_db = tmp_path / "legacy_no_edited_at.db"
    raw_conn = sqlite3.connect(legacy_db)
    try:
        raw_conn.executescript(
            """
            CREATE TABLE contacts (
                chat_id                INTEGER PRIMARY KEY,
                username               TEXT,
                display_name           TEXT NOT NULL,
                tags_json              TEXT NOT NULL DEFAULT '[]',
                external_peer_id       TEXT,
                ignored                INTEGER NOT NULL DEFAULT 0,
                allow_write            INTEGER NOT NULL DEFAULT 0,
                autonomy_paused        INTEGER NOT NULL DEFAULT 0,
                autonomy_paused_reason TEXT,
                typing_patience        REAL,
                read_inbox_max_id      INTEGER NOT NULL DEFAULT 0,
                last_human_activity_at INTEGER,
                created_at             INTEGER NOT NULL,
                updated_at             INTEGER NOT NULL
            );
            CREATE TABLE messages (
                rowid_pk         INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id          INTEGER NOT NULL,
                msg_id           INTEGER NOT NULL,
                sender_id        INTEGER,
                is_outgoing      INTEGER NOT NULL,
                origin           TEXT NOT NULL DEFAULT 'unknown',
                text             TEXT,
                media_type       TEXT,
                media_meta_json  TEXT,
                reply_to_msg_id  INTEGER,
                timestamp        INTEGER NOT NULL,
                ingested_at      INTEGER NOT NULL,
                UNIQUE (chat_id, msg_id)
            );
            CREATE VIRTUAL TABLE messages_fts USING fts5(
                text,
                chat_id UNINDEXED,
                msg_id UNINDEXED,
                content='messages',
                content_rowid='rowid_pk',
                tokenize='trigram'
            );
            CREATE TRIGGER messages_ai AFTER INSERT ON messages BEGIN
                INSERT INTO messages_fts(rowid, text, chat_id, msg_id)
                VALUES (new.rowid_pk, new.text, new.chat_id, new.msg_id);
            END;
            CREATE TRIGGER messages_ad AFTER DELETE ON messages BEGIN
                INSERT INTO messages_fts(messages_fts, rowid, text, chat_id, msg_id)
                VALUES ('delete', old.rowid_pk, old.text, old.chat_id, old.msg_id);
            END;
            CREATE TRIGGER messages_au AFTER UPDATE ON messages BEGIN
                INSERT INTO messages_fts(messages_fts, rowid, text, chat_id, msg_id)
                VALUES ('delete', old.rowid_pk, old.text, old.chat_id, old.msg_id);
                INSERT INTO messages_fts(rowid, text, chat_id, msg_id)
                VALUES (new.rowid_pk, new.text, new.chat_id, new.msg_id);
            END;
            INSERT INTO contacts (chat_id, display_name, created_at, updated_at)
            VALUES (101, 'Alice', 100, 100);
            INSERT INTO messages (
                chat_id, msg_id, sender_id, is_outgoing, origin, text, timestamp, ingested_at
            ) VALUES (101, 10, 101, 0, 'peer', 'legacy msg', 500, 500);
            """
        )
        raw_conn.commit()
    finally:
        raw_conn.close()

    async with SqliteStore(legacy_db, owner_user_id=999_000) as store:
        async with store.connection.execute("PRAGMA table_info(messages)") as cur:
            cols = {row["name"] for row in await cur.fetchall()}
        assert "edited_at" in cols

        legacy_row = await store.get_message(101, 10)
        assert legacy_row is not None
        assert legacy_row.text == "legacy msg"
        assert legacy_row.edited_at is None
        assert await store.get_message(101, 999) is None

        # Upsert with edited_at persists and surfaces via read_chat and get_message.
        await store.upsert_message(
            MessageRecord(
                chat_id=101,
                msg_id=10,
                sender_id=101,
                is_outgoing=False,
                origin="peer",
                text="edited legacy msg",
                timestamp=500,
                edited_at=650,
                ingested_at=650,
            )
        )
        # Re-upserting with edited_at=None preserves existing edited_at via COALESCE.
        await store.upsert_message(
            MessageRecord(
                chat_id=101,
                msg_id=10,
                sender_id=101,
                is_outgoing=False,
                origin="unknown",
                text="edited legacy msg",
                timestamp=500,
                edited_at=None,
                ingested_at=700,
            )
        )
        # Newer messages in chat 101 and unrelated chat 202.
        await store.upsert_messages(
            [
                _msg(101, 11, text="after 1", timestamp=701),
                _msg(101, 12, text="after 2", timestamp=702),
                _msg(202, 50, text="other chat", timestamp=703),
            ]
        )

        fetched = await store.get_message(101, 10)
        assert fetched is not None
        assert fetched.edited_at == 650
        assert fetched.origin == "peer"

        chat = await store.read_chat(101)
        assert chat.messages[0].edited_at == 650

        assert await store.count_messages_after(101, 10) == 2
        assert await store.count_messages_after(101, 11) == 1
        assert await store.count_messages_after(101, 12) == 0

        for blocked_id in (*sorted(IMMUTABLE_DENYLIST_CHAT_IDS), 999_000):
            with pytest.raises(DenylistedChatError):
                await store.get_message(blocked_id, 1)
            with pytest.raises(DenylistedChatError):
                await store.count_messages_after(blocked_id, 1)

    # Re-opening migrated DB is idempotent.
    async with SqliteStore(legacy_db, owner_user_id=999_000) as store2:
        again = await store2.get_message(101, 10)
        assert again is not None and again.edited_at == 650


async def test_messages_reactions_json_migration_upsert_and_update(tmp_path: Path) -> None:
    legacy_db = tmp_path / "legacy_no_reactions.db"
    raw_conn = sqlite3.connect(legacy_db)
    try:
        raw_conn.executescript(
            """
            CREATE TABLE contacts (
                chat_id                INTEGER PRIMARY KEY,
                username               TEXT,
                display_name           TEXT NOT NULL,
                tags_json              TEXT NOT NULL DEFAULT '[]',
                external_peer_id       TEXT,
                ignored                INTEGER NOT NULL DEFAULT 0,
                allow_write            INTEGER NOT NULL DEFAULT 0,
                autonomy_paused        INTEGER NOT NULL DEFAULT 0,
                autonomy_paused_reason TEXT,
                typing_patience        REAL,
                read_inbox_max_id      INTEGER NOT NULL DEFAULT 0,
                last_human_activity_at INTEGER,
                created_at             INTEGER NOT NULL,
                updated_at             INTEGER NOT NULL
            );
            CREATE TABLE messages (
                rowid_pk         INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id          INTEGER NOT NULL,
                msg_id           INTEGER NOT NULL,
                sender_id        INTEGER,
                is_outgoing      INTEGER NOT NULL,
                origin           TEXT NOT NULL DEFAULT 'unknown',
                text             TEXT,
                media_type       TEXT,
                media_meta_json  TEXT,
                reply_to_msg_id  INTEGER,
                timestamp        INTEGER NOT NULL,
                edited_at        INTEGER,
                ingested_at      INTEGER NOT NULL,
                UNIQUE (chat_id, msg_id)
            );
            CREATE VIRTUAL TABLE messages_fts USING fts5(
                text,
                chat_id UNINDEXED,
                msg_id UNINDEXED,
                content='messages',
                content_rowid='rowid_pk',
                tokenize='trigram'
            );
            CREATE TRIGGER messages_ai AFTER INSERT ON messages BEGIN
                INSERT INTO messages_fts(rowid, text, chat_id, msg_id)
                VALUES (new.rowid_pk, new.text, new.chat_id, new.msg_id);
            END;
            CREATE TRIGGER messages_ad AFTER DELETE ON messages BEGIN
                INSERT INTO messages_fts(messages_fts, rowid, text, chat_id, msg_id)
                VALUES ('delete', old.rowid_pk, old.text, old.chat_id, old.msg_id);
            END;
            CREATE TRIGGER messages_au AFTER UPDATE ON messages BEGIN
                INSERT INTO messages_fts(messages_fts, rowid, text, chat_id, msg_id)
                VALUES ('delete', old.rowid_pk, old.text, old.chat_id, old.msg_id);
                INSERT INTO messages_fts(rowid, text, chat_id, msg_id)
                VALUES (new.rowid_pk, new.text, new.chat_id, new.msg_id);
            END;
            INSERT INTO contacts (chat_id, display_name, created_at, updated_at)
            VALUES (101, 'Alice', 100, 100);
            INSERT INTO messages (
                chat_id, msg_id, sender_id, is_outgoing, origin, text, timestamp, edited_at, ingested_at
            ) VALUES (101, 10, 101, 0, 'peer', 'legacy msg', 500, 550, 550);
            """
        )
        raw_conn.commit()
    finally:
        raw_conn.close()

    async with SqliteStore(legacy_db, owner_user_id=999_000) as store:
        async with store.connection.execute("PRAGMA table_info(messages)") as cur:
            cols = {row["name"] for row in await cur.fetchall()}
        assert "reactions_json" in cols

        legacy_row = await store.get_message(101, 10)
        assert legacy_row is not None
        assert legacy_row.reactions == []

        # update_message_reactions updates reactions cleanly without clobbering text/origin/edited_at.
        updated = await store.update_message_reactions(
            101,
            10,
            [
                MessageReaction(emoji="👍", count=2, chosen=True),
                MessageReaction(emoji="🔥", count=1, chosen=False),
            ],
        )
        assert updated is not None
        assert updated.text == "legacy msg"
        assert updated.origin == "peer"
        assert updated.edited_at == 550
        assert updated.reactions == [
            MessageReaction(emoji="👍", count=2, chosen=True),
            MessageReaction(emoji="🔥", count=1, chosen=False),
        ]

        # Absent message returns None cleanly.
        assert await store.update_message_reactions(101, 999, [MessageReaction(emoji="👍")]) is None

        # upsert_message persists and clears reactions cleanly, and read_chat surfaces them.
        await store.upsert_message(
            MessageRecord(
                chat_id=101,
                msg_id=11,
                sender_id=999_000,
                is_outgoing=True,
                origin="daemon",
                text="daemon reply",
                timestamp=600,
                reactions=[MessageReaction(emoji="❤️", count=1, chosen=False)],
                ingested_at=600,
            )
        )
        chat = await store.read_chat(101)
        assert [m.reactions for m in chat.messages] == [
            [
                MessageReaction(emoji="👍", count=2, chosen=True),
                MessageReaction(emoji="🔥", count=1, chosen=False),
            ],
            [MessageReaction(emoji="❤️", count=1, chosen=False)],
        ]

        # Clearing reactions on existing message works via empty list.
        cleared = await store.update_message_reactions(101, 10, [])
        assert cleared is not None and cleared.reactions == []

        # Search remains intact after update_message_reactions triggers messages_au.
        hits = await store.search_chat_history(101, "legacy msg")
        assert [m.msg_id for m in hits.matches] == [10]

        for blocked_id in (*sorted(IMMUTABLE_DENYLIST_CHAT_IDS), 999_000):
            with pytest.raises(DenylistedChatError):
                await store.update_message_reactions(blocked_id, 10, [MessageReaction(emoji="👍")])

        with pytest.raises(ValueError, match="positive integer"):
            await store.update_message_reactions(101, 0, [])

    # Re-opening migrated DB is idempotent.
    async with SqliteStore(legacy_db, owner_user_id=999_000) as store2:
        m11 = await store2.get_message(101, 11)
        assert m11 is not None and m11.reactions == [MessageReaction(emoji="❤️", count=1, chosen=False)]


async def test_soft_deleted_messages_excluded_from_unread_inbox_and_count_after() -> None:
    async with SqliteStore(":memory:") as store:
        await store.upsert_contact(101, display_name="Alice", read_inbox_max_id=10, now=100)
        await store.upsert_contact(102, display_name="Bob", read_inbox_max_id=10, now=100)
        await store.upsert_contact(103, display_name="Charlie", read_inbox_max_id=0, now=100)
        await store.upsert_contact(104, display_name="Empty", read_inbox_max_id=0, now=100)

        # Chat 101: msg 11 (kept unread peer), msg 12 (soft-deleted unread peer),
        # msg 13 (kept outgoing), msg 14 (latest, soft-deleted peer).
        await store.upsert_messages(
            [
                _msg(101, 10, is_outgoing=False, origin="peer", text="already read", timestamp=1000),
                _msg(101, 11, is_outgoing=False, origin="peer", text="kept unread", timestamp=2000),
                MessageRecord(
                    chat_id=101,
                    msg_id=12,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="deleted unread",
                    timestamp=2500,
                    deleted_at=2600,
                    ingested_at=2500,
                ),
                _msg(101, 13, is_outgoing=True, origin="human", text="kept latest", timestamp=3000),
                MessageRecord(
                    chat_id=101,
                    msg_id=14,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="deleted latest",
                    timestamp=4000,
                    deleted_at=4100,
                    ingested_at=4000,
                ),
            ]
        )

        # Chat 102: only unread message (msg 20) is soft-deleted; prior read msg 5 remains visible.
        await store.upsert_messages(
            [
                _msg(102, 5, is_outgoing=False, origin="peer", text="old read msg", timestamp=1500),
                MessageRecord(
                    chat_id=102,
                    msg_id=20,
                    sender_id=102,
                    is_outgoing=False,
                    origin="peer",
                    text="deleted only unread",
                    timestamp=3500,
                    deleted_at=3600,
                    ingested_at=3500,
                ),
            ]
        )

        # Chat 103: all messages are soft-deleted.
        await store.upsert_message(
            MessageRecord(
                chat_id=103,
                msg_id=30,
                sender_id=103,
                is_outgoing=False,
                origin="peer",
                text="only deleted msg",
                timestamp=5000,
                deleted_at=5100,
                ingested_at=5000,
            )
        )

        # 1. _count_unread_messages via get_unread_count and read_chat.unread_count.
        assert await store.get_unread_count(101) == 1
        assert await store.get_unread_count(102) == 0
        assert await store.get_unread_count(103) == 0

        chat101 = await store.read_chat(101)
        assert chat101.unread_count == 1
        # read_chat still surfaces soft-deleted rows with their deleted_at timestamp.
        assert [(m.msg_id, m.deleted_at) for m in chat101.messages] == [
            (10, None),
            (11, None),
            (12, 2600),
            (13, None),
            (14, 4100),
        ]
        chat101_fwd = await store.read_chat(101, after_msg_id=9)
        assert [(m.msg_id, m.deleted_at) for m in chat101_fwd.messages] == [
            (10, None),
            (11, None),
            (12, 2600),
            (13, None),
            (14, 4100),
        ]
        # search_chat_history still excludes soft-deleted rows.
        assert [m.msg_id for m in (await store.search_chat_history(101, "deleted")).matches] == []
        assert [m.msg_id for m in (await store.search_chat_history(101, "kept")).matches] == [13, 11]

        # 2. count_messages_after excludes soft-deleted rows.
        assert await store.count_messages_after(101, 10) == 2  # msgs 11 and 13 only
        assert await store.count_messages_after(101, 11) == 1  # msg 13 only
        assert await store.count_messages_after(101, 13) == 0  # msg 14 is soft-deleted

        # 3. get_inbox_status excludes soft-deleted messages from unread_count and latest preview/ts.
        inbox = await store.get_inbox_status()
        assert [d.chat_id for d in inbox.dialogs] == [101, 102, 104, 103]
        by_id = {d.chat_id: d for d in inbox.dialogs}

        assert by_id[101].unread_count == 1
        assert by_id[101].last_message_at == 3000
        assert by_id[101].last_message_outgoing is True
        assert by_id[101].last_message_origin == "human"
        assert by_id[101].last_message_preview == "kept latest"

        assert by_id[102].unread_count == 0
        assert by_id[102].last_message_at == 1500
        assert by_id[102].last_message_preview == "old read msg"

        # Chat 103 (all messages soft-deleted) behaves identically to empty chat 104.
        assert by_id[103].unread_count == 0
        assert by_id[103].last_message_at is None
        assert by_id[103].last_message_outgoing is None
        assert by_id[103].last_message_origin is None
        assert by_id[103].last_message_preview is None

        unread_only = await store.get_inbox_status(unread_only=True)
        assert [d.chat_id for d in unread_only.dialogs] == [101]

        since_recent = await store.get_inbox_status(since=2000)
        assert [d.chat_id for d in since_recent.dialogs] == [101]

        # Cursor pagination across all-deleted and normal dialogs stays consistent.
        p1 = await store.get_inbox_status(limit=2)
        assert [d.chat_id for d in p1.dialogs] == [101, 102]
        assert p1.next_cursor is not None
        p2 = await store.get_inbox_status(limit=2, cursor=p1.next_cursor)
        assert [d.chat_id for d in p2.dialogs] == [104, 103]
        assert p2.next_cursor is None


def _owner_texts(snippet: Any) -> list[str]:
    return [m.text for m in snippet.messages if m.role == "owner" and m.text is not None]


def _peer_texts(snippet: Any) -> list[str]:
    return [m.text for m in snippet.messages if m.role == "peer" and m.text is not None]


async def test_style_profile_v17_stratification_gap_bounds_and_validation() -> None:
    now = 1_800_000_000
    chat_id = 501
    async with SqliteStore(":memory:", owner_user_id=999) as store:
        await store.upsert_contact(chat_id, display_name="Stratified Peer")

        long_single_text = (
            "I reviewed the full rollout plan and verified that every migration runs cleanly "
            "without locking the main connection pool under load."
        )
        medium_text = "Sure, let's aim for Thursday afternoon."

        msgs: list[MessageRecord] = [
            # Session 0 (10h ago): owner-initiated opener
            _msg(chat_id, 1, is_outgoing=True, origin="human", text=long_single_text, timestamp=now - 10 * 3600),
            # Session 1 (7h ago): multi-bubble reply to multi-message peer burst
            _msg(chat_id, 2, is_outgoing=False, origin="peer", text="hey", timestamp=now - 7 * 3600 - 20),
            _msg(chat_id, 3, is_outgoing=False, origin="peer", text="what do you think?", timestamp=now - 7 * 3600 - 10),
            _msg(chat_id, 4, is_outgoing=True, origin="human", text="looks solid", timestamp=now - 7 * 3600),
            _msg(chat_id, 5, is_outgoing=True, origin="human", text="ship it", timestamp=now - 7 * 3600 + 10),
            # Session 2 (4h ago): > max_prompt_gap_sec after previous peer/owner -> owner_initiated
            _msg(chat_id, 6, is_outgoing=True, origin="unknown", text=medium_text, timestamp=now - 4 * 3600),
            # Session 3 (3h ago): quote_reply turn
            _msg(chat_id, 7, is_outgoing=False, origin="peer", text="what about friday?", timestamp=now - 3 * 3600 - 15),
            _msg(chat_id, 8, is_outgoing=True, origin="human", text="friday works too", reply_to_msg_id=7, timestamp=now - 3 * 3600),
            # Session 4 (dense recent thread within <1h): short replies + daemon exclusion
            _msg(chat_id, 9, is_outgoing=False, origin="peer", text="ping 1", timestamp=now - 900),
            _msg(chat_id, 10, is_outgoing=True, origin="human", text="ok", timestamp=now - 890),
            _msg(chat_id, 11, is_outgoing=True, origin="daemon", text="daemon leak never", timestamp=now - 850),
            _msg(chat_id, 12, is_outgoing=True, origin="unknown", text="daemon backfill leak", timestamp=now - 800),
            _msg(chat_id, 13, is_outgoing=False, origin="peer", text="ping 2", timestamp=now - 750),
            _msg(chat_id, 14, is_outgoing=True, origin="human", text="ok", timestamp=now - 740),
            _msg(chat_id, 15, is_outgoing=False, origin="peer", text="ping 3", timestamp=now - 680),
            _msg(chat_id, 16, is_outgoing=True, origin="human", text="on my way", timestamp=now - 670),
            _msg(chat_id, 17, is_outgoing=True, origin="human", text="be there soon", timestamp=now - 600),
            _msg(chat_id, 18, is_outgoing=False, origin="peer", text="ping 4", timestamp=now - 520),
            _msg(chat_id, 19, is_outgoing=True, origin="human", text="sounds good", timestamp=now - 510),
            _msg(chat_id, 20, is_outgoing=True, origin="human", text="checking now", timestamp=now - 440),
            _msg(chat_id, 21, is_outgoing=False, origin="peer", text="ping 5", timestamp=now - 360),
            _msg(chat_id, 22, is_outgoing=True, origin="human", text="ok", timestamp=now - 350),
            _msg(chat_id, 23, is_outgoing=True, origin="human", text="ready", timestamp=now - 280),
            _msg(chat_id, 24, is_outgoing=False, origin="peer", text="ping 6", timestamp=now - 200),
            _msg(chat_id, 25, is_outgoing=True, origin="human", text="see ya", timestamp=now - 190),
            _msg(chat_id, 26, is_outgoing=True, origin="human", text="heading out", timestamp=now - 100),
        ]
        await store.upsert_messages(msgs)
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="job-backfill-exclude",
                chat_id=chat_id,
                job_type="send_message",
                bubbles=[OutboundBubble(text="daemon backfill leak")],
                status="sent",
                sent_msg_ids=[12],
                created_at=now - 800,
                updated_at=now - 800,
            )
        )

        # Validation of lookback_days, max_candidates, max_prompt_gap_sec bounds and non-int rejection
        for bad_days in (0, -1, 366, True, False, "180"):
            with pytest.raises(ValueError, match="lookback_days"):
                await store.get_style_profile(chat_id, lookback_days=bad_days, now=now)  # type: ignore[arg-type]
        for bad_max in (0, -1, 101, True, False, "40"):
            with pytest.raises(ValueError, match="max_candidates"):
                await store.get_style_profile(chat_id, now=now, max_candidates=bad_max)  # type: ignore[arg-type]
        for bad_gap in (59, 0, 86401, True, False, "1800"):
            with pytest.raises(ValueError, match="max_prompt_gap_sec"):
                await store.get_style_profile(chat_id, now=now, max_prompt_gap_sec=bad_gap)  # type: ignore[arg-type]

        profile = await store.get_style_profile(
            chat_id, now=now, max_candidates=8, max_exchange_turns=1
        )
        assert profile is not None
        assert profile.sample_size_turns == 14
        assert profile.latest_owner_msg_id == 26
        assert len(profile.candidates) == 8
        assert [c.snippet_id for c in profile.candidates] == [f"s{i}" for i in range(1, 9)]

        sampled_flat = [t for c in profile.candidates for t in _owner_texts(c)]
        assert "daemon leak never" not in sampled_flat
        assert "daemon backfill leak" not in sampled_flat
        assert sampled_flat.count("ok") <= 1

        # All 4 kinds (quote_reply, owner_initiated, reply, reaction_or_short) and multi-bubble must survive
        kinds = {c.kind for c in profile.candidates}
        assert kinds == {"quote_reply", "owner_initiated", "reply", "reaction_or_short"}
        assert long_single_text in sampled_flat
        assert medium_text in sampled_flat
        multi_snippet = next(
            c for c in profile.candidates if _owner_texts(c) == ["looks solid", "ship it"]
        )
        assert _peer_texts(multi_snippet) == ["hey", "what do you think?"]
        quote_snippet = next(c for c in profile.candidates if c.kind == "quote_reply")
        assert _owner_texts(quote_snippet) == ["friday works too"]
        assert quote_snippet.messages[-1].reply_to_msg_id == 7

        # Explicit max_candidates overrides (1, 4, and 12)
        p1 = await store.get_style_profile(
            chat_id, now=now, max_candidates=1, max_exchange_turns=1
        )
        assert p1 is not None and len(p1.candidates) == 1
        p4 = await store.get_style_profile(
            chat_id, now=now, max_candidates=4, max_exchange_turns=1
        )
        assert p4 is not None and len(p4.candidates) == 4
        assert {c.kind for c in p4.candidates} == {
            "quote_reply",
            "owner_initiated",
            "reply",
            "reaction_or_short",
        }
        p12 = await store.get_style_profile(
            chat_id, now=now, max_candidates=12, max_exchange_turns=1
        )
        assert p12 is not None and len(p12.candidates) == 12

    # Separate DB verifying exact max_prompt_gap_sec boundary (<= attaches, > detaches)
    async with SqliteStore(":memory:", owner_user_id=999) as store2:
        await store2.upsert_contact(chat_id, display_name="Gap Boundary Peer")
        await store2.upsert_messages(
            [
                _msg(chat_id, 1, is_outgoing=False, origin="peer", text="at exact boundary", timestamp=now - 3600),
                _msg(chat_id, 2, is_outgoing=True, origin="human", text="reply exact", timestamp=now - 3600 + 60),
                _msg(chat_id, 3, is_outgoing=False, origin="peer", text="just past boundary", timestamp=now - 2400),
                _msg(chat_id, 4, is_outgoing=True, origin="human", text="opener past", timestamp=now - 2400 + 61),
                _msg(chat_id, 5, is_outgoing=False, origin="peer", text="fresh ping", timestamp=now - 100),
                _msg(chat_id, 6, is_outgoing=True, origin="human", text="fresh reply", timestamp=now - 80),
            ]
        )
        gap60 = await store2.get_style_profile(chat_id, now=now, max_prompt_gap_sec=60)
        assert gap60 is not None
        assert len(gap60.candidates) == 3
        assert gap60.candidates[0].kind == "reaction_or_short"
        assert _peer_texts(gap60.candidates[0]) == ["at exact boundary"]
        assert gap60.candidates[1].kind == "owner_initiated"
        assert _peer_texts(gap60.candidates[1]) == []
        assert gap60.candidates[2].kind == "reaction_or_short"
        assert _peer_texts(gap60.candidates[2]) == ["fresh ping"]

        gap120 = await store2.get_style_profile(chat_id, now=now, max_prompt_gap_sec=120)
        assert gap120 is not None
        assert gap120.candidates[1].kind == "reaction_or_short"
        assert _peer_texts(gap120.candidates[1]) == ["just past boundary"]


async def test_adr0006_sqlite_static_visibility_fuses_and_precedence(tmp_path: Path) -> None:
    db_path = tmp_path / "fuses.db"
    # Seed unconstrained DB first so rows exist for all chats (101, 202, 501).
    async with SqliteStore(db_path, owner_user_id=999) as seed_store:
        await seed_store.upsert_contact(101, display_name="Allowed", now=100)
        await seed_store.upsert_contact(202, display_name="Excluded", now=100)
        await seed_store.upsert_contact(501, display_name="Denylisted", now=100)
        await seed_store.record_human_activity(202, 500, now=500)
        await seed_store.record_human_activity(501, 600, now=600)
        await seed_store.upsert_messages(
            [
                _msg(101, 1, text="hello allowed", timestamp=110),
                _msg(202, 1, text="hello excluded", timestamp=110),
                _msg(501, 1, text="hello denylisted", timestamp=110),
            ]
        )
        await seed_store.create_outbound_job(
            OutboundJobRecord(
                job_id="job-101",
                chat_id=101,
                job_type="mark_as_read",
                up_to_msg_id=1,
                status="queued",
                created_at=100,
                updated_at=100,
            )
        )
        await seed_store.create_outbound_job(
            OutboundJobRecord(
                job_id="job-202",
                chat_id=202,
                job_type="mark_as_read",
                up_to_msg_id=1,
                status="queued",
                created_at=100,
                updated_at=100,
            )
        )
        await seed_store.create_outbound_job(
            OutboundJobRecord(
                job_id="job-501",
                chat_id=501,
                job_type="mark_as_read",
                up_to_msg_id=1,
                status="queued",
                created_at=100,
                updated_at=100,
            )
        )

    # Configure store via Settings: 501 is in BOTH denylisted_chat_ids and allowed_chat_ids (denylist wins).
    settings = Settings(
        _env_file=None,
        db_path=db_path,
        owner_user_id=999,
        denylisted_chat_ids=[501],
        allowed_chat_ids=[101, 501],
    )
    async with SqliteStore.from_settings(settings) as store:
        assert [c.chat_id for c in await store.list_contacts()] == [101]
        inbox = await store.get_inbox_status(chat_ids=[101, 202, 501])
        assert [d.chat_id for d in inbox.dialogs] == [101]
        # Global last_human_activity_at excludes non-visible chats (202/501).
        assert inbox.last_human_activity_at is None

        # Allowed chat works
        assert (await store.read_chat(101)).chat_id == 101
        assert len((await store.search_chat_history(101, "hello")).matches) == 1
        assert (await store.get_outbound_job("job-101")) is not None

        # Denylisted chat raises DenylistedChatError even though 501 is in allowed_chat_ids
        with pytest.raises(DenylistedChatError):
            await store.get_contact(501)
        with pytest.raises(DenylistedChatError):
            await store.upsert_contact(501, display_name="Blocked")
        with pytest.raises(DenylistedChatError):
            await store.upsert_message(_msg(501, 2, text="x"))
        with pytest.raises(DenylistedChatError):
            await store.read_chat(501)
        with pytest.raises(DenylistedChatError):
            await store.search_chat_history(501, "hello")
        with pytest.raises(DenylistedChatError):
            await store.get_style_profile(501)
        with pytest.raises(DenylistedChatError):
            await store.get_outbound_job("job-501")

        # Excluded chat raises ChatNotAllowedError
        with pytest.raises(ChatNotAllowedError):
            await store.get_contact(202)
        with pytest.raises(ChatNotAllowedError):
            await store.upsert_contact(202, display_name="Blocked")
        with pytest.raises(ChatNotAllowedError):
            await store.upsert_message(_msg(202, 2, text="x"))
        with pytest.raises(ChatNotAllowedError):
            await store.read_chat(202)
        with pytest.raises(ChatNotAllowedError):
            await store.search_chat_history(202, "hello")
        with pytest.raises(ChatNotAllowedError):
            await store.get_style_profile(202)
        with pytest.raises(ChatNotAllowedError):
            await store.get_outbound_job("job-202")


async def test_adr0006_last_human_message_at_migration_and_monotonic_updates(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "legacy_pre_t1.db"
    # Build a legacy pre-T1 SQLite DB without contacts.last_human_message_at.
    raw = sqlite3.connect(db_path)
    try:
        raw.executescript(
            """
            CREATE TABLE contacts (
                chat_id                INTEGER PRIMARY KEY,
                username               TEXT,
                display_name           TEXT NOT NULL,
                tags_json              TEXT NOT NULL DEFAULT '[]',
                external_peer_id       TEXT,
                ignored                INTEGER NOT NULL DEFAULT 0,
                allow_write            INTEGER NOT NULL DEFAULT 0,
                autonomy_paused        INTEGER NOT NULL DEFAULT 0,
                autonomy_paused_reason TEXT,
                typing_patience        REAL,
                read_inbox_max_id      INTEGER NOT NULL DEFAULT 0,
                last_human_activity_at INTEGER,
                created_at             INTEGER NOT NULL,
                updated_at             INTEGER NOT NULL
            );
            CREATE TABLE messages (
                rowid_pk         INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id          INTEGER NOT NULL,
                msg_id           INTEGER NOT NULL,
                sender_id        INTEGER,
                is_outgoing      INTEGER NOT NULL,
                origin           TEXT NOT NULL DEFAULT 'unknown',
                text             TEXT,
                media_type       TEXT,
                media_meta_json  TEXT,
                reply_to_msg_id  INTEGER,
                timestamp        INTEGER NOT NULL,
                edited_at        INTEGER,
                deleted_at       INTEGER,
                reactions_json   TEXT,
                ingested_at      INTEGER NOT NULL,
                UNIQUE (chat_id, msg_id)
            );
            INSERT INTO contacts (chat_id, display_name, created_at, updated_at)
            VALUES (101, 'Alice', 100, 100), (102, 'Bob', 100, 100);
            INSERT INTO messages (chat_id, msg_id, sender_id, is_outgoing, origin, text, timestamp, ingested_at)
            VALUES
                (101, 1, 999, 1, 'human', 'older human', 1000, 1000),
                (101, 2, 999, 1, 'human', 'latest human', 1500, 1500),
                (101, 3, 999, 1, 'daemon', 'daemon reply', 1900, 1900),
                (102, 1, 102, 0, 'peer', 'peer only', 2000, 2000),
                (102, 2, 999, 1, 'unknown', 'backfill unknown', 2100, 2100);
            """
        )
        raw.commit()
    finally:
        raw.close()

    # Migration rebuilds 14-column pre-v1.2 contacts table to 8 columns and backfills
    # last_human_message_at strictly from origin='human' messages.
    async with SqliteStore(db_path) as store:
        async with store.connection.execute("PRAGMA table_info(contacts)") as cur:
            contact_cols = {row["name"] for row in await cur.fetchall()}
        assert contact_cols == {
            "chat_id",
            "username",
            "display_name",
            "read_inbox_max_id",
            "last_human_activity_at",
            "last_human_message_at",
            "created_at",
            "updated_at",
        }

        c101 = await store.get_contact(101)
        c102 = await store.get_contact(102)
        assert c101 is not None and c101.last_human_message_at == 1500
        assert c102 is not None and c102.last_human_message_at is None

        # Read-receipt activity must NOT update last_human_message_at.
        c101_read = await store.record_human_activity(
            101, 2200, is_human_message=False, now=2200
        )
        assert c101_read is not None
        assert c101_read.last_human_activity_at == 2200
        assert c101_read.last_human_message_at == 1500

        # Manual outgoing owner message updates both monotonically.
        c101_msg = await store.record_human_activity(
            101, 2500, is_human_message=True, now=2500
        )
        assert c101_msg is not None
        assert c101_msg.last_human_activity_at == 2500
        assert c101_msg.last_human_message_at == 2500

        c101_older = await store.record_human_activity(
            101, 1800, is_human_message=True, now=2501
        )
        assert c101_older is not None and c101_older.last_human_message_at == 2500

        # Exposed on ReadChatResponse and InboxDialogSummary.
        rc = await store.read_chat(101)
        assert rc.last_human_message_at == 2500
        inbox = await store.get_inbox_status()
        by_id = {d.chat_id: d for d in inbox.dialogs}
        assert by_id[101].last_human_message_at == 2500
        assert by_id[102].last_human_message_at is None

    # Re-opening DB is idempotent and preserves values.
    async with SqliteStore(db_path) as store_reopened:
        c101_again = await store_reopened.get_contact(101)
        assert c101_again is not None and c101_again.last_human_message_at == 2500


async def test_adr0006_contacts_rebuild_migration_14_and_15_column_idempotent(
    tmp_path: Path,
) -> None:
    # 1. Legacy 14-column pre-v1.2 contacts DB (with retired policy columns, no last_human_message_at)
    db_14 = tmp_path / "legacy_14col.db"
    raw = sqlite3.connect(db_14)
    try:
        raw.executescript(
            """
            CREATE TABLE contacts (
                chat_id                INTEGER PRIMARY KEY,
                username               TEXT,
                display_name           TEXT NOT NULL,
                tags_json              TEXT NOT NULL DEFAULT '[]',
                external_peer_id       TEXT,
                ignored                INTEGER NOT NULL DEFAULT 0,
                allow_write            INTEGER NOT NULL DEFAULT 0,
                autonomy_paused        INTEGER NOT NULL DEFAULT 0,
                autonomy_paused_reason TEXT,
                typing_patience        REAL,
                read_inbox_max_id      INTEGER NOT NULL DEFAULT 0,
                last_human_activity_at INTEGER,
                created_at             INTEGER NOT NULL,
                updated_at             INTEGER NOT NULL
            );
            CREATE TABLE messages (
                rowid_pk         INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id          INTEGER NOT NULL,
                msg_id           INTEGER NOT NULL,
                sender_id        INTEGER,
                is_outgoing      INTEGER NOT NULL,
                origin           TEXT NOT NULL DEFAULT 'unknown',
                text             TEXT,
                media_type       TEXT,
                media_meta_json  TEXT,
                reply_to_msg_id  INTEGER,
                timestamp        INTEGER NOT NULL,
                edited_at        INTEGER,
                deleted_at       INTEGER,
                reactions_json   TEXT,
                ingested_at      INTEGER NOT NULL,
                UNIQUE (chat_id, msg_id)
            );
            INSERT INTO contacts (
                chat_id, username, display_name, tags_json, external_peer_id,
                ignored, allow_write, autonomy_paused, autonomy_paused_reason, typing_patience,
                read_inbox_max_id, last_human_activity_at, created_at, updated_at
            ) VALUES
                (101, 'alice', 'Alice', '["vip"]', 'ext_peer_1', 1, 1, 1, 'paused', 0.5, 42, 1600, 100, 200),
                (102, NULL, 'Bob', '[]', NULL, 0, 0, 0, NULL, NULL, 5, NULL, 110, 210);
            INSERT INTO messages (
                chat_id, msg_id, sender_id, is_outgoing, origin, text, timestamp, ingested_at
            ) VALUES
                (101, 1, 999, 1, 'human', 'first', 1200, 1200),
                (101, 2, 999, 1, 'human', 'second', 1550, 1550),
                (101, 3, 999, 1, 'daemon', 'bot', 1700, 1700),
                (102, 1, 102, 0, 'peer', 'hi', 1300, 1300);
            """
        )
        raw.commit()
    finally:
        raw.close()

    async with SqliteStore(db_14) as store:
        async with store.connection.execute("PRAGMA table_info(contacts)") as cur:
            cols = [row["name"] for row in await cur.fetchall()]
        assert cols == [
            "chat_id",
            "username",
            "display_name",
            "read_inbox_max_id",
            "last_human_activity_at",
            "last_human_message_at",
            "created_at",
            "updated_at",
        ]
        c101 = await store.get_contact(101)
        assert c101 is not None
        assert c101.username == "alice"
        assert c101.display_name == "Alice"
        assert c101.read_inbox_max_id == 42
        assert c101.last_human_activity_at == 1600
        assert c101.last_human_message_at == 1550
        assert c101.created_at == 100
        assert c101.updated_at == 200

        c102 = await store.get_contact(102)
        assert c102 is not None
        assert c102.username is None
        assert c102.display_name == "Bob"
        assert c102.read_inbox_max_id == 5
        assert c102.last_human_activity_at is None
        assert c102.last_human_message_at is None

    # Idempotent re-open
    async with SqliteStore(db_14) as store_again:
        assert await store_again.get_contact(101) == c101
        assert await store_again.get_contact(102) == c102

    # 2. T1 15-column contacts DB (retired columns + existing last_human_message_at) preserves values
    db_15 = tmp_path / "legacy_15col.db"
    raw15 = sqlite3.connect(db_15)
    try:
        raw15.executescript(
            """
            CREATE TABLE contacts (
                chat_id                INTEGER PRIMARY KEY,
                username               TEXT,
                display_name           TEXT NOT NULL,
                tags_json              TEXT NOT NULL DEFAULT '[]',
                external_peer_id       TEXT,
                ignored                INTEGER NOT NULL DEFAULT 0,
                allow_write            INTEGER NOT NULL DEFAULT 0,
                autonomy_paused        INTEGER NOT NULL DEFAULT 0,
                autonomy_paused_reason TEXT,
                typing_patience        REAL,
                read_inbox_max_id      INTEGER NOT NULL DEFAULT 0,
                last_human_activity_at INTEGER,
                last_human_message_at  INTEGER,
                created_at             INTEGER NOT NULL,
                updated_at             INTEGER NOT NULL
            );
            INSERT INTO contacts (
                chat_id, username, display_name, read_inbox_max_id,
                last_human_activity_at, last_human_message_at, created_at, updated_at
            ) VALUES (101, 'alice', 'Alice', 9, 1800, 1750, 100, 200);
            """
        )
        raw15.commit()
    finally:
        raw15.close()

    async with SqliteStore(db_15) as store15:
        async with store15.connection.execute("PRAGMA table_info(contacts)") as cur:
            cols15 = [row["name"] for row in await cur.fetchall()]
        assert len(cols15) == 8
        c101_15 = await store15.get_contact(101)
        assert c101_15 is not None and c101_15.last_human_message_at == 1750


@pytest.mark.asyncio
async def test_pacing_history_index_and_query_plan(tmp_path: Path) -> None:
    """Verify covering index exists and SQLite uses it without temp B-tree sorting."""
    db_path = tmp_path / "pacing_idx.db"
    async with SqliteStore(db_path) as store:
        async with store.connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'idx_messages_chat_deleted_ts_msgid'"
        ) as cur:
            row = await cur.fetchone()
        assert row is not None

        async with store.connection.execute(
            """
            EXPLAIN QUERY PLAN
            SELECT msg_id, is_outgoing, origin, text, timestamp
            FROM messages
            WHERE chat_id = ? AND deleted_at IS NULL AND timestamp >= ? AND timestamp <= ?
            ORDER BY timestamp DESC, msg_id DESC
            LIMIT ?
            """,
            (101, 1000, 2000, 50),
        ) as cur:
            plan_rows = await cur.fetchall()
        plan_text = " ".join(str(r["detail"]) for r in plan_rows)
        assert "idx_messages_chat_deleted_ts_msgid" in plan_text
        assert "USE TEMP B-TREE FOR ORDER BY" not in plan_text


@pytest.mark.asyncio
async def test_pacing_history_privacy_origins_questions_and_bounds(tmp_path: Path) -> None:
    """Verify zero plaintext, deleted exclusion, full origin retention + outbound_jobs normalization, and char_len/question flags."""
    db_path = tmp_path / "pacing.db"
    # Seed chat 202 before opening with denylisted_chat_ids=[202] to test silent omission of pre-existing denylisted chats.
    async with SqliteStore(db_path, owner_user_id=9999) as seed_store:
        await seed_store.upsert_contact(202, display_name="Blocked Bob", username="blocked_bob", now=1000)
        await seed_store.upsert_message(
            MessageRecord(
                chat_id=202,
                msg_id=1,
                sender_id=202,
                is_outgoing=False,
                origin="peer",
                text="BLOCKED_SECRET?",
                timestamp=1010,
                ingested_at=1010,
            )
        )

    async with SqliteStore(
        db_path,
        owner_user_id=9999,
        denylisted_chat_ids=[202],
    ) as store:
        await store.upsert_contact(101, display_name="Alice", username="secret_alice_handle", now=1000)

        await store.upsert_messages(
            [
                # Peer question with trailing whitespace
                MessageRecord(
                    chat_id=101,
                    msg_id=1,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="SECRET_BODY_1 are you free?  \n",
                    timestamp=1000,
                    ingested_at=1000,
                ),
                # Authentic human reply
                MessageRecord(
                    chat_id=101,
                    msg_id=2,
                    sender_id=9999,
                    is_outgoing=True,
                    origin="human",
                    text="SECRET_BODY_2 yes!",
                    timestamp=1015,
                    ingested_at=1015,
                ),
                # Daemon reply
                MessageRecord(
                    chat_id=101,
                    msg_id=3,
                    sender_id=9999,
                    is_outgoing=True,
                    origin="daemon",
                    text="SECRET_BODY_3 fullwidth？ ",
                    timestamp=1030,
                    ingested_at=1030,
                ),
                # Legacy outgoing origin='unknown' present in outbound_jobs.sent_msg_ids_json -> normalized to 'daemon'
                MessageRecord(
                    chat_id=101,
                    msg_id=4,
                    sender_id=9999,
                    is_outgoing=True,
                    origin="unknown",
                    text="SECRET_LEGACY_DAEMON",
                    timestamp=1045,
                    ingested_at=1045,
                ),
                # Legacy outgoing origin='unknown' NOT in outbound_jobs -> stays 'unknown'
                MessageRecord(
                    chat_id=101,
                    msg_id=5,
                    sender_id=9999,
                    is_outgoing=True,
                    origin="unknown",
                    text=None,
                    media_type="voice",
                    media_meta=MediaMetadata(duration_sec=12.0, file_name="secret_audio.ogg"),
                    timestamp=1060,
                    ingested_at=1060,
                ),
                # Soft-deleted message INSIDE [since, until] must be excluded from both messages and total_messages_in_window
                MessageRecord(
                    chat_id=101,
                    msg_id=6,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="SECRET_DELETED?",
                    timestamp=1055,
                    ingested_at=1055,
                ),
                # Out-of-window messages (before since=1000 and after until=1060)
                MessageRecord(
                    chat_id=101,
                    msg_id=0,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="before window?",
                    timestamp=999,
                    ingested_at=999,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=7,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="after window?",
                    timestamp=1061,
                    ingested_at=1061,
                ),
            ]
        )
        await store.mark_messages_deleted([6], chat_id=101, deleted_at=1080)

        # Record msg_id=4 as daemon-sent in outbound_jobs
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="job_legacy_daemon",
                chat_id=101,
                job_type="send_message",
                bubbles=[OutboundBubble(text="SECRET_LEGACY_DAEMON")],
                status="sent",
                sent_msg_ids=[4],
                created_at=1040,
                updated_at=1045,
            )
        )

        # Non-outgoing unknown message with msg_id=4 must NOT be reclassified to 'daemon'
        await store.upsert_contact(103, display_name="Carol", now=1000)
        await store.upsert_message(
            MessageRecord(
                chat_id=103,
                msg_id=4,
                sender_id=103,
                is_outgoing=False,
                origin="unknown",
                text="really? ok",
                timestamp=1050,
                ingested_at=1050,
            )
        )
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="job_carol_collision",
                chat_id=103,
                job_type="send_message",
                bubbles=[OutboundBubble(text="hi")],
                status="sent",
                sent_msg_ids=[4],
                created_at=1049,
                updated_at=1050,
            )
        )

        res = await store.get_pacing_history(
            chat_ids=[101, 202, 777000, 9999, 88888, 103],
            since=1000,
            until=1060,
        )
        assert res.since == 1000
        assert res.until == 1060
        assert res.truncated is False
        assert [c.chat_id for c in res.chats] == [101, 103]

        # Zero plaintext anywhere in serialized JSON
        dumped_json = res.model_dump_json()
        for forbidden_substr in (
            "SECRET_BODY_1",
            "SECRET_BODY_2",
            "SECRET_BODY_3",
            "SECRET_LEGACY_DAEMON",
            "SECRET_DELETED",
            "secret_alice_handle",
            "secret_audio.ogg",
            "blocked_bob",
            "BLOCKED_SECRET",
        ):
            assert forbidden_substr not in dumped_json

        dumped = res.model_dump()
        for chat_obj in dumped["chats"]:
            assert set(chat_obj.keys()) == {
                "chat_id",
                "display_name",
                "total_messages_in_window",
                "truncated",
                "messages",
            }
            for msg_obj in chat_obj["messages"]:
                assert set(msg_obj.keys()) == {
                    "msg_id",
                    "is_outgoing",
                    "origin",
                    "timestamp",
                    "char_len",
                    "ends_with_question",
                    "media_type",
                    "media_duration_sec",
                }

        c101 = res.chats[0]
        assert c101.display_name == "Alice"
        assert c101.total_messages_in_window == 5
        assert c101.truncated is False
        assert [m.msg_id for m in c101.messages] == [1, 2, 3, 4, 5]
        assert [m.origin for m in c101.messages] == ["peer", "human", "daemon", "daemon", "unknown"]
        assert [m.char_len for m in c101.messages] == [
            len("SECRET_BODY_1 are you free?  \n"),
            len("SECRET_BODY_2 yes!"),
            len("SECRET_BODY_3 fullwidth？ "),
            len("SECRET_LEGACY_DAEMON"),
            0,
        ]
        assert [m.ends_with_question for m in c101.messages] == [True, False, True, False, False]
        assert [m.media_type for m in c101.messages] == [None, None, None, None, "voice"]
        assert [m.media_duration_sec for m in c101.messages] == [None, None, None, None, 12.0]

        # Non-outgoing unknown message is NOT reclassified to 'daemon' and mid-sentence '?' is False
        c103 = res.chats[1]
        assert len(c103.messages) == 1
        assert c103.messages[0].origin == "unknown"
        assert c103.messages[0].ends_with_question is False


@pytest.mark.asyncio
async def test_pacing_history_truncation_fairness_and_validation(tmp_path: Path) -> None:
    """Verify newest-first truncation returned ascending, balanced max_total_messages, auto-selection, and validation errors."""
    db_path = tmp_path / "pacing_trunc.db"
    async with SqliteStore(db_path, allowed_chat_ids=[101, 102, 103, 104]) as store:
        for cid, name, base_ts in (
            (101, "Chat1", 1000),
            (102, "Chat2", 2000),
            (103, "Chat3", 3000),
            (104, "Chat4", 4000),
        ):
            await store.upsert_contact(cid, display_name=name, now=base_ts)
            await store.upsert_messages(
                [
                    MessageRecord(
                        chat_id=cid,
                        msg_id=idx,
                        sender_id=cid,
                        is_outgoing=(idx % 2 == 0),
                        origin="human" if idx % 2 == 0 else "peer",
                        text=f"m{idx}",
                        # Deliberately create a timestamp tie on idx 9 & 10 to test msg_id tie-breaking
                        timestamp=base_ts + (9 if idx == 10 else idx) * 10,
                        ingested_at=base_ts + idx * 10,
                    )
                    for idx in range(1, 11)
                ]
            )

        # 1. Per-chat newest-first truncation returned chronologically ascending
        single = await store.get_pacing_history(chat_ids=[101], max_messages_per_chat=4)
        assert single.truncated is True
        assert len(single.chats) == 1
        assert single.chats[0].total_messages_in_window == 10
        assert single.chats[0].truncated is True
        assert [m.msg_id for m in single.chats[0].messages] == [7, 8, 9, 10]

        # 2. Balanced multi-chat budgeting under max_total_messages:
        # 4 chats * max_messages_per_chat=8 = 32 > max_total_messages=12 -> effective_per_chat = 3 each
        balanced = await store.get_pacing_history(
            chat_ids=[101, 102, 103, 104],
            max_messages_per_chat=8,
            max_total_messages=12,
        )
        assert balanced.truncated is True
        assert len(balanced.chats) == 4
        for chat in balanced.chats:
            assert chat.total_messages_in_window == 10
            assert chat.truncated is True
            assert [m.msg_id for m in chat.messages] == [8, 9, 10]

        # 3. Extreme max_total_messages < len(selected_chats) still respects hard total cap
        tiny = await store.get_pacing_history(
            chat_ids=[101, 102, 103, 104],
            max_messages_per_chat=10,
            max_total_messages=2,
        )
        assert tiny.truncated is True
        assert sum(len(c.messages) for c in tiny.chats) == 2

        # 4. Auto-selection when chat_ids=None orders by most recent activity and respects max_chats
        auto = await store.get_pacing_history(max_chats=2, max_messages_per_chat=2)
        assert auto.truncated is True
        assert [c.chat_id for c in auto.chats] == [104, 103]
        assert [m.msg_id for m in auto.chats[0].messages] == [9, 10]

        # 5. ALLOWED_CHAT_IDS silently omits non-allowed chats without error
        outside = await store.get_pacing_history(chat_ids=[999])
        assert outside.chats == []
        assert outside.truncated is False

        # 6. Validation errors
        invalid_calls = [
            {"chat_ids": [0]},
            {"chat_ids": [-5]},
            {"chat_ids": list(range(1, 102))},
            {"since": -1},
            {"until": -1},
            {"since": 2000, "until": 1000},
            {"max_chats": 0},
            {"max_chats": 101},
            {"max_messages_per_chat": 0},
            {"max_messages_per_chat": 2001},
            {"max_total_messages": 0},
            {"max_total_messages": 25001},
        ]
        for kwargs in invalid_calls:
            with pytest.raises(ValueError):
                await store.get_pacing_history(**kwargs)


@pytest.mark.asyncio
async def test_pacing_history_media_metadata_and_playable_media_range(tmp_path: Path) -> None:
    """Verify v1.11 media_type/media_duration_sec privacy-safe normalization and list_playable_media_in_range."""
    db_path = tmp_path / "pacing_media.db"
    async with SqliteStore(db_path) as store:
        await store.upsert_contact(101, display_name="Alice", now=1000)
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=1,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="voice",
                    media_meta=MediaMetadata(
                        duration_sec=14.5,
                        file_name="secret_voice.ogg",
                        mime_type="audio/ogg",
                    ),
                    timestamp=1010,
                    ingested_at=1010,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=2,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="video_note",
                    media_meta=MediaMetadata(duration_sec=9),
                    timestamp=1020,
                    ingested_at=1020,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=3,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="sticker",
                    media_meta=MediaMetadata(
                        sticker_id="secret_stk_id",
                        sticker_emoji="🔥",
                        sticker_set_name="secret_pack",
                    ),
                    timestamp=1030,
                    ingested_at=1030,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=4,
                    sender_id=9999,
                    is_outgoing=True,
                    origin="human",
                    media_type="voice",
                    media_meta=MediaMetadata(duration_sec=5.0),
                    timestamp=1040,
                    ingested_at=1040,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=5,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="voice",
                    media_meta=MediaMetadata(duration_sec=7.0),
                    timestamp=1050,
                    ingested_at=1050,
                ),
            ]
        )
        await store.mark_messages_deleted([5], chat_id=101, deleted_at=1055)
        # Inject malformed duration_sec directly in SQLite to verify defensive normalization.
        await store.connection.execute(
            """
            INSERT INTO messages (
                chat_id, msg_id, sender_id, is_outgoing, origin, text,
                media_type, media_meta_json, timestamp, ingested_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                101,
                6,
                101,
                0,
                "peer",
                None,
                "voice",
                '{"duration_sec": -3.0}',
                1060,
                1060,
            ),
        )
        await store.connection.commit()

        res = await store.get_pacing_history(chat_ids=[101])
        dumped_json = res.model_dump_json()
        for forbidden in ("secret_voice.ogg", "audio/ogg", "secret_stk_id", "secret_pack"):
            assert forbidden not in dumped_json

        msgs = res.chats[0].messages
        assert [(m.msg_id, m.media_type, m.media_duration_sec) for m in msgs] == [
            (1, "voice", 14.5),
            (2, "video_note", 9.0),
            (3, "sticker", None),
            (4, "voice", 5.0),
            (6, "voice", None),
        ]

        # list_playable_media_in_range includes only non-deleted incoming voice/video_note in (after, up_to].
        playable = await store.list_playable_media_in_range(101, after_msg_id=0, up_to_msg_id=6)
        assert playable == [(1, 14.5), (2, 9.0), (6, 0.0)]
        assert await store.list_playable_media_in_range(101, after_msg_id=2, up_to_msg_id=2) == []


async def test_read_chat_active_outbound_job_priority_and_fifo_order() -> None:
    async with SqliteStore(":memory:") as store:
        await store.upsert_contact(101, display_name="Alice", now=100)
        await store.upsert_contact(102, display_name="Bob", now=100)

        # Unrelated chat job must never leak into chat 101.
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="other-chat-send",
                chat_id=102,
                job_type="send_message",
                bubbles=[OutboundBubble(text="wrong chat")],
                status="in_progress",
                created_at=100,
                updated_at=100,
            )
        )

        # 1. in_progress send_message beats a newer queued mark_as_read.
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="send-in-progress",
                chat_id=101,
                job_type="send_message",
                bubbles=[OutboundBubble(text="hello")],
                status="in_progress",
                created_at=200,
                updated_at=205,
            )
        )
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="mark-queued-newer",
                chat_id=101,
                job_type="mark_as_read",
                up_to_msg_id=10,
                status="queued",
                created_at=300,
                updated_at=300,
            )
        )
        res = await store.read_chat(101)
        assert res.active_outbound_job is not None
        assert res.active_outbound_job.job_id == "send-in-progress"

        # Finish send-in-progress; mark-queued-newer becomes visible.
        await store.update_outbound_job("send-in-progress", status="sent", updated_at=305)
        res = await store.read_chat(101)
        assert res.active_outbound_job is not None
        assert res.active_outbound_job.job_id == "mark-queued-newer"

        # 2. queued send_message beats both an in_progress and a newer queued mark_as_read.
        await store.update_outbound_job("mark-queued-newer", status="in_progress", updated_at=310)
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="mark-queued-newest",
                chat_id=101,
                job_type="mark_as_read",
                up_to_msg_id=11,
                status="queued",
                created_at=400,
                updated_at=400,
            )
        )
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="send-queued-older",
                chat_id=101,
                job_type="send_message",
                bubbles=[OutboundBubble(text="queued reply")],
                status="queued",
                created_at=350,
                updated_at=350,
            )
        )
        res = await store.read_chat(101)
        assert res.active_outbound_job is not None
        assert res.active_outbound_job.job_id == "send-queued-older"

        # 3. Same job_type: in_progress beats older queued; multiple queued break ties FIFO.
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="send-queued-same-ts-second",
                chat_id=101,
                job_type="send_message",
                bubbles=[OutboundBubble(text="same ts second")],
                status="queued",
                created_at=350,
                updated_at=350,
            )
        )
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="send-queued-newer-ts",
                chat_id=101,
                job_type="send_message",
                bubbles=[OutboundBubble(text="newer ts")],
                status="queued",
                created_at=360,
                updated_at=360,
            )
        )
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="send-in-progress-newer",
                chat_id=101,
                job_type="send_message",
                bubbles=[OutboundBubble(text="active now")],
                status="in_progress",
                created_at=370,
                updated_at=370,
            )
        )
        res = await store.read_chat(101)
        assert res.active_outbound_job is not None
        assert res.active_outbound_job.job_id == "send-in-progress-newer"

        # Once send-in-progress-newer completes, oldest FIFO queued send_message wins
        # (created_at=350, earlier rowid).
        await store.update_outbound_job("send-in-progress-newer", status="sent", updated_at=375)
        res = await store.read_chat(101)
        assert res.active_outbound_job is not None
        assert res.active_outbound_job.job_id == "send-queued-older"

        await store.update_outbound_job("send-queued-older", status="sent", updated_at=380)
        res = await store.read_chat(101)
        assert res.active_outbound_job is not None
        assert res.active_outbound_job.job_id == "send-queued-same-ts-second"

        await store.update_outbound_job("send-queued-same-ts-second", status="sent", updated_at=385)
        res = await store.read_chat(101)
        assert res.active_outbound_job is not None
        assert res.active_outbound_job.job_id == "send-queued-newer-ts"

        # Once all send_message jobs are done, in_progress mark_as_read beats queued mark_as_read.
        await store.update_outbound_job("send-queued-newer-ts", status="sent", updated_at=390)
        res = await store.read_chat(101)
        assert res.active_outbound_job is not None
        assert res.active_outbound_job.job_id == "mark-queued-newer"

        # Completing that leaves the remaining queued mark_as_read.
        await store.update_outbound_job("mark-queued-newer", status="completed", updated_at=395)
        res = await store.read_chat(101)
        assert res.active_outbound_job is not None
        assert res.active_outbound_job.job_id == "mark-queued-newest"


async def test_get_inbox_status_volume_window_days() -> None:
    now = 2_000_000
    cutoff = now - 7 * 86400

    async with SqliteStore(":memory:") as store:
        await store.upsert_contact(101, display_name="Active Mix", now=100)
        await store.upsert_contact(102, display_name="Media Only", now=100)
        await store.upsert_contact(103, display_name="Quiet Window", now=100)
        await store.upsert_contact(104, display_name="Empty Chat", now=100)
        await store.upsert_contact(100, display_name="Page Two Only", now=100)

        await store.upsert_messages(
            [
                # 101: outside window + all 4 origins + media-only + soft-deleted
                _msg(101, 1, is_outgoing=False, origin="peer", text="outside", timestamp=cutoff - 1),
                _msg(101, 2, is_outgoing=False, origin="peer", text="12345", timestamp=cutoff),
                _msg(101, 3, is_outgoing=True, origin="human", text="abc", timestamp=cutoff + 100),
                _msg(101, 4, is_outgoing=True, origin="daemon", text="de", timestamp=cutoff + 200),
                _msg(101, 5, is_outgoing=True, origin="unknown", text="fghi", timestamp=cutoff + 300),
                _msg(
                    101,
                    6,
                    is_outgoing=False,
                    origin="peer",
                    text=None,
                    media_type="voice",
                    media_meta=MediaMetadata(duration_sec=5.0),
                    timestamp=cutoff + 400,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=7,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="deleted!",
                    timestamp=cutoff + 500,
                    deleted_at=cutoff + 550,
                    ingested_at=cutoff + 500,
                ),
                # 102: media-only in window -> volume_chars=0, volume_min_msg_id=10
                _msg(
                    102,
                    10,
                    is_outgoing=False,
                    origin="peer",
                    text=None,
                    media_type="photo",
                    timestamp=cutoff + 50,
                ),
                # 103: old non-deleted + soft-deleted in window -> 0 / None
                _msg(103, 20, is_outgoing=False, origin="peer", text="old msg", timestamp=cutoff - 10),
                MessageRecord(
                    chat_id=103,
                    msg_id=21,
                    sender_id=999,
                    is_outgoing=True,
                    origin="human",
                    text="deleted in window",
                    timestamp=cutoff + 25,
                    deleted_at=cutoff + 30,
                    ingested_at=cutoff + 25,
                ),
            ]
        )

        executed_calls: list[tuple[str, Any]] = []
        orig_execute = store.connection.execute

        def _spy_execute(sql: str, parameters: Any = ()) -> Any:
            executed_calls.append((sql, list(parameters) if parameters is not None else []))
            return orig_execute(sql, parameters)

        store.connection.execute = _spy_execute  # type: ignore[method-assign]

        # 1. Omitted volume_window_days skips volume query and leaves fields None.
        without_vol = await store.get_inbox_status(limit=4, now=now)
        assert not any("GROUP BY chat_id" in sql for sql, _ in executed_calls)
        assert [d.chat_id for d in without_vol.dialogs] == [101, 102, 103, 104]
        assert all(d.volume_chars is None and d.volume_min_msg_id is None for d in without_vol.dialogs)

        # 2. volume_window_days=7 runs exactly one grouped SQL query for the page's chat_ids.
        executed_calls.clear()
        with_vol = await store.get_inbox_status(limit=4, volume_window_days=7, now=now)
        group_queries = [(sql, params) for sql, params in executed_calls if "GROUP BY chat_id" in sql]
        assert len(group_queries) == 1
        assert group_queries[0][1] == [101, 102, 103, 104, cutoff]

        by_id = {d.chat_id: d for d in with_vol.dialogs}
        assert by_id[101].volume_chars == 14
        assert by_id[101].volume_min_msg_id == 2
        assert by_id[102].volume_chars == 0
        assert by_id[102].volume_min_msg_id == 10
        assert by_id[103].volume_chars == 0
        assert by_id[103].volume_min_msg_id is None
        assert by_id[104].volume_chars == 0
        assert by_id[104].volume_min_msg_id is None

        # 3. Boundary values [1, 90] succeed; invalid values raise ValueError.
        res_1 = await store.get_inbox_status(chat_ids=[101], volume_window_days=1, now=now)
        assert res_1.dialogs[0].volume_chars == 0
        assert res_1.dialogs[0].volume_min_msg_id is None

        res_90 = await store.get_inbox_status(chat_ids=[101], volume_window_days=90, now=now)
        assert res_90.dialogs[0].volume_chars == 21
        assert res_90.dialogs[0].volume_min_msg_id == 1

        for bad_days in (0, -1, 91, True, False, 7.5, "7"):
            with pytest.raises(ValueError, match="volume_window_days"):
                await store.get_inbox_status(volume_window_days=bad_days, now=now)  # type: ignore[arg-type]


async def test_v16_default_5s_takeover_until_and_structured_or_legacy_bubbles() -> None:
    async with SqliteStore(":memory:") as store:
        assert store.human_takeover_cooldown_sec == 5
        await store.upsert_contact(101, display_name="Alice", now=1000)

        # No activity -> inactive, human_takeover_until is None
        before = await store.read_chat(101, now=1000)
        assert before.human_active_in_chat_recently is False
        assert before.human_takeover_until is None

        # Record human activity at t=1000 -> active until 1005
        await store.record_human_activity(101, 1000, now=1000)
        active = await store.read_chat(101, now=1004)
        assert active.human_active_in_chat_recently is True
        assert active.human_takeover_until == 1005

        expired = await store.read_chat(101, now=1005)
        assert expired.human_active_in_chat_recently is False
        assert expired.human_takeover_until is None

        # Structured per-bubble OutboundJobRecord round-trip
        structured_job = OutboundJobRecord(
            job_id="job-v16",
            chat_id=101,
            job_type="send_message",
            bubbles=[
                OutboundBubble(text="answer 1", reply_to_msg_id=10),
                OutboundBubble(text="answer 2", reply_to_msg_id=None),
                OutboundBubble(text="answer 3", reply_to_msg_id=12),
            ],
            status="aborted_new_message",
            sent_msg_ids=[99],
            created_at=1010,
            updated_at=1011,
        )
        await store.create_outbound_job(structured_job)
        fetched = await store.get_outbound_job("job-v16")
        assert fetched is not None
        assert fetched.bubbles == [
            OutboundBubble(text="answer 1", reply_to_msg_id=10),
            OutboundBubble(text="answer 2", reply_to_msg_id=None),
            OutboundBubble(text="answer 3", reply_to_msg_id=12),
        ]

        # aborted_draft still returns plain list[str] summaries
        aborted = await store.get_last_aborted_draft(101)
        assert aborted is not None
        assert aborted.sent_bubbles == ["answer 1"]
        assert aborted.unsent_bubbles == ["answer 2", "answer 3"]

        # Legacy pre-v1.6 SQLite row (list[str] + top-level reply_to_msg_id) upgrades cleanly
        await store.connection.execute(
            """
            INSERT INTO outbound_jobs (
                job_id, chat_id, job_type, bubbles_json, mark_read, reply_to_msg_id,
                status, sent_msg_ids_json, created_at, updated_at
            ) VALUES (
                'job-legacy-v15', 101, 'send_message', '["legacy 1", "legacy 2"]', 1, 77,
                'queued', '[]', 1020, 1020
            )
            """
        )
        await store.connection.commit()
        legacy = await store.get_outbound_job("job-legacy-v15")
        assert legacy is not None
        assert legacy.bubbles == [
            OutboundBubble(text="legacy 1", reply_to_msg_id=77),
            OutboundBubble(text="legacy 2", reply_to_msg_id=None),
        ]


async def test_v18_stickers_table_migration_upsert_fetch_and_set_cache(tmp_path: Path) -> None:
    db_path = tmp_path / "pre_v18.db"
    raw = sqlite3.connect(db_path)
    raw.executescript(
        """
        CREATE TABLE contacts (
            chat_id INTEGER PRIMARY KEY,
            username TEXT,
            display_name TEXT NOT NULL,
            read_inbox_max_id INTEGER NOT NULL DEFAULT 0,
            last_human_activity_at INTEGER,
            last_human_message_at INTEGER,
            created_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL
        );
        CREATE TABLE messages (
            rowid_pk INTEGER PRIMARY KEY AUTOINCREMENT,
            chat_id INTEGER NOT NULL,
            msg_id INTEGER NOT NULL,
            sender_id INTEGER,
            is_outgoing INTEGER NOT NULL,
            origin TEXT NOT NULL DEFAULT 'unknown',
            text TEXT,
            media_type TEXT,
            media_meta_json TEXT,
            reply_to_msg_id INTEGER,
            timestamp INTEGER NOT NULL,
            edited_at INTEGER,
            deleted_at INTEGER,
            reactions_json TEXT,
            ingested_at INTEGER NOT NULL,
            UNIQUE (chat_id, msg_id)
        );
        CREATE TABLE outbound_jobs (
            job_id TEXT PRIMARY KEY,
            chat_id INTEGER NOT NULL,
            job_type TEXT NOT NULL,
            bubbles_json TEXT,
            payload_json TEXT,
            up_to_msg_id INTEGER,
            mark_read INTEGER NOT NULL DEFAULT 1,
            patience REAL,
            reply_to_msg_id INTEGER,
            status TEXT NOT NULL,
            sent_msg_ids_json TEXT NOT NULL DEFAULT '[]',
            error TEXT,
            created_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL
        );
        """
    )
    raw.commit()
    raw.close()

    async with SqliteStore(
        db_path,
        owner_user_id=999,
        denylisted_chat_ids=[555],
        allowed_chat_ids=[101, 555],
    ) as store:
        await store.upsert_contact(101, display_name="Alice", now=100)

        # Denylisted and non-allowed source_chat_id are rejected
        with pytest.raises(DenylistedChatError):
            await store.upsert_sticker(
                StickerRecord(
                    sticker_id="tg_doc_1",
                    document_id=1,
                    access_hash=1,
                    source_chat_id=555,
                    updated_at=100,
                )
            )
        with pytest.raises(ChatNotAllowedError):
            await store.upsert_sticker(
                StickerRecord(
                    sticker_id="tg_doc_2",
                    document_id=2,
                    access_hash=2,
                    source_chat_id=202,
                    updated_at=100,
                )
            )

        s1 = await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_1001",
                document_id=1001,
                access_hash=-987654321,
                file_reference=b"\xaa\xbb",
                sticker_set_id=42,
                sticker_set_name=None,
                sticker_emoji="🔥",
                mime_type="application/x-tgsticker",
                animated=True,
                source_chat_id=101,
                source_msg_id=10,
                updated_at=100,
            )
        )
        assert s1.access_hash == -987654321
        assert s1.file_reference == b"\xaa\xbb"
        assert await store.get_sticker_set_name(42) is None

        # Caching set name persists to sticker_sets and backfills NULL sticker_set_name rows
        await store.cache_sticker_set_name(42, "fire_pack", now=120)
        assert await store.get_sticker_set_name(42) == "fire_pack"
        fetched = await store.get_sticker("tg_doc_1001")
        assert fetched is not None
        assert fetched.sticker_set_name == "fire_pack"

        # Subsequent upsert with empty file_reference and NULL set_name preserves cached values
        updated = await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_1001",
                document_id=1001,
                access_hash=-987654321,
                file_reference=b"",
                sticker_set_id=42,
                sticker_set_name=None,
                sticker_emoji="🔥",
                mime_type="application/x-tgsticker",
                animated=True,
                source_chat_id=101,
                source_msg_id=11,
                updated_at=130,
            )
        )
        assert updated.file_reference == b"\xaa\xbb"
        assert updated.sticker_set_name == "fire_pack"
        assert updated.source_msg_id == 11
        assert await store.get_sticker("tg_doc_missing") is None


async def test_style_profile_v18_multi_turn_widening_ceiling_and_sticker_fields() -> None:
    now = 1_800_000_000
    chat_id = 101
    async with SqliteStore(":memory:", owner_user_id=999) as store:
        await store.upsert_contact(chat_id, display_name="Alice", now=now)
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_500",
                document_id=500,
                access_hash=123,
                file_reference=b"\x01",
                sticker_set_id=88,
                sticker_set_name="react_pack",
                sticker_emoji="💀",
                mime_type="video/webm",
                animated=True,
                source_chat_id=chat_id,
                source_msg_id=2,
                updated_at=now,
            )
        )

        # Exchange 1: owner-initiated -> peer (with sticker_id) -> owner (quote_reply) -> peer -> owner
        # Total = 5 alternating turns, well within default max_exchange_turns=6.
        msgs: list[MessageRecord] = [
            _msg(chat_id, 1, is_outgoing=True, origin="human", text="started a thread", timestamp=now - 5000),
            _msg(
                chat_id,
                2,
                is_outgoing=False,
                origin="peer",
                text=None,
                media_type="sticker",
                media_meta=MediaMetadata(sticker_id="tg_doc_500", sticker_emoji="💀"),
                timestamp=now - 4950,
            ),
            _msg(
                chat_id,
                3,
                is_outgoing=True,
                origin="human",
                text="wait really",
                reply_to_msg_id=2,
                timestamp=now - 4900,
            ),
            _msg(chat_id, 4, is_outgoing=False, origin="peer", text="yeah fr", timestamp=now - 4850),
            _msg(chat_id, 5, is_outgoing=True, origin="human", text="wild", timestamp=now - 4800),
        ]

        # Exchange 2 (after 2000s silence > 1800s): 20 alternating turns (10 peer + 10 owner),
        # 2 messages per turn = 40 messages total, testing max_exchange_turns=12 and 30-msg ceiling.
        base_t = now - 2500
        mid = 10
        for turn_i in range(10):
            t_peer = base_t + turn_i * 120
            msgs.append(_msg(chat_id, mid, is_outgoing=False, origin="peer", text=f"p{turn_i}a", timestamp=t_peer))
            mid += 1
            msgs.append(_msg(chat_id, mid, is_outgoing=False, origin="peer", text=f"p{turn_i}b", timestamp=t_peer + 5))
            mid += 1
            msgs.append(_msg(chat_id, mid, is_outgoing=True, origin="human", text=f"o{turn_i}a", timestamp=t_peer + 20))
            mid += 1
            msgs.append(_msg(chat_id, mid, is_outgoing=True, origin="human", text=f"o{turn_i}b", timestamp=t_peer + 25))
            mid += 1

        await store.upsert_messages(msgs)

        for bad_turns in (0, -1, 13, True, False, "6"):
            with pytest.raises(ValueError, match="max_exchange_turns"):
                await store.get_style_profile(chat_id, now=now, max_exchange_turns=bad_turns)  # type: ignore[arg-type]

        prof_default = await store.get_style_profile(chat_id, now=now)
        assert prof_default is not None
        assert prof_default.sample_size_turns == 13

        first = prof_default.candidates[0]
        assert first.kind == "quote_reply"
        assert [m.msg_id for m in first.messages] == [1, 2, 3, 4, 5]
        sticker_msg = first.messages[1]
        assert sticker_msg.sticker_id == "tg_doc_500"
        assert sticker_msg.sticker_set_name == "react_pack"
        assert sticker_msg.sticker_animated is True
        assert sticker_msg.sticker_emoji == "💀"

        # Verify zero overlapping owner msg_ids across all candidates
        seen_owner_ids: list[int] = [
            m.msg_id for c in prof_default.candidates for m in c.messages if m.role == "owner"
        ]
        assert len(seen_owner_ids) == len(set(seen_owner_ids))

        # Test max_exchange_turns=12 + 30-message safety ceiling:
        # 2 msgs/turn -> 12 turns = 24 msgs <= 30. Add a dense 35-msg turn to verify 30-msg cap.
        prof_12 = await store.get_style_profile(chat_id, now=now, max_exchange_turns=12)
        assert prof_12 is not None
        assert all(len(c.messages) <= 30 for c in prof_12.candidates)
        assert max(len(c.messages) for c in prof_12.candidates) == 24

        # Dense multi-bubble turn exceeding 30 msgs is capped at 30
        dense_msgs = [
            _msg(chat_id, 500 + i, is_outgoing=False, origin="peer", text=f"spam {i}", timestamp=now - 500 + i)
            for i in range(32)
        ] + [
            _msg(chat_id, 540, is_outgoing=True, origin="human", text="got it", timestamp=now - 400)
        ]
        await store.upsert_messages(dense_msgs)
        prof_capped = await store.get_style_profile(chat_id, now=now, max_exchange_turns=12)
        assert prof_capped is not None
        assert all(len(c.messages) <= 30 for c in prof_capped.candidates)


async def test_get_sticker_emoji_context_db_grouping_hygiene_and_validation(tmp_path: Path) -> None:
    now = 1_800_000_000
    db_path = tmp_path / "sticker_ctx.db"
    async with SqliteStore(
        db_path,
        owner_user_id=999,
        denylisted_chat_ids=[555],
        allowed_chat_ids=[101, 555],
    ) as store:
        await store.upsert_contact(101, display_name="Alice", now=now)
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_A",
                document_id=10,
                access_hash=1,
                file_reference=b"\x01",
                sticker_set_id=1,
                sticker_set_name="pack_alpha",
                sticker_emoji="😂",
                mime_type="image/webp",
                animated=False,
                source_chat_id=101,
                source_msg_id=2,
                updated_at=now,
            )
        )
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_B",
                document_id=20,
                access_hash=2,
                file_reference=b"\x02",
                sticker_set_id=2,
                sticker_set_name="pack_beta",
                sticker_emoji="💀",
                mime_type="application/x-tgsticker",
                animated=True,
                source_chat_id=101,
                source_msg_id=10,
                updated_at=now,
            )
        )

        # Visibility fuses & positive chat_id
        for denied in (*sorted(IMMUTABLE_DENYLIST_CHAT_IDS), 999, 555):
            with pytest.raises(DenylistedChatError):
                await store.get_sticker_emoji_context(denied, now=now)
        with pytest.raises(ChatNotAllowedError):
            await store.get_sticker_emoji_context(202, now=now)
        for bad_chat in (0, -5, True, False, "101"):
            with pytest.raises(ValueError):
                await store.get_sticker_emoji_context(bad_chat, now=now)  # type: ignore[arg-type]

        # Empty chat returns empty response cleanly
        empty = await store.get_sticker_emoji_context(101, now=now)
        assert empty.chat_id == 101
        assert empty.sample_size_sticker_msgs == 0
        assert empty.sample_size_reaction_msgs == 0
        assert empty.latest_owner_msg_id is None
        assert empty.stickers == []
        assert empty.emojis == []
        assert empty.reactions == []

        # Populate conversation with authentic, daemon, legacy-daemon, deleted, peer, and >180d msgs
        msgs: list[MessageRecord] = [
            # >180d ancient sticker (must be excluded from default 180d lookback)
            _msg(
                101,
                1,
                is_outgoing=True,
                origin="human",
                text=None,
                media_type="sticker",
                media_meta=MediaMetadata(sticker_id="tg_doc_A"),
                timestamp=now - 200 * 86400,
            ),
            # Sticker A occurrence 1 (msg 3, preceded by peer msg 2)
            _msg(101, 2, is_outgoing=False, origin="peer", text="lol look at this", timestamp=now - 1000),
            _msg(
                101,
                3,
                is_outgoing=True,
                origin="human",
                text=None,
                media_type="sticker",
                media_meta=MediaMetadata(sticker_id="tg_doc_A", sticker_emoji="😂", sticker_animated=False),
                timestamp=now - 990,
            ),
            # Sticker B occurrence 1 (msg 5, preceded by peer msg 4)
            _msg(101, 4, is_outgoing=False, origin="peer", text="deployed to prod", timestamp=now - 900),
            _msg(
                101,
                5,
                is_outgoing=True,
                origin="human",
                text=None,
                media_type="sticker",
                media_meta=MediaMetadata(sticker_id="tg_doc_B"),
                timestamp=now - 890,
            ),
            # Daemon sticker (msg 6) and legacy unknown-in-outbound_jobs sticker (msg 7) -> excluded!
            _msg(
                101,
                6,
                is_outgoing=True,
                origin="daemon",
                text=None,
                media_type="sticker",
                media_meta=MediaMetadata(sticker_id="tg_doc_B"),
                timestamp=now - 850,
            ),
            _msg(
                101,
                7,
                is_outgoing=True,
                origin="unknown",
                text=None,
                media_type="sticker",
                media_meta=MediaMetadata(sticker_id="tg_doc_B"),
                timestamp=now - 840,
            ),
            # Soft-deleted sticker (msg 8) -> excluded!
            MessageRecord(
                chat_id=101,
                msg_id=8,
                sender_id=999,
                is_outgoing=True,
                origin="human",
                media_type="sticker",
                media_meta=MediaMetadata(sticker_id="tg_doc_B"),
                timestamp=now - 830,
                deleted_at=now - 800,
                ingested_at=now - 830,
            ),
            # Sticker A occurrence 2 (msg 9) -> Sticker A count=2, Sticker B count=1
            _msg(
                101,
                9,
                is_outgoing=True,
                origin="unknown",
                text=None,
                media_type="sticker",
                media_meta=MediaMetadata(sticker_id="tg_doc_A"),
                timestamp=now - 700,
            ),
            # Inline emojis: ✨ appears 2x (msg 11, 13), 🔥 appears 2x (msg 13, 15, newer), 😅 appears 1x (not recurring), daemon 🚀 excluded
            _msg(101, 10, is_outgoing=False, origin="peer", text="build broke", timestamp=now - 600),
            _msg(101, 11, is_outgoing=True, origin="human", text="love that ✨", timestamp=now - 590),
            _msg(101, 12, is_outgoing=True, origin="daemon", text="daemon 🚀🚀", timestamp=now - 580),
            _msg(101, 13, is_outgoing=True, origin="human", text="amazing ✨🔥 😅", timestamp=now - 570),
            _msg(101, 14, is_outgoing=False, origin="peer", text="fixed now", timestamp=now - 500),
            _msg(101, 15, is_outgoing=True, origin="human", text="ship it 🔥", timestamp=now - 490),
        ]
        await store.upsert_messages(msgs)
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="legacy-sticker-daemon",
                chat_id=101,
                job_type="send_message",
                bubbles=[OutboundBubble(text="legacy")],
                status="sent",
                sent_msg_ids=[7],
                created_at=now - 840,
                updated_at=now - 840,
            )
        )

        # Validation bounds check
        for bad_kwargs in (
            {"lookback_days": 0},
            {"lookback_days": 366},
            {"lookback_days": True},
            {"max_stickers": 0},
            {"max_stickers": 51},
            {"max_stickers": False},
            {"max_emojis": 0},
            {"max_emojis": 31},
            {"max_emojis": True},
            {"max_reactions": 0},
            {"max_reactions": 31},
            {"max_reactions": True},
            {"max_reactions": False},
            {"samples_per_item": 0},
            {"samples_per_item": 11},
            {"samples_per_item": True},
            {"context_messages_before": -1},
            {"context_messages_before": 11},
            {"context_messages_before": False},
        ):
            with pytest.raises(ValueError):
                await store.get_sticker_emoji_context(101, now=now, **bad_kwargs)  # type: ignore[arg-type]

        ctx = await store.get_sticker_emoji_context(101, now=now, context_messages_before=2)
        assert ctx.chat_id == 101
        assert ctx.sample_size_sticker_msgs == 3
        assert ctx.latest_owner_msg_id == 15

        assert [s.sticker_id for s in ctx.stickers] == ["tg_doc_A", "tg_doc_B"]
        s_a, s_b = ctx.stickers
        assert s_a.owner_send_count == 2
        assert s_a.sample_msg_id == 9
        assert s_a.sticker_set_name == "pack_alpha"
        assert s_a.sticker_emoji == "😂"
        assert s_a.animated is False
        assert len(s_a.samples) == 2
        # Newest sample first (msg 9), oldest second (msg 3), each ending with target owner msg
        assert s_a.samples[0].messages[-1].msg_id == 9
        assert s_a.samples[1].messages[-1].msg_id == 3
        assert [m.msg_id for m in s_a.samples[1].messages] == [1, 2, 3]

        assert s_b.owner_send_count == 1
        assert s_b.sample_msg_id == 5
        assert s_b.sticker_set_name == "pack_beta"
        assert s_b.animated is True

        # Emojis: 🔥 (count=2, latest=15) ahead of ✨ (count=2, latest=13); 😅 (count=1) and 🚀 (daemon) omitted
        assert [e.emoji for e in ctx.emojis] == ["🔥", "✨"]
        assert ctx.emojis[0].owner_send_count == 2
        assert [m.msg_id for m in ctx.emojis[0].samples[0].messages] == [13, 14, 15]
        assert ctx.emojis[1].owner_send_count == 2

        # context_messages_before=0 includes only target owner message
        ctx0 = await store.get_sticker_emoji_context(
            101, now=now, max_stickers=1, max_emojis=1, samples_per_item=1, context_messages_before=0
        )
        assert len(ctx0.stickers) == 1
        assert len(ctx0.stickers[0].samples) == 1
        assert [m.msg_id for m in ctx0.stickers[0].samples[0].messages] == [9]
        assert len(ctx0.emojis) == 1
        assert [m.msg_id for m in ctx0.emojis[0].samples[0].messages] == [15]

        # Wire payload contains zero private delivery fields
        dumped_json = ctx.model_dump_json()
        for forbidden in ("document_id", "access_hash", "file_reference"):
            assert forbidden not in dumped_json


async def test_get_sticker_emoji_context_v19_reactions_hygiene_and_reaction_only_chats(
    tmp_path: Path,
) -> None:
    """Verify v1.9 reaction grouping, rare self-reactions, reaction-only chats, and outbound_jobs exclusion."""
    now = 1_800_000_000
    db_path = tmp_path / "sticker_ctx_v19.db"

    def _rxn_msg(
        msg_id: int,
        *,
        is_outgoing: bool,
        origin: str,
        text: str,
        timestamp: int,
        reactions: list[MessageReaction] | None = None,
        deleted_at: int | None = None,
    ) -> MessageRecord:
        return MessageRecord(
            chat_id=101,
            msg_id=msg_id,
            sender_id=999 if is_outgoing else 101,
            is_outgoing=is_outgoing,
            origin=origin,  # type: ignore[arg-type]
            text=text,
            timestamp=timestamp,
            deleted_at=deleted_at,
            reactions=reactions or [],
            ingested_at=timestamp,
        )

    async with SqliteStore(db_path, owner_user_id=999) as store:
        await store.upsert_contact(101, display_name="Alice", now=now)

        # Reaction-only chat: zero authentic owner text/sticker messages, only peer msgs with owner reactions
        await store.upsert_messages(
            [
                # Ancient peer msg > 180d with chosen reaction -> excluded from 180d lookback
                _rxn_msg(
                    1,
                    is_outgoing=False,
                    origin="peer",
                    text="ancient msg",
                    timestamp=now - 200 * 86400,
                    reactions=[MessageReaction(emoji="👍", count=1, chosen=True)],
                ),
                # Soft-deleted peer msg -> excluded!
                _rxn_msg(
                    2,
                    is_outgoing=False,
                    origin="peer",
                    text="deleted peer",
                    timestamp=now - 2000,
                    deleted_at=now - 1900,
                    reactions=[MessageReaction(emoji="👍", count=1, chosen=True)],
                ),
                # Preceding context msg (unreacted)
                _rxn_msg(3, is_outgoing=False, origin="peer", text="context before", timestamp=now - 1000),
                # Peer msg 4: authentic 👍 (count=1 qualifies!) + peer-only 🎉 (chosen=False ignored)
                _rxn_msg(
                    4,
                    is_outgoing=False,
                    origin="peer",
                    text="booked ramen for 8pm",
                    timestamp=now - 990,
                    reactions=[
                        MessageReaction(emoji="👍", count=1, chosen=True),
                        MessageReaction(emoji="🎉", count=2, chosen=False),
                    ],
                ),
                # Peer msg 5: daemon-placed 🔥 ('completed') -> excluded, plus authentic ❤️ -> kept!
                _rxn_msg(
                    5,
                    is_outgoing=False,
                    origin="peer",
                    text="shipped the build",
                    timestamp=now - 900,
                    reactions=[
                        MessageReaction(emoji="🔥", count=1, chosen=True),
                        MessageReaction(emoji="❤️", count=1, chosen=True),
                    ],
                ),
                # Peer msg 6: daemon-placed 🚀 ('sent', count=2 with peer also reacting) -> stripped from owner!
                _rxn_msg(
                    6,
                    is_outgoing=False,
                    origin="peer",
                    text="rocket launch",
                    timestamp=now - 800,
                    reactions=[MessageReaction(emoji="🚀", count=2, chosen=True)],
                ),
                # Peer msg 7: aborted/failed/cancelled/null-emoji/malformed-json send_reaction jobs -> NOT excluded!
                _rxn_msg(
                    7,
                    is_outgoing=False,
                    origin="peer",
                    text="aborted job msg",
                    timestamp=now - 700,
                    reactions=[MessageReaction(emoji="❤️", count=1, chosen=True)],
                ),
                _rxn_msg(
                    8,
                    is_outgoing=False,
                    origin="peer",
                    text="failed job msg",
                    timestamp=now - 600,
                    reactions=[MessageReaction(emoji="😂", count=1, chosen=True)],
                ),
                # Daemon message (origin='daemon', excluded from owner_rows) with rare authentic owner self-reaction
                _rxn_msg(
                    9,
                    is_outgoing=True,
                    origin="daemon",
                    text="daemon message",
                    timestamp=now - 500,
                    reactions=[MessageReaction(emoji="😂", count=1, chosen=True)],
                ),
            ]
        )

        await store.connection.executemany(
            """
            INSERT INTO outbound_jobs (
                job_id, chat_id, job_type, payload_json, status, sent_msg_ids_json, created_at, updated_at
            ) VALUES (?, ?, 'send_reaction', ?, ?, '[]', ?, ?)
            """,
            [
                ("rxn-completed", 101, json.dumps({"msg_id": 5, "emoji": "🔥"}), "completed", now - 900, now - 900),
                ("rxn-sent", 101, json.dumps({"msg_id": 6, "emoji": "🚀"}), "sent", now - 800, now - 800),
                ("rxn-aborted-takeover", 101, json.dumps({"msg_id": 7, "emoji": "❤️"}), "aborted_human_takeover", now - 700, now - 700),
                ("rxn-aborted-new", 101, json.dumps({"msg_id": 7, "emoji": "❤️"}), "aborted_new_message", now - 699, now - 699),
                ("rxn-failed", 101, json.dumps({"msg_id": 8, "emoji": "😂"}), "failed", now - 600, now - 600),
                ("rxn-cancelled", 101, json.dumps({"msg_id": 8, "emoji": "😂"}), "cancelled", now - 599, now - 599),
                ("rxn-queued", 101, json.dumps({"msg_id": 8, "emoji": "😂"}), "queued", now - 598, now - 598),
                ("rxn-inprog", 101, json.dumps({"msg_id": 8, "emoji": "😂"}), "in_progress", now - 597, now - 597),
                ("rxn-null-emoji", 101, json.dumps({"msg_id": 7, "emoji": None}), "completed", now - 695, now - 695),
                ("rxn-malformed", 101, "{not-valid-json", "completed", now - 694, now - 694),
            ],
        )
        await store.connection.commit()

        # Reaction-only chat returns accurate reaction context despite zero authentic owner msgs
        ctx = await store.get_sticker_emoji_context(
            101, now=now, max_reactions=10, samples_per_item=3, context_messages_before=1
        )
        assert ctx.sample_size_sticker_msgs == 0
        assert ctx.sample_size_reaction_msgs == 5  # msgs 4, 5, 7, 8, 9
        assert ctx.latest_owner_msg_id is None
        assert ctx.stickers == []
        assert ctx.emojis == []

        # Ordered by frequency desc then recency desc:
        # 😂 (count=2, latest=9), ❤️ (count=2, latest=7), 👍 (count=1, latest=4)
        assert [(r.emoji, r.owner_reaction_count) for r in ctx.reactions] == [
            ("😂", 2),
            ("❤️", 2),
            ("👍", 1),
        ]
        # Newest sample first on 😂 (msg 9 then msg 8), with 1 preceding non-deleted message
        laugh_samples = ctx.reactions[0].samples
        assert [m.msg_id for m in laugh_samples[0].messages] == [8, 9]
        assert laugh_samples[0].messages[-1].reactions == [
            MessageReaction(emoji="😂", count=1, chosen=True)
        ]
        assert [m.msg_id for m in laugh_samples[1].messages] == [7, 8]

        # On msg 5, daemon 🔥 is stripped and only authentic ❤️ remains in target reactions[]
        heart_samples = ctx.reactions[1].samples
        assert [m.msg_id for m in heart_samples[0].messages] == [6, 7]
        assert [m.msg_id for m in heart_samples[1].messages] == [4, 5]
        assert heart_samples[1].messages[-1].reactions == [
            MessageReaction(emoji="❤️", count=1, chosen=True)
        ]

        # On msg 4, peer reaction 🎉 remains intact alongside authentic 👍
        thumbs_samples = ctx.reactions[2].samples
        assert [m.msg_id for m in thumbs_samples[0].messages] == [3, 4]
        assert thumbs_samples[0].messages[-1].reactions == [
            MessageReaction(emoji="👍", count=1, chosen=True),
            MessageReaction(emoji="🎉", count=2, chosen=False),
        ]

        # max_reactions=2 caps to top 2; context_messages_before=0 includes target message only
        ctx_capped = await store.get_sticker_emoji_context(
            101, now=now, max_reactions=2, samples_per_item=1, context_messages_before=0
        )
        assert [r.emoji for r in ctx_capped.reactions] == ["😂", "❤️"]
        assert len(ctx_capped.reactions[0].samples) == 1
        assert [m.msg_id for m in ctx_capped.reactions[0].samples[0].messages] == [9]

        # Rare authentic self-reaction on an owner-origin='human' message also counts
        await store.upsert_message(
            _rxn_msg(
                10,
                is_outgoing=True,
                origin="human",
                text="self note",
                timestamp=now - 100,
                reactions=[MessageReaction(emoji="🫡", count=1, chosen=True)],
            )
        )
        ctx_self = await store.get_sticker_emoji_context(101, now=now, max_reactions=10)
        assert ctx_self.latest_owner_msg_id == 10
        assert ctx_self.sample_size_reaction_msgs == 6
        assert ("🫡", 1) in [(r.emoji, r.owner_reaction_count) for r in ctx_self.reactions]
