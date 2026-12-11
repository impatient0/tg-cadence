"""Unit tests for M1.1a configuration, domain models, and CLI scaffold."""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from tg_cadence import __version__
from tg_cadence.cli import main
from tg_cadence.config import Settings, load_settings
from tg_cadence.models import (
    IMMUTABLE_DENYLIST_CHAT_IDS,
    AbortedDraftSummary,
    CancelOutboundJobsResponse,
    ContactRecord,
    DaemonActivityWebhookPayload,
    EmojiContextItem,
    HumanTakeoverWebhookPayload,
    InboxDialogSummary,
    MediaMetadata,
    MessageReaction,
    MessageRecord,
    MintedDialogTokenResponse,
    OutboundJobQueuedResponse,
    OutboundBubble,
    OutboundJobRecord,
    PeerMessageWebhookPayload,
    PeerTypingWebhookPayload,
    ReactionContextItem,
    ReadChatResponse,
    SendHumanMessageResponse,
    StickerContextItem,
    StickerEmojiContextResponse,
    StickerEmojiContextSample,
    StickerRecord,
    StyleCandidateMessage,
    StyleCandidateSnippet,
    StyleMetrics,
    StyleProfile,
    TokenClaims,
    WebhookPeerMessage,
    WritePolicyError,
    WritePolicyReason,
    is_chat_visible,
    is_denylisted_chat_id,
)


def test_default_settings_allow_offline_cli_use(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    for key in (
        "TG_API_ID",
        "TG_API_HASH",
        "OWNER_USER_ID",
        "MCP_SECRET",
        "ALLOWED_BOT_IDS",
        "TG_CADENCE_CONFIG_TOML",
    ):
        monkeypatch.delenv(key, raising=False)

    settings = load_settings(env_file=None)
    assert settings.mcp_host == "127.0.0.1"
    assert settings.mcp_port == 8765
    assert "default_allow_write" not in Settings.model_fields
    assert "webhook_only_allow_write" not in Settings.model_fields
    assert settings.allowed_bot_ids == []
    assert settings.dialog_token_ttl_sec == 900
    assert settings.default_typing_patience == 0.85
    assert settings.owner_active_window_sec == 300
    assert settings.human_takeover_cooldown_sec == 5

    with pytest.raises(ValueError, match="MCP_SECRET"):
        settings.require_mcp_secret()
    with pytest.raises(ValueError, match="TG_API_ID"):
        settings.require_telethon_credentials()


def test_settings_precedence_env_over_dotenv_over_toml(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    toml_file = tmp_path / "config.toml"
    toml_file.write_text(
        'mcp_port = 9001\nstartup_sync_dialogs = 25\nmcp_host = "0.0.0.0"\n',
        encoding="utf-8",
    )
    env_file = tmp_path / ".env"
    env_file.write_text(
        "MCP_PORT=9002\nMCP_HOST=127.0.0.2\nMCP_SECRET=" + ("s" * 32) + "\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("MCP_PORT", "9003")

    settings = load_settings(env_file=env_file, toml_file=toml_file)
    assert settings.mcp_port == 9003  # env beats .env and toml
    assert settings.mcp_host == "127.0.0.2"  # .env beats toml
    assert settings.startup_sync_dialogs == 25  # loaded from toml
    assert settings.require_mcp_secret() == b"s" * 32


def test_mcp_secret_rejects_short_values() -> None:
    with pytest.raises(ValidationError, match="32 bytes"):
        Settings(_env_file=None, mcp_secret="too-short")


def test_debounce_settings_removed_and_missing_toml_fails_closed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    for removed in (
        "debounce_base_min_sec",
        "debounce_base_max_sec",
        "debounce_typing_extend_sec",
        "debounce_max_wait_sec",
    ):
        assert removed not in Settings.model_fields

    missing_toml = tmp_path / "missing.toml"
    with pytest.raises(FileNotFoundError, match="missing.toml"):
        load_settings(env_file=None, toml_file=missing_toml)

    monkeypatch.setenv("TG_CADENCE_CONFIG_TOML", str(missing_toml))
    with pytest.raises(FileNotFoundError, match="missing.toml"):
        load_settings(env_file=None)


@pytest.mark.parametrize("blocked_id", sorted(IMMUTABLE_DENYLIST_CHAT_IDS))
def test_immutable_denylist_rejected_in_config_and_tokens(blocked_id: int) -> None:
    assert is_denylisted_chat_id(blocked_id) is True
    with pytest.raises(ValidationError, match="immutable denylist"):
        Settings(_env_file=None, allowed_bot_ids=[blocked_id])
    with pytest.raises(ValidationError, match="denylisted"):
        Settings(_env_file=None, owner_user_id=blocked_id)
    with pytest.raises(ValidationError, match="denylisted"):
        TokenClaims(chats=[blocked_id], mode="ro")


def test_saved_messages_owner_guard() -> None:
    assert is_denylisted_chat_id(999888777, owner_user_id=999888777) is True
    assert is_denylisted_chat_id(111222333, owner_user_id=999888777) is False
    with pytest.raises(ValidationError, match="Saved Messages"):
        Settings(_env_file=None, owner_user_id=999888777, allowed_bot_ids="999888777,12345")


def test_allowed_bot_ids_parsing() -> None:
    s_csv = Settings(_env_file=None, allowed_bot_ids="1001, 1002,1001")
    assert s_csv.allowed_bot_ids == [1001, 1002]
    s_json = Settings(_env_file=None, allowed_bot_ids="[2001, 2002]")
    assert s_json.allowed_bot_ids == [2001, 2002]


def test_token_claims_validation() -> None:
    wildcard = TokenClaims(chats="*", mode="control")
    assert wildcard.chats == "*"
    scoped = TokenClaims(chats=[123456, 123456], mode="rw", exp=1763856000)
    assert scoped.chats == [123456]

    with pytest.raises(ValidationError):
        TokenClaims(chats="*", mode="admin")  # type: ignore[arg-type]
    with pytest.raises(ValidationError, match="must not be empty"):
        TokenClaims(chats=[], mode="ro")
    with pytest.raises(ValidationError):
        TokenClaims(chats=[True], mode="ro")  # StrictInt rejects bool


def test_media_placeholder_and_outbound_job_models() -> None:
    msg = MessageRecord(
        chat_id=123,
        msg_id=10,
        is_outgoing=False,
        origin="peer",
        text="Listen to this",
        media_type="voice",
        media_meta=MediaMetadata(duration_sec=14.2, size_bytes=2048),
        timestamp=1700000000,
        ingested_at=1700000001,
    )
    assert msg.rendered_text() == "[voice, 14s] Listen to this"
    assert MediaMetadata(size_bytes=4096).format_placeholder("photo") == "[photo]"
    assert MediaMetadata(file_name="report.pdf", size_bytes=0).format_placeholder("document") == "[document, report.pdf]"

    roundtrip = MediaMetadata.model_validate_json(
        MediaMetadata(duration_sec=14.2, size_bytes=2048).model_dump_json()
    )
    assert roundtrip.size_bytes == 2048
    assert MediaMetadata.model_validate_json('{"duration_sec": 14.2}').size_bytes is None

    for invalid_size in (-1, True, False, 12.5, "12"):
        with pytest.raises(ValidationError):
            MediaMetadata(size_bytes=invalid_size)  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match="non-empty bubbles"):
        OutboundJobRecord(
            job_id="job-1",
            chat_id=123,
            job_type="send_message",
            bubbles=[],
            status="queued",
            created_at=1,
            updated_at=1,
        )


def test_cli_help_and_version(capsys: pytest.CaptureFixture[str]) -> None:
    assert main([]) == 0
    captured = capsys.readouterr()
    assert "tg-cadence" in captured.out

    with pytest.raises(SystemExit) as exc_info:
        main(["--version"])
    assert exc_info.value.code == 0
    assert __version__ in capsys.readouterr().out


def test_default_typing_patience_config_boundaries_and_precedence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("DEFAULT_TYPING_PATIENCE", raising=False)
    assert Settings(_env_file=None).default_typing_patience == 0.85
    assert Settings(_env_file=None, default_typing_patience=0.0).default_typing_patience == 0.0
    assert Settings(_env_file=None, default_typing_patience=1.0).default_typing_patience == 1.0
    assert Settings(_env_file=None, default_typing_patience=0).default_typing_patience == 0.0
    assert Settings(_env_file=None, default_typing_patience=1).default_typing_patience == 1.0

    toml_file = tmp_path / "config.toml"
    toml_file.write_text("default_typing_patience = 0.25\n", encoding="utf-8")
    env_file = tmp_path / ".env"
    env_file.write_text("DEFAULT_TYPING_PATIENCE=0.60\n", encoding="utf-8")
    assert load_settings(env_file=env_file, toml_file=toml_file).default_typing_patience == 0.60
    assert load_settings(env_file=None, toml_file=toml_file).default_typing_patience == 0.25

    monkeypatch.setenv("DEFAULT_TYPING_PATIENCE", "0.40")
    assert load_settings(env_file=env_file, toml_file=toml_file).default_typing_patience == 0.40

    for bad_val in (-0.1, 1.1, True, False, float("nan"), float("inf"), float("-inf"), "nan", "inf"):
        with pytest.raises(ValidationError):
            Settings(_env_file=None, default_typing_patience=bad_val)  # type: ignore[arg-type]


def test_patience_fields_and_outbound_job_models_validation() -> None:
    for retired_field in (
        "tags",
        "external_peer_id",
        "ignored",
        "allow_write",
        "autonomy_paused",
        "autonomy_paused_reason",
        "typing_patience",
    ):
        assert retired_field not in ContactRecord.model_fields
        assert retired_field not in ReadChatResponse.model_fields
        assert retired_field not in InboxDialogSummary.model_fields

    contact = ContactRecord(
        chat_id=101,
        display_name="Alice",
        created_at=1,
        updated_at=1,
    )
    assert contact.chat_id == 101

    summary = InboxDialogSummary(
        chat_id=101,
        display_name="Alice",
    )
    assert summary.chat_id == 101

    chat = ReadChatResponse(
        chat_id=101,
        display_name="Alice",
    )
    assert chat.chat_id == 101

    job = OutboundJobRecord(
        job_id="job-1",
        chat_id=101,
        job_type="send_message",
        bubbles=[OutboundBubble(text="hi", reply_to_msg_id=42)],
        payload={"custom": [1, 2]},
        patience=0.35,
        status="queued",
        created_at=1,
        updated_at=1,
    )
    assert job.patience == 0.35
    assert job.payload == {"custom": [1, 2]}
    assert not hasattr(job, "abort_on_new_message")
    assert "reply_to_msg_id" not in OutboundJobRecord.model_fields
    assert job.model_dump(mode="json")["bubbles"] == [{"text": "hi", "reply_to_msg_id": 42}]

    for bad_bubble in (
        {"text": ""},
        {"text": "   "},
        {"text": "ok", "reply_to_msg_id": 0},
        {"text": "ok", "reply_to_msg_id": -3},
        {"text": "ok", "reply_to_msg_id": True},
        {"text": "ok", "extra_field": 1},
    ):
        with pytest.raises(ValidationError):
            OutboundBubble.model_validate(bad_bubble)

    for bad_val in (-0.1, 1.1, True, False, float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValidationError):
            OutboundJobRecord(
                job_id="job-bad",
                chat_id=101,
                job_type="mark_as_read",
                patience=bad_val,  # type: ignore[arg-type]
                status="queued",
                created_at=1,
                updated_at=1,
            )

    queued = OutboundJobQueuedResponse(job_id="job-1", queue_position=1)
    assert queued.status == "queued"
    assert queued.job_id == "job-1"
    assert queued.queue_position == 1

    for bad_pos in (0, -1, True, False, 1.5):
        with pytest.raises(ValidationError):
            OutboundJobQueuedResponse(job_id="job-1", queue_position=bad_pos)  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        OutboundJobQueuedResponse(status="sent", job_id="job-1", queue_position=1)  # type: ignore[arg-type]


def test_webhook_secret_fail_closed_and_dialog_mcp_url_override(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    for key in ("WEBHOOK_URL", "WEBHOOK_SECRET", "DIALOG_MCP_URL"):
        monkeypatch.delenv(key, raising=False)

    # Empty strings normalize to None, and webhook_secret alone is allowed.
    only_secret = Settings(_env_file=None, webhook_url="   ", webhook_secret="secret-only", dialog_mcp_url="")
    assert only_secret.webhook_url is None
    assert only_secret.dialog_mcp_url is None
    assert only_secret.require_webhook_secret() == b"secret-only"

    # webhook_url without webhook_secret fails closed.
    with pytest.raises(ValidationError, match="WEBHOOK_SECRET"):
        Settings(_env_file=None, webhook_url="https://hooks.example.com/tg")

    with pytest.raises(ValidationError, match="WEBHOOK_SECRET"):
        Settings(_env_file=None, webhook_url="https://hooks.example.com/tg", webhook_secret="   ")

    # model_construct bypass still fails closed in require_webhook_secret().
    bypassed = Settings.model_construct(webhook_url="https://hooks.example.com/tg", webhook_secret=None)
    with pytest.raises(ValueError, match="WEBHOOK_SECRET"):
        bypassed.require_webhook_secret()

    # dialog_mcp_url precedence: env > .env > toml.
    toml_file = tmp_path / "config.toml"
    toml_file.write_text('dialog_mcp_url = "https://toml.example.com/mcp/dialog"\n', encoding="utf-8")
    env_file = tmp_path / ".env"
    env_file.write_text("DIALOG_MCP_URL=https://dotenv.example.com/mcp/dialog\n", encoding="utf-8")

    assert (
        load_settings(env_file=None, toml_file=toml_file).dialog_mcp_url
        == "https://toml.example.com/mcp/dialog"
    )
    assert (
        load_settings(env_file=env_file, toml_file=toml_file).dialog_mcp_url
        == "https://dotenv.example.com/mcp/dialog"
    )
    monkeypatch.setenv("DIALOG_MCP_URL", "https://env.example.com/mcp/dialog")
    assert (
        load_settings(env_file=env_file, toml_file=toml_file).dialog_mcp_url
        == "https://env.example.com/mcp/dialog"
    )


def test_webhook_payload_models_serialize_required_nullable_fields() -> None:
    for omitted_field in (
        "style_profile",
        "tags",
        "external_peer_id",
        "allow_write",
        "typing_patience",
        "dialog_mcp_url",
        "dialog_mcp_token",
    ):
        assert omitted_field not in PeerMessageWebhookPayload.model_fields

    payload = PeerMessageWebhookPayload(
        chat_id=123456789,
        display_name="Alice Smith",
        username="alice_s",
        unread_count=2,
        message=WebhookPeerMessage(
            msg_id=102,
            text=None,
            reply_to_msg_id=99,
            media_type="voice",
            media_meta=MediaMetadata(duration_sec=14.2),
            timestamp="2026-11-23T00:10:03Z",
        ),
        aborted_draft=AbortedDraftSummary(
            job_id="job-1",
            status="aborted_new_message",
            sent_bubbles=[],
            unsent_bubbles=["Draft reply"],
        ),
    )
    dumped = payload.model_dump(mode="json")
    assert dumped["event"] == "peer_message"
    assert set(dumped.keys()) == {
        "event",
        "chat_id",
        "display_name",
        "username",
        "unread_count",
        "daemon_in_chat",
        "last_daemon_in_chat_at",
        "message",
        "aborted_draft",
    }
    assert dumped["message"] == {
        "msg_id": 102,
        "text": None,
        "reply_to_msg_id": 99,
        "media_type": "voice",
        "media_meta": {
            "duration_sec": 14.2,
            "file_name": None,
            "mime_type": None,
            "sticker_emoji": None,
            "sticker_id": None,
            "sticker_set_name": None,
            "sticker_animated": None,
            "size_bytes": None,
        },
        "timestamp": "2026-11-23T00:10:03Z",
        "edited": False,
        "previous_text": None,
    }
    assert dumped["aborted_draft"] == {
        "job_id": "job-1",
        "status": "aborted_new_message",
        "sent_bubbles": [],
        "unsent_bubbles": ["Draft reply"],
    }

    typing_on = PeerTypingWebhookPayload(chat_id=123456789, typing=True, expires_in_sec=6.0)
    assert typing_on.model_dump(mode="json") == {
        "event": "peer_typing",
        "chat_id": 123456789,
        "typing": True,
        "expires_in_sec": 6.0,
    }
    typing_off = PeerTypingWebhookPayload(chat_id=123456789, typing=False, expires_in_sec=0.0)
    assert typing_off.model_dump(mode="json") == {
        "event": "peer_typing",
        "chat_id": 123456789,
        "typing": False,
        "expires_in_sec": 0.0,
    }
    for bad_ttl in (-0.1, True, False, float("nan"), float("inf")):
        with pytest.raises(ValidationError):
            PeerTypingWebhookPayload(chat_id=123456789, typing=True, expires_in_sec=bad_ttl)  # type: ignore[arg-type]

    takeover = HumanTakeoverWebhookPayload(
        chat_id=123456789,
        trigger_reason="outgoing_message",
        last_human_activity_at=1_795_975_900,
        human_takeover_until=1_795_975_905,
    )
    assert takeover.model_dump(mode="json") == {
        "event": "human_takeover",
        "chat_id": 123456789,
        "trigger_reason": "outgoing_message",
        "last_human_activity_at": 1_795_975_900,
        "human_takeover_until": 1_795_975_905,
    }


def test_edit_wake_config_and_edit_model_fields() -> None:
    defaults = Settings(_env_file=None)
    assert defaults.edit_wake_max_age_sec == 900
    assert defaults.edit_wake_max_depth == 8

    zero = Settings(_env_file=None, edit_wake_max_age_sec=0, edit_wake_max_depth=0)
    assert zero.edit_wake_max_age_sec == 0
    assert zero.edit_wake_max_depth == 0

    with pytest.raises(ValidationError):
        Settings(_env_file=None, edit_wake_max_age_sec=-1)
    with pytest.raises(ValidationError):
        Settings(_env_file=None, edit_wake_max_depth=-1)

    msg = MessageRecord(
        chat_id=123,
        msg_id=10,
        is_outgoing=False,
        origin="peer",
        text="updated",
        timestamp=1_700_000_000,
        edited_at=1_700_000_045,
        ingested_at=1_700_000_045,
    )
    assert msg.edited_at == 1_700_000_045

    edited_peer_msg = WebhookPeerMessage(
        msg_id=10,
        text="updated",
        timestamp="2026-11-23T00:10:00Z",
        edited=True,
        previous_text="old",
    )
    assert edited_peer_msg.model_dump(mode="json") == {
        "msg_id": 10,
        "text": "updated",
        "reply_to_msg_id": None,
        "media_type": None,
        "media_meta": None,
        "timestamp": "2026-11-23T00:10:00Z",
        "edited": True,
        "previous_text": "old",
    }


def test_typing_cpm_config_defaults_validation_and_precedence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    for key in ("TYPING_CPM_MIN", "TYPING_CPM_MAX"):
        monkeypatch.delenv(key, raising=False)

    defaults = Settings(_env_file=None)
    assert defaults.typing_cpm_min == 380.0
    assert defaults.typing_cpm_max == 520.0

    equal_bounds = Settings(_env_file=None, typing_cpm_min=420.0, typing_cpm_max=420.0)
    assert equal_bounds.typing_cpm_min == 420.0
    assert equal_bounds.typing_cpm_max == 420.0

    with pytest.raises(ValidationError, match="typing_cpm_min must be <= typing_cpm_max"):
        Settings(_env_file=None, typing_cpm_min=550.0, typing_cpm_max=520.0)

    for bad_val in (0.0, -10.0, True, False, float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValidationError):
            Settings(_env_file=None, typing_cpm_min=bad_val)  # type: ignore[arg-type]
        with pytest.raises(ValidationError):
            Settings(_env_file=None, typing_cpm_max=bad_val)  # type: ignore[arg-type]

    toml_file = tmp_path / "config.toml"
    toml_file.write_text("typing_cpm_min = 300.0\ntyping_cpm_max = 400.0\n", encoding="utf-8")
    env_file = tmp_path / ".env"
    env_file.write_text("TYPING_CPM_MIN=320.0\nTYPING_CPM_MAX=450.0\n", encoding="utf-8")
    assert load_settings(env_file=None, toml_file=toml_file).typing_cpm_min == 300.0
    assert load_settings(env_file=env_file, toml_file=toml_file).typing_cpm_min == 320.0
    assert load_settings(env_file=env_file, toml_file=toml_file).typing_cpm_max == 450.0

    monkeypatch.setenv("TYPING_CPM_MIN", "360.0")
    monkeypatch.setenv("TYPING_CPM_MAX", "480.0")
    loaded = load_settings(env_file=env_file, toml_file=toml_file)
    assert loaded.typing_cpm_min == 360.0
    assert loaded.typing_cpm_max == 480.0


def test_style_lookback_days_and_style_profile_models(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("STYLE_LOOKBACK_DAYS", raising=False)
    defaults = Settings(_env_file=None)
    assert defaults.style_lookback_days == 180

    assert Settings(_env_file=None, style_lookback_days=1).style_lookback_days == 1
    assert Settings(_env_file=None, style_lookback_days=365).style_lookback_days == 365
    for bad_days in (0, -5, 366, True, False):
        with pytest.raises(ValidationError):
            Settings(_env_file=None, style_lookback_days=bad_days)

    toml_file = tmp_path / "config.toml"
    toml_file.write_text("style_lookback_days = 90\n", encoding="utf-8")
    env_file = tmp_path / ".env"
    env_file.write_text("STYLE_LOOKBACK_DAYS=120\n", encoding="utf-8")
    assert load_settings(env_file=None, toml_file=toml_file).style_lookback_days == 90
    assert load_settings(env_file=env_file, toml_file=toml_file).style_lookback_days == 120
    monkeypatch.setenv("STYLE_LOOKBACK_DAYS", "60")
    assert load_settings(env_file=env_file, toml_file=toml_file).style_lookback_days == 60

    assert "style_profile" not in ReadChatResponse.model_fields
    assert "style_profile" not in PeerMessageWebhookPayload.model_fields
    assert "style_sample_turns" not in Settings.model_fields
    assert "descriptors" not in StyleProfile.model_fields
    assert "sample_turns" not in StyleProfile.model_fields

    import tg_cadence.models as models_mod

    assert not hasattr(models_mod, "StyleSampleTurn")

    profile = StyleProfile(
        sample_size_turns=12,
        latest_owner_msg_id=405,
        top_emojis=["🔥"],
        top_reactions=["👍"],
        metrics=StyleMetrics(
            mean_bubbles=2.0,
            median_bubble_chars=24,
            lowercase_frac=0.5,
            trailing_period_frac=0.0,
            emoji_rate=0.25,
            sticker_share=0.0,
            reaction_rate=0.1,
        ),
        candidates=[
            StyleCandidateSnippet(
                snippet_id="s1",
                kind="quote_reply",
                messages=[
                    StyleCandidateMessage(
                        msg_id=404,
                        role="peer",
                        timestamp=1796677100,
                        text="How are you?",
                    ),
                    StyleCandidateMessage(
                        msg_id=405,
                        role="owner",
                        timestamp=1796677110,
                        text="doing great",
                        reply_to_msg_id=404,
                    ),
                ],
            )
        ],
    )
    assert profile.model_dump(mode="json") == {
        "sample_size_turns": 12,
        "latest_owner_msg_id": 405,
        "top_emojis": ["🔥"],
        "top_reactions": ["👍"],
        "metrics": {
            "mean_bubbles": 2.0,
            "median_bubble_chars": 24,
            "lowercase_frac": 0.5,
            "trailing_period_frac": 0.0,
            "emoji_rate": 0.25,
            "sticker_share": 0.0,
            "reaction_rate": 0.1,
        },
        "candidates": [
            {
                "snippet_id": "s1",
                "kind": "quote_reply",
                "messages": [
                    {
                        "msg_id": 404,
                        "role": "peer",
                        "timestamp": 1796677100,
                        "text": "How are you?",
                        "reply_to_msg_id": None,
                        "media_type": None,
                        "sticker_emoji": None,
                        "sticker_id": None,
                        "sticker_set_name": None,
                        "sticker_animated": None,
                        "reactions": [],
                    },
                    {
                        "msg_id": 405,
                        "role": "owner",
                        "timestamp": 1796677110,
                        "text": "doing great",
                        "reply_to_msg_id": 404,
                        "media_type": None,
                        "sticker_emoji": None,
                        "sticker_id": None,
                        "sticker_set_name": None,
                        "sticker_animated": None,
                        "reactions": [],
                    },
                ],
            }
        ],
    }


def test_daemon_mutation_window_config_and_self_correction_models(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("DAEMON_MUTATION_WINDOW_SEC", raising=False)
    defaults = Settings(_env_file=None)
    assert defaults.daemon_mutation_window_sec == 300

    one_sec = Settings(_env_file=None, daemon_mutation_window_sec=1)
    assert one_sec.daemon_mutation_window_sec == 1

    for bad_val in (0, -5, True, False, 1.5, "true"):
        with pytest.raises(ValidationError):
            Settings(_env_file=None, daemon_mutation_window_sec=bad_val)  # type: ignore[arg-type]

    toml_file = tmp_path / "config.toml"
    toml_file.write_text("daemon_mutation_window_sec = 120\n", encoding="utf-8")
    env_file = tmp_path / ".env"
    env_file.write_text("DAEMON_MUTATION_WINDOW_SEC=240\n", encoding="utf-8")
    assert load_settings(env_file=None, toml_file=toml_file).daemon_mutation_window_sec == 120
    assert load_settings(env_file=env_file, toml_file=toml_file).daemon_mutation_window_sec == 240
    monkeypatch.setenv("DAEMON_MUTATION_WINDOW_SEC", "600")
    assert load_settings(env_file=env_file, toml_file=toml_file).daemon_mutation_window_sec == 600

    msg = MessageRecord(
        chat_id=101,
        msg_id=42,
        is_outgoing=True,
        origin="daemon",
        text="typo",
        timestamp=1_700_000_000,
        deleted_at=1_700_000_025,
        ingested_at=1_700_000_025,
    )
    assert msg.deleted_at == 1_700_000_025

    edit_job = OutboundJobRecord(
        job_id="job-edit",
        chat_id=101,
        job_type="edit_message",
        payload={"msg_id": 42, "text": "fixed"},
        status="queued",
        created_at=1,
        updated_at=1,
    )
    delete_job = OutboundJobRecord(
        job_id="job-del",
        chat_id=101,
        job_type="delete_message",
        payload={"msg_id": 42, "revoke": True},
        status="queued",
        created_at=1,
        updated_at=1,
    )
    assert edit_job.job_type == "edit_message"
    assert delete_job.job_type == "delete_message"


def test_minted_dialog_token_response_model() -> None:
    resp = MintedDialogTokenResponse(
        chat_id=101,
        mode="rw",
        exp=1_700_000_900,
        dialog_mcp_url="http://127.0.0.1:8765/mcp/dialog",
        dialog_mcp_token="tok.sig",
    )
    assert resp.chat_id == 101
    assert resp.mode == "rw"
    assert resp.exp == 1_700_000_900
    assert resp.dialog_mcp_url == "http://127.0.0.1:8765/mcp/dialog"
    assert resp.dialog_mcp_token == "tok.sig"

    ro_resp = MintedDialogTokenResponse(
        chat_id=102,
        mode="ro",
        exp=1_700_000_900,
        dialog_mcp_url="http://127.0.0.1:8765/mcp/dialog",
        dialog_mcp_token="tok2.sig2",
    )
    assert ro_resp.mode == "ro"

    with pytest.raises(ValidationError):
        MintedDialogTokenResponse(
            chat_id=101,
            mode="admin",  # type: ignore[arg-type]
            exp=1_700_000_900,
            dialog_mcp_url="http://127.0.0.1:8765/mcp/dialog",
            dialog_mcp_token="tok.sig",
        )


def test_adr0006_static_fuses_settings_and_visibility_helpers(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    for env_key in ("DENYLISTED_CHAT_IDS", "ALLOWED_CHAT_IDS", "READ_ONLY_MODE"):
        monkeypatch.delenv(env_key, raising=False)

    defaults = Settings(_env_file=None)
    assert defaults.denylisted_chat_ids == []
    assert defaults.allowed_chat_ids is None
    assert defaults.read_only_mode is False

    # Blank/unset ALLOWED_CHAT_IDS normalizes to None; CSV & JSON deduplicate and preserve order.
    assert Settings(_env_file=None, allowed_chat_ids="").allowed_chat_ids is None
    assert Settings(_env_file=None, allowed_chat_ids="   ").allowed_chat_ids is None
    assert Settings(_env_file=None, denylisted_chat_ids="").denylisted_chat_ids == []

    s_csv = Settings(
        _env_file=None,
        denylisted_chat_ids="501, 502, 501",
        allowed_chat_ids="101, 102, 101",
        read_only_mode=True,
    )
    assert s_csv.denylisted_chat_ids == [501, 502]
    assert s_csv.allowed_chat_ids == [101, 102]
    assert s_csv.read_only_mode is True

    s_json = Settings(
        _env_file=None,
        denylisted_chat_ids="[601, 602, 601]",
        allowed_chat_ids="[201, 202, 201]",
    )
    assert s_json.denylisted_chat_ids == [601, 602]
    assert s_json.allowed_chat_ids == [201, 202]

    # Reject booleans, floats, non-positive allowed_chat_ids, and explicit empty lists.
    for bad_deny in ([True], [False], [1.5], "true"):
        with pytest.raises(ValidationError):
            Settings(_env_file=None, denylisted_chat_ids=bad_deny)  # type: ignore[arg-type]

    for bad_allow in ([], "[]", " , ", [0], [-5], [True], [False], [1.5]):
        with pytest.raises(ValidationError):
            Settings(_env_file=None, allowed_chat_ids=bad_allow)  # type: ignore[arg-type]

    # Env / .env / TOML precedence
    toml_file = tmp_path / "config.toml"
    toml_file.write_text(
        "denylisted_chat_ids = [901]\nallowed_chat_ids = [101, 102]\nread_only_mode = true\n",
        encoding="utf-8",
    )
    loaded_toml = load_settings(env_file=None, toml_file=toml_file)
    assert loaded_toml.denylisted_chat_ids == [901]
    assert loaded_toml.allowed_chat_ids == [101, 102]
    assert loaded_toml.read_only_mode is True

    monkeypatch.setenv("DENYLISTED_CHAT_IDS", "701,702")
    monkeypatch.setenv("ALLOWED_CHAT_IDS", "")
    monkeypatch.setenv("READ_ONLY_MODE", "false")
    loaded_env = load_settings(env_file=None, toml_file=toml_file)
    assert loaded_env.denylisted_chat_ids == [701, 702]
    assert loaded_env.allowed_chat_ids is None
    assert loaded_env.read_only_mode is False

    # Denylists always take precedence over allowed_chat_ids.
    assert is_denylisted_chat_id(501, denylisted_chat_ids=[501]) is True
    assert (
        is_chat_visible(
            501,
            owner_user_id=999,
            denylisted_chat_ids=[501],
            allowed_chat_ids=[101, 501, 777000, 999],
        )
        is False
    )
    assert (
        is_chat_visible(
            777000,
            owner_user_id=999,
            denylisted_chat_ids=[501],
            allowed_chat_ids=[101, 777000],
        )
        is False
    )
    assert (
        is_chat_visible(
            999,
            owner_user_id=999,
            denylisted_chat_ids=[501],
            allowed_chat_ids=[101, 999],
        )
        is False
    )
    assert is_chat_visible(202, allowed_chat_ids=[101]) is False
    assert is_chat_visible(101, allowed_chat_ids=[101]) is True


def test_adr0006_models_last_human_message_at_and_cancel_response() -> None:
    cancel_resp = CancelOutboundJobsResponse(chat_id=101, cancelled_jobs=2, closed_viewport=True)
    assert cancel_resp.status == "cancelled"
    assert cancel_resp.chat_id == 101
    assert cancel_resp.cancelled_jobs == 2
    assert cancel_resp.closed_viewport is True

    with pytest.raises(ValidationError):
        CancelOutboundJobsResponse(chat_id=101, cancelled_jobs=-1, closed_viewport=False)
    with pytest.raises(ValidationError):
        CancelOutboundJobsResponse(chat_id=101, cancelled_jobs=True, closed_viewport=False)  # type: ignore[arg-type]

    contact = ContactRecord(
        chat_id=101,
        display_name="Alice",
        last_human_message_at=1_700_000_123,
        created_at=1,
        updated_at=1,
    )
    assert contact.last_human_message_at == 1_700_000_123

    summary = InboxDialogSummary(
        chat_id=101,
        display_name="Alice",
        last_human_message_at=1_700_000_123,
    )
    assert summary.last_human_message_at == 1_700_000_123

    read_resp = ReadChatResponse(
        chat_id=101,
        display_name="Alice",
        last_human_message_at=1_700_000_123,
    )
    assert read_resp.last_human_message_at == 1_700_000_123
    assert read_resp.daemon_typing is False
    assert read_resp.motor_phase == "idle"
    assert read_resp.viewport_hold_remaining_sec is None


def test_v15_motor_telemetry_and_daemon_activity_webhook_models() -> None:
    phases = (
        "idle",
        "reading_pause",
        "pre_typing_delay",
        "typing",
        "choosing_sticker",
        "inter_bubble_pause",
        "yielding_to_peer_typing",
        "viewport_hold",
        "offline_teardown",
    )
    for phase in phases:
        resp = ReadChatResponse(
            chat_id=101,
            display_name="Alice",
            daemon_in_chat=(phase == "viewport_hold"),
            daemon_typing=(phase == "typing"),
            motor_phase=phase,  # type: ignore[arg-type]
            viewport_hold_remaining_sec=4.5 if phase == "viewport_hold" else None,
        )
        assert resp.motor_phase == phase

    with pytest.raises(ValidationError):
        ReadChatResponse(chat_id=101, display_name="Alice", motor_phase="unknown")  # type: ignore[arg-type]
    for bad_hold in (-0.1, True, False, float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValidationError):
            ReadChatResponse(
                chat_id=101,
                display_name="Alice",
                viewport_hold_remaining_sec=bad_hold,  # type: ignore[arg-type]
            )

    job = OutboundJobRecord(
        job_id="job-1",
        chat_id=101,
        job_type="send_message",
        bubbles=[OutboundBubble(text="hello")],
        status="in_progress",
        sent_msg_ids=[],
        created_at=1_795_975_910,
        updated_at=1_795_975_912,
    )
    payload = DaemonActivityWebhookPayload(
        chat_id=101,
        daemon_in_chat=True,
        daemon_typing=True,
        motor_phase="typing",
        viewport_hold_remaining_sec=None,
        last_daemon_in_chat_at=1_795_975_900,
        active_outbound_job=job,
        latest_msg_id=403,
        timestamp=1_795_975_912,
    )
    dumped = payload.model_dump(mode="json")
    assert dumped["event"] == "daemon_activity"
    assert dumped["chat_id"] == 101
    assert dumped["daemon_in_chat"] is True
    assert dumped["daemon_typing"] is True
    assert dumped["motor_phase"] == "typing"
    assert dumped["viewport_hold_remaining_sec"] is None
    assert dumped["last_daemon_in_chat_at"] == 1_795_975_900
    assert dumped["active_outbound_job"]["job_id"] == "job-1"
    assert dumped["latest_msg_id"] == 403
    assert dumped["timestamp"] == 1_795_975_912

    sticker_payload = DaemonActivityWebhookPayload(
        chat_id=101,
        daemon_in_chat=True,
        daemon_typing=False,
        motor_phase="choosing_sticker",
        timestamp=1_795_975_920,
    )
    assert sticker_payload.model_dump(mode="json")["motor_phase"] == "choosing_sticker"
    assert sticker_payload.daemon_typing is False

    for bad_chat in (0, -1, True, False):
        with pytest.raises(ValidationError):
            DaemonActivityWebhookPayload(chat_id=bad_chat, timestamp=1)  # type: ignore[arg-type]
    for bad_msg_id in (0, -5, True, False):
        with pytest.raises(ValidationError):
            DaemonActivityWebhookPayload(chat_id=101, latest_msg_id=bad_msg_id, timestamp=1)  # type: ignore[arg-type]
    for bad_hold in (-1.0, True, float("nan"), float("inf")):
        with pytest.raises(ValidationError):
            DaemonActivityWebhookPayload(
                chat_id=101,
                viewport_hold_remaining_sec=bad_hold,  # type: ignore[arg-type]
                timestamp=1,
            )


def test_v15_send_human_message_response_model() -> None:
    resp = SendHumanMessageResponse(
        chat_id=1001,
        msg_id=405,
        timestamp=1_795_975_950,
        cancelled_jobs=1,
    )
    assert resp.model_dump(mode="json") == {
        "status": "sent",
        "chat_id": 1001,
        "msg_id": 405,
        "timestamp": 1_795_975_950,
        "origin": "human",
        "cancelled_jobs": 1,
    }
    for bad_chat in (0, -1, True):
        with pytest.raises(ValidationError):
            SendHumanMessageResponse(
                chat_id=bad_chat, msg_id=1, timestamp=1, cancelled_jobs=0  # type: ignore[arg-type]
            )
    for bad_msg in (0, -1, True):
        with pytest.raises(ValidationError):
            SendHumanMessageResponse(
                chat_id=1001, msg_id=bad_msg, timestamp=1, cancelled_jobs=0  # type: ignore[arg-type]
            )
    for bad_cancelled in (-1, True):
        with pytest.raises(ValidationError):
            SendHumanMessageResponse(
                chat_id=1001, msg_id=1, timestamp=1, cancelled_jobs=bad_cancelled  # type: ignore[arg-type]
            )
    with pytest.raises(ValidationError):
        SendHumanMessageResponse(
            chat_id=1001, msg_id=1, timestamp=1, origin="daemon", cancelled_jobs=0  # type: ignore[arg-type]
        )


def test_v18_sticker_mirror_and_context_models() -> None:
    meta = MediaMetadata(
        mime_type="application/x-tgsticker",
        sticker_emoji="💀",
        sticker_id="tg_doc_9001",
        sticker_set_name="cat_memes_pack",
        sticker_animated=True,
        size_bytes=4096,
    )
    assert meta.model_dump(mode="json") == {
        "duration_sec": None,
        "file_name": None,
        "mime_type": "application/x-tgsticker",
        "sticker_emoji": "💀",
        "sticker_id": "tg_doc_9001",
        "sticker_set_name": "cat_memes_pack",
        "sticker_animated": True,
        "size_bytes": 4096,
    }

    sticker_row = StickerRecord(
        sticker_id="tg_doc_9001",
        document_id=9001,
        access_hash=-123456789012345,
        file_reference=b"\x01\x02\x03",
        sticker_set_id=777,
        sticker_set_name="cat_memes_pack",
        sticker_emoji="💀",
        mime_type="application/x-tgsticker",
        animated=True,
        source_chat_id=1001,
        source_msg_id=42,
        updated_at=1_796_678_012,
    )
    assert sticker_row.access_hash == -123456789012345
    assert sticker_row.file_reference == b"\x01\x02\x03"

    resp = StickerEmojiContextResponse(
        chat_id=1001,
        sample_size_sticker_msgs=18,
        latest_owner_msg_id=862710,
        stickers=[
            StickerContextItem(
                sticker_id="tg_doc_9001",
                sticker_set_name="cat_memes_pack",
                sticker_emoji="💀",
                animated=True,
                owner_send_count=5,
                sample_msg_id=862701,
                samples=[
                    StickerEmojiContextSample(
                        messages=[
                            StyleCandidateMessage(
                                msg_id=862700,
                                role="peer",
                                timestamp=1796678000,
                                text="I deployed straight to prod on Friday",
                            ),
                            StyleCandidateMessage(
                                msg_id=862701,
                                role="owner",
                                timestamp=1796678012,
                                media_type="sticker",
                                sticker_emoji="💀",
                                sticker_id="tg_doc_9001",
                                sticker_set_name="cat_memes_pack",
                                sticker_animated=True,
                            ),
                        ]
                    )
                ],
            )
        ],
        emojis=[
            EmojiContextItem(
                emoji="✨",
                owner_send_count=9,
                samples=[
                    StickerEmojiContextSample(
                        messages=[
                            StyleCandidateMessage(
                                msg_id=862710,
                                role="owner",
                                timestamp=1796679015,
                                text="love that for us ✨",
                            )
                        ]
                    )
                ],
            )
        ],
    )
    dumped = resp.model_dump(mode="json")
    assert dumped["chat_id"] == 1001
    assert dumped["sample_size_reaction_msgs"] == 0
    assert dumped["reactions"] == []
    assert dumped["stickers"][0]["sticker_id"] == "tg_doc_9001"
    assert dumped["stickers"][0]["samples"][0]["messages"][1]["sticker_animated"] is True
    assert dumped["emojis"][0]["emoji"] == "✨"

    reaction_snippet = StyleCandidateSnippet(
        snippet_id="s2",
        kind="reaction",
        messages=[
            StyleCandidateMessage(
                msg_id=862714,
                role="peer",
                timestamp=1796679500,
                text="booked the ramen place for 8pm",
                reactions=[MessageReaction(emoji="🔥", count=1, chosen=True)],
            )
        ],
    )
    assert reaction_snippet.kind == "reaction"
    assert reaction_snippet.messages[0].reactions[0].chosen is True

    resp_v19 = StickerEmojiContextResponse(
        chat_id=1001,
        sample_size_sticker_msgs=0,
        sample_size_reaction_msgs=14,
        latest_owner_msg_id=None,
        reactions=[
            ReactionContextItem(
                emoji="🔥",
                owner_reaction_count=6,
                samples=[
                    StickerEmojiContextSample(
                        messages=reaction_snippet.messages,
                    )
                ],
            )
        ],
    )
    dumped_v19 = resp_v19.model_dump(mode="json")
    assert dumped_v19["sample_size_reaction_msgs"] == 14
    assert dumped_v19["reactions"][0]["emoji"] == "🔥"
    assert dumped_v19["reactions"][0]["owner_reaction_count"] == 6
    assert dumped_v19["reactions"][0]["samples"][0]["messages"][0]["reactions"] == [
        {"emoji": "🔥", "count": 1, "chosen": True}
    ]

    with pytest.raises(ValidationError):
        ReactionContextItem(emoji="", owner_reaction_count=1)
    with pytest.raises(ValidationError):
        ReactionContextItem(emoji="🔥", owner_reaction_count=0)
    with pytest.raises(ValidationError):
        StickerEmojiContextResponse(
            chat_id=1001,
            sample_size_sticker_msgs=0,
            sample_size_reaction_msgs=-1,
        )

    for bad_chat in (0, -1, True):
        with pytest.raises(ValidationError):
            StickerEmojiContextResponse(
                chat_id=bad_chat,  # type: ignore[arg-type]
                sample_size_sticker_msgs=0,
            )
    with pytest.raises(ValidationError):
        StickerContextItem(
            sticker_id="tg_doc_1",
            owner_send_count=0,
            sample_msg_id=1,
        )
    with pytest.raises(ValidationError):
        StickerContextItem(
            sticker_id="tg_doc_1",
            owner_send_count=1,
            sample_msg_id=0,
        )

    sticker_job = OutboundJobRecord(
        job_id="job-sticker-1",
        chat_id=1001,
        job_type="send_sticker",
        payload={"sticker_id": "tg_doc_9001", "reply_to_msg_id": 42},
        mark_read=True,
        patience=0.6,
        status="sent",
        sent_msg_ids=[501],
        created_at=1_796_678_020,
        updated_at=1_796_678_021,
    )
    assert sticker_job.job_type == "send_sticker"
    assert sticker_job.sent_msg_ids == [501]

    err = WritePolicyError(1001, "sticker_not_found", "Sticker missing")
    assert err.chat_id == 1001
    assert err.reason == "sticker_not_found"
    assert f"[{err.reason}] {err.detail}" == "[sticker_not_found] Sticker missing"
    assert "sticker_not_found" in str(WritePolicyReason)
