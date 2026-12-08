"""Pydantic v2 configuration loader for tg-cadence (.env and optional config.toml)."""

from __future__ import annotations

import contextvars
import json
import os
from pathlib import Path
from typing import Annotated, Any

from pydantic import Field, SecretStr, ValidationInfo, field_validator, model_validator
from pydantic_settings import (
    BaseSettings,
    NoDecode,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
    TomlConfigSettingsSource,
)

from tg_cadence.models import IMMUTABLE_DENYLIST_CHAT_IDS, PatienceFloat

MIN_MCP_SECRET_BYTES = 32
_ACTIVE_TOML_PATH: contextvars.ContextVar[Path | None] = contextvars.ContextVar(
    "_ACTIVE_TOML_PATH", default=None
)


class Settings(BaseSettings):
    """Validated daemon and CLI settings governed by ADRs 0002, 0003, and 0004."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    # Telegram MTProto credentials & runtime paths
    tg_api_id: int | None = None
    tg_api_hash: SecretStr | None = None
    owner_user_id: int | None = None
    session_path: Path = Path("data/telegram.session")

    # SQLite mirror & static transport fuses (ADR 0002, ADR 0006 §2)
    db_path: Path = Path("data/messages.db")
    allowed_bot_ids: Annotated[list[int], NoDecode] = Field(default_factory=list)
    denylisted_chat_ids: Annotated[list[int], NoDecode] = Field(default_factory=list)
    allowed_chat_ids: Annotated[list[int] | None, NoDecode] = None
    read_only_mode: bool = False
    startup_sync_dialogs: int = Field(default=50, ge=1)
    startup_sync_messages: int = Field(default=30, ge=1)
    style_lookback_days: int = Field(default=180, ge=1, le=365)
    # ADR 0005 §3: configurable target count for stratified StyleProfile sample_turns.
    style_sample_turns: int = Field(default=8, ge=3, le=20)

    # MCPServer HTTP server & HMAC tokens (ADR 0003)
    mcp_host: str = "127.0.0.1"
    mcp_port: int = Field(default=8765, ge=1, le=65535)
    mcp_secret: SecretStr | None = None
    dialog_token_ttl_sec: int = Field(default=900, ge=1)

    # Humanizer & takeover windows (ADR 0004, Cadence Protocol v1.6 §6)
    default_typing_patience: PatienceFloat = 0.85
    typing_cpm_min: float = Field(default=380.0, gt=0.0, allow_inf_nan=False)
    typing_cpm_max: float = Field(default=520.0, gt=0.0, allow_inf_nan=False)
    owner_active_window_sec: int = Field(default=300, ge=1)
    human_takeover_cooldown_sec: int = Field(default=5, ge=1)
    daemon_mutation_window_sec: int = Field(default=300, ge=1)

    # Raw inbound webhooks (ADR 0005 §1, ADR 0006 §4)
    webhook_url: str | None = None
    webhook_secret: SecretStr | None = None
    dialog_mcp_url: str | None = None
    edit_wake_max_age_sec: int = Field(default=900, ge=0)
    edit_wake_max_depth: int = Field(default=8, ge=0)

    # On-demand media download & bounded disk cache (ADR 0002 §5)
    media_max_bytes: int = Field(default=20 * 1024 * 1024, ge=1)
    media_mcp_max_bytes: int = Field(default=4 * 1024 * 1024, ge=1)
    media_download_concurrency: int = Field(default=2, ge=1)
    media_cache_dir: Path | None = None
    media_cache_ttl_sec: int = Field(default=900, ge=0)
    media_cache_max_bytes: int = Field(default=100 * 1024 * 1024, ge=0)

    @field_validator(
        "tg_api_id",
        "owner_user_id",
        "tg_api_hash",
        "mcp_secret",
        "webhook_url",
        "webhook_secret",
        "dialog_mcp_url",
        "media_cache_dir",
        mode="before",
    )
    @classmethod
    def _empty_str_to_none(cls, value: Any) -> Any:
        if isinstance(value, str) and value.strip() == "":
            return None
        return value

    @field_validator("webhook_url", "dialog_mcp_url")
    @classmethod
    def _strip_optional_url(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned or None

    @staticmethod
    def _parse_int_list_items(value: Any, *, field_name: str) -> list[Any]:
        if isinstance(value, str):
            stripped = value.strip()
            if stripped.startswith("["):
                parsed = json.loads(stripped)
                if not isinstance(parsed, list):
                    raise ValueError(f"{field_name} JSON value must be a list of integers")
                return parsed
            return [part.strip() for part in stripped.split(",") if part.strip()]
        if isinstance(value, (list, tuple, set, frozenset)):
            return list(value)
        raise ValueError(f"{field_name} must be a list or comma-separated string of integers")

    @classmethod
    def _coerce_dedup_int_list(
        cls,
        items: list[Any],
        *,
        field_name: str,
        positive_only: bool = False,
    ) -> list[int]:
        result: list[int] = []
        for item in items:
            if isinstance(item, (bool, float)):
                raise ValueError(f"{field_name} entries must be integers, not booleans or floats")
            if isinstance(item, int):
                chat_id = item
            elif isinstance(item, str):
                chat_id = int(item.strip())
            else:
                raise ValueError(f"{field_name} entries must be integers")
            if positive_only and chat_id <= 0:
                raise ValueError(f"{field_name} entries must be positive integers, got {chat_id}")
            if chat_id not in result:
                result.append(chat_id)
        return result

    @field_validator("allowed_bot_ids", mode="before")
    @classmethod
    def _parse_allowed_bot_ids(cls, value: Any) -> list[int]:
        if value is None or (isinstance(value, str) and value.strip() == ""):
            return []
        items = cls._parse_int_list_items(value, field_name="ALLOWED_BOT_IDS")
        result = cls._coerce_dedup_int_list(items, field_name="ALLOWED_BOT_IDS")
        for chat_id in result:
            # ADR 0002 §2: Telegram service/OTP accounts can never be allowlisted.
            if chat_id in IMMUTABLE_DENYLIST_CHAT_IDS:
                raise ValueError(
                    f"Telegram service/OTP account {chat_id} is on the immutable denylist"
                )
        return result

    @field_validator("denylisted_chat_ids", mode="before")
    @classmethod
    def _parse_denylisted_chat_ids(cls, value: Any) -> list[int]:
        # ADR 0006 §2: Static non-ingest denylist parsed from CSV or JSON integer list.
        if value is None or (isinstance(value, str) and value.strip() == ""):
            return []
        items = cls._parse_int_list_items(value, field_name="DENYLISTED_CHAT_IDS")
        return cls._coerce_dedup_int_list(items, field_name="DENYLISTED_CHAT_IDS")

    @field_validator("allowed_chat_ids", mode="before")
    @classmethod
    def _parse_allowed_chat_ids(cls, value: Any) -> list[int] | None:
        # ADR 0006 §2: Unset or blank normalizes to None (unrestricted); explicit empty list is rejected.
        if value is None or (isinstance(value, str) and value.strip() == ""):
            return None
        items = cls._parse_int_list_items(value, field_name="ALLOWED_CHAT_IDS")
        result = cls._coerce_dedup_int_list(
            items,
            field_name="ALLOWED_CHAT_IDS",
            positive_only=True,
        )
        if not result:
            raise ValueError(
                "ALLOWED_CHAT_IDS cannot be an empty list; leave unset or blank for unrestricted visibility"
            )
        return result

    @field_validator("owner_user_id")
    @classmethod
    def _validate_owner_user_id(cls, value: int | None) -> int | None:
        if value is not None and value in IMMUTABLE_DENYLIST_CHAT_IDS:
            raise ValueError(f"owner_user_id cannot be denylisted service account {value}")
        return value

    @field_validator("mcp_secret")
    @classmethod
    def _validate_mcp_secret_length(cls, value: SecretStr | None) -> SecretStr | None:
        # ADR 0003 §1: MCP_SECRET must be at least 32 bytes.
        if value is not None and len(value.get_secret_value().encode("utf-8")) < MIN_MCP_SECRET_BYTES:
            raise ValueError(f"MCP_SECRET must be at least {MIN_MCP_SECRET_BYTES} bytes")
        return value

    @field_validator("typing_cpm_min", "typing_cpm_max", mode="before")
    @classmethod
    def _reject_bool_typing_cpm(cls, value: Any) -> Any:
        if isinstance(value, bool):
            raise ValueError("typing_cpm_min and typing_cpm_max must be finite positive numbers, not booleans")
        return value

    @field_validator("daemon_mutation_window_sec", mode="before")
    @classmethod
    def _reject_bool_mutation_window(cls, value: Any) -> Any:
        if isinstance(value, bool):
            raise ValueError("daemon_mutation_window_sec must be a positive integer, not a boolean")
        return value

    @field_validator(
        "style_lookback_days",
        "style_sample_turns",
        "media_max_bytes",
        "media_mcp_max_bytes",
        "media_download_concurrency",
        "media_cache_ttl_sec",
        "media_cache_max_bytes",
        mode="before",
    )
    @classmethod
    def _reject_bool_media_ints(cls, value: Any, info: ValidationInfo) -> Any:
        if isinstance(value, bool):
            raise ValueError(f"{info.field_name} must be an integer, not a boolean")
        return value

    @model_validator(mode="after")
    def _validate_settings_bounds(self) -> Settings:
        if self.typing_cpm_min > self.typing_cpm_max:
            raise ValueError("typing_cpm_min must be <= typing_cpm_max")
        if self.media_mcp_max_bytes > self.media_max_bytes:
            raise ValueError("media_mcp_max_bytes must be <= media_max_bytes")
        if self.owner_user_id is not None and self.owner_user_id in self.allowed_bot_ids:
            raise ValueError("owner_user_id (Saved Messages) cannot be in ALLOWED_BOT_IDS")
        # ADR 0004 §4: fail closed so unsigned webhooks are never emitted silently.
        if self.webhook_url is not None and (
            self.webhook_secret is None or not self.webhook_secret.get_secret_value().strip()
        ):
            raise ValueError("WEBHOOK_SECRET is required when WEBHOOK_URL is configured")
        return self

    def resolved_media_cache_dir(self) -> Path:
        """Return effective media cache directory, defaulting next to db_path."""
        return (
            self.media_cache_dir
            if self.media_cache_dir is not None
            else self.db_path.parent / "media_cache"
        )

    def require_webhook_secret(self) -> bytes:
        """Return validated WEBHOOK_SECRET bytes or raise ValueError (ADR 0004 §4)."""
        if self.webhook_secret is None:
            raise ValueError("WEBHOOK_SECRET is required when WEBHOOK_URL is configured")
        secret_text = self.webhook_secret.get_secret_value()
        if not secret_text.strip():
            raise ValueError("WEBHOOK_SECRET must not be empty")
        return secret_text.encode("utf-8")

    def require_mcp_secret(self) -> bytes:
        """Return validated MCP_SECRET bytes (>= 32 bytes) or raise ValueError."""
        if self.mcp_secret is None:
            raise ValueError("MCP_SECRET is required (>= 32 bytes)")
        raw = self.mcp_secret.get_secret_value().encode("utf-8")
        if len(raw) < MIN_MCP_SECRET_BYTES:
            raise ValueError(f"MCP_SECRET must be at least {MIN_MCP_SECRET_BYTES} bytes")
        return raw

    def require_telethon_credentials(self) -> tuple[int, str]:
        """Return validated (tg_api_id, tg_api_hash) for MTProto commands."""
        if self.tg_api_id is None or self.tg_api_hash is None:
            raise ValueError("TG_API_ID and TG_API_HASH are required for Telethon MTProto access")
        return self.tg_api_id, self.tg_api_hash.get_secret_value()

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        explicit_toml = _ACTIVE_TOML_PATH.get()
        if explicit_toml is not None:
            toml_path: Path | None = explicit_toml
        else:
            toml_override = os.environ.get("TG_CADENCE_CONFIG_TOML")
            if toml_override and toml_override.strip():
                override_path = Path(toml_override.strip())
                if not override_path.is_file():
                    raise FileNotFoundError(f"Config TOML file not found: {override_path}")
                toml_path = override_path
            else:
                default_toml = Path("config.toml")
                toml_path = default_toml if default_toml.is_file() else None

        if toml_path is not None:
            return (
                init_settings,
                env_settings,
                dotenv_settings,
                TomlConfigSettingsSource(settings_cls, toml_file=toml_path),
                file_secret_settings,
            )
        return (init_settings, env_settings, dotenv_settings, file_secret_settings)


def load_settings(
    *,
    env_file: str | Path | None = ".env",
    toml_file: str | Path | None = None,
    **overrides: Any,
) -> Settings:
    """Load Settings with precedence: overrides > env vars > .env > config.toml."""
    if toml_file is not None:
        toml_path = Path(toml_file)
        if not toml_path.is_file():
            raise FileNotFoundError(f"Config TOML file not found: {toml_path}")
        token = _ACTIVE_TOML_PATH.set(toml_path)
        try:
            return Settings(_env_file=env_file, **overrides)
        finally:
            _ACTIVE_TOML_PATH.reset(token)
    return Settings(_env_file=env_file, **overrides)
