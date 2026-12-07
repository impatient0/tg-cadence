"""CLI entrypoint router for tg-cadence."""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import sqlite3
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Literal

import uvicorn
from pydantic import ValidationError
from telethon.errors import RPCError

from tg_cadence import __version__, mcp_server, tg_client
from tg_cadence.auth import TokenAuthError, mint_token
from tg_cadence.config import Settings, load_settings
from tg_cadence.db import ChatNotAllowedError, DenylistedChatError, SqliteStore
from tg_cadence.humanizer import Humanizer
from tg_cadence.models import ContactRecord, is_denylisted_chat_id
from tg_cadence.webhook import WebhookDispatcher

_CHAT_ID_RE = re.compile(r"^-?\d+$")


def build_parser() -> argparse.ArgumentParser:
    """Construct the top-level tg-cadence CLI parser."""
    parser = argparse.ArgumentParser(
        prog="tg-cadence",
        description="Telegram DM MTProto mirror, humanized scheduler, and dual MCPServer HTTP server.",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    parser.add_argument(
        "--env-file",
        default=".env",
        help="Path to .env file (default: .env).",
    )
    parser.add_argument(
        "--config",
        default=None,
        help="Optional path to config.toml file.",
    )

    subparsers = parser.add_subparsers(dest="command")
    _register_subcommands(subparsers)
    return parser


def _register_subcommands(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register available CLI subcommands as slices land."""
    _register_auth_subcommands(subparsers)
    _register_serve_subcommands(subparsers)
    _register_backfill_subcommands(subparsers)
    _register_token_subcommands(subparsers)
    _register_contact_subcommands(subparsers)


def _register_auth_subcommands(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    auth_parser = subparsers.add_parser(
        "auth",
        help="Run interactive one-time Telethon login and write a 0600 session file.",
    )
    auth_parser.set_defaults(handler=_handle_auth)


def _register_serve_subcommands(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    serve_parser = subparsers.add_parser(
        "serve",
        help="Run the single-process Telethon MTProto mirror and dual MCPServer HTTP server.",
    )
    serve_parser.add_argument(
        "--host",
        default=None,
        help="Bind host override (default: MCP_HOST from settings, 127.0.0.1).",
    )
    serve_parser.add_argument(
        "--port",
        type=int,
        default=None,
        help="Bind port override in 1..65535 (default: MCP_PORT from settings, 8765).",
    )
    serve_parser.set_defaults(handler=_handle_serve)


def _register_backfill_subcommands(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    backfill_parser = subparsers.add_parser(
        "backfill",
        help="Deep-index historical messages for a private chat into SQLite FTS5.",
    )
    backfill_parser.add_argument(
        "chat_id",
        type=int,
        help="Target Telegram private chat_id.",
    )
    backfill_parser.add_argument(
        "--limit",
        type=int,
        default=2000,
        help="Maximum number of historical messages to index (default: 2000).",
    )
    backfill_parser.set_defaults(handler=_handle_backfill)


def _register_token_subcommands(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    token_parser = subparsers.add_parser(
        "token",
        help="Mint and inspect stateless HMAC capability tokens.",
    )
    token_subparsers = token_parser.add_subparsers(dest="token_command", required=True)

    mint_parser = token_subparsers.add_parser(
        "mint",
        help="Mint a stateless HMAC-SHA256 capability token.",
    )
    mint_parser.add_argument(
        "--chats",
        required=True,
        help="Target chat scope: '*' or comma-separated integer chat IDs.",
    )
    mint_parser.add_argument(
        "--mode",
        required=True,
        choices=("ro", "rw", "control"),
        help="Capability mode (ro, rw, or control).",
    )
    mint_parser.add_argument(
        "--ttl-sec",
        type=int,
        default=None,
        help="Optional token lifetime in seconds (omit for non-expiring token).",
    )
    mint_parser.set_defaults(handler=_handle_token_mint)


def _register_contact_subcommands(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    contact_parser = subparsers.add_parser(
        "contact",
        help="Inspect mirrored contacts.",
    )
    contact_subparsers = contact_parser.add_subparsers(dest="contact_command", required=True)

    list_parser = contact_subparsers.add_parser(
        "list",
        help="List stored contacts.",
    )
    list_parser.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        default=False,
        help="Output contacts as JSON.",
    )
    list_parser.set_defaults(handler=_handle_contact_list)


def _parse_cli_chats(raw_chats: str) -> Literal["*"] | list[int]:
    cleaned = raw_chats.strip()
    if cleaned == "*":
        return "*"
    if not cleaned:
        raise ValueError("--chats must be '*' or one or more comma-separated integer chat IDs")

    parts = [part.strip() for part in cleaned.split(",")]
    if any(not part for part in parts):
        raise ValueError("--chats contains an empty chat ID entry")

    chat_ids: list[int] = []
    for part in parts:
        if not _CHAT_ID_RE.fullmatch(part):
            raise ValueError(f"Invalid integer chat_id in --chats: {part!r}")
        chat_ids.append(int(part))
    return chat_ids


def _format_validation_error(exc: ValidationError) -> str:
    """Format Pydantic ValidationError without echoing raw input or secret values."""
    details: list[str] = []
    for err in exc.errors(include_input=False):
        loc = ".".join(str(segment) for segment in err.get("loc", ()))
        msg = err.get("msg", "Validation error")
        details.append(f"{loc}: {msg}" if loc else msg)
    return "; ".join(details) if details else "Configuration validation failed"


def _handle_token_mint(args: argparse.Namespace) -> int:
    try:
        chats = _parse_cli_chats(args.chats)
        if args.ttl_sec is not None and args.ttl_sec <= 0:
            raise ValueError("--ttl-sec must be a positive integer")
        settings = load_settings(env_file=args.env_file, toml_file=args.config)
        secret = settings.require_mcp_secret()
        # ADR 0006 §2: enforce static visibility fuses on explicit chat_id token scopes.
        token = mint_token(
            secret,
            chats,
            args.mode,
            ttl_sec=args.ttl_sec,
            owner_user_id=settings.owner_user_id,
            denylisted_chat_ids=settings.denylisted_chat_ids,
            allowed_chat_ids=settings.allowed_chat_ids,
        )
    except ValidationError as exc:
        print(f"Error: {_format_validation_error(exc)}", file=sys.stderr)
        return 1
    except (TokenAuthError, ValueError, OSError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    print(token)
    return 0


async def _run_contact_list(settings: Settings) -> list[ContactRecord]:
    db_str = str(settings.db_path)
    if db_str != ":memory:" and not db_str.startswith("file:") and not Path(db_str).expanduser().exists():
        return []
    async with SqliteStore.from_settings(settings) as store:
        return await store.list_contacts()


def _format_contact_line(contact: ContactRecord) -> str:
    username_str = f"@{contact.username}" if contact.username else "-"
    last_human_msg = (
        str(contact.last_human_message_at)
        if contact.last_human_message_at is not None
        else "-"
    )
    return (
        f"{contact.chat_id}\t{contact.display_name}\t{username_str}"
        f"\tread_inbox_max_id={contact.read_inbox_max_id}"
        f"\tlast_human_message_at={last_human_msg}"
    )


def _handle_contact_list(args: argparse.Namespace) -> int:
    try:
        settings = load_settings(env_file=args.env_file, toml_file=args.config)
        contacts = asyncio.run(_run_contact_list(settings))
    except ValidationError as exc:
        print(f"Error: {_format_validation_error(exc)}", file=sys.stderr)
        return 1
    except (ValueError, OSError, sqlite3.Error) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    if args.as_json:
        print(json.dumps([c.model_dump(mode="json") for c in contacts], indent=2, ensure_ascii=False))
    elif not contacts:
        print("No contacts found.")
    else:
        for contact in contacts:
            print(_format_contact_line(contact))
    return 0


async def _run_backfill(
    settings: Settings,
    *,
    chat_id: int,
    limit: int,
) -> int:
    async with SqliteStore.from_settings(settings) as store:
        async with tg_client.TelegramAdapter(settings, store) as adapter:
            return await adapter.backfill_chat(chat_id, limit=limit)


def _handle_auth(args: argparse.Namespace) -> int:
    try:
        settings = load_settings(env_file=args.env_file, toml_file=args.config)
        user_id, username, display_name = asyncio.run(tg_client.run_interactive_auth(settings))
    except ValidationError as exc:
        print(f"Error: {_format_validation_error(exc)}", file=sys.stderr)
        return 1
    except (DenylistedChatError, ValueError, RuntimeError, OSError, RPCError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    handle = f" (@{username})" if username else ""
    print(
        f"Authenticated Telegram account {user_id}{handle} [{display_name}]; "
        f"session saved to {settings.session_path}"
    )
    return 0


def _handle_backfill(args: argparse.Namespace) -> int:
    try:
        if args.limit < 1:
            raise ValueError("--limit must be >= 1")
        settings = load_settings(env_file=args.env_file, toml_file=args.config)
        # ADR 0006 §2: enforce static visibility fuses in pre-flight before connecting to Telethon.
        if args.chat_id <= 0 or is_denylisted_chat_id(
            args.chat_id,
            owner_user_id=settings.owner_user_id,
            denylisted_chat_ids=settings.denylisted_chat_ids,
        ):
            raise DenylistedChatError(
                f"chat_id={args.chat_id} is denylisted or not a private chat"
            )
        if settings.allowed_chat_ids is not None and args.chat_id not in settings.allowed_chat_ids:
            raise ChatNotAllowedError(f"chat_id={args.chat_id} is not in ALLOWED_CHAT_IDS")
        indexed = asyncio.run(_run_backfill(settings, chat_id=args.chat_id, limit=args.limit))
    except ValidationError as exc:
        print(f"Error: {_format_validation_error(exc)}", file=sys.stderr)
        return 1
    except (
        DenylistedChatError,
        ChatNotAllowedError,
        ValueError,
        RuntimeError,
        OSError,
        sqlite3.Error,
        RPCError,
    ) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    print(f"Backfilled {indexed} message(s) for chat_id={args.chat_id}.")
    return 0


async def _run_serve(
    settings: Settings,
    *,
    host: str | None = None,
    port: int | None = None,
) -> None:
    effective_host = host.strip() if host is not None else settings.mcp_host.strip()
    if not effective_host:
        raise ValueError("--host must not be empty")
    effective_port = port if port is not None else settings.mcp_port
    if isinstance(effective_port, bool) or not (1 <= effective_port <= 65535):
        raise ValueError("--port must be between 1 and 65535")

    settings.require_mcp_secret()
    settings.require_telethon_credentials()
    if settings.webhook_url is not None:
        settings.require_webhook_secret()

    store = SqliteStore.from_settings(settings)
    adapter: tg_client.TelegramAdapter | None = None
    humanizer: Humanizer | None = None
    webhook: WebhookDispatcher | None = None
    await store.connect()
    try:
        adapter = tg_client.TelegramAdapter(settings, store)
        await adapter.connect()
        await adapter.sync_startup_dialogs()
        humanizer = Humanizer(settings, store, adapter)
        await humanizer.start()
        if settings.webhook_url is not None:
            webhook = WebhookDispatcher(
                settings,
                store,
                adapter,
                humanizer=humanizer,
                host=effective_host,
                port=effective_port,
            )
            await webhook.start()
        app_kwargs: dict[str, object] = {
            "adapter": adapter,
            "humanizer": humanizer,
            "host": effective_host,
            "port": effective_port,
        }
        if webhook is not None:
            app_kwargs["webhook_dispatcher"] = webhook
        app = mcp_server.create_asgi_app(
            settings,
            store,
            **app_kwargs,  # type: ignore[arg-type]
        )
        config = uvicorn.Config(
            app,
            host=effective_host,
            port=effective_port,
            log_level="info",
        )
        server = uvicorn.Server(config)
        await server.serve()
    finally:
        try:
            if webhook is not None:
                await webhook.close()
        finally:
            try:
                if humanizer is not None:
                    await humanizer.close()
            finally:
                try:
                    if adapter is not None:
                        await adapter.close()
                finally:
                    await store.close()


def _handle_serve(args: argparse.Namespace) -> int:
    try:
        if args.host is not None and not args.host.strip():
            raise ValueError("--host must not be empty")
        if args.port is not None and not (1 <= args.port <= 65535):
            raise ValueError("--port must be between 1 and 65535")

        settings = load_settings(env_file=args.env_file, toml_file=args.config)
        settings.require_mcp_secret()
        settings.require_telethon_credentials()
        if settings.webhook_url is not None:
            settings.require_webhook_secret()

        effective_host = args.host.strip() if args.host is not None else settings.mcp_host.strip()
        effective_port = args.port if args.port is not None else settings.mcp_port
        if not effective_host:
            raise ValueError("--host must not be empty")
        if not (1 <= effective_port <= 65535):
            raise ValueError("--port must be between 1 and 65535")

        asyncio.run(_run_serve(settings, host=effective_host, port=effective_port))
    except ValidationError as exc:
        print(f"Error: {_format_validation_error(exc)}", file=sys.stderr)
        return 1
    except (DenylistedChatError, ValueError, RuntimeError, OSError, sqlite3.Error, RPCError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 0
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """Run the tg-cadence CLI and return an exit status code."""
    parser = build_parser()
    args = parser.parse_args(argv)
    handler = getattr(args, "handler", None)
    if handler is None:
        parser.print_help()
        return 0
    result = handler(args)
    return int(result) if isinstance(result, int) else 0


if __name__ == "__main__":
    raise SystemExit(main())
