"""Unit tests for M1.1b stateless HMAC capability tokens and `token mint` CLI."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
from pathlib import Path

import pytest
from pydantic import SecretStr, ValidationError

from tg_cadence.auth import (
    DEFAULT_DIALOG_TOKEN_TTL_SEC,
    TokenAuthError,
    authorize_chat,
    authorize_mode,
    bind_dialog_chat_id,
    extract_bearer_token,
    has_required_mode,
    is_chat_authorized,
    mint_dialog_token,
    mint_token,
    verify_bearer_header,
    verify_token,
)
from tg_cadence.cli import main
from tg_cadence.models import IMMUTABLE_DENYLIST_CHAT_IDS, TokenClaims

SECRET_STR = "s" * 32
SECRET_BYTES = b"k" * 32
OTHER_SECRET = b"x" * 32


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _sign_raw_payload_b64(payload_b64: str, secret: bytes = SECRET_BYTES) -> str:
    sig = hmac.new(secret, payload_b64.encode("ascii"), hashlib.sha256).digest()
    return f"{payload_b64}.{_b64url(sig)}"


def test_mint_and_verify_round_trip_and_wire_format() -> None:
    token_wild = mint_token(SECRET_STR, "*", "control")
    assert "=" not in token_wild
    assert "+" not in token_wild
    assert "/" not in token_wild

    parts = token_wild.split(".")
    assert len(parts) == 2
    payload_b64, sig_b64 = parts

    raw_payload = base64.urlsafe_b64decode(payload_b64 + ("=" * (-len(payload_b64) % 4)))
    assert raw_payload == b'{"chats":"*","mode":"control","exp":null}'
    expected_sig = _b64url(
        hmac.new(SECRET_STR.encode("utf-8"), payload_b64.encode("ascii"), hashlib.sha256).digest()
    )
    assert sig_b64 == expected_sig

    claims_wild = verify_token(token_wild, SECRET_STR, now=1_900_000_000)
    assert claims_wild == TokenClaims(chats="*", mode="control", exp=None)

    token_scoped = mint_token(
        SecretStr(SECRET_STR),
        [123456789, 987654321, 123456789],
        "rw",
        ttl_sec=600,
        now=1_700_000_000,
    )
    claims_scoped = verify_token(token_scoped, SECRET_STR, now=1_700_000_100)
    assert claims_scoped.chats == [123456789, 987654321]
    assert claims_scoped.mode == "rw"
    assert claims_scoped.exp == 1_700_000_600


def test_mint_token_expiry_options_and_argument_validation() -> None:
    tok_exp = mint_token(SECRET_BYTES, [42], "ro", exp=1_700_000_500)
    assert verify_token(tok_exp, SECRET_BYTES, now=1_700_000_499).exp == 1_700_000_500

    with pytest.raises(ValueError, match="either ttl_sec or exp"):
        mint_token(SECRET_BYTES, [42], "ro", ttl_sec=60, exp=1_700_000_500)
    with pytest.raises(ValueError, match="positive integer"):
        mint_token(SECRET_BYTES, [42], "ro", ttl_sec=0)
    with pytest.raises(ValueError, match="positive integer"):
        mint_token(SECRET_BYTES, [42], "ro", ttl_sec=-10)
    with pytest.raises(ValueError, match="positive integer"):
        mint_token(SECRET_BYTES, [42], "ro", ttl_sec=True)
    with pytest.raises(ValueError, match="exp must be"):
        mint_token(SECRET_BYTES, [42], "ro", exp=True)
    with pytest.raises(ValueError, match="now must be"):
        mint_token(SECRET_BYTES, [42], "ro", ttl_sec=10, now=True)
    with pytest.raises(ValueError, match="chats"):
        mint_token(SECRET_BYTES, "12345", "ro")  # type: ignore[arg-type]


def test_short_secret_rejected_on_mint_and_verify() -> None:
    valid_token = mint_token(SECRET_BYTES, "*", "ro")

    for short_secret in ("short", b"x" * 31, "я" * 15):  # 15 Cyrillic chars = 30 UTF-8 bytes
        with pytest.raises(ValueError, match="32 bytes"):
            mint_token(short_secret, "*", "ro")
        with pytest.raises(ValueError, match="32 bytes"):
            mint_dialog_token(short_secret, 12345, mode="ro")
        with pytest.raises(ValueError, match="32 bytes"):
            verify_token(valid_token, short_secret)


def test_expiry_boundary() -> None:
    token = mint_token(SECRET_BYTES, [1001], "ro", ttl_sec=100, now=1_700_000_000)

    claims = verify_token(token, SECRET_BYTES, now=1_700_000_099)
    assert claims.exp == 1_700_000_100

    with pytest.raises(TokenAuthError, match="expired"):
        verify_token(token, SECRET_BYTES, now=1_700_000_100)
    with pytest.raises(TokenAuthError, match="expired"):
        verify_token(token, SECRET_BYTES, now=1_700_000_101)


def test_signature_tamper_and_constant_time_verify_before_json_decode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    token = mint_token(SECRET_BYTES, [555], "ro")
    payload_b64, sig_b64 = token.split(".")
    flipped_char = "A" if sig_b64[0] != "A" else "B"
    tampered_sig_token = f"{payload_b64}.{flipped_char}{sig_b64[1:]}"

    tampered_payload_b64 = _b64url(b'{"chats":"*","mode":"control","exp":null}')
    tampered_payload_token = f"{tampered_payload_b64}.{sig_b64}"

    compare_calls: list[tuple[bytes, bytes]] = []
    real_compare = hmac.compare_digest

    def spy_compare(a: bytes, b: bytes) -> bool:
        compare_calls.append((a, b))
        return real_compare(a, b)

    def fail_json_loads(_text: str) -> object:
        raise AssertionError("json.loads must not run when HMAC signature fails")

    monkeypatch.setattr("tg_cadence.auth.hmac.compare_digest", spy_compare)
    monkeypatch.setattr("tg_cadence.auth.json.loads", fail_json_loads)

    with pytest.raises(TokenAuthError, match="signature"):
        verify_token(tampered_sig_token, SECRET_BYTES)
    with pytest.raises(TokenAuthError, match="signature"):
        verify_token(tampered_payload_token, SECRET_BYTES)
    with pytest.raises(TokenAuthError, match="signature"):
        verify_token(token, OTHER_SECRET)

    assert len(compare_calls) == 3


@pytest.mark.parametrize(
    "bad_token",
    [
        "",
        "   ",
        "single-segment",
        "a.b.c",
        ".onlysig",
        "onlypayload.",
        "payload.sig\n",
        " payload.sig",
        "пайлоад.сиг",
    ],
)
def test_malformed_token_formats_rejected(bad_token: str) -> None:
    with pytest.raises(TokenAuthError):
        verify_token(bad_token, SECRET_BYTES)


def test_signed_invalid_base64_utf8_json_and_claims_rejected() -> None:
    # Standard base64 characters ('+', '/', '=') must fail even with valid HMAC over raw segment
    std_b64_payload = base64.b64encode(b'{"chats":[123],"mode":"ro","exp":null}').decode("ascii")
    assert "=" in std_b64_payload
    with pytest.raises(TokenAuthError):
        verify_token(_sign_raw_payload_b64(std_b64_payload), SECRET_BYTES)

    plus_slash_payload = "ab+c/def"
    with pytest.raises(TokenAuthError):
        verify_token(_sign_raw_payload_b64(plus_slash_payload), SECRET_BYTES)

    # Non-canonical trailing padding bits or impossible length (len % 4 == 1)
    # 1 byte 0x00 encodes canonically as 'AA'; 'AB' has non-zero unused bits.
    with pytest.raises(TokenAuthError, match="base64url"):
        verify_token(_sign_raw_payload_b64("AB"), SECRET_BYTES)
    with pytest.raises(TokenAuthError, match="base64url"):
        verify_token(_sign_raw_payload_b64("A"), SECRET_BYTES)

    # Invalid UTF-8 bytes
    with pytest.raises(TokenAuthError, match="encoding"):
        verify_token(_sign_raw_payload_b64(_b64url(b"\xff\xfe")), SECRET_BYTES)

    # Invalid JSON
    with pytest.raises(TokenAuthError, match="encoding"):
        verify_token(_sign_raw_payload_b64(_b64url(b"{not-json")), SECRET_BYTES)

    # Non-dict JSON
    with pytest.raises(TokenAuthError, match="schema"):
        verify_token(_sign_raw_payload_b64(_b64url(b"[1,2,3]")), SECRET_BYTES)

    # Invalid TokenClaims (extra key, empty chats, bad mode, retired admin mode, bool chat_id, float exp)
    for bad_obj in (
        {"chats": "*", "mode": "ro", "extra": 1},
        {"chats": [], "mode": "ro"},
        {"chats": "*", "mode": "superadmin"},
        {"chats": "*", "mode": "admin"},
        {"chats": [True], "mode": "ro"},
        {"chats": "*", "mode": "ro", "exp": 1700000000.5},
    ):
        payload_b64 = _b64url(json.dumps(bad_obj, separators=(",", ":")).encode("utf-8"))
        with pytest.raises(TokenAuthError, match="claims"):
            verify_token(_sign_raw_payload_b64(payload_b64), SECRET_BYTES)


@pytest.mark.parametrize("blocked_id", sorted(IMMUTABLE_DENYLIST_CHAT_IDS))
def test_denylist_ids_rejected_everywhere(blocked_id: int) -> None:
    with pytest.raises(ValidationError):
        mint_token(SECRET_BYTES, [blocked_id], "ro")
    with pytest.raises(ValidationError):
        mint_dialog_token(SECRET_BYTES, blocked_id, mode="rw")

    forged_payload = _b64url(
        json.dumps({"chats": [blocked_id], "mode": "control", "exp": None}).encode("utf-8")
    )
    with pytest.raises(TokenAuthError):
        verify_token(_sign_raw_payload_b64(forged_payload), SECRET_BYTES)

    wild_claims = verify_token(mint_token(SECRET_BYTES, "*", "control"), SECRET_BYTES)
    assert is_chat_authorized(wild_claims, blocked_id) is False
    with pytest.raises(TokenAuthError, match="not authorized"):
        authorize_chat(wild_claims, blocked_id)


def test_saved_messages_owner_user_id_rejected_on_mint_verify_and_wildcard() -> None:
    owner_id = 999888777

    with pytest.raises(ValueError, match="denylisted"):
        mint_token(SECRET_BYTES, [owner_id], "rw", owner_user_id=owner_id)
    with pytest.raises(ValueError, match="denylisted"):
        mint_dialog_token(SECRET_BYTES, owner_id, mode="rw", owner_user_id=owner_id)

    # Minted without owner_user_id context, rejected at verification when owner_user_id is enforced
    tok = mint_token(SECRET_BYTES, [owner_id], "rw")
    with pytest.raises(TokenAuthError, match="denylisted"):
        verify_token(tok, SECRET_BYTES, owner_user_id=owner_id)

    # Wildcard token still cannot authorize owner Saved Messages
    wild_claims = verify_token(mint_token(SECRET_BYTES, "*", "control"), SECRET_BYTES)
    assert is_chat_authorized(wild_claims, owner_id, owner_user_id=owner_id) is False
    assert is_chat_authorized(wild_claims, 111222333, owner_user_id=owner_id) is True
    with pytest.raises(TokenAuthError, match="not authorized"):
        authorize_chat(wild_claims, owner_id, owner_user_id=owner_id)
    assert authorize_chat(wild_claims, 111222333, owner_user_id=owner_id) == 111222333


def test_scoped_chat_authorization_and_bool_guard() -> None:
    claims = TokenClaims(chats=[1, 200], mode="ro")
    assert is_chat_authorized(claims, 200) is True
    assert is_chat_authorized(claims, 300) is False
    # Python bool is an int subclass (True == 1); must never match chat_id=1.
    assert is_chat_authorized(claims, True) is False  # type: ignore[arg-type]
    assert authorize_chat(claims, 200) == 200
    with pytest.raises(TokenAuthError):
        authorize_chat(claims, 300)


def test_single_dialog_binding_and_mint_dialog_token() -> None:
    # Default mode is fail-closed 'ro'.
    ro_tok = mint_dialog_token(SECRET_BYTES, 777111, now=1_700_000_000)
    ro_claims = verify_token(ro_tok, SECRET_BYTES, now=1_700_000_100)
    assert ro_claims.chats == [777111]
    assert ro_claims.mode == "ro"
    assert ro_claims.exp == 1_700_000_000 + DEFAULT_DIALOG_TOKEN_TTL_SEC
    assert bind_dialog_chat_id(ro_claims) == 777111

    rw_tok = mint_dialog_token(SECRET_BYTES, 777111, mode="rw", ttl_sec=300, now=1_700_000_000)
    rw_claims = verify_token(rw_tok, SECRET_BYTES, now=1_700_000_100)
    assert rw_claims.chats == [777111]
    assert rw_claims.mode == "rw"
    assert rw_claims.exp == 1_700_000_300
    assert bind_dialog_chat_id(rw_claims) == 777111

    with pytest.raises(TokenAuthError, match="exactly one chat_id"):
        bind_dialog_chat_id(TokenClaims(chats="*", mode="control"))
    with pytest.raises(TokenAuthError, match="exactly one chat_id"):
        bind_dialog_chat_id(TokenClaims(chats=[111, 222], mode="rw"))
    with pytest.raises(TokenAuthError, match="denylisted"):
        bind_dialog_chat_id(TokenClaims(chats=[555], mode="rw"), owner_user_id=555)


def test_mode_hierarchy() -> None:
    ro_claims = TokenClaims(chats="*", mode="ro")
    rw_claims = TokenClaims(chats="*", mode="rw")
    control_claims = TokenClaims(chats="*", mode="control")

    assert has_required_mode(ro_claims, "ro") is True
    assert has_required_mode(ro_claims, "rw") is False
    assert has_required_mode(ro_claims, "control") is False
    assert authorize_mode(ro_claims, "ro") == "ro"
    with pytest.raises(TokenAuthError, match="insufficient"):
        authorize_mode(ro_claims, "rw")
    with pytest.raises(TokenAuthError, match="insufficient"):
        authorize_mode(ro_claims, "control")

    assert has_required_mode(rw_claims, "ro") is True
    assert has_required_mode(rw_claims, "rw") is True
    assert has_required_mode(rw_claims, "control") is False
    assert authorize_mode(rw_claims, "ro") == "rw"
    assert authorize_mode(rw_claims, "rw") == "rw"
    with pytest.raises(TokenAuthError, match="insufficient"):
        authorize_mode(rw_claims, "control")

    for required in ("ro", "rw", "control"):
        assert has_required_mode(control_claims, required) is True  # type: ignore[arg-type]
        assert authorize_mode(control_claims, required) == "control"  # type: ignore[arg-type]


def test_bearer_header_parsing_and_verification() -> None:
    token = mint_token(SECRET_BYTES, [123], "rw", ttl_sec=600, now=1_700_000_000)

    assert extract_bearer_token(f"Bearer {token}") == token
    assert extract_bearer_token(f"bearer {token}") == token
    assert extract_bearer_token(f"BEARER  {token} ") == token

    claims = verify_bearer_header(f"bearer {token}", SECRET_BYTES, now=1_700_000_100)
    assert claims.chats == [123]
    assert claims.mode == "rw"

    for bad_header in (
        None,
        "",
        "   ",
        f"Basic {token}",
        "Bearer",
        "Bearer   ",
        f"Bearer {token} extra",
        f"Bearer\t{token}",
        f"Bearer {token}\n",
    ):
        with pytest.raises(TokenAuthError):
            extract_bearer_token(bad_header)
        with pytest.raises(TokenAuthError):
            verify_bearer_header(bad_header, SECRET_BYTES)


def test_cli_token_mint_success_wildcard_and_comma_separated(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("MCP_SECRET", raising=False)
    monkeypatch.delenv("OWNER_USER_ID", raising=False)
    monkeypatch.delenv("TG_CADENCE_CONFIG_TOML", raising=False)

    env_file = tmp_path / "custom.env"
    env_file.write_text(
        f"MCP_SECRET={SECRET_STR}\nOWNER_USER_ID=999888\n",
        encoding="utf-8",
    )
    toml_file = tmp_path / "custom.toml"
    toml_file.write_text("mcp_port = 8899\n", encoding="utf-8")

    # Wildcard non-expiring control token
    rc_wild = main(
        [
            "--env-file",
            str(env_file),
            "--config",
            str(toml_file),
            "token",
            "mint",
            "--chats",
            "*",
            "--mode",
            "control",
        ]
    )
    assert rc_wild == 0
    cap_wild = capsys.readouterr()
    assert cap_wild.err == ""
    assert cap_wild.out.endswith("\n")
    minted_wild = cap_wild.out.rstrip("\n")
    assert "\n" not in minted_wild
    claims_wild = verify_token(minted_wild, SECRET_STR)
    assert claims_wild == TokenClaims(chats="*", mode="control", exp=None)

    # Comma-separated chat IDs with TTL
    rc_scoped = main(
        [
            "--env-file",
            str(env_file),
            "token",
            "mint",
            "--chats",
            "111222, 333444,111222",
            "--mode",
            "rw",
            "--ttl-sec",
            "300",
        ]
    )
    assert rc_scoped == 0
    cap_scoped = capsys.readouterr()
    assert cap_scoped.err == ""
    minted_scoped = cap_scoped.out.rstrip("\n")
    claims_scoped = verify_token(minted_scoped, SECRET_STR)
    assert claims_scoped.chats == [111222, 333444]
    assert claims_scoped.mode == "rw"
    assert claims_scoped.exp is not None


def test_cli_token_mint_errors_never_leak_secret(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("MCP_SECRET", raising=False)
    monkeypatch.delenv("OWNER_USER_ID", raising=False)
    monkeypatch.delenv("TG_CADENCE_CONFIG_TOML", raising=False)

    # Missing MCP_SECRET
    rc_missing = main(["--env-file", str(tmp_path / "absent.env"), "token", "mint", "--chats", "*", "--mode", "ro"])
    assert rc_missing != 0
    cap_missing = capsys.readouterr()
    assert cap_missing.out == ""
    assert "MCP_SECRET" in cap_missing.err

    # Short MCP_SECRET must fail without leaking secret contents to stdout or stderr
    leaked_candidate = "super-sensitive-short-secret"
    short_env = tmp_path / "short.env"
    short_env.write_text(f"MCP_SECRET={leaked_candidate}\n", encoding="utf-8")
    rc_short = main(["--env-file", str(short_env), "token", "mint", "--chats", "*", "--mode", "ro"])
    assert rc_short != 0
    cap_short = capsys.readouterr()
    assert cap_short.out == ""
    assert leaked_candidate not in cap_short.err
    assert "32 bytes" in cap_short.err

    # Valid secret + owner_user_id for subsequent validation errors
    valid_env = tmp_path / "valid.env"
    valid_env.write_text(f"MCP_SECRET={SECRET_STR}\nOWNER_USER_ID=555666\n", encoding="utf-8")

    # Denylisted service account and Saved Messages
    for bad_chat in ("777000", "42777", "555666"):
        rc_deny = main(
            ["--env-file", str(valid_env), "token", "mint", "--chats", bad_chat, "--mode", "rw"]
        )
        assert rc_deny != 0
        cap_deny = capsys.readouterr()
        assert cap_deny.out == ""
        assert SECRET_STR not in cap_deny.err
        assert cap_deny.err.strip() != ""

    # Non-positive --ttl-sec
    for bad_ttl in ("0", "-5"):
        rc_ttl = main(
            [
                "--env-file",
                str(valid_env),
                "token",
                "mint",
                "--chats",
                "*",
                "--mode",
                "ro",
                "--ttl-sec",
                bad_ttl,
            ]
        )
        assert rc_ttl != 0
        cap_ttl = capsys.readouterr()
        assert cap_ttl.out == ""
        assert "positive" in cap_ttl.err

    # Invalid --chats syntax
    for bad_chats in ("", "123,", "123,abc", "*,123"):
        rc_chats = main(
            ["--env-file", str(valid_env), "token", "mint", "--chats", bad_chats, "--mode", "ro"]
        )
        assert rc_chats != 0
        cap_chats = capsys.readouterr()
        assert cap_chats.out == ""
        assert cap_chats.err.strip() != ""

    # Missing explicit --config file
    rc_cfg = main(
        [
            "--env-file",
            str(valid_env),
            "--config",
            str(tmp_path / "missing.toml"),
            "token",
            "mint",
            "--chats",
            "*",
            "--mode",
            "ro",
        ]
    )
    assert rc_cfg != 0
    cap_cfg = capsys.readouterr()
    assert cap_cfg.out == ""
    assert "missing.toml" in cap_cfg.err


def test_adr0006_auth_static_visibility_fuses_and_explicit_dialog_mode() -> None:
    wild_claims = verify_token(mint_token(SECRET_BYTES, "*", "control"), SECRET_BYTES)

    # Configured denylist takes precedence over allowed_chat_ids on is_chat_authorized / authorize_chat.
    assert (
        is_chat_authorized(
            wild_claims,
            501,
            denylisted_chat_ids=[501],
            allowed_chat_ids=[101, 501],
        )
        is False
    )
    assert (
        is_chat_authorized(
            wild_claims,
            202,
            denylisted_chat_ids=[501],
            allowed_chat_ids=[101, 501],
        )
        is False
    )
    assert (
        is_chat_authorized(
            wild_claims,
            101,
            denylisted_chat_ids=[501],
            allowed_chat_ids=[101, 501],
        )
        is True
    )
    with pytest.raises(TokenAuthError, match="not authorized"):
        authorize_chat(wild_claims, 501, denylisted_chat_ids=[501], allowed_chat_ids=[101, 501])
    with pytest.raises(TokenAuthError, match="not authorized"):
        authorize_chat(wild_claims, 202, denylisted_chat_ids=[501], allowed_chat_ids=[101, 501])

    # Single-dialog bind rejects configured denylisted and outside-allowed chats.
    tok_501 = mint_dialog_token(SECRET_BYTES, 501, mode="rw")
    claims_501 = verify_token(tok_501, SECRET_BYTES)
    with pytest.raises(TokenAuthError, match="denylisted"):
        bind_dialog_chat_id(claims_501, denylisted_chat_ids=[501], allowed_chat_ids=[101, 501])

    tok_202 = mint_dialog_token(SECRET_BYTES, 202, mode="rw")
    claims_202 = verify_token(tok_202, SECRET_BYTES)
    with pytest.raises(TokenAuthError, match="ALLOWED_CHAT_IDS"):
        bind_dialog_chat_id(claims_202, allowed_chat_ids=[101])

    # Fail-closed default mode is 'ro'; explicit 'ro'/'rw' honored; 'control'/'admin'/None rejected.
    tok_default = mint_dialog_token(SECRET_BYTES, 101)
    assert verify_token(tok_default, SECRET_BYTES).mode == "ro"

    tok_ro = mint_dialog_token(SECRET_BYTES, 101, mode="ro")
    assert verify_token(tok_ro, SECRET_BYTES).mode == "ro"

    tok_rw = mint_dialog_token(SECRET_BYTES, 101, mode="rw")
    assert verify_token(tok_rw, SECRET_BYTES).mode == "rw"

    for bad_mode in ("control", "admin", None):
        with pytest.raises(ValueError, match="ro' or 'rw"):
            mint_dialog_token(SECRET_BYTES, 101, mode=bad_mode)  # type: ignore[arg-type]


def test_cli_token_mint_enforces_visibility_fuses(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.chdir(tmp_path)
    for var in (
        "MCP_SECRET",
        "OWNER_USER_ID",
        "TG_CADENCE_CONFIG_TOML",
        "DENYLISTED_CHAT_IDS",
        "ALLOWED_CHAT_IDS",
    ):
        monkeypatch.delenv(var, raising=False)

    env_file = tmp_path / "fuses.env"
    env_file.write_text(
        "\n".join(
            [
                f"MCP_SECRET={SECRET_STR}",
                "OWNER_USER_ID=999888",
                "DENYLISTED_CHAT_IDS=501",
                "ALLOWED_CHAT_IDS=101,501",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    # Wildcard '*' remains permitted when static visibility fuses are configured.
    rc_wild = main(["--env-file", str(env_file), "token", "mint", "--chats", "*", "--mode", "control"])
    assert rc_wild == 0
    cap_wild = capsys.readouterr()
    assert cap_wild.err == ""
    assert verify_token(cap_wild.out.rstrip("\n"), SECRET_STR).chats == "*"

    # Allowed non-denylisted explicit chat_id succeeds.
    rc_allowed = main(["--env-file", str(env_file), "token", "mint", "--chats", "101", "--mode", "rw"])
    assert rc_allowed == 0
    cap_allowed = capsys.readouterr()
    assert cap_allowed.err == ""
    assert verify_token(cap_allowed.out.rstrip("\n"), SECRET_STR).chats == [101]

    # Configured DENYLISTED_CHAT_IDS takes precedence over ALLOWED_CHAT_IDS.
    for bad_chats, expected_fragment in (
        ("501", "denylisted"),
        ("101,501", "denylisted"),
        ("202", "ALLOWED_CHAT_IDS"),
        ("101,202", "ALLOWED_CHAT_IDS"),
    ):
        rc_bad = main(
            ["--env-file", str(env_file), "token", "mint", "--chats", bad_chats, "--mode", "rw"]
        )
        assert rc_bad == 1
        cap_bad = capsys.readouterr()
        assert cap_bad.out == ""
        assert cap_bad.err.startswith("Error: ")
        assert expected_fragment in cap_bad.err
        assert SECRET_STR not in cap_bad.err
