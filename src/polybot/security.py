"""Password hashing, server-tracked HMAC sessions, CSRF tokens, and login rate limiting."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import ipaddress
import os
import secrets
import stat
import time
from collections import deque
from collections.abc import AsyncIterator, Collection
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import SecretStr

PBKDF2_SCHEME = "pbkdf2_sha256"
DEFAULT_PBKDF2_ITERATIONS = 600_000
SALT_BYTES = 16
DERIVED_KEY_BYTES = 32
SESSION_COOKIE_NAME = "polybot_session"


def mask_secret(value: str | SecretStr | None) -> str:
    """Return a masked representation of a secret for UI or log output."""
    raw = value.get_secret_value() if isinstance(value, SecretStr) else (value or "")
    raw = raw.strip()
    if not raw:
        return ""
    if len(raw) <= 8:
        return "****"
    return f"****{raw[-4:]}"


# ---------------------------------------------------------------------------
# PBKDF2-HMAC-SHA256 Password Verification
# ---------------------------------------------------------------------------


def hash_password(password: str, iterations: int = DEFAULT_PBKDF2_ITERATIONS) -> str:
    """Hash a plaintext password using versioned salted PBKDF2-HMAC-SHA256.

    Format: ``pbkdf2_sha256$<iterations>$<b64salt>$<b64dk>``.
    """
    if not password or not password.strip():
        raise ValueError("Password must be non-empty")
    if not DEFAULT_PBKDF2_ITERATIONS <= iterations <= 2**31 - 1:
        raise ValueError("PBKDF2 requires at least 600,000 iterations")
    salt = secrets.token_bytes(SALT_BYTES)
    dk = hashlib.pbkdf2_hmac(
        "sha256",
        password.encode("utf-8"),
        salt,
        iterations,
        dklen=DERIVED_KEY_BYTES,
    )
    salt_b64 = base64.b64encode(salt).decode("ascii")
    dk_b64 = base64.b64encode(dk).decode("ascii")
    return f"{PBKDF2_SCHEME}${iterations}${salt_b64}${dk_b64}"


def _parse_verifier(verifier: str) -> tuple[int, bytes, bytes]:
    try:
        scheme, count, encoded_salt, encoded_key = verifier.strip().split("$")
        iterations = int(count)
        salt = base64.b64decode(encoded_salt, validate=True)
        key = base64.b64decode(encoded_key, validate=True)
        if (
            scheme == PBKDF2_SCHEME
            and count.isascii()
            and count.isdigit()
            and DEFAULT_PBKDF2_ITERATIONS <= iterations <= 2**31 - 1
            and len(salt) >= SALT_BYTES
            and len(key) == DERIVED_KEY_BYTES
        ):
            return iterations, salt, key
    except (ValueError, TypeError):
        pass
    raise ValueError(
        "Invalid DASHBOARD_PASSWORD_HASH. Use PBKDF2-SHA256 with at least 600,000 iterations."
    )


def verify_password(password: str, verifier: str) -> bool:
    """Constant-time verification against a versioned PBKDF2-HMAC-SHA256 verifier."""
    if not password or not verifier:
        return False
    try:
        iterations, salt, expected_dk = _parse_verifier(verifier)
    except ValueError:
        return False
    computed = hashlib.pbkdf2_hmac(
        "sha256",
        password.encode("utf-8"),
        salt,
        iterations,
        dklen=len(expected_dk),
    )
    return hmac.compare_digest(computed, expected_dk)


async def verify_password_async(password: str, verifier: str) -> bool:
    """Run PBKDF2 verification off the asyncio event loop."""
    return await asyncio.to_thread(verify_password, password, verifier)


def resolve_password_verifier(
    password_hash: str | SecretStr | None,
    plain_password: str | SecretStr | None,
) -> str:
    """Return a valid PBKDF2 verifier from configured hash or ephemeral plaintext."""
    hash_val = (
        password_hash.get_secret_value()
        if isinstance(password_hash, SecretStr)
        else (password_hash or "")
    ).strip()
    if hash_val:
        _parse_verifier(hash_val)
        return hash_val

    plain_val = (
        plain_password.get_secret_value()
        if isinstance(plain_password, SecretStr)
        else (plain_password or "")
    )
    if plain_val and plain_val.strip():
        return hash_password(plain_val)

    raise ValueError("Either DASHBOARD_PASSWORD_HASH or DASHBOARD_PASSWORD must be configured")


# ---------------------------------------------------------------------------
# Session Secret File Management (0600)
# ---------------------------------------------------------------------------


def check_secret_path(path: Path) -> None:
    if any(p.is_symlink() for p in (path, *path.parents)):
        raise OSError("Refusing a symlink in the secret path")


def read_secret_file(path: Path) -> str:
    check_secret_path(path)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, encoding="utf-8") as stream:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) not in (0o400, 0o600)
            or info.st_nlink != 1
            or info.st_size > 65536
        ):
            raise PermissionError("Secrets must be regular owner-only files")
        return stream.read(65536)


def load_or_create_session_secret(
    secret_path: Path,
    configured_secret: str | SecretStr | None = None,
) -> bytes:
    """Load configured session secret or persist a new 0600 secret file."""
    raw = (
        configured_secret.get_secret_value()
        if isinstance(configured_secret, SecretStr)
        else (configured_secret or "")
    ).strip()
    if not raw:
        check_secret_path(secret_path)
        secret_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            fd = os.open(secret_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        except FileExistsError:
            raw = read_secret_file(secret_path).strip()
        else:
            raw = secrets.token_hex(32)
            with os.fdopen(fd, "w", encoding="ascii") as stream:
                stream.write(raw + "\n")
                stream.flush()
                os.fsync(stream.fileno())
    if len(raw.encode()) < 32:
        raise ValueError("Session secret is missing or shorter than 32 bytes")
    return raw.encode()


# ---------------------------------------------------------------------------
# Server-Tracked HMAC Sessions & Session-Bound CSRF
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class SessionRecord:
    """Active server-side authenticated operator session."""

    session_id: str
    username: str
    created_at: float
    last_seen_at: float
    idle_expires_at: float
    abs_expires_at: float


class SessionManager:
    """Manages HMAC-signed, server-tracked sessions and session-bound CSRF tokens."""

    def __init__(
        self,
        secret_key: bytes | str,
        *,
        idle_ttl_seconds: int = 43200,
        absolute_ttl_seconds: int = 604800,
        secure_cookie: bool = True,
        cookie_name: str = SESSION_COOKIE_NAME,
    ) -> None:
        self._secret = (
            secret_key.encode("utf-8") if isinstance(secret_key, str) else bytes(secret_key)
        )
        if not self._secret:
            raise ValueError("Session secret key must be non-empty")
        self.idle_ttl_seconds = idle_ttl_seconds
        self.absolute_ttl_seconds = absolute_ttl_seconds
        self.secure_cookie = secure_cookie
        self.cookie_name = cookie_name
        self._sessions: dict[str, SessionRecord] = {}

    def _sign_session_id(self, session_id: str) -> str:
        return hmac.new(self._secret, session_id.encode("ascii"), hashlib.sha256).hexdigest()

    def create_session(
        self,
        username: str,
        *,
        previous_session_id: str | None = None,
        now: float | None = None,
    ) -> tuple[SessionRecord, str]:
        """Issue a new rotated session and return ``(SessionRecord, signed_cookie)``."""
        if previous_session_id:
            self._sessions.pop(previous_session_id, None)
        ts = time.time() if now is None else now
        session_id = secrets.token_urlsafe(32)
        abs_exp = ts + self.absolute_ttl_seconds
        idle_exp = min(ts + self.idle_ttl_seconds, abs_exp)
        record = SessionRecord(
            session_id=session_id,
            username=username,
            created_at=ts,
            last_seen_at=ts,
            idle_expires_at=idle_exp,
            abs_expires_at=abs_exp,
        )
        self._sessions[session_id] = record
        cookie_val = f"{session_id}.{self._sign_session_id(session_id)}"
        return record, cookie_val

    def verify_session_cookie(
        self,
        cookie_value: str | None,
        *,
        touch: bool = True,
        now: float | None = None,
    ) -> SessionRecord | None:
        """Validate HMAC signature, server presence, and idle/absolute TTL."""
        if not cookie_value or "." not in cookie_value:
            return None
        session_id, provided_sig = cookie_value.rsplit(".", 1)
        if not session_id.isascii() or not provided_sig.isascii() or len(provided_sig) != 64:
            return None
        expected_sig = self._sign_session_id(session_id)
        if not hmac.compare_digest(provided_sig, expected_sig):
            return None

        record = self._sessions.get(session_id)
        if record is None:
            return None

        ts = time.time() if now is None else now
        if ts >= record.abs_expires_at or ts >= record.idle_expires_at:
            self._sessions.pop(session_id, None)
            return None

        if touch:
            record.last_seen_at = ts
            record.idle_expires_at = min(ts + self.idle_ttl_seconds, record.abs_expires_at)
        return record

    def is_session_active(self, session_id: str, *, now: float | None = None) -> bool:
        """Check whether a session ID is still present and unexpired."""
        record = self._sessions.get(session_id)
        if record is None:
            return False
        ts = time.time() if now is None else now
        if ts >= record.abs_expires_at or ts >= record.idle_expires_at:
            self._sessions.pop(session_id, None)
            return False
        return True

    def revoke_session(self, session_id: str) -> bool:
        """Revoke a single session by ID."""
        return self._sessions.pop(session_id, None) is not None

    def revoke_all_for_user(self, username: str) -> int:
        """Revoke all active sessions belonging to ``username``."""
        to_remove = [sid for sid, rec in self._sessions.items() if rec.username == username]
        for sid in to_remove:
            self._sessions.pop(sid, None)
        return len(to_remove)

    def generate_csrf_token(self, session_id: str) -> str:
        """Derive a session-bound HMAC CSRF token."""
        return hmac.new(
            self._secret,
            f"csrf:{session_id}".encode("ascii"),
            hashlib.sha256,
        ).hexdigest()

    def verify_csrf_token(self, session_id: str, token: str | None, *, now: float | None = None) -> bool:
        """Verify that ``token`` matches the active session's bound CSRF token."""
        if not token or not token.isascii() or not self.is_session_active(session_id, now=now):
            return False
        expected = self.generate_csrf_token(session_id)
        return hmac.compare_digest(token.strip(), expected)

    def cookie_kwargs(self, *, secure: bool | None = None) -> dict[str, Any]:
        """Return FastAPI/Starlette ``response.set_cookie`` security flags."""
        return {
            "httponly": True,
            "samesite": "strict",
            "path": "/",
            "secure": self.secure_cookie if secure is None else secure,
            "max_age": self.absolute_ttl_seconds,
        }


# ---------------------------------------------------------------------------
# Trusted-Proxy-Aware Login & Sensitive-Action Rate Limiter
# ---------------------------------------------------------------------------


def _normalize_ip(raw: str | None) -> str | None:
    if not raw:
        return None
    candidate = raw.strip()
    if not candidate:
        return None
    try:
        return str(ipaddress.ip_address(candidate))
    except ValueError:
        return None


def extract_client_ip(
    client_host: str | None,
    forwarded_for: str | None,
    trusted_proxies: Collection[str],
) -> str:
    """Resolve client IP safely.

    Trusts ``X-Forwarded-For`` ONLY when immediate ASGI ``client_host`` is in
    ``trusted_proxies`` (explicitly ignoring wildcard ``*``). When trusted, selects
    the rightmost valid IP in ``X-Forwarded-For`` that is not itself a trusted proxy,
    preventing clients from spoofing earlier header entries.
    """
    normalized_trusted = {
        ip for entry in trusted_proxies if entry.strip() != "*" and (ip := _normalize_ip(entry))
    }
    direct_ip = _normalize_ip(client_host) or (client_host.strip() if client_host else "unknown")

    if direct_ip not in normalized_trusted or not forwarded_for:
        return direct_ip

    chain = [part.strip() for part in forwarded_for.split(",") if part.strip()]
    for entry in reversed(chain):
        parsed = _normalize_ip(entry)
        if parsed is None:
            return direct_ip
        if parsed not in normalized_trusted:
            return parsed
    return direct_ip


class LoginRateLimiter:
    """Sliding-window failed-attempt limiter with trusted-proxy IP extraction & concurrency cap."""

    def __init__(
        self,
        *,
        trusted_proxies: Collection[str] = ("127.0.0.1", "::1"),
        max_failures: int = 8,
        window_seconds: float = 300.0,
        lockout_seconds: float = 300.0,
        max_concurrent_auth: int = 4,
    ) -> None:
        self.trusted_proxies: set[str] = {
            p.strip() for p in trusted_proxies if p.strip() and p.strip() != "*"
        }
        self.max_failures = max_failures
        self.window_seconds = window_seconds
        self.lockout_seconds = lockout_seconds
        self._failures: dict[str, deque[float]] = {}
        self._lockouts: dict[str, float] = {}
        self._semaphore = asyncio.Semaphore(max_concurrent_auth)

    def resolve_ip(self, client_host: str | None, forwarded_for: str | None) -> str:
        """Resolve client IP using configured ``trusted_proxies``."""
        return extract_client_ip(client_host, forwarded_for, self.trusted_proxies)

    def _prune(self, key: str, now: float) -> deque[float]:
        bucket = self._failures.get(key)
        if bucket is None:
            bucket = deque()
            self._failures[key] = bucket
        cutoff = now - self.window_seconds
        while bucket and bucket[0] < cutoff:
            bucket.popleft()
        return bucket

    def check_allowed(self, key: str, *, now: float | None = None) -> tuple[bool, float]:
        """Return ``(allowed, retry_after_seconds)`` for ``key``."""
        ts = time.monotonic() if now is None else now
        locked_until = self._lockouts.get(key)
        if locked_until is not None:
            if ts < locked_until:
                return False, max(0.0, locked_until - ts)
            self._lockouts.pop(key, None)
        self._prune(key, ts)
        return True, 0.0

    def record_failure(self, key: str, *, now: float | None = None) -> int:
        """Record a failed attempt for ``key`` and apply lockout if threshold is reached."""
        ts = time.monotonic() if now is None else now
        bucket = self._prune(key, ts)
        bucket.append(ts)
        if len(bucket) >= self.max_failures:
            self._lockouts[key] = ts + self.lockout_seconds
        return len(bucket)

    def record_success(self, key: str) -> None:
        """Reset failure tracking and lockout for ``key`` after successful auth."""
        self._failures.pop(key, None)
        self._lockouts.pop(key, None)

    @asynccontextmanager
    async def guard(self) -> AsyncIterator[None]:
        """Bound concurrent password-hashing operations."""
        async with self._semaphore:
            yield
