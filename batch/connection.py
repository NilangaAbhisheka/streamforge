"""Validated PostgreSQL connection helper with timeouts and bounded retries."""

import math
import os
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

import psycopg
from dotenv import load_dotenv
from psycopg.errors import ConnectionTimeout

from batch.logging_config import get_logger

load_dotenv()

logger = get_logger(__name__)

# SQLSTATE codes representing transient connection-establishment failures.
# Authentication (28xxx) and configuration/syntax errors are intentionally excluded.
TRANSIENT_CONNECTION_SQLSTATES = frozenset(
    {
        "08000",  # connection_exception
        "08001",  # sqlclient_unable_to_establish_sqlconnection
        "08003",  # connection_does_not_exist
        "08006",  # connection_failure
        "53300",  # too_many_connections
        "57P03",  # cannot_connect_now (e.g. starting up / shutting down)
    }
)

_NON_TRANSIENT_SQLSTATE_PREFIXES = ("28", "3D", "3F", "42", "22", "23")


@dataclass(frozen=True)
class DatabaseConfig:
    """Typed PostgreSQL connection, timeout, and retry settings."""

    host: str
    port: int
    dbname: str
    user: str
    password: str = field(repr=False)
    connect_timeout: int = 5
    statement_timeout_ms: int = 30000
    max_attempts: int = 3
    backoff_seconds: float = 0.5
    max_backoff_seconds: float = 5.0


def _require_str(env: Mapping[str, str], name: str) -> str:
    value = env.get(name, "").strip()
    if not value:
        raise ValueError(f"Missing required environment variable: {name}")
    return value


def _parse_int(
    env: Mapping[str, str],
    name: str,
    default: int,
    *,
    min_value: int = 1,
    max_value: int | None = None,
) -> int:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        parsed = int(raw.strip())
    except ValueError as exc:
        raise ValueError(
            f"Environment variable {name} must be an integer, got {raw!r}"
        ) from exc
    if parsed < min_value:
        raise ValueError(
            f"Environment variable {name} must be >= {min_value}, got {parsed}"
        )
    if max_value is not None and parsed > max_value:
        raise ValueError(
            f"Environment variable {name} must be <= {max_value}, got {parsed}"
        )
    return parsed


def _parse_float(
    env: Mapping[str, str],
    name: str,
    default: float,
    *,
    min_value: float = 0.0,
) -> float:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        parsed = float(raw.strip())
    except ValueError as exc:
        raise ValueError(
            f"Environment variable {name} must be a number, got {raw!r}"
        ) from exc
    if not math.isfinite(parsed):
        raise ValueError(
            f"Environment variable {name} must be a finite number, got {raw!r}"
        )
    if parsed < min_value:
        raise ValueError(
            f"Environment variable {name} must be >= {min_value}, got {parsed}"
        )
    return parsed


def load_db_config(env: Mapping[str, str] | None = None) -> DatabaseConfig:
    """Load and validate database settings from ``env`` (defaults to ``os.environ``)."""
    source = os.environ if env is None else env

    host = _require_str(source, "POSTGRES_HOST")
    dbname = _require_str(source, "POSTGRES_DB")
    user = _require_str(source, "POSTGRES_USER")
    password = _require_str(source, "POSTGRES_PASSWORD")

    raw_port = _require_str(source, "POSTGRES_PORT")
    try:
        port = int(raw_port)
    except ValueError as exc:
        raise ValueError(
            f"Environment variable POSTGRES_PORT must be an integer, got {raw_port!r}"
        ) from exc
    if not (1 <= port <= 65535):
        raise ValueError(
            "Environment variable POSTGRES_PORT must be between "
            f"1 and 65535, got {port}"
        )

    connect_timeout = _parse_int(source, "POSTGRES_CONNECT_TIMEOUT", 5, min_value=1)
    statement_timeout_ms = _parse_int(
        source, "POSTGRES_STATEMENT_TIMEOUT_MS", 30000, min_value=1
    )
    max_attempts = _parse_int(source, "POSTGRES_CONNECT_MAX_ATTEMPTS", 3, min_value=1)
    backoff_seconds = _parse_float(
        source, "POSTGRES_CONNECT_BACKOFF_SECONDS", 0.5, min_value=0.0
    )
    max_backoff_seconds = _parse_float(
        source, "POSTGRES_CONNECT_MAX_BACKOFF_SECONDS", 5.0, min_value=0.0
    )

    if max_backoff_seconds < backoff_seconds:
        raise ValueError(
            "POSTGRES_CONNECT_MAX_BACKOFF_SECONDS must be >= "
            "POSTGRES_CONNECT_BACKOFF_SECONDS"
        )

    return DatabaseConfig(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
        connect_timeout=connect_timeout,
        statement_timeout_ms=statement_timeout_ms,
        max_attempts=max_attempts,
        backoff_seconds=backoff_seconds,
        max_backoff_seconds=max_backoff_seconds,
    )


def is_transient_connection_error(exc: BaseException) -> bool:
    """Return True only for transient connection-establishment failures."""
    if isinstance(exc, ConnectionTimeout):
        return True

    if not isinstance(exc, psycopg.OperationalError):
        return False

    sqlstate = getattr(exc, "sqlstate", None)
    if sqlstate is not None:
        if sqlstate in TRANSIENT_CONNECTION_SQLSTATES:
            return True
        if sqlstate.startswith(_NON_TRANSIENT_SQLSTATE_PREFIXES):
            return False
        return False

    # libpq connection errors raised before server handshake often have no SQLSTATE.
    message = str(exc).lower()
    if "password authentication failed" in message or "fe_sendauth" in message:
        return False
    return any(
        hint in message
        for hint in (
            "connection refused",
            "could not connect to server",
            "connection timed out",
            "connection reset",
            "server closed the connection",
            "temporarily unavailable",
            "starting up",
            "shutting down",
        )
    )


def get_connection(
    config: DatabaseConfig | None = None,
    *,
    connect_fn: Callable[..., psycopg.Connection] | None = None,
    sleep_fn: Callable[[float], None] | None = None,
) -> psycopg.Connection:
    """Open a PostgreSQL connection with timeouts and bounded transient retries.

    Retries apply strictly to connection establishment (never SQL execution).
    """
    cfg = load_db_config() if config is None else config
    connector = psycopg.connect if connect_fn is None else connect_fn
    sleeper = time.sleep if sleep_fn is None else sleep_fn

    for attempt in range(1, cfg.max_attempts + 1):
        try:
            conn = connector(
                host=cfg.host,
                port=cfg.port,
                dbname=cfg.dbname,
                user=cfg.user,
                password=cfg.password,
                connect_timeout=cfg.connect_timeout,
                options=f"-c statement_timeout={cfg.statement_timeout_ms}",
            )
            logger.debug(
                "db_connection_established host=%s port=%s dbname=%s "
                "connect_timeout=%s statement_timeout_ms=%s attempt=%s",
                cfg.host,
                cfg.port,
                cfg.dbname,
                cfg.connect_timeout,
                cfg.statement_timeout_ms,
                attempt,
            )
            return conn
        except Exception as exc:
            should_retry = attempt < cfg.max_attempts and is_transient_connection_error(
                exc
            )
            if not should_retry:
                logger.error(
                    "db_connection_failed host=%s port=%s dbname=%s "
                    "attempt=%s/%s retryable=%s error_type=%s",
                    cfg.host,
                    cfg.port,
                    cfg.dbname,
                    attempt,
                    cfg.max_attempts,
                    is_transient_connection_error(exc),
                    type(exc).__name__,
                )
                raise

            delay = min(
                cfg.backoff_seconds * (2 ** (attempt - 1)),
                cfg.max_backoff_seconds,
            )
            logger.warning(
                "db_connection_retry host=%s port=%s dbname=%s "
                "attempt=%s/%s delay_seconds=%.2f error_type=%s",
                cfg.host,
                cfg.port,
                cfg.dbname,
                attempt,
                cfg.max_attempts,
                delay,
                type(exc).__name__,
            )
            sleeper(delay)

    raise RuntimeError("Exhausted database connection retry attempts")
