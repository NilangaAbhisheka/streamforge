from unittest.mock import MagicMock

import psycopg
import pytest
from psycopg.errors import ConnectionTimeout, InvalidPassword, ProgrammingError

from batch.connection import (
    DatabaseConfig,
    get_connection,
    is_transient_connection_error,
    load_db_config,
)


def _base_env() -> dict[str, str]:
    return {
        "POSTGRES_HOST": "127.0.0.1",
        "POSTGRES_PORT": "5433",
        "POSTGRES_DB": "streamforge_test",
        "POSTGRES_USER": "test_user",
        "POSTGRES_PASSWORD": "super-secret-value",
    }


@pytest.mark.unit
def test_load_db_config_valid_defaults_and_password_redacted_in_repr() -> None:
    cfg = load_db_config(_base_env())

    assert cfg.host == "127.0.0.1"
    assert cfg.port == 5433
    assert cfg.dbname == "streamforge_test"
    assert cfg.user == "test_user"
    assert cfg.connect_timeout == 5
    assert cfg.statement_timeout_ms == 30000
    assert cfg.max_attempts == 3
    assert cfg.backoff_seconds == 0.5
    assert cfg.max_backoff_seconds == 5.0
    assert "super-secret-value" not in repr(cfg)


@pytest.mark.unit
@pytest.mark.parametrize(
    "missing_var",
    [
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
    ],
)
def test_load_db_config_rejects_missing_required_vars(missing_var: str) -> None:
    env = _base_env()
    env.pop(missing_var)

    with pytest.raises(ValueError, match=missing_var):
        load_db_config(env)


@pytest.mark.unit
@pytest.mark.parametrize("bad_port", ["abc", "0", "70000", "-1"])
def test_load_db_config_rejects_invalid_port(bad_port: str) -> None:
    env = _base_env()
    env["POSTGRES_PORT"] = bad_port

    with pytest.raises(ValueError, match="POSTGRES_PORT"):
        load_db_config(env)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("var_name", "bad_value"),
    [
        ("POSTGRES_CONNECT_TIMEOUT", "0"),
        ("POSTGRES_CONNECT_TIMEOUT", "fast"),
        ("POSTGRES_STATEMENT_TIMEOUT_MS", "0"),
        ("POSTGRES_CONNECT_MAX_ATTEMPTS", "0"),
        ("POSTGRES_CONNECT_BACKOFF_SECONDS", "-0.1"),
        ("POSTGRES_CONNECT_BACKOFF_SECONDS", "nan"),
        ("POSTGRES_CONNECT_BACKOFF_SECONDS", "inf"),
        ("POSTGRES_CONNECT_MAX_BACKOFF_SECONDS", "-1"),
    ],
)
def test_load_db_config_rejects_invalid_timeout_and_retry_values(
    var_name: str, bad_value: str
) -> None:
    env = _base_env()
    env[var_name] = bad_value

    with pytest.raises(ValueError, match=var_name):
        load_db_config(env)


@pytest.mark.unit
def test_load_db_config_rejects_max_backoff_below_initial_backoff() -> None:
    env = _base_env()
    env["POSTGRES_CONNECT_BACKOFF_SECONDS"] = "3.0"
    env["POSTGRES_CONNECT_MAX_BACKOFF_SECONDS"] = "1.0"

    with pytest.raises(ValueError, match="POSTGRES_CONNECT_MAX_BACKOFF_SECONDS"):
        load_db_config(env)


@pytest.mark.unit
def test_is_transient_connection_error_classification() -> None:
    assert is_transient_connection_error(ConnectionTimeout("timed out")) is True
    assert (
        is_transient_connection_error(psycopg.OperationalError("connection refused"))
        is True
    )
    assert is_transient_connection_error(InvalidPassword("bad pw")) is False
    assert (
        is_transient_connection_error(
            psycopg.OperationalError("password authentication failed for user")
        )
        is False
    )
    assert is_transient_connection_error(ProgrammingError("syntax error")) is False
    assert is_transient_connection_error(ValueError("bad config")) is False

    class _UnknownTxError(psycopg.OperationalError):
        sqlstate = "08007"

    assert is_transient_connection_error(_UnknownTxError("resolution unknown")) is False


@pytest.mark.unit
def test_get_connection_propagates_timeouts_on_first_attempt() -> None:
    cfg = DatabaseConfig(
        host="127.0.0.1",
        port=5433,
        dbname="streamforge_test",
        user="test_user",
        password="super-secret-value",
        connect_timeout=7,
        statement_timeout_ms=12000,
    )
    fake_conn = MagicMock(spec=psycopg.Connection)
    connector = MagicMock(return_value=fake_conn)
    sleeper = MagicMock()

    result = get_connection(cfg, connect_fn=connector, sleep_fn=sleeper)

    assert result is fake_conn
    sleeper.assert_not_called()
    connector.assert_called_once_with(
        host="127.0.0.1",
        port=5433,
        dbname="streamforge_test",
        user="test_user",
        password="super-secret-value",
        connect_timeout=7,
        options="-c statement_timeout=12000",
    )


@pytest.mark.unit
def test_get_connection_retries_transient_error_with_capped_backoff(
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = DatabaseConfig(
        host="127.0.0.1",
        port=5433,
        dbname="streamforge_test",
        user="test_user",
        password="super-secret-value",
        max_attempts=4,
        backoff_seconds=1.0,
        max_backoff_seconds=2.5,
    )
    fake_conn = MagicMock(spec=psycopg.Connection)
    connector = MagicMock(
        side_effect=[
            ConnectionTimeout("timeout 1"),
            psycopg.OperationalError("connection refused"),
            fake_conn,
        ]
    )
    sleeper = MagicMock()

    with caplog.at_level("WARNING", logger="batch.connection"):
        result = get_connection(cfg, connect_fn=connector, sleep_fn=sleeper)

    assert result is fake_conn
    assert connector.call_count == 3
    assert [call.args[0] for call in sleeper.call_args_list] == [1.0, 2.0]
    assert "db_connection_retry" in caplog.text
    assert "super-secret-value" not in caplog.text


@pytest.mark.unit
def test_get_connection_exhausts_retries_and_raises() -> None:
    cfg = DatabaseConfig(
        host="127.0.0.1",
        port=5433,
        dbname="streamforge_test",
        user="test_user",
        password="super-secret-value",
        max_attempts=3,
        backoff_seconds=0.5,
        max_backoff_seconds=1.0,
    )
    connector = MagicMock(side_effect=ConnectionTimeout("down"))
    sleeper = MagicMock()

    with pytest.raises(ConnectionTimeout, match="down"):
        get_connection(cfg, connect_fn=connector, sleep_fn=sleeper)

    assert connector.call_count == 3
    assert [call.args[0] for call in sleeper.call_args_list] == [0.5, 1.0]


@pytest.mark.unit
def test_get_connection_does_not_retry_non_transient_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = DatabaseConfig(
        host="127.0.0.1",
        port=5433,
        dbname="streamforge_test",
        user="test_user",
        password="super-secret-value",
        max_attempts=3,
    )
    connector = MagicMock(side_effect=InvalidPassword("super-secret-value"))
    sleeper = MagicMock()

    with caplog.at_level("ERROR", logger="batch.connection"):
        with pytest.raises(InvalidPassword):
            get_connection(cfg, connect_fn=connector, sleep_fn=sleeper)

    assert connector.call_count == 1
    sleeper.assert_not_called()
    assert "db_connection_failed" in caplog.text
    assert "super-secret-value" not in caplog.text
