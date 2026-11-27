"""Testes unitários para Settings, RateLimiter e ResilientHTTPClient."""

from unittest.mock import MagicMock

import pytest
import requests

from src.config.settings import PipelineSettings
from src.core.exceptions import (
    APIRequestError,
    ConfigurationError,
    RateLimitExceededError,
)
from src.core.http_client import RateLimiter, ResilientHTTPClient


def _make_response(
    status_code: int,
    json_data: object = None,
    headers: dict | None = None,
    text: str = "",
) -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    resp.headers = headers or {}
    resp.text = text
    resp.json.return_value = json_data
    return resp


def test_http_client_success_first_attempt() -> None:
    session = MagicMock()
    session.get.return_value = _make_response(200, json_data={"ok": True})
    sleeps: list[float] = []

    client = ResilientHTTPClient(session=session, sleep_fn=sleeps.append)
    result = client.get_json("https://api.exemplo.gov.br/dados")

    assert result == {"ok": True}
    assert session.get.call_count == 1
    assert sleeps == []


def test_http_client_retries_on_503_and_succeeds() -> None:
    session = MagicMock()
    session.get.side_effect = [
        _make_response(503, text="Service Unavailable"),
        _make_response(500, text="Internal Server Error"),
        _make_response(200, json_data=[{"id": 1}]),
    ]
    sleeps: list[float] = []

    client = ResilientHTTPClient(
        max_retries=3,
        backoff_factor=1.0,
        session=session,
        sleep_fn=sleeps.append,
    )
    result = client.get_json("https://api.exemplo.gov.br/dados")

    assert result == [{"id": 1}]
    assert session.get.call_count == 3
    assert sleeps == [1.0, 2.0]


def test_http_client_respects_retry_after_on_429_and_raises() -> None:
    session = MagicMock()
    session.get.side_effect = [
        _make_response(429, headers={"Retry-After": "5"}),
        _make_response(429, headers={"Retry-After": "10"}),
    ]
    sleeps: list[float] = []

    client = ResilientHTTPClient(
        max_retries=1,
        session=session,
        sleep_fn=sleeps.append,
    )

    with pytest.raises(RateLimitExceededError) as exc_info:
        client.get_json("https://api.exemplo.gov.br/convenios")

    assert exc_info.value.status_code == 429
    assert sleeps == [5.0]


def test_http_client_does_not_retry_on_401() -> None:
    session = MagicMock()
    session.get.return_value = _make_response(401, text="Unauthorized")
    sleeps: list[float] = []

    client = ResilientHTTPClient(max_retries=3, session=session, sleep_fn=sleeps.append)

    with pytest.raises(APIRequestError) as exc_info:
        client.get_json("https://api.exemplo.gov.br/protegido")

    assert exc_info.value.status_code == 401
    assert session.get.call_count == 1
    assert sleeps == []


def test_http_client_retries_on_timeout_then_succeeds() -> None:
    session = MagicMock()
    session.get.side_effect = [
        requests.exceptions.Timeout("read timed out"),
        _make_response(200, json_data={"recovered": True}),
    ]
    sleeps: list[float] = []

    client = ResilientHTTPClient(
        max_retries=2,
        backoff_factor=0.5,
        session=session,
        sleep_fn=sleeps.append,
    )
    result = client.get_json("https://api.exemplo.gov.br/lento")

    assert result == {"recovered": True}
    assert session.get.call_count == 2
    assert sleeps == [0.5]


def test_rate_limiter_enforces_minimum_interval() -> None:
    clock = [100.0]
    sleeps: list[float] = []

    def fake_time() -> float:
        return clock[0]

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock[0] += seconds

    limiter = RateLimiter(calls_per_minute=60, time_fn=fake_time, sleep_fn=fake_sleep)
    limiter.acquire()
    clock[0] += 0.25
    limiter.acquire()

    assert len(sleeps) == 1
    assert pytest.approx(sleeps[0], rel=1e-3) == 0.75


def test_settings_missing_api_key_raises_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("TRANSPARENCIA_API_KEY", raising=False)
    with pytest.raises(ConfigurationError):
        PipelineSettings.from_env(env_file="/tmp/nao_existe.env", require_api_key=True)


def test_settings_hides_api_key_in_repr(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TRANSPARENCIA_API_KEY", "segredo_super_confidencial")
    settings = PipelineSettings.from_env(env_file="/tmp/nao_existe.env")
    assert "segredo_super_confidencial" not in repr(settings)


def test_http_client_applies_jitter_when_configured() -> None:
    session = MagicMock()
    session.get.side_effect = [
        _make_response(503, text="Service Unavailable"),
        _make_response(200, json_data={"ok": True}),
    ]
    sleeps: list[float] = []

    client = ResilientHTTPClient(
        max_retries=2,
        backoff_factor=1.0,
        jitter_ratio=0.5,
        random_fn=lambda: 0.5,
        session=session,
        sleep_fn=sleeps.append,
    )
    result = client.get_json("https://api.exemplo.gov.br/dados")

    assert result == {"ok": True}
    assert sleeps == [1.25]


def test_settings_invalid_date_range_raises_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TRANSPARENCIA_API_KEY", "token_valido")
    monkeypatch.setenv("DATA_INICIO", "31/03/2025")
    monkeypatch.setenv("DATA_FIM", "01/01/2025")
    with pytest.raises(ConfigurationError):
        PipelineSettings.from_env(env_file="/tmp/nao_existe.env")


def test_settings_invalid_max_pages_raises_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TRANSPARENCIA_API_KEY", "token_valido")
    monkeypatch.setenv("DATA_INICIO", "01/01/2025")
    monkeypatch.setenv("DATA_FIM", "31/01/2025")
    monkeypatch.setenv("MAX_PAGINAS_CONVENIOS", "0")
    with pytest.raises(ConfigurationError):
        PipelineSettings.from_env(env_file="/tmp/nao_existe.env")
