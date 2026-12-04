from types import SimpleNamespace

from vuelos.common.api_requests import (
    backoff_seconds,
    parse_retry_after,
    fetch_with_retries
)


def test_backoff_seconds():
    assert backoff_seconds(0) == 1
    assert backoff_seconds(1) == 2
    assert backoff_seconds(2) == 4


def test_retry_after():
    assert parse_retry_after("10") == 10
    assert parse_retry_after(None) is None


def test_successful_request():
    def fake_get(*args, **kwargs):
        return SimpleNamespace(
            status_code=200,
            text='{"result": "ok"}'
        )

    result = fetch_with_retries(
        fake_get, "url", {}, 60, 3
    )

    assert result.status_code == 200
    assert result.error is None
    assert result.attempts == 1


def test_retry_after_error():
    responses = [
        SimpleNamespace(
            status_code=429,
            text="Too many requests",
            headers={}
        ),
        SimpleNamespace(
            status_code=200,
            text="OK"
        )
    ]

    def fake_get(*args, **kwargs):
        return responses.pop(0)

    result = fetch_with_retries(
        fake_get, "url", {}, 60, 3,
        sleep=lambda seconds: None
    )

    assert result.status_code == 200
    assert result.attempts == 2