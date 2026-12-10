from types import SimpleNamespace

from vuelos.common.api_requests import fetch_with_retries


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