"""Bounded exponential backoff."""

import pytest

from ingestion.retry import RetryExhausted, with_retry


def test_returns_on_first_success():
    calls = []
    assert with_retry(lambda: calls.append(1) or "ok", sleep=lambda _: None) == "ok"
    assert calls == [1]


def test_retries_then_succeeds():
    state = {"n": 0}

    def flaky():
        state["n"] += 1
        if state["n"] < 3:
            raise ValueError("transient")
        return "done"

    assert with_retry(flaky, attempts=5, sleep=lambda _: None) == "done"
    assert state["n"] == 3


def test_raises_retry_exhausted_after_attempts():
    state = {"n": 0}

    def always_fails():
        state["n"] += 1
        raise ValueError("boom")

    with pytest.raises(RetryExhausted) as exc:
        with_retry(always_fails, attempts=4, sleep=lambda _: None)
    assert state["n"] == 4
    assert isinstance(exc.value.__cause__, ValueError)


def test_backoff_delays_are_exponential_and_capped():
    delays = []
    with pytest.raises(RetryExhausted):
        with_retry(
            lambda: (_ for _ in ()).throw(ValueError()),
            attempts=5,
            base_delay=0.1,
            max_delay=0.3,
            sleep=delays.append,
        )
    # 0.1, 0.2, 0.4->cap 0.3, 0.8->cap 0.3  (4 sleeps for 5 attempts)
    assert delays == [0.1, 0.2, 0.3, 0.3]


def test_only_listed_exceptions_are_retried():
    with pytest.raises(KeyError):
        with_retry(
            lambda: (_ for _ in ()).throw(KeyError()),
            exceptions=(ValueError,),
            sleep=lambda _: None,
        )
