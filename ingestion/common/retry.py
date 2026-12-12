"""Reusable exponential-backoff retry utilities."""

from __future__ import annotations

import random
import time
from typing import Callable, Iterable, Tuple, Type, TypeVar

from ingestion.common.logging_utils import get_logger

T = TypeVar("T")
logger = get_logger("retry")


class RetryError(RuntimeError):
    """Raised when all retry attempts are exhausted."""

    def __init__(self, message: str, last_exception: Exception | None = None) -> None:
        super().__init__(message)
        self.last_exception = last_exception


def retry_with_backoff(
    func: Callable[[], T],
    max_retries: int = 3,
    base_delay_seconds: float = 0.5,
    max_delay_seconds: float = 16.0,
    retryable_exceptions: Tuple[Type[BaseException], ...] = (Exception,),
    jitter: bool = True,
    sleep_fn: Callable[[float], None] = time.sleep,
    non_retryable_exceptions: Iterable[Type[BaseException]] = (),
) -> T:
    """Execute `func` with exponential backoff and optional jitter.

    Args:
        func: Zero-argument callable to execute.
        max_retries: Maximum number of retries after the initial attempt.
        base_delay_seconds: Initial delay before the first retry.
        max_delay_seconds: Maximum delay cap between attempts.
        retryable_exceptions: Exception classes that trigger a retry.
        jitter: Whether to add random jitter up to 25% of delay.
        sleep_fn: Injectable sleep function for fast deterministic unit tests.
        non_retryable_exceptions: Exception classes that fail immediately.
    """
    non_retryable = tuple(non_retryable_exceptions)
    last_exc: Exception | None = None

    for attempt in range(max_retries + 1):
        try:
            return func()
        except non_retryable:
            raise
        except retryable_exceptions as exc:
            last_exc = exc if isinstance(exc, Exception) else Exception(str(exc))
            if attempt >= max_retries:
                break
            delay = min(max_delay_seconds, base_delay_seconds * (2**attempt))
            if jitter:
                delay += random.uniform(0, delay * 0.25)
            logger.warning(
                "Attempt %d/%d failed (%s). Retrying in %.2fs.",
                attempt + 1,
                max_retries + 1,
                exc,
                delay,
            )
            sleep_fn(delay)

    raise RetryError(
        f"Operation failed after {max_retries + 1} attempts: {last_exc}",
        last_exception=last_exc,
    )
