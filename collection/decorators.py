"""Decorators shared by the collection classes.

``retry`` and ``throttle`` protect the HTTP layer, ``log_call`` records what happened,
``validated`` turns a raw payload into a pydantic model before the dataset code sees it,
and ``non_empty`` turns an empty result into a ``MissingDataError``.
"""

from __future__ import annotations

import functools
import logging
import time
from typing import Callable, TypeVar

from pydantic import BaseModel, ValidationError

from .errors import CollectionError, CorruptPayloadError, MissingDataError, TransientError

log = logging.getLogger("collection")

F = TypeVar("F", bound=Callable)


def retry(attempts: int = 3, backoff: float = 2.0) -> Callable[[F], F]:
    """Retry a call on ``TransientError`` with exponential backoff.

    The final failure is re-raised unchanged so the caller can record it.
    """
    if attempts < 1:
        raise ValueError("attempts must be at least 1")

    def decorate(fn: F) -> F:
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            delay = backoff
            for attempt in range(1, attempts + 1):
                try:
                    return fn(*args, **kwargs)
                except TransientError as exc:
                    if attempt == attempts:
                        raise
                    log.warning("%s: attempt %d of %d failed (%s); retrying in %.1fs",
                                fn.__qualname__, attempt, attempts, exc, delay)
                    time.sleep(delay)
                    delay *= 2
        return wrapper  # type: ignore[return-value]

    return decorate


def throttle(interval_of: Callable[[object], float]) -> Callable[[F], F]:
    """Space out calls made through the same instance by ``interval_of(self)`` seconds."""

    def decorate(fn: F) -> F:
        @functools.wraps(fn)
        def wrapper(self, *args, **kwargs):
            last = getattr(self, "_last_request", None)
            if last is not None:
                wait = interval_of(self) - (time.monotonic() - last)
                if wait > 0:
                    time.sleep(wait)
            self._last_request = time.monotonic()
            return fn(self, *args, **kwargs)
        return wrapper  # type: ignore[return-value]

    return decorate


def log_call(fn: F) -> F:
    """Log the duration and outcome of a call. Arguments are not logged (they may hold credentials)."""

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        start = time.monotonic()
        try:
            result = fn(*args, **kwargs)
        except CollectionError as exc:
            log.info("%s failed after %.2fs: %s", fn.__qualname__, time.monotonic() - start,
                     type(exc).__name__)
            raise
        log.debug("%s ok in %.2fs", fn.__qualname__, time.monotonic() - start)
        return result

    return wrapper  # type: ignore[return-value]


def validated(model: type[BaseModel]) -> Callable[[F], F]:
    """Validate the first argument with ``model`` before calling the decorated method.

    The decorated method receives the parsed model instead of the raw dict. Any extra
    positional arguments pass through unchanged. A failed validation raises
    ``CorruptPayloadError`` with the raw dict attached.
    """

    def decorate(fn: F) -> F:
        @functools.wraps(fn)
        def wrapper(self, raw, *args, **kwargs):
            try:
                parsed = model.model_validate(raw)
            except ValidationError as exc:
                problems = "; ".join(
                    f"{'.'.join(str(p) for p in err['loc']) or '<root>'}: {err['msg']}"
                    for err in exc.errors()[:3]
                )
                raise CorruptPayloadError(
                    f"{model.__name__} failed validation ({exc.error_count()} error(s)): {problems}",
                    payload=raw,
                ) from None
            return fn(self, parsed, *args, **kwargs)

        return wrapper  # type: ignore[return-value]

    return decorate


def non_empty(fn: F) -> F:
    """Raise ``MissingDataError`` when a dataset's ``rows`` method returns no rows at all."""

    @functools.wraps(fn)
    def wrapper(self, key, raw):
        tables = fn(self, key, raw)
        if not any(tables.values()):
            raise MissingDataError(f"{self.name}: no rows for key {key!r}")
        return tables

    return wrapper  # type: ignore[return-value]
