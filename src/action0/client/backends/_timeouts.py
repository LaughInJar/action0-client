"""
The timeout handling shared by the backends: which
:py:class:`~action0.client.options.Timeout` a request gets, what a
backend's ``timeout`` argument means, and a total timeout for the
libraries that have none.
"""

import enum
import math
import time
from typing import Callable
from typing import Final
from typing import Iterator
from typing import TypeVar

from action0.req import Request

from ..errors import TimeoutError
from ..options import RequestOptions
from ..options import Timeout

T = TypeVar("T")


class Unset(enum.Enum):
    """The type of :py:data:`UNSET`."""

    UNSET = "unset"


UNSET: Final = Unset.UNSET
"""The default of a backend's ``timeout`` argument: nothing was passed.
(``None`` cannot say that — it means "no limits".)"""

DEFAULT_TIMEOUT: Final = Timeout(connect=30.0, read=30.0)
"""The timeout of a backend that creates its own client and is not told
otherwise."""

NOT_DECIDED: Final = Timeout()
"""A timeout that decides nothing: every part is left to the next level."""

NO_LIMITS: Final = Timeout(connect=math.inf, read=math.inf, total=math.inf)
"""What ``timeout=None`` means: wait as long as it takes."""

TimeoutTypes = "float | Timeout | None | Unset"
"""What a backend's ``timeout`` argument takes."""


def backend_timeout(given: "float | Timeout | None | Unset", *, own_client: bool) -> Timeout:
    """
    The timeout of a backend, from its ``timeout`` argument:

    - a :py:class:`~action0.client.options.Timeout` is taken as it is;
    - a number ``n`` is ``Timeout(connect=n, read=n)``: the connection
      has to stand within ``n`` seconds, and the server may not be
      silent for longer than ``n`` seconds;
    - ``None`` is no limit at all;
    - nothing: 30 seconds for connect and read — unless the backend was
      given a client (session, pool, ...) of the HTTP library, whose
      own timeout settings then stay in force.

    :param given: the constructor argument
    :param own_client: whether the backend creates its own client
    :return: the backend's timeout; parts it leaves undecided are the
             native client's business
    """
    if given is UNSET:
        return DEFAULT_TIMEOUT if own_client else NOT_DECIDED
    if given is None:
        return NO_LIMITS
    if isinstance(given, Timeout):
        return given
    return Timeout(connect=given, read=given)


def timeout_for(request: Request, default: Timeout) -> Timeout:
    """
    The timeout of one request: what the request asks for, laid over the
    backend's.

    :param request: the request about to be sent
    :param default: the backend's timeout
    :return: the timeout to send it with
    """
    own = RequestOptions.of(request).timeout
    return default if own is None else own.over(default)


def seconds(part: "float | None") -> "float | None":
    """
    A timeout part in the form the HTTP libraries take: a number of
    seconds, or ``None`` for "no limit" — which is what both an
    undecided part and ``math.inf`` come to at the last level.

    :param part: the part of a :py:class:`~action0.client.options.Timeout`
    :return: the seconds, ``None`` for no limit
    """
    return None if part is None or part == math.inf else part


class Deadline:
    """
    A total timeout for a backend whose HTTP library has none (or one
    that is not a deadline): the waits the library does time are capped
    at the total, and the clock is looked at whenever control comes
    back — when the headers have arrived and after every piece of the
    body.

    A blocking read cannot be interrupted from outside, so the total
    can be overrun by the one wait that is in progress when it ends: at
    most one :py:attr:`~action0.client.options.Timeout.read` timeout.
    """

    def __init__(
        self,
        total: "float | None",
        request: Request,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """
        :param total: the seconds the request may take; ``None`` or
                      ``math.inf`` for no limit (every method is then a
                      no-op)
        :param request: the request being sent, for the error
        :param clock: a monotonic clock (injectable for tests)
        """
        self._total = seconds(total)
        self._request = request
        self._clock = clock
        self._ends = None if self._total is None else clock() + self._total

    @property
    def active(self) -> bool:
        """Whether there is a total to keep at all."""
        return self._ends is not None

    def preload(self, chunks: Iterator[bytes], close: Callable[[], object]) -> bytes:
        """
        Read a whole body under the deadline — in place of the library's
        own "give me everything", which would not look at the clock
        until the last byte is there.

        :param chunks: the chunk iterator of the HTTP library
        :param close: releases the library's response; called when the
                      body is complete and when reading it fails
        :return: the body
        :raises action0.client.errors.TimeoutError: once the total is
                over
        """
        try:
            return b"".join(self.watch(chunks))
        finally:
            close()

    def cap(self, part: "float | None") -> "float | None":
        """
        A connect or read timeout that is no longer than the total: a
        single wait must not outlast the whole request.

        :param part: the connect or read part of the timeout
        :return: the seconds to give the library, ``None`` for no limit
        """
        limit = seconds(part)
        if self._total is None:
            return limit
        return self._total if limit is None else min(limit, self._total)

    def check(self) -> None:
        """
        :raises action0.client.errors.TimeoutError: if the total is over
        """
        if self._ends is not None and self._clock() > self._ends:
            raise TimeoutError(
                f"the request took longer than its total timeout of {self._total:g} s",
                request=self._request,
            )

    def watch(self, chunks: Iterator[T]) -> Iterator[T]:
        """
        The pieces of a body, with the deadline checked as each one
        arrives.

        :param chunks: the chunk iterator of the HTTP library
        :return: the same chunks
        :raises action0.client.errors.TimeoutError: from the iteration,
                once the total is over
        """
        if self._ends is None:
            return chunks
        return self._watched(chunks)

    def _watched(self, chunks: Iterator[T]) -> Iterator[T]:
        """
        :param chunks: the chunk iterator of the HTTP library
        :return: a generator checking the deadline after every chunk
        """
        for chunk in chunks:
            self.check()
            yield chunk
