"""
Backend-agnostic retries: wrap any backend in the retrying variant of its
execution model and failed sends are repeated with exponential backoff.

Retrying is a *wrapper*, not a :py:class:`~action0.client.hooks.Hook`:
hooks observe a send, retrying has to perform new ones. The wrappers
preserve the wrapped backend's execution model — and with it the static
types (``Client``/``APIClient`` treat a ``RetryingSyncBackend`` exactly
like any other sync backend) — and the wrapped backend's hooks run on
*every* attempt, so logs and metrics see the retries.

What counts as retryable is the :py:class:`RetryPolicy`'s call: by
default, transport errors and typical transient statuses (408, 429, 5xx
gateway family), for idempotent methods only. When the attempts are
exhausted, the last response is returned (or the last error raised)
as-is — the policy never invents failures.

The waits apply "full jitter" by default — each one is a uniformly
random fraction of the exponential delay, so a burst of failing clients
does not retry in lockstep — and honor a ``Retry-After`` response header
(both the seconds and the HTTP-date form), capped at the policy's
:py:attr:`~RetryPolicy.max_backoff`.
"""

import contextlib
import datetime
import email.utils
import math
import random
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING
from typing import Any
from typing import Awaitable
from typing import Callable
from typing import TypeVar
from typing import cast

from action0.req import Header
from action0.req import MultipartBody
from action0.req import Request
from action0.req import Response
from action0.req.body import AsyncIterableBody
from action0.req.body import FileBody
from action0.req.body import IterableBody

from ._parse import forget_parse
from ._parse import parse_failure
from .backend import Backend
from .errors import TransportError
from .options import RequestOptions
from .wrapper import AsyncBackendWrapper
from .wrapper import DeferredBackendWrapper
from .wrapper import SyncBackendWrapper

if TYPE_CHECKING:
    # twisted is an optional dependency: only the type checker sees these
    from twisted.internet.defer import Deferred
    from twisted.python.failure import Failure


IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "TRACE", "PUT", "DELETE"})
"""The HTTP methods that are safe to repeat per :rfc:`9110` — the default
method gate of :py:class:`RetryPolicy`."""


def _can_be_sent_again(body: object) -> bool:
    """
    Whether a request body is still there for a second attempt. A body
    in memory, a file given by its path and a spooled body are; a body
    that streams from a generator (or any other single-use iterator), or
    from a file object that cannot be rewound, is used up by the first
    attempt.

    action0-req has no public way to ask a producer, so this looks at
    the two shipped producers that can be single-use. A producer class
    of the application's own is taken to be readable again — it was
    always sent again, and only its author knows.

    :param body: the body of the request
    :return: ``False`` if the body is known to be readable once only
    """
    if isinstance(body, MultipartBody):
        # as often as each of its parts: a form with a file given by its
        # path can be sent again, one with a part streaming from a
        # generator cannot
        return all(_can_be_sent_again(part.content) for _, part in body.parts)
    if isinstance(body, (IterableBody, AsyncIterableBody)):
        # set by the body for a source that is an iterator
        return not getattr(body, "_single_use", False)
    if isinstance(body, FileBody):
        # an open file (as opposed to a path, which is reopened for
        # every read) is rewound for every read — if it can be
        file = getattr(body, "_file", None)
        return file is None or bool(file.seekable())
    return True


def _retry_after_seconds(response: Response) -> "float | None":
    """
    The wait a ``Retry-After`` response header asks for, in seconds.

    Both :rfc:`9110` forms are understood: a non-negative number of
    seconds, and an HTTP-date (which is turned into a delay against the
    current time). A date in the past yields ``0.0``.

    :param response: the response that may carry the header
    :return: the requested wait, or ``None`` if the header is missing or
             unparseable
    """
    value = response.headers.get(Header.RETRY_AFTER)
    if value is None:
        return None
    try:
        seconds = float(value)
    except ValueError:
        try:
            when = email.utils.parsedate_to_datetime(value)
        except ValueError:
            return None
        if when.tzinfo is None:
            # parsedate_to_datetime returns a naive datetime for "-0000"
            when = when.replace(tzinfo=datetime.timezone.utc)
        now = datetime.datetime.now(datetime.timezone.utc)
        seconds = (when - now).total_seconds()
    return max(0.0, seconds)


@dataclass(frozen=True)
class RetryPolicy:
    """
    When and how to retry — immutable, shared freely between backends.

    Example: five attempts, snappier backoff, POST included::

        RetryPolicy(attempts=5, backoff=0.1, methods=None)
    """

    attempts: int = 3
    """The total number of tries, including the first one."""

    backoff: float = 0.5
    """The seconds to wait before the second attempt; subsequent waits
    grow by :py:attr:`multiplier`."""

    multiplier: float = 2.0
    """The exponential backoff factor."""

    max_backoff: float = 30.0
    """The ceiling for a single wait, in seconds."""

    retry_statuses: frozenset[int] = frozenset({408, 429, 500, 502, 503, 504})
    """The response statuses considered transient."""

    retry_errors: tuple[type[BaseException], ...] = (TransportError,)
    """The exception types considered transient. Backends translate their
    library's network failures into
    :py:class:`~action0.client.errors.TransportError`, so the default
    covers connection failures and timeouts of every backend."""

    methods: "frozenset[str] | None" = IDEMPOTENT_METHODS
    """The methods that may be retried at all; ``None`` allows every
    method (only do that for APIs whose non-idempotent endpoints tolerate
    replays)."""

    jitter: bool = True
    """Whether to apply "full jitter": each wait becomes a uniformly
    random duration between zero and the exponential delay, so many
    clients failing together do not retry in lockstep. ``False`` waits
    the exact exponential delays."""

    respect_retry_after: bool = True
    """Whether a ``Retry-After`` response header overrides the computed
    backoff (jitter included) — the server knows best when it is worth
    coming back. Its value is still capped at :py:attr:`max_backoff`."""

    rng: Callable[[], float] = random.random
    """The random source for the jitter, returning floats in ``[0, 1)``
    (injectable for deterministic tests)."""

    retry_parse_errors: tuple[type[BaseException], ...] = ()
    """The exception types that make a response with an acceptable status
    worth retrying when the operation's ``parse`` raises them — a body
    that is cut off, or an HTML error page on a 200. Empty by default:
    parse failures are not retried. ``(PayloadError,)`` covers what
    :py:class:`~action0.client.operation.JsonOperation` raises for an
    empty or malformed body; name your own exception types for failures
    of your ``load``/``load_json``.

    Only requests sent through an
    :py:class:`~action0.client.api.APIClient` are parsed; a raw
    :py:class:`~action0.client.client.Client` has no parse step."""

    def delay_for(self, attempt: int, response: "Response | None" = None) -> float:
        """
        The seconds to wait after the given (1-based) attempt failed.

        A parseable ``Retry-After`` header on the response wins over the
        computed backoff (if :py:attr:`respect_retry_after`); otherwise
        the delay is exponential, jittered per :py:attr:`jitter`. Both
        are capped at :py:attr:`max_backoff`.

        :param attempt: the attempt that just failed
        :param response: the response that triggered the retry, if the
                         attempt produced one
        :return: the wait in seconds
        """
        if response is not None and self.respect_retry_after:
            hinted = _retry_after_seconds(response)
            if hinted is not None:
                return min(self.max_backoff, hinted)
        try:
            growth = self.multiplier ** (attempt - 1)
        except OverflowError:
            # beyond what a float can hold (attempt 1025 with the default
            # multiplier): the cap applies all the more
            growth = math.inf
        # (no backoff stays no backoff: 0 * inf would not be a number)
        delay = min(self.max_backoff, self.backoff * growth) if self.backoff else 0.0
        if self.jitter:
            delay *= self.rng()
        return delay

    def applies_to(self, request: Request) -> bool:
        """
        Whether the request may be retried at all. A request that says
        so itself — :py:attr:`RequestOptions.retry_safe
        <action0.client.options.RequestOptions.retry_safe>` is ``True``
        or ``False`` — is taken at its word; otherwise its method decides
        (see :py:attr:`methods`).

        One thing overrides both: a request whose body can be read only
        once — an ``IterableBody`` or ``AsyncIterableBody`` over a
        generator, a ``FileBody`` over a file object that is not
        seekable — is never retried. The first attempt has used the
        body up, there is nothing left to send. Give such a request a
        body that can be read again (bytes, a list of chunks, a
        ``FileBody`` with a path, a ``SpooledBody``) to have it retried.

        :param request: the request being sent
        :return: whether retrying is allowed for this request
        """
        if not _can_be_sent_again(request.body):
            return False
        declared = RequestOptions.of(request).retry_safe
        if declared is not None:
            return declared
        return self.methods is None or request.method in self.methods

    def should_retry_response(self, request: Request, response: Response, attempt: int) -> bool:
        """
        Whether a received response should be thrown away and retried.

        :param request: the request that was sent
        :param response: the response that arrived
        :param attempt: the (1-based) attempt that produced it
        :return: whether to retry
        """
        return (
            attempt < self.attempts
            and self.applies_to(request)
            and response.status in self.retry_statuses
        )

    def should_retry_error(self, request: Request, error: BaseException, attempt: int) -> bool:
        """
        Whether a failed send should be retried.

        :param request: the request that was sent
        :param error: the (already translated) error it failed with
        :param attempt: the (1-based) attempt that failed
        :return: whether to retry
        """
        return (
            attempt < self.attempts
            and self.applies_to(request)
            and isinstance(error, self.retry_errors)
        )

    def should_retry_parse_error(
        self, request: Request, response: Response, error: BaseException, attempt: int
    ) -> bool:
        """
        Whether a response that arrived with an acceptable status but
        could not be parsed should be thrown away and retried.

        :param request: the request that was sent
        :param response: the response that arrived
        :param error: what the operation's ``parse`` raised for it
        :param attempt: the (1-based) attempt that produced it
        :return: whether to retry
        """
        return (
            attempt < self.attempts
            and self.applies_to(request)
            and isinstance(error, self.retry_parse_errors)
        )


T = TypeVar("T")

_OWNER_KEY = "action0-client.retry"
"""The ``request.meta`` key under which a retrying wrapper marks a request
as being retried by it, for the duration of its ``send``."""


def _claim(request: Request, wrapper: object) -> bool:
    """
    Make a wrapper responsible for retrying a request — unless another
    retrying wrapper further out already is. Stacked retry wrappers
    would otherwise multiply their attempts (3 x 3 sends for two default
    policies); with this the outermost one alone retries, and the others
    pass its attempts through.

    :param request: the request about to be sent
    :param wrapper: the retrying wrapper asking
    :return: whether the wrapper is the one to retry this request
    """
    return request.meta.setdefault(_OWNER_KEY, wrapper) is wrapper


def _release(request: Request, wrapper: object) -> None:
    """
    End a wrapper's responsibility for a request, so the request object
    can be sent again later.

    :param request: the request that was sent
    :param wrapper: the wrapper that claimed it
    """
    if request.meta.get(_OWNER_KEY) is wrapper:
        del request.meta[_OWNER_KEY]


def _retryable_parse_error(
    policy: RetryPolicy, request: Request, response: Response, attempt: int
) -> bool:
    """
    Whether a response that passed the status check fails to parse in a
    way the policy retries. Parsing is only attempted when a retry is
    possible at all — on the last attempt the response goes out as it is
    and the client's own parse step reports the failure.

    :param policy: the retry policy
    :param request: the request that was sent
    :param response: the response that arrived
    :param attempt: the (1-based) attempt that produced it
    :return: whether to throw the response away and send again
    """
    if not policy.retry_parse_errors or attempt >= policy.attempts:
        return False
    if not policy.applies_to(request):
        return False
    error = parse_failure(request, response)
    try:
        if error is None or not policy.should_retry_parse_error(request, response, error, attempt):
            return False
        # The response is thrown away, so the client's final parse step
        # never sees it and never empties the memo. Emptied here, or the
        # memo would hold the rejected response (which points back to
        # the request holding the memo) through the wait and the next
        # attempt: a reference cycle, freed only by the cycle collector,
        # whose runs are expensive under load.
        forget_parse(request)
        return True
    finally:
        # The error was caught further down the stack, so its traceback
        # leads back to this frame. Keeping it in a local variable would
        # close a reference cycle (error -> traceback -> frame -> error)
        # and leave every failed parse to the cycle collector instead of
        # reference counting.
        del error


def _discard(response: Response) -> None:
    """
    Release what a response that is being thrown away still holds (the
    connection of a streamed body, the temporary file of a spooled one)
    instead of leaving it to the garbage collector.

    :param response: the rejected response
    """
    with contextlib.suppress(Exception):
        response.close()


def _discard_deferred(response: Response) -> None:
    """
    :py:func:`_discard` for the Twisted wrappers. A streamed body is an
    asynchronous one there, and such a body refuses a plain ``close()``:
    it can only be closed by awaiting. So that is handed to Twisted —
    for the Twisted backend's own bodies the closing is done before this
    returns (it drops the connection, there is nothing to wait for).

    :param response: the rejected response
    """
    try:
        response.close()
    except Exception:
        from twisted.internet.defer import ensureDeferred

        # an error while closing must not replace the retry
        ensureDeferred(response.aclose()).addErrback(lambda failure: None)


class RetryingSyncBackend(SyncBackendWrapper):
    """
    A retrying wrapper around a synchronous backend — itself a
    ``Backend[Response]``, so it plugs into the clients like the backend
    it wraps.

    Example::

        >>> from action0.client import Client, RetryPolicy
        >>> from action0.client.testing import StubBackend
        >>> from action0.req import Request, Response
        >>>
        >>> flaky = StubBackend(Response(503), Response(503), Response(200, body="finally"))
        >>> policy = RetryPolicy(attempts=3, backoff=0)  # no waiting, for the example
        >>> backend = RetryingSyncBackend(flaky, policy)
        >>> Client(backend).send(Request("https://api.example.com/")).body_str()
        'finally'
        >>> len(flaky.requests)
        3
    """

    def __init__(
        self,
        inner: Backend[Response],
        policy: RetryPolicy = RetryPolicy(),
        *,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        """
        :param inner: the backend that actually sends
        :param policy: when and how to retry
        :param sleep: the wait function for the backoff (injectable for
                      tests)
        """
        super().__init__(inner)
        self._policy = policy
        self._sleep = sleep

    def send(self, request: Request) -> Response:
        """
        Send with retries: transient failures (per the policy) are
        retried after an exponential backoff; the final outcome is
        returned or raised as-is.

        :param request: the request to send
        :return: the response of the last attempt
        :raises BaseException: the error of the last attempt
        """
        if not _claim(request, self):
            # a retrying wrapper further out is in charge of this request
            return self._inner.send(request)
        try:
            return self._send_with_retries(request)
        finally:
            _release(request, self)

    def _send_with_retries(self, request: Request) -> Response:
        """
        The retry loop: one attempt counter for transport errors,
        transient statuses and unparseable responses alike.

        :param request: the request to send
        :return: the response of the last attempt
        """
        policy = self._policy
        attempt = 1
        while True:
            rejected: "Response | None" = None
            try:
                response = self._inner.send(request)
            except Exception as error:
                if not policy.should_retry_error(request, error, attempt):
                    raise
            else:
                if not policy.should_retry_response(
                    request, response, attempt
                ) and not _retryable_parse_error(policy, request, response, attempt):
                    return response
                rejected = response
                _discard(rejected)
            self._sleep(policy.delay_for(attempt, rejected))
            attempt += 1


class RetryingAsyncBackend(AsyncBackendWrapper):
    """
    A retrying wrapper around an async backend — itself a
    ``Backend[Awaitable[Response]]``, so it plugs into the clients like
    the backend it wraps. The backoff waits with :py:func:`asyncio.sleep`
    by default; under trio, pass ``sleep=trio.sleep``.
    """

    def __init__(
        self,
        inner: Backend[Awaitable[Response]],
        policy: RetryPolicy = RetryPolicy(),
        *,
        sleep: "Callable[[float], Awaitable[None]] | None" = None,
    ) -> None:
        """
        :param inner: the backend that actually sends
        :param policy: when and how to retry
        :param sleep: the awaitable wait function for the backoff;
                      ``None`` uses :py:func:`asyncio.sleep` (pass
                      ``trio.sleep`` on trio)
        """
        super().__init__(inner)
        self._policy = policy
        self._sleep = sleep

    async def send(self, request: Request) -> Response:
        """
        Send with retries: transient failures (per the policy) are
        retried after an exponential backoff; the final outcome is
        returned or raised as-is.

        :param request: the request to send
        :return: (an awaitable of) the response of the last attempt
        :raises BaseException: the error of the last attempt, at ``await``
                time
        """
        if not _claim(request, self):
            # a retrying wrapper further out is in charge of this request
            return await self._inner.send(request)
        try:
            return await self._send_with_retries(request)
        finally:
            _release(request, self)

    async def _send_with_retries(self, request: Request) -> Response:
        """
        The retry loop: one attempt counter for transport errors,
        transient statuses and unparseable responses alike.

        :param request: the request to send
        :return: the response of the last attempt
        """
        if self._sleep is None:
            import asyncio

            sleep: Callable[[float], Awaitable[None]] = asyncio.sleep
        else:
            sleep = self._sleep

        policy = self._policy
        attempt = 1
        while True:
            rejected: "Response | None" = None
            try:
                response = await self._inner.send(request)
            except Exception as error:
                if not policy.should_retry_error(request, error, attempt):
                    raise
            else:
                if not policy.should_retry_response(
                    request, response, attempt
                ) and not _retryable_parse_error(policy, request, response, attempt):
                    return response
                rejected = response
                with contextlib.suppress(Exception):
                    await rejected.aclose()
            await sleep(policy.delay_for(attempt, rejected))
            attempt += 1


class RetryingDeferredBackend(DeferredBackendWrapper):
    """
    A retrying wrapper around a Twisted backend — itself a
    ``Backend[Deferred[Response]]``, so it plugs into the clients like
    the backend it wraps. The backoff waits via
    :py:func:`twisted.internet.task.deferLater` on the given reactor (or
    the global one).
    """

    def __init__(
        self,
        inner: "Backend[Deferred[Response]]",
        policy: RetryPolicy = RetryPolicy(),
        *,
        reactor: Any = None,
    ) -> None:
        """
        :param inner: the backend that actually sends
        :param policy: when and how to retry
        :param reactor: the clock for the backoff timer; ``None`` uses the
                        global reactor (imported lazily on the first send,
                        not at construction)
        """
        super().__init__(inner)
        self._policy = policy
        self._reactor = reactor

    def send(self, request: Request) -> "Deferred[Response]":
        """
        Send with retries: transient failures (per the policy) are
        retried after an exponential backoff; the final outcome fires (or
        fails) the returned Deferred as-is.

        :param request: the request to send
        :return: a Deferred firing with the response of the last attempt
        """
        if not _claim(request, self):
            # a retrying wrapper further out is in charge of this request
            return self._inner.send(request)

        if self._reactor is None:
            # deliberately imported here: importing the global reactor at
            # module import time would install it as a side effect
            from twisted.internet import reactor as global_reactor

            self._reactor = global_reactor

        def released(outcome: T) -> T:
            _release(request, self)
            return outcome

        try:
            return self._attempt(request, 1).addBoth(released)
        except BaseException:
            # the wrapped send raised instead of returning a Deferred
            _release(request, self)
            raise

    def _attempt(self, request: Request, attempt: int) -> "Deferred[Response]":
        """
        One attempt and — through its callbacks — all that follow it:
        one attempt counter for transport errors, transient statuses and
        unparseable responses alike.

        This is a method, not a function nested in :py:meth:`send`, on
        purpose: a nested function that calls itself refers to itself
        through its own closure. That is a reference cycle left behind
        by every send, even one that succeeds at once, and only the
        cycle collector frees those — at a CPU cost that adds up under
        load. A method refers to nothing but ``self``.

        :param request: the request to send
        :param attempt: the (1-based) number of this attempt
        :return: a Deferred firing with the response of the last attempt
        """
        from twisted.internet.task import deferLater

        policy = self._policy

        def on_response(response: Response) -> "Response | Deferred[Response]":
            if not policy.should_retry_response(
                request, response, attempt
            ) and not _retryable_parse_error(policy, request, response, attempt):
                return response
            _discard_deferred(response)
            return wait_and_repeat(response)

        def on_failure(failure: "Failure") -> "Failure | Deferred[Response]":
            error = failure.value
            if error is None or not policy.should_retry_error(request, error, attempt):
                return failure
            return wait_and_repeat(None)

        def wait_and_repeat(rejected: "Response | None") -> "Deferred[Response]":
            delay = policy.delay_for(attempt, rejected)
            waited: "Deferred[None]" = deferLater(self._reactor, delay)
            return waited.addCallback(lambda _: self._attempt(request, attempt + 1))

        return cast(
            "Deferred[Response]",
            self._inner.send(request).addCallbacks(on_response, on_failure),
        )
