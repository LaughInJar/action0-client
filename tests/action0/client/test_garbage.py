"""
Tests that sending an operation leaves nothing behind for Python's cycle
collector: everything a send allocates — the request, the response, its
body, the parsed result, an error — must be freed by reference counting
the moment it is dropped.

A reference cycle per request is not a leak, the collector frees it
eventually; but its runs then become a cost of their own. Measured with
100 concurrent requests, one cycle per send had the collector take 18 to
44% of the wall time, in pauses of up to 273 ms.

The stub backends of ``action0.client.testing`` cannot be used here:
they record every call, and a recorded request keeps its cycle reachable
— nothing would ever be found, fixed or not. The backends below record
nothing and answer the way the real ones do, with a response that knows
its request.
"""

import asyncio
import contextlib
import gc
import unittest
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import dataclass
from typing import TYPE_CHECKING
from typing import Any

from twisted.internet.defer import fail
from twisted.internet.defer import succeed
from twisted.internet.task import Clock

from action0.client import APIClient
from action0.client import APIError
from action0.client import AuthAsyncBackend
from action0.client import AuthDeferredBackend
from action0.client import AuthSyncBackend
from action0.client import Backend
from action0.client import BaseAsyncBackend
from action0.client import BaseDeferredBackend
from action0.client import BaseSyncBackend
from action0.client import JsonOperation
from action0.client import JWTSigner
from action0.client import OAuth2ClientCredentials
from action0.client import PayloadError
from action0.client import RetryPolicy
from action0.client import Steps
from action0.client import TokenError
from action0.client import TransportError
from action0.client import follow
from action0.client import query
from action0.client._parse import PARSE_KEY
from action0.client._parse import ParseOnce
from action0.client.backends.futures import ThreadPoolBackend
from action0.client.caching import CachingAsyncBackend
from action0.client.caching import CachingDeferredBackend
from action0.client.caching import CachingSyncBackend
from action0.client.retry import RetryingAsyncBackend
from action0.client.retry import RetryingDeferredBackend
from action0.client.retry import RetryingSyncBackend
from action0.client.testing import deferred_result
from action0.req import Request
from action0.req import Response

if TYPE_CHECKING:
    from twisted.internet.defer import Deferred

BASE_URL = "https://api.example.com/v1"

SENDS = 20
"""How many sends each case makes with the collector switched off."""

Responder = Callable[[Request], Response]


class Ping(JsonOperation[Any]):
    """The example operation used in these tests."""

    path = "/ping"
    q: "str | None" = query(default=None)


def pong(request: Request) -> Response:
    """A good answer."""
    return Response(200, body='{"pong": [1, 2, {"three": "four"}]}', request=request)


def missing(request: Request) -> Response:
    """A status the operation refuses: ``APIError``."""
    return Response(404, body='{"error": "no such thing"}', request=request)


def garbled(request: Request) -> Response:
    """An acceptable status with a body that is not JSON: ``PayloadError``."""
    return Response(200, body="<html>bad gateway</html>", request=request)


def unavailable(request: Request) -> Response:
    """A status the default retry policy retries."""
    return Response(503, request=request)


def reset(request: Request) -> Response:
    """No response at all."""
    raise TransportError("connection reset", request=request)


class Script:
    """The answers of a test backend: one per send, starting over at the end."""

    def __init__(self, answers: "tuple[Responder, ...]") -> None:
        """
        :param answers: the responders to go through
        """
        self._answers = answers
        self._sent = 0

    def __call__(self, request: Request) -> Response:
        """
        :param request: the request being sent
        :return: the response of the responder whose turn it is
        """
        answer = self._answers[self._sent % len(self._answers)]
        self._sent += 1
        return answer(request)


class PlainSyncBackend(BaseSyncBackend):
    """A sync backend that answers from a script and records nothing."""

    def __init__(self, *answers: Responder) -> None:
        """
        :param answers: the responders to go through, one per send
        """
        super().__init__()
        self._script = Script(answers)

    def _send(self, request: Request) -> Response:
        return self._script(request)


class PlainAsyncBackend(BaseAsyncBackend):
    """An async backend that answers from a script and records nothing."""

    def __init__(self, *answers: Responder) -> None:
        """
        :param answers: the responders to go through, one per send
        """
        super().__init__()
        self._script = Script(answers)

    async def _send(self, request: Request) -> Response:
        return self._script(request)


class PlainDeferredBackend(BaseDeferredBackend):
    """
    A Twisted backend that answers from a script and records nothing. An
    error arrives the way the real backend delivers it: through the
    Deferred.
    """

    def __init__(self, *answers: Responder) -> None:
        """
        :param answers: the responders to go through, one per send
        """
        super().__init__()
        self._script = Script(answers)

    def _send(self, request: Request) -> "Deferred[Response]":
        try:
            return succeed(self._script(request))
        except Exception as error:
            # An error the reactor delivers was not raised in the call
            # stack of this send, so no frame of the send is in its
            # traceback. The traceback of the error caught here would
            # have them: taken off, to match the real thing.
            return fail(error.with_traceback(None))


class RaisingDeferredBackend(BaseDeferredBackend):
    """A Twisted backend whose ``_send`` raises instead of returning a Deferred."""

    def _send(self, request: Request) -> "Deferred[Response]":
        raise TransportError("cannot even start", request=request)


class BrokenStore:
    """A cache store that has nothing and fails every write."""

    def get(self, key: str) -> "Response | None":
        return None

    def set(self, key: str, response: Response, ttl: float) -> None:
        raise RuntimeError("the cache server is gone")


class StuckStore:
    """An async cache store whose writes never finish."""

    def __init__(self) -> None:
        self.writing = asyncio.Event()
        """Set as soon as a write has begun."""

    async def get(self, key: str) -> "Response | None":
        return None

    async def set(self, key: str, response: Response, ttl: float) -> None:
        self.writing.set()
        await asyncio.Event().wait()


RETRY = RetryPolicy(attempts=3, backoff=0, retry_parse_errors=(PayloadError,))
"""Retries transport errors, transient statuses and unparseable bodies,
without waiting."""

PLAIN = "no wrapper"
RETRYING = "retry"
CACHING = "cache"
STACKED = "cache over retry"
WRAPPINGS = (PLAIN, RETRYING, CACHING, STACKED)


@dataclass(frozen=True)
class Case:
    """One kind of send that must leave nothing for the collector."""

    name: str
    answers: "tuple[Responder, ...]"
    """What the backend answers, one per attempt, starting over at the end."""
    raises: "type[Exception] | None" = None
    """The error every send ends in, if any."""
    wrappings: "tuple[str, ...]" = WRAPPINGS
    same_request: bool = False
    """Send the very same URL every time — behind a cache, all but the
    first send are hits."""


CASES = (
    Case("200", (pong,)),
    Case("200, the same request again", (pong,), same_request=True),
    Case("404", (missing,), raises=APIError),
    Case("unparseable body", (garbled,), raises=PayloadError),
    Case("transport error", (reset,), raises=TransportError),
    # with three attempts: every send is two requests
    Case("503, then 200", (unavailable, pong), wrappings=(RETRYING, STACKED)),
    Case("unparseable body, then 200", (garbled, pong), wrappings=(RETRYING, STACKED)),
)


def cases() -> "list[tuple[str, Case]]":
    """
    :return: every combination of wrapping and case to run
    """
    return [(wrapping, case) for case in CASES for wrapping in case.wrappings]


def operation(case: Case, number: int) -> Ping:
    """
    :param case: the case being run
    :param number: the number of the send
    :return: the operation to send — a different URL per send, unless the
             case wants the same one
    """
    return Ping() if case.same_request else Ping(q=str(number))


def no_sleep(seconds: float) -> None:
    """The backoff wait of the sync retry wrapper, skipped."""


async def no_async_sleep(seconds: float) -> None:
    """The backoff wait of the async retry wrapper, skipped."""


def sync_backend(wrapping: str, answers: "tuple[Responder, ...]") -> Backend[Response]:
    """
    :param wrapping: one of :py:data:`WRAPPINGS`
    :param answers: the script of the innermost backend
    :return: the sync backend, wrapped as asked
    """
    backend: Backend[Response] = PlainSyncBackend(*answers)
    if wrapping in (RETRYING, STACKED):
        backend = RetryingSyncBackend(backend, RETRY, sleep=no_sleep)
    if wrapping in (CACHING, STACKED):
        backend = CachingSyncBackend(backend)
    return backend


def async_backend(wrapping: str, answers: "tuple[Responder, ...]") -> Backend[Awaitable[Response]]:
    """
    :param wrapping: one of :py:data:`WRAPPINGS`
    :param answers: the script of the innermost backend
    :return: the async backend, wrapped as asked
    """
    backend: Backend[Awaitable[Response]] = PlainAsyncBackend(*answers)
    if wrapping in (RETRYING, STACKED):
        backend = RetryingAsyncBackend(backend, RETRY, sleep=no_async_sleep)
    if wrapping in (CACHING, STACKED):
        backend = CachingAsyncBackend(backend)
    return backend


def deferred_backend(
    wrapping: str, answers: "tuple[Responder, ...]", clock: Clock
) -> "Backend[Deferred[Response]]":
    """
    :param wrapping: one of :py:data:`WRAPPINGS`
    :param answers: the script of the innermost backend
    :param clock: the clock the retry wrapper waits on
    :return: the Twisted backend, wrapped as asked
    """
    backend: "Backend[Deferred[Response]]" = PlainDeferredBackend(*answers)
    if wrapping in (RETRYING, STACKED):
        backend = RetryingDeferredBackend(backend, RETRY, reactor=clock)
    if wrapping in (CACHING, STACKED):
        backend = CachingDeferredBackend(backend)
    return backend


def left_for_the_collector(send: Callable[[int], object]) -> int:
    """
    Call ``send`` :py:data:`SENDS` times with the cycle collector
    switched off and count what it finds afterwards. Reference counting
    keeps working while the collector is off, so everything found was
    kept alive by a reference cycle.

    :param send: makes send number ``n`` and drops everything it got
    :return: the number of unreachable objects the collector found
    """
    send(-1)  # caches and lazy imports are filled before counting starts
    gc.collect()
    was_enabled = gc.isenabled()
    gc.disable()
    try:
        for number in range(SENDS):
            send(number)
        return gc.collect()
    finally:
        if was_enabled:
            gc.enable()


async def left_for_the_collector_async(send: Callable[[int], Awaitable[object]]) -> int:
    """
    :py:func:`left_for_the_collector` for sends that are awaited.

    :param send: makes send number ``n`` and drops everything it got
    :return: the number of unreachable objects the collector found
    """
    await send(-1)
    gc.collect()
    was_enabled = gc.isenabled()
    gc.disable()
    try:
        for number in range(SENDS):
            await send(number)
        return gc.collect()
    finally:
        if was_enabled:
            gc.enable()


class TheCheckItselfTestCase(unittest.TestCase):
    """
    tests that the way of counting used below can fail at all — a check
    that finds nothing whatever happens would prove nothing
    """

    def test_a_reference_cycle_is_found(self) -> None:
        """
        Test that an object referring to itself is counted.
        """

        def cyclic(number: int) -> None:
            loop: list[Any] = []
            loop.append(loop)

        self.assertEqual(left_for_the_collector(cyclic), SENDS)

    def test_a_filled_parse_memo_is_found(self) -> None:
        """
        Test that the cycle this is all about is counted: a request
        whose parse memo remembers a response — which is what a send
        looked like before the final step emptied the memo.
        """

        def remembered(number: int) -> None:
            request = Request(BASE_URL)
            parse = ParseOnce(Ping().parse)
            request.meta[PARSE_KEY] = parse
            parse.failure(pong(request))

        self.assertGreater(left_for_the_collector(remembered), 0)

        def taken(number: int) -> None:
            request = Request(BASE_URL)
            parse = ParseOnce(Ping().parse)
            request.meta[PARSE_KEY] = parse
            response = pong(request)
            parse.failure(response)
            parse(response)

        self.assertEqual(left_for_the_collector(taken), 0)

    def test_the_backends_answer_like_real_ones(self) -> None:
        """
        Test that the responses of the test backends know their request
        — without that there is no cycle to begin with.
        """
        request = Request(BASE_URL)
        self.assertIs(PlainSyncBackend(pong).send(request).request, request)
        self.assertIs(deferred_result(PlainDeferredBackend(pong).send(request)).request, request)


class NoGarbageTestCase(unittest.IsolatedAsyncioTestCase):
    """
    tests that a send leaves nothing for the cycle collector — per
    execution model, bare and through the retrying and caching wrappers,
    for results and for errors
    """

    def test_sync(self) -> None:
        """
        Test the synchronous path.
        """
        for wrapping, case in cases():
            with self.subTest(wrapping=wrapping, case=case.name):
                client = APIClient(sync_backend(wrapping, case.answers), BASE_URL)

                def send(number: int) -> None:
                    if case.raises is None:
                        client.send(operation(case, number))
                    else:
                        with self.assertRaises(case.raises):
                            client.send(operation(case, number))

                self.assertEqual(left_for_the_collector(send), 0)

    async def test_async(self) -> None:
        """
        Test the asyncio path.
        """
        for wrapping, case in cases():
            with self.subTest(wrapping=wrapping, case=case.name):
                client = APIClient(async_backend(wrapping, case.answers), BASE_URL)

                async def send(number: int) -> None:
                    if case.raises is None:
                        await client.send(operation(case, number))
                    else:
                        with self.assertRaises(case.raises):
                            await client.send(operation(case, number))

                self.assertEqual(await left_for_the_collector_async(send), 0)

    def test_deferred(self) -> None:
        """
        Test the Twisted path.
        """
        for wrapping, case in cases():
            with self.subTest(wrapping=wrapping, case=case.name):
                clock = Clock()
                client = APIClient(deferred_backend(wrapping, case.answers, clock), BASE_URL)

                def send(number: int) -> None:
                    sent = client.send(operation(case, number))
                    clock.advance(0)  # lets the retry wrapper's waits pass
                    if case.raises is None:
                        deferred_result(sent)
                    else:
                        with self.assertRaises(case.raises):
                            deferred_result(sent)

                self.assertEqual(left_for_the_collector(send), 0)

    def test_thread_pool(self) -> None:
        """
        Test the thread-pool path: the Future of the send and the Future
        of the parsed result must not keep each other alive.
        """
        for wrapping, case in cases():
            with self.subTest(wrapping=wrapping, case=case.name):
                with ThreadPoolBackend(sync_backend(wrapping, case.answers)) as backend:
                    client = APIClient(backend, BASE_URL)

                    def send(number: int) -> None:
                        sent: Future[Any] = client.send(operation(case, number))
                        if case.raises is None:
                            sent.result(timeout=5)
                        else:
                            with self.assertRaises(case.raises):
                                sent.result(timeout=5)

                    self.assertEqual(left_for_the_collector(send), 0)

    def test_deferred_backend_raising_in_send(self) -> None:
        """
        Test a Twisted backend whose ``_send`` raises instead of
        returning a Deferred: the base class turns that into a failed
        Deferred, without keeping the error in a frame of its traceback.
        """
        client = APIClient(RaisingDeferredBackend(), BASE_URL)

        def send(number: int) -> None:
            with self.assertRaises(TransportError):
                deferred_result(client.send(Ping()))

        self.assertEqual(left_for_the_collector(send), 0)

    async def test_failing_cache_store(self) -> None:
        """
        Test a cache store whose write fails: the response was parsed
        for the cache but is not handed on, so the wrapper has to empty
        the parse memo itself.
        """
        sync_client = APIClient(
            CachingSyncBackend(PlainSyncBackend(pong), store=BrokenStore()), BASE_URL
        )

        def send(number: int) -> None:
            with self.assertRaises(RuntimeError):
                sync_client.send(Ping(q=str(number)))

        self.assertEqual(left_for_the_collector(send), 0)

        async_client = APIClient(
            CachingAsyncBackend(PlainAsyncBackend(pong), store=BrokenStore()), BASE_URL
        )

        async def send_async(number: int) -> None:
            with self.assertRaises(RuntimeError):
                await async_client.send(Ping(q=str(number)))

        self.assertEqual(await left_for_the_collector_async(send_async), 0)

        deferred_client = APIClient(
            CachingDeferredBackend(PlainDeferredBackend(pong), store=BrokenStore()), BASE_URL
        )

        def send_deferred(number: int) -> None:
            with self.assertRaises(RuntimeError):
                deferred_result(deferred_client.send(Ping(q=str(number))))

        self.assertEqual(left_for_the_collector(send_deferred), 0)

    async def test_send_cancelled_while_the_cache_is_written(self) -> None:
        """
        Test a send that is cancelled while an async cache store is
        being written — what a timeout around the send does when the
        cache server hangs.
        """
        store = StuckStore()
        client = APIClient(CachingAsyncBackend(PlainAsyncBackend(pong), store=store), BASE_URL)

        async def send(number: int) -> None:
            store.writing.clear()
            sending = asyncio.ensure_future(client.send(Ping(q=str(number))))
            await store.writing.wait()
            sending.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await sending

        self.assertEqual(await left_for_the_collector_async(send), 0)


TOKEN_URL = "https://auth.example.com/oauth2/token"


class TokenServer:
    """
    A token endpoint and an API in one, for the auth wrappers: issues
    numbered tokens and refuses API requests with a token that is not
    the newest one once :py:attr:`rotating` is set — so that every send
    is rejected once and sent again.
    """

    def __init__(self) -> None:
        self.issued = 0
        self.rotating = False
        self.down = False

    def __call__(self, request: Request) -> Response:
        """
        :param request: a token request or an API request
        :return: the answer
        """
        if request.url.as_str() == TOKEN_URL:
            if self.down:
                return Response(503, body="try later", request=request)
            self.issued += 1
            return Response(
                200,
                body=f'{{"access_token": "token-{self.issued}", "expires_in": 3600}}',
                request=request,
            )
        if self.rotating and request.headers.get("Authorization") != f"Bearer token-{self.issued}":
            return Response(401, request=request)
        if self.rotating:
            # the token just used is the old one for the next request
            self.issued += 1
        return pong(request)


def token_auth() -> OAuth2ClientCredentials:
    """
    :return: the token auth used by the auth cases
    """
    return OAuth2ClientCredentials(TOKEN_URL, "my-id", "my-secret")


class AuthNoGarbageTestCase(unittest.IsolatedAsyncioTestCase):
    """
    tests that the auth wrappers leave nothing for the cycle collector
    either: with a token in hand, with a token that is rejected and
    replaced on every send, with a token endpoint that fails, and with
    a signer — bare and inside a retrying wrapper
    """

    def test_sync(self) -> None:
        """
        Test the synchronous auth wrapper.
        """
        for name, client, raises in self.sync_clients():
            with self.subTest(case=name):

                def send(number: int) -> None:
                    if raises is None:
                        client.send(Ping(q=str(number)))
                    else:
                        with self.assertRaises(raises):
                            client.send(Ping(q=str(number)))

                self.assertEqual(left_for_the_collector(send), 0)

    def sync_clients(self) -> "list[tuple[str, APIClient[Any], type[Exception] | None]]":
        """
        :return: the cases of the sync test: a name, the client, and the
                 error every send ends in
        """
        rotating = TokenServer()
        rotating.rotating = True
        down = TokenServer()
        down.down = True
        return [
            (
                "token in hand",
                APIClient(
                    AuthSyncBackend(PlainSyncBackend(TokenServer()), token_auth()), BASE_URL
                ),
                None,
            ),
            (
                "token rejected and replaced on every send",
                APIClient(AuthSyncBackend(PlainSyncBackend(rotating), token_auth()), BASE_URL),
                None,
            ),
            (
                "token endpoint down",
                APIClient(AuthSyncBackend(PlainSyncBackend(down), token_auth()), BASE_URL),
                TokenError,
            ),
            (
                "signer",
                APIClient(AuthSyncBackend(PlainSyncBackend(pong), JWTSigner("key")), BASE_URL),
                None,
            ),
            (
                "inside a retrying wrapper, 503 then 200",
                APIClient(
                    RetryingSyncBackend(
                        AuthSyncBackend(PlainSyncBackend(unavailable, pong), JWTSigner("key")),
                        RETRY,
                        sleep=no_sleep,
                    ),
                    BASE_URL,
                ),
                None,
            ),
        ]

    async def test_async(self) -> None:
        """
        Test the asyncio auth wrapper.
        """
        rotating = TokenServer()
        rotating.rotating = True
        down = TokenServer()
        down.down = True
        clients: "list[tuple[str, APIClient[Any], type[Exception] | None]]" = [
            (
                "token in hand",
                APIClient(
                    AuthAsyncBackend(PlainAsyncBackend(TokenServer()), token_auth()), BASE_URL
                ),
                None,
            ),
            (
                "token rejected and replaced on every send",
                APIClient(AuthAsyncBackend(PlainAsyncBackend(rotating), token_auth()), BASE_URL),
                None,
            ),
            (
                "token endpoint down",
                APIClient(AuthAsyncBackend(PlainAsyncBackend(down), token_auth()), BASE_URL),
                TokenError,
            ),
            (
                "signer",
                APIClient(AuthAsyncBackend(PlainAsyncBackend(pong), JWTSigner("key")), BASE_URL),
                None,
            ),
            (
                "inside a retrying wrapper, 503 then 200",
                APIClient(
                    RetryingAsyncBackend(
                        AuthAsyncBackend(PlainAsyncBackend(unavailable, pong), JWTSigner("key")),
                        RETRY,
                        sleep=no_async_sleep,
                    ),
                    BASE_URL,
                ),
                None,
            ),
        ]
        for name, client, raises in clients:
            with self.subTest(case=name):

                async def send(number: int) -> None:
                    if raises is None:
                        await client.send(Ping(q=str(number)))
                    else:
                        with self.assertRaises(raises):
                            await client.send(Ping(q=str(number)))

                self.assertEqual(await left_for_the_collector_async(send), 0)

    def test_deferred(self) -> None:
        """
        Test the Twisted auth wrapper.
        """
        rotating = TokenServer()
        rotating.rotating = True
        down = TokenServer()
        down.down = True
        clock = Clock()
        clients: "list[tuple[str, APIClient[Any], type[Exception] | None]]" = [
            (
                "token in hand",
                APIClient(
                    AuthDeferredBackend(PlainDeferredBackend(TokenServer()), token_auth()),
                    BASE_URL,
                ),
                None,
            ),
            (
                "token rejected and replaced on every send",
                APIClient(
                    AuthDeferredBackend(PlainDeferredBackend(rotating), token_auth()), BASE_URL
                ),
                None,
            ),
            (
                "token endpoint down",
                APIClient(AuthDeferredBackend(PlainDeferredBackend(down), token_auth()), BASE_URL),
                TokenError,
            ),
            (
                "signer",
                APIClient(
                    AuthDeferredBackend(PlainDeferredBackend(pong), JWTSigner("key")), BASE_URL
                ),
                None,
            ),
            (
                "inside a retrying wrapper, 503 then 200",
                APIClient(
                    RetryingDeferredBackend(
                        AuthDeferredBackend(
                            PlainDeferredBackend(unavailable, pong), JWTSigner("key")
                        ),
                        RETRY,
                        reactor=clock,
                    ),
                    BASE_URL,
                ),
                None,
            ),
        ]
        for name, client, raises in clients:
            with self.subTest(case=name):

                def send(number: int) -> None:
                    sent = client.send(Ping(q=str(number)))
                    clock.advance(0)  # lets the retry wrapper's waits pass
                    if raises is None:
                        deferred_result(sent)
                    else:
                        with self.assertRaises(raises):
                            deferred_result(sent)

                self.assertEqual(left_for_the_collector(send), 0)


async def two_pings(api: Steps) -> int:
    """Portable code: two requests, the second to a URL built from the first's."""
    first = Ping(q="1")
    await api.send(first)
    await api.send(follow(first, "?q=2"))
    return 2


async def each_ping(api: Steps) -> AsyncIterator[int]:
    """Portable code that yields after each of two requests."""
    for number in (1, 2):
        await api.send(Ping(q=str(number)))
        yield number


class PortableCodeNoGarbageTestCase(unittest.IsolatedAsyncioTestCase):
    """
    tests that running portable code (``APIClient.run`` and
    ``APIClient.iterate``) leaves nothing for the cycle collector: a
    coroutine driven to its end by hand is as clean as one an event loop
    runs — for results and for errors
    """

    def test_sync(self) -> None:
        """
        Test a sync backend, where the code is run on the spot: run,
        iterate (to the end and given up early), and a run that ends in
        the error of a step.
        """
        client = APIClient(PlainSyncBackend(pong), BASE_URL)
        self.assertEqual(left_for_the_collector(lambda number: client.run(two_pings)), 0)
        self.assertEqual(left_for_the_collector(lambda number: list(client.iterate(each_ping))), 0)
        self.assertEqual(left_for_the_collector(lambda number: next(client.iterate(each_ping))), 0)

        failing = APIClient(PlainSyncBackend(missing), BASE_URL)

        def fails(number: int) -> None:
            with self.assertRaises(APIError):
                failing.run(two_pings)

        self.assertEqual(left_for_the_collector(fails), 0)

    async def test_async(self) -> None:
        """
        Test an async backend, where the code is an ordinary coroutine.
        """
        client = APIClient(PlainAsyncBackend(pong), BASE_URL)

        async def run(number: int) -> None:
            await client.run(two_pings)

        async def iterate(number: int) -> None:
            async for _ in client.iterate(each_ping):
                pass

        self.assertEqual(await left_for_the_collector_async(run), 0)
        self.assertEqual(await left_for_the_collector_async(iterate), 0)

    def test_deferred(self) -> None:
        """
        Test a Twisted backend, where the code is wrapped in a Deferred.
        """
        client = APIClient(PlainDeferredBackend(pong), BASE_URL)
        self.assertEqual(
            left_for_the_collector(lambda number: deferred_result(client.run(two_pings))), 0
        )

    def test_thread_pool(self) -> None:
        """
        Test the thread-pool backend, where the code runs in a pool
        thread.
        """
        with ThreadPoolBackend(PlainSyncBackend(pong)) as backend:
            client = APIClient(backend, BASE_URL)
            self.assertEqual(
                left_for_the_collector(lambda number: client.run(two_pings).result(timeout=5)), 0
            )
