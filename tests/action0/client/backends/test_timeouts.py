"""
One timeout suite for all backends with a real HTTP library: the three
parts of a :py:class:`~action0.client.options.Timeout` have to mean the
same whichever library does the work.

The requests go to a local server that can be slow in three ways — late
with its headers, silent in the middle of the body, or delivering the
body in a trickle that is never silent for long. The timings leave wide
margins: a wait that must succeed is several times shorter than its
limit, a wait that must fail several times longer.
"""

import asyncio
import io
import math
import threading
import time
import unittest
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler
from http.server import ThreadingHTTPServer
from typing import Any
from typing import ClassVar
from unittest import mock

import aiohttp
import httpx
import httpx2
import requests
import urllib3

from action0.client import APIClient
from action0.client import BodyMode
from action0.client import Operation
from action0.client import RequestOptions
from action0.client import Timeout
from action0.client import TimeoutError
from action0.client import TransportError
from action0.client.backends._timeouts import NOT_DECIDED
from action0.client.backends._timeouts import UNSET
from action0.client.backends._timeouts import Deadline
from action0.client.backends._timeouts import backend_timeout
from action0.client.backends._timeouts import seconds
from action0.client.backends._timeouts import timeout_for
from action0.client.backends.aiohttp import AiohttpBackend
from action0.client.backends.httpx import AsyncHttpxBackend
from action0.client.backends.httpx import HttpxBackend
from action0.client.backends.httpx2 import AsyncHttpx2Backend
from action0.client.backends.httpx2 import Httpx2Backend
from action0.client.backends.requests import RequestsBackend
from action0.client.backends.urllib import UrllibBackend
from action0.client.backends.urllib3 import Urllib3Backend
from action0.req import Request
from action0.req import Response

BODY = b"abcdefghij"
"""What every path of the server answers with, sooner or later."""

SILENCE = 0.45
"""How long the server says nothing on ``/late-headers`` and ``/stall``."""

GAP = 0.03
"""The pause between two bytes on ``/trickle`` (the ten bytes of the
body take 0.27 s) and on ``/long-trickle`` (which goes on for 1.5 s)."""

READ = 0.15
"""A read timeout between the two: a third of the silence, five gaps."""

TOTAL = 0.2
"""A total timeout the trickle does not fit into."""

LONG = BODY * 5
"""The body of ``/long-trickle``."""


class SlowHandler(BaseHTTPRequestHandler):
    """
    Answers every GET with :py:data:`BODY`: ``/late-headers`` after a
    silence, ``/stall`` with a silence in the middle of the body,
    ``/trickle`` byte by byte, ``/long-trickle`` likewise but five times
    as much, ``/truncated`` with less than it announces, everything else
    at once.
    """

    protocol_version = "HTTP/1.1"

    def do_GET(self) -> None:
        """Answer in the way the path asks for."""
        body = LONG if self.path == "/long-trickle" else BODY
        try:
            if self.path == "/late-headers":
                time.sleep(SILENCE)
            self.send_response(200)
            announced = len(body) * 2 if self.path == "/truncated" else len(body)
            self.send_header("Content-Length", str(announced))
            self.end_headers()
            if self.path == "/stall":
                self.wfile.write(body[:4])
                self.wfile.flush()
                time.sleep(SILENCE)
                self.wfile.write(body[4:])
            elif self.path in ("/trickle", "/long-trickle"):
                for index in range(len(body)):
                    if index:
                        time.sleep(GAP)
                    self.wfile.write(body[index : index + 1])
                    self.wfile.flush()
            else:
                self.wfile.write(body)
            if self.path == "/truncated":
                self.close_connection = True
        except OSError:
            pass  # the client gave up waiting: what these tests are about

    def log_message(self, format: str, *args: Any) -> None:
        """Keep the test output quiet."""


class QuietServer(ThreadingHTTPServer):
    """A server that does not print when a client drops a connection."""

    daemon_threads = True

    def handle_error(self, request: Any, client_address: Any) -> None:
        """Clients abandoning a slow answer are part of these tests."""


class ServerTestCase(unittest.TestCase):
    """
    The shared fixture: the local server. Not collected itself — the
    concrete classes at the end of the module are.
    """

    __test__ = False

    server: ClassVar[QuietServer]
    thread: ClassVar[threading.Thread]
    base_url: ClassVar[str]

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = QuietServer(("127.0.0.1", 0), SlowHandler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base_url = f"http://127.0.0.1:{cls.server.server_address[1]}"

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=5)

    def request(
        self, path: str, mode: "BodyMode | None" = None, timeout: "Timeout | None" = None
    ) -> Request:
        """
        A GET request to the local server.

        :param path: the path to request
        :param mode: the body mode to ask for (``None``: preloaded)
        :param timeout: the request's own timeout, if any
        :return: the request
        """
        request = Request(f"{self.base_url}{path}")
        if mode is not None or timeout is not None:
            RequestOptions(body=mode, timeout=timeout).apply(request)
        return request


class SyncTimeouts(ServerTestCase):
    """
    The timeout suite for synchronous backends; ``open_backend`` is the
    one thing a concrete class provides.
    """

    def open_backend(self, **kwargs: Any) -> Callable[[Request], Response]:
        """
        :param kwargs: the backend's constructor arguments
        :return: the ``send`` of a backend that is closed after the test
        """
        raise NotImplementedError

    @staticmethod
    def together(*calls: Callable[[], Any]) -> list[Any]:
        """
        Make blocking calls at the same time — every one of them waits
        for a slow server, and one after the other that adds up.

        :param calls: the calls to make
        :return: what each returned, or the exception it raised
        """
        with ThreadPoolExecutor(max_workers=len(calls)) as pool:
            futures = [pool.submit(call) for call in calls]
            return [future.exception() or future.result() for future in futures]

    def test_read_ends_a_silence_before_the_headers(self) -> None:
        """
        Test a server that takes too long to start answering: the read
        timeout ends the wait — at the timeout, not at the end of the
        silence.
        """
        send = self.open_backend(timeout=Timeout(read=READ))
        started = time.monotonic()
        with self.assertRaises(TimeoutError) as raised:
            send(self.request("/late-headers"))
        self.assertLess(time.monotonic() - started, SILENCE)
        self.assertIsNotNone(raised.exception.request)

    def test_read_ends_a_silence_in_the_body(self) -> None:
        """
        Test a server that falls silent in the middle of the body, in
        every body mode: preloaded and spooled bodies fail in ``send``,
        a streamed one while it is read.
        """
        send = self.open_backend(timeout=Timeout(read=READ))

        def streamed() -> bytes:
            response = send(self.request("/stall", BodyMode.STREAM))
            try:
                return response.body_bytes() or b""
            finally:
                response.close()

        outcomes = self.together(
            lambda: send(self.request("/stall", BodyMode.PRELOAD)),
            lambda: send(self.request("/stall", BodyMode.SPOOL)),
            streamed,
        )
        self.assertEqual([type(outcome) for outcome in outcomes], [TimeoutError] * 3)

    def test_read_lets_a_slow_but_steady_body_through(self) -> None:
        """
        Test that the read timeout is about silence, not duration: a
        body that takes longer than the timeout in total, but never
        pauses for that long, arrives.
        """
        send = self.open_backend(timeout=Timeout(read=READ))

        def read(mode: BodyMode) -> "bytes | None":
            response = send(self.request("/trickle", mode))
            try:
                return response.body_bytes()
            finally:
                response.close()

        outcomes = self.together(
            lambda: read(BodyMode.PRELOAD),
            lambda: read(BodyMode.SPOOL),
            lambda: read(BodyMode.STREAM),
        )
        self.assertEqual(outcomes, [BODY] * 3)

    def test_total_ends_a_response_that_takes_too_long(self) -> None:
        """
        Test the total on a body that never pauses for long but takes
        much longer than allowed: preloaded and spooled, ``send`` fails
        — long before the body would have been complete.
        """
        send = self.open_backend(timeout=Timeout(total=TOTAL))
        started = time.monotonic()
        outcomes = self.together(
            lambda: send(self.request("/long-trickle", BodyMode.PRELOAD)),
            lambda: send(self.request("/long-trickle", BodyMode.SPOOL)),
            lambda: send(self.request("/late-headers")),
            lambda: send(self.request("/fast")).body_bytes(),
        )
        elapsed = time.monotonic() - started
        self.assertEqual(
            [type(outcome) for outcome in outcomes], [TimeoutError] * 3 + [bytes], outcomes
        )
        self.assertIn("total timeout", str(outcomes[0]))
        self.assertIsNotNone(outcomes[0].request)
        # the trickle goes on for 1.5 s: it was the timeout that ended it
        self.assertLess(elapsed, len(LONG) * GAP / 2)

    def test_total_ends_when_send_returns_for_a_streamed_body(self) -> None:
        """
        Test that reading a streamed body is not limited by the total:
        ``send`` returns with the headers, and the body may take longer
        than the total to read.
        """
        send = self.open_backend(timeout=Timeout(total=TOTAL))
        started = time.monotonic()
        response = send(self.request("/trickle", BodyMode.STREAM))
        self.assertEqual(response.body_bytes(), BODY)
        self.assertGreater(time.monotonic() - started, TOTAL)
        response.close()

    def test_total_does_not_hide_a_broken_body(self) -> None:
        """
        Test that the way a body is read under a total (in the pieces it
        arrives in) still notices a connection that ends too early.
        """
        send = self.open_backend(timeout=Timeout(total=5))
        for mode in (BodyMode.PRELOAD, BodyMode.SPOOL):
            with self.subTest(mode=mode):
                with self.assertRaises(TransportError) as raised:
                    send(self.request("/truncated", mode))
                self.assertNotIsInstance(raised.exception, TimeoutError)

    def test_a_number_limits_connect_and_read(self) -> None:
        """
        Test the meaning of a plain number: the longest silence, not the
        duration of the request.
        """
        send = self.open_backend(timeout=READ)
        outcomes = self.together(
            lambda: send(self.request("/trickle")).body_bytes(),
            lambda: send(self.request("/late-headers")),
        )
        self.assertEqual(outcomes[0], BODY)
        self.assertIsInstance(outcomes[1], TimeoutError)

    def test_a_request_overrides_the_backend_part_by_part(self) -> None:
        """
        Test the request's own timeout: it replaces the parts it sets —
        in both directions, longer and shorter than the backend's — and
        leaves the others.
        """
        hasty = self.open_backend(timeout=Timeout(read=READ))
        patient = self.open_backend(timeout=Timeout(read=SILENCE * 4))
        outcomes = self.together(
            # longer than the backend's
            lambda: hasty(
                self.request("/late-headers", timeout=Timeout(read=SILENCE * 4))
            ).body_bytes(),
            # shorter than the backend's
            lambda: patient(self.request("/late-headers", timeout=Timeout(read=READ))),
            # a total for the request, the backend's read still in force
            lambda: patient(self.request("/long-trickle", timeout=Timeout(total=TOTAL))),
            lambda: patient(self.request("/trickle")).body_bytes(),
        )
        self.assertEqual(outcomes[0], BODY)
        self.assertIsInstance(outcomes[1], TimeoutError)
        self.assertIsInstance(outcomes[2], TimeoutError)
        self.assertEqual(outcomes[3], BODY)


class AsyncTimeouts(ServerTestCase, unittest.IsolatedAsyncioTestCase):
    """
    The timeout suite for async backends; ``open_backend`` is the one
    thing a concrete class provides.
    """

    def open_backend(self, **kwargs: Any) -> Callable[[Request], Awaitable[Response]]:
        """
        :param kwargs: the backend's constructor arguments
        :return: the ``send`` of a backend that is closed after the test
        """
        raise NotImplementedError

    @staticmethod
    async def together(*calls: Awaitable[Any]) -> list[Any]:
        """
        Await calls at the same time.

        :param calls: the awaitables
        :return: what each returned, or the exception it raised
        """
        return list(await asyncio.gather(*calls, return_exceptions=True))

    async def test_read_ends_a_silence_before_the_headers(self) -> None:
        """
        Test a server that takes too long to start answering.
        """
        send = self.open_backend(timeout=Timeout(read=READ))
        started = time.monotonic()
        with self.assertRaises(TimeoutError) as raised:
            await send(self.request("/late-headers"))
        self.assertLess(time.monotonic() - started, SILENCE)
        self.assertIsNotNone(raised.exception.request)

    async def test_read_ends_a_silence_in_the_body(self) -> None:
        """
        Test a server that falls silent in the middle of the body, in
        every body mode.
        """
        send = self.open_backend(timeout=Timeout(read=READ))

        async def streamed() -> bytes:
            response = await send(self.request("/stall", BodyMode.STREAM))
            try:
                return await response.abody_bytes() or b""
            finally:
                await response.aclose()

        outcomes = await self.together(
            send(self.request("/stall", BodyMode.PRELOAD)),
            send(self.request("/stall", BodyMode.SPOOL)),
            streamed(),
        )
        self.assertEqual([type(outcome) for outcome in outcomes], [TimeoutError] * 3)

    async def test_read_lets_a_slow_but_steady_body_through(self) -> None:
        """
        Test that the read timeout is about silence, not duration.
        """
        send = self.open_backend(timeout=Timeout(read=READ))

        async def read(mode: BodyMode) -> "bytes | None":
            response = await send(self.request("/trickle", mode))
            try:
                return await response.abody_bytes()
            finally:
                await response.aclose()

        outcomes = await self.together(
            read(BodyMode.PRELOAD), read(BodyMode.SPOOL), read(BodyMode.STREAM)
        )
        self.assertEqual(outcomes, [BODY] * 3)

    async def test_total_ends_a_response_that_takes_too_long(self) -> None:
        """
        Test the total on a body that takes much longer than allowed:
        an event loop keeps it exactly.
        """
        send = self.open_backend(timeout=Timeout(total=TOTAL))

        async def fast() -> "bytes | None":
            return await (await send(self.request("/fast"))).abody_bytes()

        started = time.monotonic()
        outcomes = await self.together(
            send(self.request("/long-trickle", BodyMode.PRELOAD)),
            send(self.request("/long-trickle", BodyMode.SPOOL)),
            send(self.request("/late-headers")),
            fast(),
        )
        elapsed = time.monotonic() - started
        self.assertEqual(
            [type(outcome) for outcome in outcomes], [TimeoutError] * 3 + [bytes], outcomes
        )
        self.assertIsNotNone(outcomes[0].request)
        # the trickle goes on for 1.5 s: it was the timeout that ended it
        self.assertLess(elapsed, len(LONG) * GAP / 2)

    async def test_total_ends_when_send_returns_for_a_streamed_body(self) -> None:
        """
        Test that reading a streamed body is not limited by the total —
        and that the total does limit the wait for its headers.
        """
        send = self.open_backend(timeout=Timeout(total=TOTAL))

        async def read() -> "bytes | None":
            response = await send(self.request("/trickle", BodyMode.STREAM))
            try:
                return await response.abody_bytes()
            finally:
                await response.aclose()

        started = time.monotonic()
        body, late = await self.together(
            read(), send(self.request("/late-headers", BodyMode.STREAM))
        )
        self.assertEqual(body, BODY)
        self.assertGreater(time.monotonic() - started, TOTAL)
        self.assertIsInstance(late, TimeoutError)
        self.assertIn("total timeout", str(late))

    async def test_a_number_limits_connect_and_read(self) -> None:
        """
        Test the meaning of a plain number: the longest silence, not the
        duration of the request.
        """
        send = self.open_backend(timeout=READ)

        async def trickle() -> "bytes | None":
            return await (await send(self.request("/trickle"))).abody_bytes()

        body, late = await self.together(trickle(), send(self.request("/late-headers")))
        self.assertEqual(body, BODY)
        self.assertIsInstance(late, TimeoutError)

    async def test_a_request_overrides_the_backend_part_by_part(self) -> None:
        """
        Test the request's own timeout, longer and shorter than the
        backend's, and a total on top of the backend's read — all at
        once on the same backend: each request is held to its own.
        """
        hasty = self.open_backend(timeout=Timeout(read=READ))
        patient = self.open_backend(timeout=Timeout(read=SILENCE * 4))

        async def body_of(sending: Awaitable[Response]) -> "bytes | None":
            return await (await sending).abody_bytes()

        outcomes = await self.together(
            body_of(hasty(self.request("/late-headers", timeout=Timeout(read=SILENCE * 4)))),
            patient(self.request("/late-headers", timeout=Timeout(read=READ))),
            patient(self.request("/long-trickle", timeout=Timeout(total=TOTAL))),
            body_of(patient(self.request("/trickle"))),
            body_of(patient(self.request("/late-headers"))),
        )
        self.assertEqual(outcomes[0], BODY)
        self.assertIsInstance(outcomes[1], TimeoutError)
        self.assertIsInstance(outcomes[2], TimeoutError)
        self.assertEqual(outcomes[3], BODY)
        self.assertEqual(outcomes[4], BODY)


class RequestsTimeoutsTestCase(SyncTimeouts):
    """timeouts on :py:class:`~action0.client.backends.requests.RequestsBackend`"""

    __test__ = True

    def open_backend(self, **kwargs: Any) -> Callable[[Request], Response]:
        backend = RequestsBackend(**kwargs)
        self.addCleanup(backend.close)
        return backend.send

    def test_an_operation_sets_the_timeout_of_its_requests(self) -> None:
        """
        Test the declarative way — an operation class with a timeout in
        its request options, sent through a client. (Once, here: the
        option reaches every backend the same way.)
        """

        class Patient(Operation[bytes]):
            path = "/late-headers"
            request_options = RequestOptions(timeout=Timeout(read=SILENCE * 4))

            def load(self, response: Response) -> bytes:
                return response.body_bytes() or b""

        class Hasty(Patient):
            request_options = RequestOptions(timeout=Timeout(read=READ))

        backend = RequestsBackend(timeout=Timeout(read=READ))
        self.addCleanup(backend.close)
        client = APIClient(backend, self.base_url)
        outcomes = self.together(lambda: client.send(Patient()), lambda: client.send(Hasty()))
        self.assertEqual(outcomes[0], BODY)
        self.assertIsInstance(outcomes[1], TimeoutError)

    def test_a_tuple_is_still_connect_and_read(self) -> None:
        """
        Test the form requests itself knows: ``(connect, read)``.
        """
        send = self.open_backend(timeout=(5, READ))
        self.assertEqual(send(self.request("/trickle")).body_bytes(), BODY)
        with self.assertRaises(TimeoutError):
            send(self.request("/late-headers"))


class Urllib3TimeoutsTestCase(SyncTimeouts):
    """timeouts on :py:class:`~action0.client.backends.urllib3.Urllib3Backend`"""

    __test__ = True

    def open_backend(self, **kwargs: Any) -> Callable[[Request], Response]:
        backend = Urllib3Backend(retries=False, **kwargs)
        self.addCleanup(backend.close)
        return backend.send


class UrllibTimeoutsTestCase(SyncTimeouts):
    """timeouts on :py:class:`~action0.client.backends.urllib.UrllibBackend`"""

    __test__ = True

    def open_backend(self, **kwargs: Any) -> Callable[[Request], Response]:
        backend = UrllibBackend(**kwargs)
        self.addCleanup(backend.close)
        return backend.send

    def test_connect_and_read_are_timed_separately(self) -> None:
        """
        Test what urllib does not do by itself: a short connect timeout
        does not limit the wait for the response, which follows the
        read timeout — also behind a redirect-following opener.
        """
        send = self.open_backend(timeout=Timeout(connect=READ, read=SILENCE * 4))
        self.assertEqual(send(self.request("/late-headers")).body_bytes(), BODY)

        send = self.open_backend(timeout=Timeout(connect=SILENCE * 4, read=READ))
        with self.assertRaises(TimeoutError):
            send(self.request("/late-headers"))

    def test_an_opener_that_was_passed_in_gets_the_longer_of_the_two(self) -> None:
        """
        Test an opener of the caller's, which times connecting and
        reading with one timer: the longer of the two parts, so that
        neither is cut short.
        """
        import urllib.request

        send = self.open_backend(
            opener=urllib.request.build_opener(),
            timeout=Timeout(connect=READ, read=SILENCE * 4),
        )
        self.assertEqual(send(self.request("/late-headers")).body_bytes(), BODY)

        send = self.open_backend(
            opener=urllib.request.build_opener(), timeout=Timeout(connect=READ, read=READ)
        )
        with self.assertRaises(TimeoutError):
            send(self.request("/late-headers"))


class HttpxTimeoutsTestCase(SyncTimeouts):
    """timeouts on :py:class:`~action0.client.backends.httpx.HttpxBackend`"""

    __test__ = True

    def open_backend(self, **kwargs: Any) -> Callable[[Request], Response]:
        backend = HttpxBackend(**kwargs)
        self.addCleanup(backend.close)
        return backend.send

    def test_a_client_that_was_passed_in_keeps_its_own_timeouts(self) -> None:
        """
        Test a caller's client: without a timeout for the backend, the
        client's settings apply — and a request's own timeout replaces
        just its parts.
        """
        client = httpx.Client(timeout=httpx.Timeout(5.0, read=READ))
        self.addCleanup(client.close)
        send = self.open_backend(client=client)
        with self.assertRaises(TimeoutError):
            send(self.request("/late-headers"))
        patient = self.request("/late-headers", timeout=Timeout(read=SILENCE * 4))
        self.assertEqual(send(patient).body_bytes(), BODY)

        # given both, the backend's timeout is laid over the client's
        send = self.open_backend(client=client, timeout=Timeout(read=SILENCE * 4))
        self.assertEqual(send(self.request("/late-headers")).body_bytes(), BODY)


class Httpx2TimeoutsTestCase(SyncTimeouts):
    """timeouts on :py:class:`~action0.client.backends.httpx2.Httpx2Backend`"""

    __test__ = True

    def open_backend(self, **kwargs: Any) -> Callable[[Request], Response]:
        backend = Httpx2Backend(**kwargs)
        self.addCleanup(backend.close)
        return backend.send


class AsyncHttpxTimeoutsTestCase(AsyncTimeouts):
    """timeouts on :py:class:`~action0.client.backends.httpx.AsyncHttpxBackend`"""

    __test__ = True

    def open_backend(self, **kwargs: Any) -> Callable[[Request], Awaitable[Response]]:
        backend = AsyncHttpxBackend(**kwargs)
        self.addAsyncCleanup(backend.aclose)
        return backend.send

    async def test_clients_from_a_factory_keep_their_own_timeouts(self) -> None:
        """
        Test clients the caller's factory makes: their settings apply
        unless the backend or the request says otherwise.
        """

        def factory() -> httpx.AsyncClient:
            return httpx.AsyncClient(timeout=httpx.Timeout(5.0, read=READ))

        send = self.open_backend(client_factory=factory)
        with self.assertRaises(TimeoutError):
            await send(self.request("/late-headers"))
        patient = self.request("/late-headers", timeout=Timeout(read=SILENCE * 4))
        self.assertEqual(await (await send(patient)).abody_bytes(), BODY)


class AsyncHttpx2TimeoutsTestCase(AsyncTimeouts):
    """timeouts on :py:class:`~action0.client.backends.httpx2.AsyncHttpx2Backend`"""

    __test__ = True

    def open_backend(self, **kwargs: Any) -> Callable[[Request], Awaitable[Response]]:
        backend = AsyncHttpx2Backend(**kwargs)
        self.addAsyncCleanup(backend.aclose)
        return backend.send

    async def test_a_client_of_the_library_is_accepted(self) -> None:
        """
        Test the suite's assumption for this library too: a factory's
        client with its own read timeout.
        """

        def factory() -> httpx2.AsyncClient:
            return httpx2.AsyncClient(timeout=httpx2.Timeout(5.0, read=READ))

        send = self.open_backend(client_factory=factory)
        with self.assertRaises(TimeoutError):
            await send(self.request("/late-headers"))


class AiohttpTimeoutsTestCase(AsyncTimeouts):
    """timeouts on :py:class:`~action0.client.backends.aiohttp.AiohttpBackend`"""

    __test__ = True

    def open_backend(self, **kwargs: Any) -> Callable[[Request], Awaitable[Response]]:
        backend = AiohttpBackend(**kwargs)
        self.addAsyncCleanup(backend.aclose)
        return backend.send

    async def test_sessions_from_a_factory_keep_their_own_timeouts(self) -> None:
        """
        Test sessions the caller's factory makes: their settings apply
        — here a total of aiohttp's own — unless the request says
        otherwise, and then only for the part it sets.
        """

        def factory() -> aiohttp.ClientSession:
            return aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=TOTAL))

        send = self.open_backend(session_factory=factory)
        with self.assertRaises(TimeoutError):
            await send(self.request("/trickle"))
        # the request lifts the session's total
        import math

        unlimited = self.request("/trickle", timeout=Timeout(total=math.inf))
        self.assertEqual(await (await send(unlimited)).abody_bytes(), BODY)


class HelpersTestCase(unittest.TestCase):
    """
    tests for the timeout helpers the backends share
    (``action0.client.backends._timeouts``)
    """

    def test_backend_timeout_argument(self) -> None:
        """
        Test what a backend's ``timeout`` argument means: a Timeout as
        it is, a number as connect and read, ``None`` as no limit — and
        nothing at all as the default, or as "the native client
        decides" when the backend was given one.
        """
        given = Timeout(read=5)
        self.assertIs(backend_timeout(given, own_client=True), given)
        self.assertEqual(backend_timeout(7, own_client=True), Timeout(connect=7, read=7))
        self.assertEqual(backend_timeout(0.5, own_client=False), Timeout(connect=0.5, read=0.5))
        self.assertEqual(
            backend_timeout(None, own_client=True),
            Timeout(connect=math.inf, read=math.inf, total=math.inf),
        )
        self.assertEqual(backend_timeout(UNSET, own_client=True), Timeout(connect=30, read=30))
        self.assertIs(backend_timeout(UNSET, own_client=False), NOT_DECIDED)
        self.assertEqual(NOT_DECIDED, Timeout())

    def test_timeout_for_a_request(self) -> None:
        """
        Test the timeout of one request: the backend's own object when
        the request says nothing (no allocation on the way), otherwise
        the request's parts laid over it.
        """
        default = Timeout(connect=3, read=4.5)
        plain = Request("https://api.example.com/")
        self.assertIs(timeout_for(plain, default), default)

        slow = RequestOptions(timeout=Timeout(read=30)).apply(Request("https://api.example.com/"))
        self.assertEqual(timeout_for(slow, default), Timeout(connect=3, read=30))

    def test_seconds_for_the_libraries(self) -> None:
        """
        Test the form the libraries take: undecided and infinite both
        mean "no limit", which they spell ``None``.
        """
        self.assertIsNone(seconds(None))
        self.assertIsNone(seconds(math.inf))
        self.assertEqual(seconds(2.5), 2.5)

    def test_deadline_caps_the_waits(self) -> None:
        """
        Test that no single wait may be longer than the total — and
        that without a total nothing is capped.
        """
        request = Request("https://api.example.com/")
        deadline = Deadline(10, request)
        self.assertTrue(deadline.active)
        self.assertEqual(deadline.cap(3), 3)
        self.assertEqual(deadline.cap(30), 10)
        self.assertEqual(deadline.cap(None), 10)
        self.assertEqual(deadline.cap(math.inf), 10)

        for total in (None, math.inf):
            with self.subTest(total=total):
                none = Deadline(total, request)
                self.assertFalse(none.active)
                self.assertEqual(none.cap(3), 3)
                self.assertIsNone(none.cap(None))
                self.assertIsNone(none.cap(math.inf))
                none.check()

    def test_deadline_checks_the_clock(self) -> None:
        """
        Test the deadline against a clock that is moved by hand: fine up
        to the total, a TimeoutError with the request after it.
        """
        now = [100.0]
        request = Request("https://api.example.com/")
        deadline = Deadline(10, request, clock=lambda: now[0])
        deadline.check()
        now[0] = 110.0
        deadline.check()
        now[0] = 110.1
        with self.assertRaisesRegex(TimeoutError, "total timeout of 10 s") as raised:
            deadline.check()
        self.assertIs(raised.exception.request, request)

    def test_deadline_watches_the_pieces_of_a_body(self) -> None:
        """
        Test reading a body under a deadline: the pieces pass until the
        clock is over, then the iteration fails — and ``preload`` closes
        the response either way.
        """
        now = [0.0]
        request = Request("https://api.example.com/")

        def pieces() -> Iterator[bytes]:
            for piece in (b"a", b"b", b"c"):
                now[0] += 4
                yield piece

        closed: list[str] = []
        self.assertEqual(
            Deadline(60, request, clock=lambda: now[0]).preload(
                pieces(), lambda: closed.append("ok")
            ),
            b"abc",
        )
        self.assertEqual(closed, ["ok"])

        now[0] = 0.0
        watched = Deadline(10, request, clock=lambda: now[0]).watch(pieces())
        self.assertEqual([next(watched), next(watched)], [b"a", b"b"])
        with self.assertRaises(TimeoutError):
            next(watched)

        now[0] = 0.0
        with self.assertRaises(TimeoutError):
            Deadline(10, request, clock=lambda: now[0]).preload(
                pieces(), lambda: closed.append("late")
            )
        self.assertEqual(closed, ["ok", "late"])

        # without a total the library's iterator is handed back as it is
        chunks = iter([b"x"])
        self.assertIs(Deadline(None, request).watch(chunks), chunks)


class LibraryTimeoutsTestCase(unittest.IsolatedAsyncioTestCase):
    """
    tests for what the backends hand to their libraries — the parts that
    a slow server cannot show, above all the connect timeout
    """

    def test_httpx(self) -> None:
        """
        Test the httpx form: the library times four waits; writing
        follows ``read``, the wait for a pooled connection ``connect``.
        A client that was passed in keeps its settings for what is not
        decided.
        """
        seen: list[Any] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request.extensions["timeout"])
            return httpx.Response(200)

        own = httpx.Client(transport=httpx.MockTransport(handler), timeout=httpx.Timeout(9.0))
        self.addCleanup(own.close)
        backend = HttpxBackend(own)
        backend.send(Request("https://api.example.com/"))
        backend.send(
            RequestOptions(timeout=Timeout(connect=1, read=2)).apply(
                Request("https://api.example.com/")
            )
        )
        backend.send(
            RequestOptions(timeout=Timeout(read=math.inf)).apply(
                Request("https://api.example.com/")
            )
        )
        self.assertEqual(
            seen,
            [
                {"connect": 9.0, "read": 9.0, "write": 9.0, "pool": 9.0},
                {"connect": 1, "read": 2, "write": 2, "pool": 1},
                {"connect": 9.0, "read": None, "write": None, "pool": 9.0},
            ],
        )

        seen.clear()
        decided = HttpxBackend(own, timeout=Timeout(connect=3, read=4.5))
        decided.send(Request("https://api.example.com/"))
        self.assertEqual(seen, [{"connect": 3, "read": 4.5, "write": 4.5, "pool": 3}])

    def test_httpx_default_client(self) -> None:
        """
        Test the client a backend creates: configured with the backend's
        timeout — 30 seconds for connect and read by default.
        """
        with HttpxBackend() as backend:
            self.assertEqual(backend.client.timeout, httpx.Timeout(30.0))
        with HttpxBackend(timeout=Timeout(connect=3, read=4.5)) as backend:
            self.assertEqual(
                backend.client.timeout, httpx.Timeout(connect=3, read=4.5, write=4.5, pool=3)
            )
        with HttpxBackend(timeout=None) as backend:
            self.assertEqual(backend.client.timeout, httpx.Timeout(None))

    def test_requests(self) -> None:
        """
        Test the requests form: a ``(connect, read)`` pair per send,
        each capped by a total.
        """
        backend = RequestsBackend(timeout=Timeout(connect=3, read=4.5))
        self.addCleanup(backend.close)
        answer = requests.Response()
        answer.status_code = 204
        answer.raw = io.BytesIO(b"")
        with mock.patch.object(requests.Session, "send", return_value=answer) as send:
            backend.send(Request("https://api.example.com/"))
            backend.send(
                RequestOptions(timeout=Timeout(read=30, total=10)).apply(
                    Request("https://api.example.com/")
                )
            )
            backend.send(
                RequestOptions(timeout=Timeout(connect=math.inf, read=math.inf)).apply(
                    Request("https://api.example.com/")
                )
            )
        self.assertEqual(
            [call.kwargs["timeout"] for call in send.call_args_list],
            [(3, 4.5), (3, 10), (None, None)],
        )

    async def test_aiohttp(self) -> None:
        """
        Test the aiohttp form: socket connect and socket read, and the
        total — which is left out for a streamed body, whose total ends
        with the headers. A session that was passed in keeps its
        settings for what is not decided.
        """
        seen: list[Any] = []

        async def recording(*args: Any, **kwargs: Any) -> Any:
            seen.append(kwargs.get("timeout", "the session's own"))
            raise aiohttp.ClientConnectionError("recorded")

        session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=7, sock_connect=2, connect=5)
        )
        self.addAsyncCleanup(session.close)
        patched = mock.patch.object(session, "_request", recording)
        patched.start()
        self.addCleanup(patched.stop)
        backend = AiohttpBackend(session)

        async def send(timeout: "Timeout | None", mode: "BodyMode | None" = None) -> None:
            request = Request("https://api.example.com/")
            if timeout is not None or mode is not None:
                RequestOptions(timeout=timeout, body=mode).apply(request)
            with self.assertRaises(TransportError):
                await backend.send(request)

        await send(None)
        await send(Timeout(read=1))
        await send(Timeout(connect=math.inf, total=20))
        await send(Timeout(total=20), BodyMode.STREAM)
        self.assertEqual(seen[0], "the session's own")
        self.assertEqual(
            [(t.total, t.connect, t.sock_connect, t.sock_read) for t in seen[1:]],
            [(7, 5, 2, 1), (20, 5, None, None), (None, 5, 2, None)],
        )

    def test_urllib3(self) -> None:
        """
        Test the urllib3 form: connect and read per request, each capped
        by a total — urllib3's own total is not used.
        """
        backend = Urllib3Backend(timeout=Timeout(connect=3, read=4.5))
        self.addCleanup(backend.close)
        answer = mock.Mock(status=204, headers=urllib3.HTTPHeaderDict(), data=b"", reason="x")
        answer.version = 11
        answer.read1.return_value = b""
        with mock.patch.object(urllib3.PoolManager, "urlopen", return_value=answer) as urlopen:
            backend.send(Request("https://api.example.com/"))
            backend.send(
                RequestOptions(timeout=Timeout(read=30, total=10)).apply(
                    Request("https://api.example.com/")
                )
            )
        timeouts = [call.kwargs["timeout"] for call in urlopen.call_args_list]
        self.assertEqual(
            [(t.connect_timeout, t.read_timeout, t.total) for t in timeouts],
            [(3, 4.5, None), (3, 10, None)],
        )
