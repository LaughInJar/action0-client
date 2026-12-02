"""
One suite for how a request body that is PRODUCED (a file, a spooled
body, an iterable) is framed on the wire, run unchanged against every
backend with a real HTTP library: a body that knows its length goes out
with a ``Content-Length``, one that does not goes out chunked — and a
request that sets either header itself gets what it asked for.

The requests go to a local server that reads the body the way the
request announces it and reports what arrived. A request whose framing
does not match its headers therefore fails here (the server cannot read
it) instead of passing by accident.

The Twisted backend follows the same rule in its own way (Twisted writes
the framing header itself, from the length of its body producer); it is
tested with fakes in ``test_twisted.py``.
"""

import hashlib
import json
import threading
import unittest
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from typing import ClassVar

from action0.client.backends._body import body_length
from action0.client.backends._body import length_header
from action0.client.backends._body import producer_length
from action0.client.backends.aiohttp import AiohttpBackend
from action0.client.backends.httpx import AsyncHttpxBackend
from action0.client.backends.httpx import HttpxBackend
from action0.client.backends.httpx2 import AsyncHttpx2Backend
from action0.client.backends.httpx2 import Httpx2Backend
from action0.client.backends.requests import RequestsBackend
from action0.client.backends.urllib import UrllibBackend
from action0.client.backends.urllib3 import Urllib3Backend
from action0.req import AsyncIterableBody
from action0.req import FileBody
from action0.req import IterableBody
from action0.req import Request
from action0.req import Response
from action0.req import SpooledBody
from action0.req.body import BodyProducer

CHUNKS = [bytes([65 + index]) * 50_000 for index in range(4)]
"""A body in four pieces — more than one read of a file (64 KiB each),
so a framing that only works for a single chunk does not pass."""

DATA = b"".join(CHUNKS)
"""The same body in one piece: 200,000 bytes."""


def digest(data: bytes) -> str:
    """
    :param data: a body
    :return: its fingerprint, as the server reports it
    """
    return hashlib.sha256(data).hexdigest()


class ArrivalHandler(BaseHTTPRequestHandler):
    """
    Reads the body of a POST the way the request announces it — chunked,
    or as many bytes as ``Content-Length`` says — and answers with what
    arrived: the two framing headers, and the size and fingerprint of
    the body.
    """

    protocol_version = "HTTP/1.1"

    # a request that announces more than it sends must fail the test,
    # not hang it
    timeout = 5

    def do_POST(self) -> None:
        """Report the framing headers and the body that arrived."""
        encoding = self.headers.get("Transfer-Encoding")
        length = self.headers.get("Content-Length")
        if encoding is not None:
            body = self._chunked()
        else:
            body = self.rfile.read(int(length)) if length else b""
        report = json.dumps(
            {
                "content_length": length,
                "transfer_encoding": encoding,
                "size": len(body),
                "digest": digest(body),
            }
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(report)))
        self.end_headers()
        self.wfile.write(report)

    def _chunked(self) -> bytes:
        """
        :return: the body of a request sent with chunked transfer
                 encoding
        :raises ValueError: if what arrives is not chunked — the
                            connection then ends without an answer
        """
        pieces: list[bytes] = []
        while True:
            size = int(self.rfile.readline().split(b";")[0], 16)
            if size == 0:
                # the (empty) trailer section, up to its closing line
                while self.rfile.readline() not in (b"\r\n", b"\n", b""):
                    pass
                return b"".join(pieces)
            pieces.append(self.rfile.read(size))
            self.rfile.readline()

    def log_message(self, format: str, *args: Any) -> None:
        """Keep the test output quiet."""


class QuietServer(ThreadingHTTPServer):
    """A server that does not print when a request cannot be read."""

    daemon_threads = True

    def handle_error(self, request: Any, client_address: Any) -> None:
        """A failing request shows in the test that sent it."""


class ServerTestCase(unittest.TestCase):
    """
    The shared fixture: the local server, and the bodies to send. Not
    collected itself — the concrete classes at the end of the module
    are.
    """

    __test__ = False

    server: ClassVar[QuietServer]
    thread: ClassVar[threading.Thread]
    url: ClassVar[str]

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = QuietServer(("127.0.0.1", 0), ArrivalHandler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.url = f"http://127.0.0.1:{cls.server.server_address[1]}/upload"

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=5)

    def request(self, body: Any, **headers: str) -> Request:
        """
        :param body: the body to upload
        :param headers: request headers, with ``_`` for ``-``
        :return: a POST request to the local server
        """
        named = {name.replace("_", "-"): value for name, value in headers.items()}
        return Request(self.url, method="POST", headers=named, body=body)

    def file_body(self, data: bytes = DATA) -> FileBody:
        """
        :param data: the content of the file
        :return: a body reading a file of that content, removed after
                 the test
        """
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "upload.bin"
        path.write_bytes(data)
        return FileBody(path)

    def spooled_body(self, data: bytes = DATA) -> SpooledBody:
        """
        :param data: what to write into the spool
        :return: a spooled body of that content, closed after the test
        """
        body = SpooledBody()
        self.addCleanup(body.close)
        body.write(data)
        return body

    def unsized_body(self) -> BodyProducer:
        """
        :return: a body of :py:data:`CHUNKS` that cannot say how long it
                 is, in the form the backend's execution model reads
        """
        raise NotImplementedError

    def assert_sent_with_length(self, arrived: dict[str, Any], data: bytes = DATA) -> None:
        """
        Check that a body arrived whole, announced by its length.

        :param arrived: the server's report
        :param data: the body that was sent
        """
        self.assertEqual(arrived["content_length"], str(len(data)))
        self.assertIsNone(arrived["transfer_encoding"])
        self.assertEqual((arrived["size"], arrived["digest"]), (len(data), digest(data)))

    def assert_sent_chunked(self, arrived: dict[str, Any], data: bytes = DATA) -> None:
        """
        Check that a body arrived whole, with chunked transfer encoding.

        :param arrived: the server's report
        :param data: the body that was sent
        """
        self.assertEqual(arrived["transfer_encoding"], "chunked")
        self.assertIsNone(arrived["content_length"])
        self.assertEqual((arrived["size"], arrived["digest"]), (len(data), digest(data)))


class SyncContentLength(ServerTestCase):
    """
    The suite for synchronous backends; ``open_backend`` is the one
    thing a concrete class provides.
    """

    def open_backend(self) -> Callable[[Request], Response]:
        """
        :return: the ``send`` of a backend that is closed after the test
        """
        raise NotImplementedError

    def unsized_body(self) -> BodyProducer:
        return IterableBody(iter(CHUNKS))

    def upload(self, request: Request) -> dict[str, Any]:
        """
        :param request: the request to send
        :return: what the server says arrived
        """
        response = self.open_backend()(request)
        self.assertEqual(response.status, 200)
        arrived: dict[str, Any] = json.loads(response.body_bytes() or b"")
        return arrived

    def test_a_file_is_sent_with_its_size(self) -> None:
        """
        Test the common upload: a file knows its size, so it is
        announced — many servers and proxies refuse an upload without a
        ``Content-Length``.
        """
        self.assert_sent_with_length(self.upload(self.request(self.file_body())))

    def test_a_spooled_body_is_sent_with_its_size(self) -> None:
        """
        Test another producer that knows its length: a spooled body
        (a download passed on as an upload, say).
        """
        self.assert_sent_with_length(self.upload(self.request(self.spooled_body())))

    def test_a_body_of_unknown_length_is_sent_chunked(self) -> None:
        """
        Test that nothing changed where nothing is known: an iterator
        cannot say how much it will give, and is sent chunked.
        """
        self.assert_sent_chunked(self.upload(self.request(self.unsized_body())))

    def test_the_request_is_not_changed(self) -> None:
        """
        Test that the header is added on the way to the library only:
        the request — what hooks, signers and a retry see — stays as it
        was built.
        """
        request = self.request(self.file_body())
        self.upload(request)
        self.assertNotIn("Content-Length", request.headers)

    def test_a_request_can_ask_for_chunked(self) -> None:
        """
        Test the way out: a request with a ``Transfer-Encoding`` header
        of its own is sent chunked, though its body knows its length.
        """
        request = self.request(self.file_body(), Transfer_Encoding="chunked")
        self.assert_sent_chunked(self.upload(request))

    def test_a_length_the_request_sets_is_used(self) -> None:
        """
        Test a request that says how long its body is where the body
        cannot: the header is what is sent, and the body is not chunked.
        """
        request = self.request(self.unsized_body(), Content_Length=str(len(DATA)))
        self.assert_sent_with_length(self.upload(request))

    def test_an_empty_body_is_announced_as_empty(self) -> None:
        """
        Test a producer of nothing: a ``Content-Length`` of zero, not an
        empty chunked body.
        """
        arrived = self.upload(self.request(self.spooled_body(b"")))
        self.assert_sent_with_length(arrived, b"")

    def test_bytes_are_sent_as_before(self) -> None:
        """
        Test that an in-memory body is none of this module's business:
        the library measures it itself.
        """
        self.assert_sent_with_length(self.upload(self.request(DATA)))


class AsyncContentLength(ServerTestCase, unittest.IsolatedAsyncioTestCase):
    """
    The suite for asyncio backends; ``open_backend`` is the one thing a
    concrete class provides.
    """

    def open_backend(self) -> Callable[[Request], Awaitable[Response]]:
        """
        :return: the ``send`` of a backend that is closed after the test
        """
        raise NotImplementedError

    def unsized_body(self) -> BodyProducer:
        async def chunks() -> AsyncIterator[bytes]:
            for chunk in CHUNKS:
                yield chunk

        return AsyncIterableBody(chunks())

    async def upload(self, request: Request) -> dict[str, Any]:
        """
        :param request: the request to send
        :return: what the server says arrived
        """
        response = await self.open_backend()(request)
        self.assertEqual(response.status, 200)
        arrived: dict[str, Any] = json.loads(await response.abody_bytes() or b"")
        return arrived

    async def test_a_file_is_sent_with_its_size(self) -> None:
        """
        Test the common upload: a file knows its size, so it is
        announced.
        """
        self.assert_sent_with_length(await self.upload(self.request(self.file_body())))

    async def test_a_spooled_body_is_sent_with_its_size(self) -> None:
        """
        Test another producer that knows its length: a spooled body.
        """
        self.assert_sent_with_length(await self.upload(self.request(self.spooled_body())))

    async def test_a_body_of_unknown_length_is_sent_chunked(self) -> None:
        """
        Test that nothing changed where nothing is known: an async
        generator cannot say how much it will give, and is sent chunked.
        """
        self.assert_sent_chunked(await self.upload(self.request(self.unsized_body())))

    async def test_the_request_is_not_changed(self) -> None:
        """
        Test that the header is added on the way to the library only.
        """
        request = self.request(self.file_body())
        await self.upload(request)
        self.assertNotIn("Content-Length", request.headers)

    async def test_a_request_can_ask_for_chunked(self) -> None:
        """
        Test the way out: a request with a ``Transfer-Encoding`` header
        of its own is sent chunked, though its body knows its length.
        """
        request = self.request(self.file_body(), Transfer_Encoding="chunked")
        self.assert_sent_chunked(await self.upload(request))

    async def test_a_length_the_request_sets_is_used(self) -> None:
        """
        Test a request that says how long its body is where the body
        cannot.
        """
        request = self.request(self.unsized_body(), Content_Length=str(len(DATA)))
        self.assert_sent_with_length(await self.upload(request))

    async def test_an_empty_body_is_announced_as_empty(self) -> None:
        """
        Test a producer of nothing: a ``Content-Length`` of zero.
        """
        arrived = await self.upload(self.request(self.spooled_body(b"")))
        self.assert_sent_with_length(arrived, b"")

    async def test_bytes_are_sent_as_before(self) -> None:
        """
        Test that an in-memory body is measured by the library itself.
        """
        self.assert_sent_with_length(await self.upload(self.request(DATA)))


class RequestsContentLengthTestCase(SyncContentLength):
    """body framing on :py:class:`~action0.client.backends.requests.RequestsBackend`"""

    __test__ = True

    def open_backend(self) -> Callable[[Request], Response]:
        backend = RequestsBackend()
        self.addCleanup(backend.close)
        return backend.send


class Urllib3ContentLengthTestCase(SyncContentLength):
    """body framing on :py:class:`~action0.client.backends.urllib3.Urllib3Backend`"""

    __test__ = True

    def open_backend(self) -> Callable[[Request], Response]:
        backend = Urllib3Backend(retries=False)
        self.addCleanup(backend.close)
        return backend.send


class UrllibContentLengthTestCase(SyncContentLength):
    """body framing on :py:class:`~action0.client.backends.urllib.UrllibBackend`"""

    __test__ = True

    def open_backend(self) -> Callable[[Request], Response]:
        return UrllibBackend().send


class HttpxContentLengthTestCase(SyncContentLength):
    """body framing on :py:class:`~action0.client.backends.httpx.HttpxBackend`"""

    __test__ = True

    def open_backend(self) -> Callable[[Request], Response]:
        backend = HttpxBackend()
        self.addCleanup(backend.close)
        return backend.send


class Httpx2ContentLengthTestCase(SyncContentLength):
    """body framing on :py:class:`~action0.client.backends.httpx2.Httpx2Backend`"""

    __test__ = True

    def open_backend(self) -> Callable[[Request], Response]:
        backend = Httpx2Backend()
        self.addCleanup(backend.close)
        return backend.send


class AsyncHttpxContentLengthTestCase(AsyncContentLength):
    """body framing on :py:class:`~action0.client.backends.httpx.AsyncHttpxBackend`"""

    __test__ = True

    def open_backend(self) -> Callable[[Request], Awaitable[Response]]:
        backend = AsyncHttpxBackend()
        self.addAsyncCleanup(backend.aclose)
        return backend.send


class AsyncHttpx2ContentLengthTestCase(AsyncContentLength):
    """body framing on :py:class:`~action0.client.backends.httpx2.AsyncHttpx2Backend`"""

    __test__ = True

    def open_backend(self) -> Callable[[Request], Awaitable[Response]]:
        backend = AsyncHttpx2Backend()
        self.addAsyncCleanup(backend.aclose)
        return backend.send


class AiohttpContentLengthTestCase(AsyncContentLength):
    """body framing on :py:class:`~action0.client.backends.aiohttp.AiohttpBackend`"""

    __test__ = True

    def open_backend(self) -> Callable[[Request], Awaitable[Response]]:
        backend = AiohttpBackend()
        self.addAsyncCleanup(backend.aclose)
        return backend.send


class HelpersTestCase(unittest.TestCase):
    """
    unit tests for the two functions the backends share
    """

    def request(self, body: Any, **headers: str) -> Request:
        """
        :param body: the request body
        :param headers: request headers, with ``_`` for ``-``
        :return: a request with them
        """
        named = {name.replace("_", "-"): value for name, value in headers.items()}
        return Request("https://api.example.com/upload", method="POST", headers=named, body=body)

    def sized(self, data: bytes = b"abcde") -> SpooledBody:
        """
        :param data: the content
        :return: a producer that knows its length, closed after the test
        """
        body = SpooledBody()
        self.addCleanup(body.close)
        body.write(data)
        return body

    def test_only_producer_bodies_are_measured(self) -> None:
        """
        Test that a request without a body, and one whose body is in
        memory, are left to the library.
        """
        for body in (None, b"abcde", "abcde"):
            with self.subTest(body=body):
                request = self.request(body)
                self.assertIsNone(body_length(request))
                self.assertIsNone(length_header(request))

    def test_a_producer_is_asked_for_its_length(self) -> None:
        """
        Test both answers a producer can give: a number, which becomes
        the header line, and "not known".
        """
        known = self.request(self.sized())
        self.assertEqual(body_length(known), 5)
        self.assertEqual(length_header(known), ("Content-Length", "5"))
        unknown = self.request(IterableBody(iter([b"abcde"])))
        self.assertIsNone(body_length(unknown))
        self.assertIsNone(length_header(unknown))

    def test_an_empty_producer_has_the_length_zero(self) -> None:
        """
        Test that zero is a length, not "unknown".
        """
        request = self.request(self.sized(b""))
        self.assertEqual(body_length(request), 0)
        self.assertEqual(length_header(request), ("Content-Length", "0"))

    def test_transfer_encoding_on_the_request_wins(self) -> None:
        """
        Test that a request asking for a transfer encoding gets no
        length: the two exclude each other, and the request decides.
        """
        request = self.request(self.sized(), Transfer_Encoding="chunked")
        self.assertIsNone(body_length(request))
        self.assertIsNone(length_header(request))

    def test_content_length_on_the_request_wins(self) -> None:
        """
        Test that the request's own header is the length — whatever the
        producer says — and that no second line is added.
        """
        for body in (self.sized(), IterableBody(iter([b"abcde"]))):
            with self.subTest(body=type(body).__name__):
                request = self.request(body, Content_Length=" 3 ")
                self.assertEqual(body_length(request), 3)
                self.assertIsNone(length_header(request))

    def test_a_content_length_that_is_no_number_is_passed_by(self) -> None:
        """
        Test a header this library cannot read: the request is sent as
        it is, for the HTTP library or the server to refuse.
        """
        for value in ("many", "-1", "1.5", ""):
            with self.subTest(value=value):
                request = self.request(self.sized(), Content_Length=value)
                self.assertIsNone(body_length(request))
                self.assertIsNone(length_header(request))

    def test_the_rule_also_serves_a_backend_that_wraps_every_body(self) -> None:
        """
        Test the rule on a producer made from an in-memory body, as the
        Twisted backend has it: the request's headers decide there too.
        """
        request = self.request(b"abcde")
        producer = request.body_producer()
        assert producer is not None
        self.assertEqual(producer_length(request, producer), 5)
        chunked = self.request(b"abcde", Transfer_Encoding="chunked")
        self.assertIsNone(producer_length(chunked, producer))
        declared = self.request(b"abcde", Content_Length="3")
        self.assertEqual(producer_length(declared, producer), 3)
