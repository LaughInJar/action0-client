"""
The async machinery of this library is event-loop-agnostic: the base
classes and stubs use only ``async``/``await`` (no asyncio APIs), and
httpx does its async I/O through anyio — so the same backends run under
trio unchanged. These tests pin that promise with ``trio.run``.

(aiohttp is asyncio-only by design; there is no trio test for it.)
"""

import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler
from http.server import ThreadingHTTPServer
from typing import Any
from typing import ClassVar

import httpx
import trio

from action0.client import APIClient
from action0.client import AuthAsyncBackend
from action0.client import BodyMode
from action0.client import Client
from action0.client import JsonOperation
from action0.client import OAuth2ClientCredentials
from action0.client import RequestOptions
from action0.client import Steps
from action0.client import query
from action0.client.backends.httpx import AsyncHttpxBackend
from action0.client.testing import AsyncStubBackend
from action0.req import Request
from action0.req import Response
from action0.req import SpooledBody


class Ping(JsonOperation[Any]):
    """The example operation used in these tests."""

    path = "/ping"
    q: "str | None" = query(default=None)


class EchoHandler(BaseHTTPRequestHandler):
    """The local test endpoint: echoes the request path as JSON."""

    protocol_version = "HTTP/1.1"

    def do_GET(self) -> None:
        encoded = json.dumps({"path": self.path}).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def log_message(self, format: str, *args: Any) -> None:
        """Keep the test output quiet."""


class TrioStubTestCase(unittest.TestCase):
    """
    tests for the core async machinery (base classes, stubs, clients)
    under trio
    """

    def test_client_send_awaits_under_trio(self) -> None:
        """
        Test that Client + AsyncStubBackend run on a trio loop.
        """

        async def main() -> Response:
            client = Client(AsyncStubBackend(Response(204)))
            return await client.send(Request("https://api.example.com/ping"))

        self.assertEqual(trio.run(main).status, 204)

    def test_api_client_pipeline_under_trio(self) -> None:
        """
        Test that the full operation pipeline (send + map + parse) runs
        on a trio loop.
        """

        async def main() -> Any:
            backend = AsyncStubBackend(Response(200, body='{"pong": true}'))
            client = APIClient(backend, "https://api.example.com/v1")
            return await client.send(Ping(q="x"))

        self.assertEqual(trio.run(main), {"pong": True})


class TrioAuthTestCase(unittest.TestCase):
    """
    tests for the auth wrapper under trio, where the senders that need a
    token queue up at a trio lock
    """

    def test_tasks_share_one_token_request_under_trio(self) -> None:
        """
        Test ``lock_factory=trio.Lock``: several trio tasks need a token
        at once, one token request is made, all are answered.
        """
        token_requests = 0

        def server(request: Request) -> Response:
            nonlocal token_requests
            if request.url.path == "/token":
                token_requests += 1
                return Response(200, body='{"access_token": "t0k3n", "expires_in": 3600}')
            return Response(200, body=json.dumps({"auth": request.headers["Authorization"]}))

        class Slow(AsyncStubBackend):
            """Suspends in every send, so that the tasks really overlap."""

            async def _send(self, request: Request) -> Response:
                await trio.sleep(0.01)
                return await super()._send(request)

        results: list[Any] = []

        async def main() -> None:
            auth = OAuth2ClientCredentials("https://auth.example.com/token", "id", "secret")
            backend = AuthAsyncBackend(Slow(server), auth, lock_factory=trio.Lock)
            client = APIClient(backend, "https://api.example.com/v1")

            async def send() -> None:
                results.append(await client.send(Ping(q="x")))

            async with trio.open_nursery() as nursery:
                for _ in range(5):
                    nursery.start_soon(send)

        trio.run(main)
        self.assertEqual(results, [{"auth": "Bearer t0k3n"}] * 5)
        self.assertEqual(token_requests, 1)


class TrioPortableCodeTestCase(unittest.TestCase):
    """
    tests for portable code (``APIClient.run``) under trio
    """

    def test_run_and_sleep_under_trio(self) -> None:
        """
        Test that portable code runs on a trio loop, and that its
        ``api.sleep()`` waits with trio's timer there (asyncio's would
        fail without an asyncio loop).
        """

        async def twice(api: Steps) -> list[Any]:
            first = await api.send(Ping(q="1"))
            await api.sleep(0.01)
            return [first, await api.send(Ping(q="2"))]

        async def main() -> Any:
            backend = AsyncStubBackend(Response(200, body='{"pong": true}'))
            started = trio.current_time()
            result = await APIClient(backend, "https://api.example.com/v1").run(twice)
            return result, trio.current_time() - started

        result, waited = trio.run(main)
        self.assertEqual(result, [{"pong": True}, {"pong": True}])
        self.assertGreaterEqual(waited, 0.01)


class TrioHttpxTestCase(unittest.TestCase):
    """
    tests for :py:class:`action0.client.backends.httpx.AsyncHttpxBackend`
    under trio — both over a mock transport and over real sockets
    """

    server: ClassVar[ThreadingHTTPServer]
    thread: ClassVar[threading.Thread]
    base_url: ClassVar[str]

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), EchoHandler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base_url = f"http://127.0.0.1:{cls.server.server_address[1]}"

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=5)

    def test_mock_transport_under_trio(self) -> None:
        """
        Test the backend and operation layer over httpx.MockTransport on
        a trio loop.
        """

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=b'{"pong": true}')

        async def main() -> Any:
            transport = httpx.MockTransport(handler)
            async with AsyncHttpxBackend(httpx.AsyncClient(transport=transport)) as backend:
                client = APIClient(backend, "https://api.example.com")
                return await client.send(Ping())

        self.assertEqual(trio.run(main), {"pong": True})

    def test_real_sockets_under_trio(self) -> None:
        """
        Test actual HTTP I/O through httpx's anyio transport on a trio
        loop, against the local server.
        """

        async def main() -> Any:
            async with AsyncHttpxBackend() as backend:
                client = APIClient(backend, self.base_url)
                return await client.send(Ping(q="x"))

        self.assertEqual(trio.run(main), {"path": "/ping?q=x"})

    def test_spooled_body_under_trio(self) -> None:
        """
        Test that a body spooled to a temporary file works on a trio
        loop: the file writes and reads go through trio's thread pool
        (asyncio's is not available there).
        """
        payload = bytes(range(256)) * 1024

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=payload)

        async def main() -> "tuple[bool, bytes]":
            transport = httpx.MockTransport(handler)
            async with AsyncHttpxBackend(httpx.AsyncClient(transport=transport)) as backend:
                request = Request("https://api.example.com/feed")
                RequestOptions(body=BodyMode.SPOOL, spool_max_memory=1024).apply(request)
                async with await backend.send(request) as response:
                    body = response.body
                    assert isinstance(body, SpooledBody)
                    chunks = [chunk async for chunk in body.achunks()]
                    return body.rolled, b"".join(chunks)

        rolled, received = trio.run(main)
        self.assertTrue(rolled)
        self.assertEqual(received, payload)
