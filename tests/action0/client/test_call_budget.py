"""
Tests that a send stays cheap: a limit on the number of Python function
calls it makes inside the ``action0`` packages.

Time is what matters, but a time limit in a test fails whenever the
machine is busy. The number of calls is the same on every machine and
every run, and it moves with the cost: the one change that made header
validation the most expensive step of a send — looking at every
character of every header name in a Python loop — showed up as 78 calls
per request. A change that pushes a count over its limit is not
forbidden; it should be a decision, taken with the timings of
``benchmarks/send_pipeline.py`` in hand, and then the limit is raised
here.
"""

import asyncio
import os
import sys
import unittest
from collections import Counter
from collections.abc import Callable
from types import FrameType
from typing import Any

import action0.client
import action0.req
import action0.url
from action0.client import APIClient
from action0.client import BaseAsyncBackend
from action0.client import BaseSyncBackend
from action0.client import JsonOperation
from action0.client import header
from action0.client import json_field
from action0.client import path_param
from action0.client import query
from action0.req import Request
from action0.req import Response

BASE_URL = "https://api.example.com/v1"

RESPONSE_HEADERS = [
    ("Server", "openresty/1.31.9.1"),
    ("Date", "Tue, 01 Dec 2026 15:32:15 GMT"),
    ("Content-Type", "application/json"),
    ("Transfer-Encoding", "chunked"),
    ("Connection", "keep-alive"),
    ("Content-Encoding", "gzip"),
]
"""The header lines of an ordinary response."""


def answer(request: Request) -> Response:
    """
    What a backend does around its I/O: render the URL and the header
    lines for the HTTP library, and wrap what came back.

    :param request: the request to "send"
    :return: the response
    """
    request.url.as_str()
    request.headers.as_lines()
    return Response(200, headers=RESPONSE_HEADERS, body=b'{"ok": true}', request=request)


class NoIOSyncBackend(BaseSyncBackend):
    """A sync backend with everything but the I/O."""

    def _send(self, request: Request) -> Response:
        return answer(request)


class NoIOAsyncBackend(BaseAsyncBackend):
    """An async backend with everything but the I/O."""

    async def _send(self, request: Request) -> Response:
        return answer(request)


class SearchOffers(JsonOperation[Any]):
    """A GET with two query parameters."""

    path = "/search"

    delay_ms: int = query()
    size: str = query()


class UpdateItem(JsonOperation[Any]):
    """A PUT with path parameters, a header and a JSON body."""

    method = "PUT"
    path = "/shelves/{shelf}/items/{item_id}"

    shelf: str = path_param()
    item_id: int = path_param()
    token: str = header(name="X-Token")
    title: str = json_field()
    price: int = json_field()


_PACKAGES = {
    name: os.path.dirname(os.path.abspath(module.__file__ or "")) + os.sep
    for name, module in (("client", action0.client), ("req", action0.req), ("url", action0.url))
}
"""Where the three packages live. (Matching on "action0" in the path
would count this test module as well.)"""


def calls_inside_action0(run: Callable[[], object]) -> "Counter[str]":
    """
    Count the Python function calls ``run`` makes inside the ``action0``
    packages.

    :param run: what to count; called once beforehand, so that caches
                are filled and lazy imports done
    :return: the number of calls per package (``client``, ``req``, ``url``)
    """
    counts: "Counter[str]" = Counter()

    def profiler(frame: FrameType, event: str, arg: Any) -> None:
        if event != "call":
            return
        # list, dict and set comprehensions are functions of their own up
        # to Python 3.11 and inlined after: left out, for equal counts on
        # every supported version
        if frame.f_code.co_name.endswith("comp>"):
            return
        filename = frame.f_code.co_filename
        for package, directory in _PACKAGES.items():
            if filename.startswith(directory):
                counts[package] += 1
                return

    run()
    previous = sys.getprofile()
    sys.setprofile(profiler)
    try:
        run()
    finally:
        sys.setprofile(previous)
    return counts


class CallBudgetTestCase(unittest.TestCase):
    """
    tests for the number of Python calls a send makes — in this
    package's own code, where the limits are tight, and in all of
    ``action0``
    """

    # The limits for all of action0 must hold with the oldest
    # action0-req and action0-url this package supports (0.3.1 and
    # 0.2.2): 103 calls for the GET (104 async) and 114 for the PUT
    # when they were set. The room above that is for patch releases of
    # the two, not for this package — its own share has the tight
    # limits in the tests. Before those versions a send made about 200
    # calls for headers and URLs alone, which is what requiring them
    # buys; the limits keep it from coming back unnoticed.
    ALL_FOR_A_GET = 120
    ALL_FOR_A_PUT = 130

    def test_the_counting_counts(self) -> None:
        """
        Test that the counter sees calls into this package at all — a
        limit on a count that is always zero would hold forever.
        """
        counts = calls_inside_action0(lambda: SearchOffers(delay_ms=0, size="small").as_request())
        self.assertGreater(counts["client"], 0)
        self.assertGreater(counts["req"], 0)
        self.assertGreater(counts["url"], 0)

    def test_sync_get(self) -> None:
        """
        Test a GET with two query parameters through a sync backend:
        22 calls in this package when the limit was set.
        """
        client = APIClient(NoIOSyncBackend(), BASE_URL)
        counts = calls_inside_action0(lambda: client.send(SearchOffers(delay_ms=0, size="small")))
        self.assertLessEqual(counts["client"], 26, counts)
        self.assertLessEqual(sum(counts.values()), self.ALL_FOR_A_GET, counts)

    def test_async_get(self) -> None:
        """
        Test the same GET through an async backend: the coroutine layers
        add one call (23 when the limit was set).
        """
        client = APIClient(NoIOAsyncBackend(), BASE_URL)
        loop = asyncio.new_event_loop()
        self.addCleanup(loop.close)

        def send() -> None:
            loop.run_until_complete(client.send(SearchOffers(delay_ms=0, size="small")))

        counts = calls_inside_action0(send)
        self.assertLessEqual(counts["client"], 27, counts)
        self.assertLessEqual(sum(counts.values()), self.ALL_FOR_A_GET, counts)

    def test_sync_put_with_path_header_and_json_fields(self) -> None:
        """
        Test an operation that uses the other field locations: two path
        parameters, a header and two JSON fields — 35 calls in this
        package when the limit was set.
        """
        client = APIClient(NoIOSyncBackend(), BASE_URL)

        def send() -> None:
            client.send(UpdateItem(shelf="a", item_id=1, token="t", title="x", price=3))

        counts = calls_inside_action0(send)
        self.assertLessEqual(counts["client"], 40, counts)
        self.assertLessEqual(sum(counts.values()), self.ALL_FOR_A_PUT, counts)
