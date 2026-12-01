"""
What sending an operation costs, without the network.

A real request spends most of its time in the HTTP library and on the
wire; this measures the part that is action0-client's own — building the
request from an operation, wrapping the response, parsing — so that a
change to it can be judged in microseconds instead of guessed at. Run it
before and after such a change::

    uv run python benchmarks/send_pipeline.py
    uv run python benchmarks/send_pipeline.py --cpu 3   # pinned to one core: steadier

It prints three things:

1. the stages of a send, each timed on its own;
2. the whole pipeline, ``APIClient.send`` over a backend that does
   everything a real one does except the I/O, sync and async — next to
   the same work done by hand (``json.loads`` of the body), the
   difference being what the library adds per request;
3. the number of Python function calls a send makes inside the
   ``action0`` packages, which — unlike the timings — is the same on
   every machine (``tests/action0/client/test_call_budget.py`` holds a
   limit for it).

The numbers depend on the machine and on the Python version; compare
runs made on the same machine only.
"""

import argparse
import asyncio
import json
import os
import sys
import time
import timeit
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
from action0.client import query
from action0.req import Request
from action0.req import Response

BASE_URL = "https://api.example.com/v1"

ITEM = (
    '{"id":"B00EXAMPLE","title":"An example offer title of ordinary length",'
    '"price":{"amount":1999,"currency":"EUR"},"merchant":"example-shop",'
    '"url":"https://shop.example.com/p/B00EXAMPLE?ref=bench","in_stock":true}'
)
BODY = ('{"items":[' + ",".join([ITEM] * 10) + "]}").encode()
"""A JSON response of about 2 KB."""

RESPONSE_HEADERS = [
    ("Server", "openresty/1.31.9.1"),
    ("Date", "Tue, 01 Dec 2026 15:32:15 GMT"),
    ("Content-Type", "application/json"),
    ("Transfer-Encoding", "chunked"),
    ("Connection", "keep-alive"),
    ("Content-Encoding", "gzip"),
]
"""The header lines of an ordinary response."""


class SearchOffers(JsonOperation[Any]):
    """The operation being sent: a GET with two query parameters."""

    path = "/search"

    delay_ms: int = query()
    size: str = query()


def answer(request: Request) -> Response:
    """
    What a backend does around its I/O: render the URL and the header
    lines for the HTTP library, and wrap what came back.

    :param request: the request to "send"
    :return: the response
    """
    request.url.as_str()
    request.headers.as_lines()
    return Response(
        200,
        headers=RESPONSE_HEADERS,
        body=BODY,
        reason="OK",
        http_version="HTTP/1.1",
        request=request,
    )


class NoIOSyncBackend(BaseSyncBackend):
    """A sync backend with everything but the I/O."""

    def _send(self, request: Request) -> Response:
        return answer(request)


class NoIOAsyncBackend(BaseAsyncBackend):
    """An async backend with everything but the I/O."""

    async def _send(self, request: Request) -> Response:
        return answer(request)


def microseconds(function: Callable[[], object], number: int = 20000) -> float:
    """
    :param function: what to time
    :param number: how often to call it per measurement
    :return: the microseconds one call takes, the best of five measurements
    """
    return min(timeit.repeat(function, number=number, repeat=5)) / number * 1e6


def table(title: str, rows: "list[tuple[str, float]]", unit: str = "µs") -> None:
    """
    Print a Markdown table.

    :param title: the heading above the table
    :param rows: the label and the value per row
    :param unit: the heading of the value column
    """
    print(f"\n## {title}\n")
    print(f"| | {unit} |")
    print("|---|---|")
    for label, value in rows:
        print(f"| {label} | {value:.0f} |" if unit == "calls" else f"| {label} | {value:.2f} |")


def stages() -> None:
    """Time the stages of a send, each on its own."""
    client = APIClient(NoIOSyncBackend(), BASE_URL)
    base = client.base_url
    operation = SearchOffers(delay_ms=0, size="small")
    request = client.prepare(operation.as_request(base))
    response = answer(request)

    build = microseconds(lambda: SearchOffers(delay_ms=0, size="small"))
    build_request = microseconds(lambda: SearchOffers(delay_ms=0, size="small").as_request(base))
    parse = microseconds(lambda: operation.parse(response))
    decode = microseconds(lambda: json.loads(BODY))
    rows = [
        ("build the operation", build),
        ("operation.as_request(base_url)", build_request - build),
        ("client.prepare(request)", microseconds(lambda: client.prepare(request))),
        ("request.url.as_str()", microseconds(lambda: request.url.as_str())),
        ("request.headers.as_lines()", microseconds(lambda: request.headers.as_lines())),
        (
            "Response(...) with 6 header lines and the body",
            microseconds(
                lambda: Response(
                    200, headers=RESPONSE_HEADERS, body=BODY, reason="OK", request=request
                )
            ),
        ),
        ("operation.parse(response), without json.loads", parse - decode),
    ]
    rows.append(("**sum**", sum(value for _, value in rows)))
    table("Stages on their own (best of 5)", rows)


def sync_pipeline(count: int) -> float:
    """
    :param count: the number of sends
    :return: the microseconds one synchronous send takes
    """
    client = APIClient(NoIOSyncBackend(), BASE_URL)
    client.send(SearchOffers(delay_ms=0, size="small"))
    started = time.perf_counter()
    for _ in range(count):
        client.send(SearchOffers(delay_ms=0, size="small"))
    return (time.perf_counter() - started) / count * 1e6


async def async_pipeline(count: int) -> float:
    """
    :param count: the number of sends
    :return: the microseconds one asynchronous send takes
    """
    client = APIClient(NoIOAsyncBackend(), BASE_URL)
    await client.send(SearchOffers(delay_ms=0, size="small"))
    started = time.perf_counter()
    for _ in range(count):
        await client.send(SearchOffers(delay_ms=0, size="small"))
    return (time.perf_counter() - started) / count * 1e6


def bare_sync(count: int) -> float:
    """
    :param count: the number of calls
    :return: the microseconds of decoding the body in a plain function
    """

    def one() -> Any:
        return json.loads(BODY)

    started = time.perf_counter()
    for _ in range(count):
        one()
    return (time.perf_counter() - started) / count * 1e6


async def bare_async(count: int) -> float:
    """
    :param count: the number of calls
    :return: the microseconds of decoding the body in a bare coroutine
    """

    async def one() -> Any:
        return json.loads(BODY)

    started = time.perf_counter()
    for _ in range(count):
        await one()
    return (time.perf_counter() - started) / count * 1e6


def whole(count: int = 50000) -> None:
    """
    Time the whole pipeline against the same work done by hand.

    :param count: the number of sends per measurement
    """
    sync_send = min(sync_pipeline(count) for _ in range(5))
    sync_bare = min(bare_sync(count) for _ in range(5))
    async_send = min(asyncio.run(async_pipeline(count)) for _ in range(5))
    async_bare = min(asyncio.run(bare_async(count)) for _ in range(5))
    table(
        "The whole pipeline without I/O (best of 5, per request)",
        [
            ("sync: APIClient.send", sync_send),
            ("sync: json.loads in a plain function", sync_bare),
            ("**sync: the library's own share**", sync_send - sync_bare),
            ("async: APIClient.send", async_send),
            ("async: json.loads in a bare coroutine", async_bare),
            ("**async: the library's own share**", async_send - async_bare),
        ],
    )


def calls_per_send() -> "Counter[str]":
    """
    Count the Python function calls one synchronous send makes inside
    the ``action0`` packages.

    :return: the number of calls per package (``client``, ``req``, ``url``)
    """
    client = APIClient(NoIOSyncBackend(), BASE_URL)
    counts: "Counter[str]" = Counter()
    packages = {
        name: os.path.dirname(os.path.abspath(module.__file__ or "")) + os.sep
        for name, module in (
            ("client", action0.client),
            ("req", action0.req),
            ("url", action0.url),
        )
    }

    def profiler(frame: FrameType, event: str, arg: Any) -> None:
        if event != "call":
            return
        # list, dict and set comprehensions are functions of their own up
        # to Python 3.11 and inlined after: left out, for equal counts
        if frame.f_code.co_name.endswith("comp>"):
            return
        filename = frame.f_code.co_filename
        for package, directory in packages.items():
            if filename.startswith(directory):
                counts[package] += 1
                return

    client.send(SearchOffers(delay_ms=0, size="small"))  # caches are filled first
    sys.setprofile(profiler)
    try:
        client.send(SearchOffers(delay_ms=0, size="small"))
    finally:
        sys.setprofile(None)
    return counts


def calls() -> None:
    """Print the number of calls per package for one send."""
    counts = calls_per_send()
    rows = [(f"action0.{package}", float(count)) for package, count in sorted(counts.items())]
    rows.append(("**all of action0**", float(sum(counts.values()))))
    table("Python function calls inside action0 for one sync send", rows, unit="calls")


def main() -> None:
    """Run the three measurements."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").strip().splitlines()[0])
    parser.add_argument("--cpu", type=int, help="pin the process to this core (Linux only)")
    args = parser.parse_args()
    if args.cpu is not None:
        os.sched_setaffinity(0, {args.cpu})
    stages()
    whole()
    calls()


if __name__ == "__main__":
    main()
