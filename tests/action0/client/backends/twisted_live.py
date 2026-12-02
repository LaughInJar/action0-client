"""
The Twisted backend on a real reactor and real sockets — run as a script
by ``test_twisted_live.py``, in a process of its own (a reactor cannot
be started twice in one process).

It plays a number of scenarios against a local server that can be slow
in the ways of the timeout suite, all at the same time, and prints what
came of each as one JSON object. What the tests with fakes cannot show
is here: that pausing, the read timeout and dropping a connection reach
the socket.
"""

import json
import socket
import sys
import threading
import time
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Coroutine
from typing import Any

from twisted.internet import defer
from twisted.internet import reactor as global_reactor
from twisted.internet.task import deferLater

from action0.client import BodyMode
from action0.client import RequestOptions
from action0.client import Timeout
from action0.client.backends import twisted as twisted_backend
from action0.client.backends.twisted import TwistedBackend
from action0.req import IterableBody
from action0.req import Request

# Any: the global reactor is a zope-interface object the checkers
# cannot describe
reactor: Any = global_reactor

BODY = b"abcdefghij"
"""What the slow paths answer with, sooner or later."""

SILENCE = 1.0
"""How long the server says nothing on ``/late`` and ``/stall``."""

READ = 0.3
"""The read timeout: a third of the silence, six gaps of the trickle."""

GAP = 0.05
"""The pause between two bytes on ``/trickle``."""

BIG = 8 * 1024 * 1024
"""The size of ``/big``: far more than is ever held for a consumer."""

BUFFER = 65536
"""The ``stream_buffer`` of the backpressure scenario."""

gone: dict[str, bool] = {}
"""Per request target: whether the server found the client gone while
it was still sending."""


def handle(connection: socket.socket) -> None:
    """
    Answer one request in the way its path asks for.

    :param connection: the accepted connection
    """
    head = b""
    while b"\r\n\r\n" not in head:
        piece = connection.recv(65536)
        if not piece:
            return
        head += piece
    target = head.split(b" ")[1].decode()
    path = target.split("?")[0]
    try:
        if path == "/late":
            # (a request body, if any, has arrived with or right after
            # the head: nothing here reads it)
            time.sleep(SILENCE)
        if path in ("/big", "/endless"):
            size = BIG if path == "/big" else 10**12
            connection.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n" % size)
            block = b"x" * 65536
            sent = 0
            while sent < size:
                connection.sendall(block)
                sent += len(block)
                if path == "/endless":
                    time.sleep(0.01)
            return
        connection.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n" % len(BODY))
        if path == "/stall":
            connection.sendall(BODY[:4])
            time.sleep(SILENCE)
            connection.sendall(BODY[4:])
        elif path == "/trickle":
            for index in range(len(BODY)):
                time.sleep(GAP)
                connection.sendall(BODY[index : index + 1])
        else:
            connection.sendall(BODY)
    except OSError:
        gone[target] = True
    finally:
        connection.close()


def serve(listener: socket.socket) -> None:
    """
    Accept connections for as long as the process lives.

    :param listener: the listening socket
    """
    while True:
        connection, _ = listener.accept()
        threading.Thread(target=handle, args=(connection,), daemon=True).start()


class Probe(twisted_backend._StreamingProtocol):
    """The streaming protocol, noting the most it ever held."""

    peak = 0

    def dataReceived(self, data: bytes) -> None:
        super().dataReceived(data)
        Probe.peak = max(Probe.peak, self._held)


async def outcome(scenario: Callable[[], Awaitable[Any]]) -> dict[str, Any]:
    """
    Run a scenario and note what came of it.

    :param scenario: the scenario
    :return: its value or the name of its error, and how long it took
    """
    started = time.monotonic()
    try:
        value = await scenario()
    except Exception as error:
        return {"error": type(error).__name__, "elapsed": time.monotonic() - started}
    return {"value": value, "elapsed": time.monotonic() - started}


async def main(base: str) -> dict[str, Any]:
    """
    Play all scenarios at once.

    :param base: the URL of the local server
    :return: the outcome of each scenario, by name
    """
    watchful = TwistedBackend(timeout=Timeout(read=READ))
    hasty = TwistedBackend(timeout=Timeout(total=READ))
    patient = TwistedBackend(timeout=None)
    patient.stream_buffer = BUFFER

    def request(path: str, mode: BodyMode, **more: Any) -> Request:
        return RequestOptions(body=mode).apply(Request(f"{base}{path}", **more))

    async def fetch(backend: TwistedBackend, path: str, mode: BodyMode, **more: Any) -> str:
        response = await backend.send(request(path, mode, **more))
        if mode is BodyMode.STREAM:
            data = await response.abody_bytes()
        else:
            data = response.body_bytes()
            response.close()
        return (data or b"").decode()

    async def backpressure() -> dict[str, int]:
        response = await patient.send(request("/big", BodyMode.STREAM))
        producer = response.body_producer()
        assert producer is not None
        total = count = 0
        async for chunk in producer.achunks():
            total += len(chunk)
            count += 1
            if count == 1:
                # a consumer that falls far behind: without the pause,
                # megabytes would pile up here
                await deferLater(reactor, 0.3)
            elif count % 8 == 0:
                # ... and stays slower than the server
                await deferLater(reactor, 0.005)
        return {"total": total, "peak": Probe.peak}

    async def abandoned() -> bool:
        response = await patient.send(request("/endless?abandoned", BodyMode.STREAM))
        producer = response.body_producer()
        assert producer is not None
        async for _chunk in producer.achunks():
            break
        await response.aclose()
        await deferLater(reactor, 0.4)
        return gone.get("/endless?abandoned", False)

    def cut_off(mode: BodyMode) -> Callable[[], Awaitable[Any]]:
        async def scenario() -> dict[str, Any]:
            # a total that ends while the body arrives
            target = f"/endless?{mode.name}"
            first = await outcome(lambda: fetch(hasty, target, mode))
            await deferLater(reactor, 0.4)
            return {"error": first.get("error"), "gone": gone.get(target, False)}

        return scenario

    scenarios: dict[str, Callable[[], Awaitable[Any]]] = {
        "late_headers": lambda: fetch(watchful, "/late", BodyMode.PRELOAD),
        "late_after_upload": lambda: fetch(
            watchful,
            "/late",
            BodyMode.PRELOAD,
            method="POST",
            body=IterableBody([b"x" * 1000] * 3),
        ),
        "backpressure": backpressure,
        "abandoned": abandoned,
    }
    for mode in (BodyMode.PRELOAD, BodyMode.SPOOL, BodyMode.STREAM):
        name = mode.name.lower()
        scenarios[f"stall_{name}"] = lambda mode=mode: fetch(watchful, "/stall", mode)  # type: ignore[misc]
        scenarios[f"trickle_{name}"] = lambda mode=mode: fetch(watchful, "/trickle", mode)  # type: ignore[misc]
        scenarios[f"plain_{name}"] = lambda mode=mode: fetch(watchful, "/plain", mode)  # type: ignore[misc]
        if mode is not BodyMode.STREAM:
            scenarios[f"total_{name}"] = cut_off(mode)

    def run(scenario: Callable[[], Awaitable[Any]]) -> Coroutine[Any, Any, dict[str, Any]]:
        return outcome(scenario)

    results = await defer.gatherResults(
        [defer.ensureDeferred(run(scenario)) for scenario in scenarios.values()]
    )
    return dict(zip(scenarios, results))


def run() -> None:
    """Start the server, play the scenarios, print the outcomes."""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    threading.Thread(target=serve, args=(listener,), daemon=True).start()
    base = f"http://127.0.0.1:{listener.getsockname()[1]}"
    # the probe in place of the protocol, for the peak of the buffer
    twisted_backend._StreamingProtocol = Probe  # type: ignore[misc]  # ty: ignore[invalid-assignment]

    def finished(result: Any) -> None:
        if isinstance(result, dict):
            print(json.dumps(result))
        else:
            print(result, file=sys.stderr)
        reactor.stop()

    reactor.callWhenRunning(lambda: defer.ensureDeferred(main(base)).addBoth(finished))
    reactor.run()


if __name__ == "__main__":
    run()
