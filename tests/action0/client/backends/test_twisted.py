import unittest
from collections.abc import Callable
from typing import Any
from unittest import mock

from twisted.internet.defer import Deferred
from twisted.internet.defer import ensureDeferred
from twisted.internet.defer import fail
from twisted.internet.defer import succeed
from twisted.internet.error import ConnectionLost
from twisted.internet.error import DNSLookupError
from twisted.internet.error import TCPTimedOutError
from twisted.internet.task import Clock
from twisted.internet.task import TaskStopped
from twisted.python.failure import Failure
from twisted.web.client import RedirectAgent
from twisted.web.client import RequestTransmissionFailed
from twisted.web.client import ResponseDone
from twisted.web.client import ResponseFailed
from twisted.web.http import PotentialDataLoss
from twisted.web.http_headers import Headers as TwistedHeaders
from twisted.web.iweb import UNKNOWN_LENGTH

from action0.client import BodyMode
from action0.client import RequestOptions
from action0.client import Timeout
from action0.client import TimeoutError
from action0.client import TransportError
from action0.client.backends import _body
from action0.client.backends import twisted as twisted_backend
from action0.client.backends.twisted import TwistedBackend
from action0.client.backends.twisted import _RequestBodyProducer
from action0.client.backends.twisted import _twisted_headers
from action0.client.testing import deferred_result
from action0.req import Request
from action0.req import Response
from action0.req import SpooledBody
from action0.req.body import AsyncIterableBody
from action0.req.body import BytesBody
from action0.req.body import IterableBody


class FakeTwistedResponse:
    """A minimal stand-in for twisted's IResponse."""

    def __init__(
        self,
        code: int = 200,
        phrase: bytes = b"OK",
        body: bytes = b"",
        headers: "list[tuple[str, str]] | None" = None,
        version: "tuple[bytes, int, int]" = (b"HTTP", 1, 1),
    ) -> None:
        self.code = code
        self.phrase = phrase
        self.version = version
        self.length = len(body)
        self.headers = TwistedHeaders()
        for name, value in headers or []:
            self.headers.addRawHeader(name, value)
        self._body = body

    def deliverBody(self, protocol: Any) -> None:
        """
        Feed the canned body to the reading protocol, like twisted would.

        :param protocol: the backend's body protocol
        """
        protocol.dataReceived(self._body)
        protocol.connectionLost(Failure(ResponseDone("done")))  # type: ignore[no-untyped-call]


class FakeAgent:
    """A stand-in for twisted's Agent recording requests."""

    def __init__(self, result: Any) -> None:
        """
        :param result: the IResponse to succeed with, the Failure to fail
                       with, or a pending Deferred to return as-is
        """
        self.result = result
        self.calls: "list[tuple[bytes, bytes, Any, Any]]" = []

    def request(
        self, method: bytes, uri: bytes, headers: Any = None, bodyProducer: Any = None
    ) -> "Deferred[Any]":
        self.calls.append((method, uri, headers, bodyProducer))
        if isinstance(self.result, Failure):
            return fail(self.result)
        if isinstance(self.result, Deferred):
            return self.result
        return succeed(self.result)


class SendTestCase(unittest.TestCase):
    """
    tests for :py:meth:`action0.client.backends.twisted.TwistedBackend._send`
    with a fake agent (no reactor)
    """

    def backend(self, result: Any, timeout: "float | Timeout | None" = None) -> TwistedBackend:
        """
        A backend over a fake agent.

        :param result: what the fake agent answers
        :param timeout: the backend timeout (None: no timeout chain)
        :return: the ready-made backend
        """
        self.agent = FakeAgent(result)
        self.clock = Clock()
        return TwistedBackend(agent=self.agent, reactor=self.clock, timeout=timeout)

    def test_response_conversion(self) -> None:
        """
        Test status, reason, version, headers (multi-value) and body.
        """
        fake = FakeTwistedResponse(
            code=418,
            phrase=b"I'm a teapot",
            body=b"short and stout",
            headers=[("Set-Cookie", "a=1"), ("Set-Cookie", "b=2"), ("X-One", "1")],
        )
        request = Request("https://api.example.com/tea")
        response = deferred_result(self.backend(fake).send(request))

        self.assertEqual(response.status, 418)
        self.assertEqual(response.reason, "I'm a teapot")
        self.assertEqual(response.http_version, "HTTP/1.1")
        self.assertEqual(response.headers.get_all("Set-Cookie"), ["a=1", "b=2"])
        self.assertEqual(response.headers["X-One"], "1")
        self.assertEqual(response.body_bytes(), b"short and stout")
        self.assertIs(response.request, request)

    def test_request_conversion(self) -> None:
        """
        Test method/URI bytes, header lines and the missing body producer.
        """
        backend = self.backend(FakeTwistedResponse())
        request = Request("https://api.example.com/items", "POST", headers=[("X-A", ["1", "2"])])
        deferred_result(backend.send(request))

        method, uri, headers, producer = self.agent.calls[0]
        self.assertEqual(method, b"POST")
        self.assertEqual(uri, b"https://api.example.com/items")
        self.assertEqual(headers.getRawHeaders("X-A"), ["1", "2"])
        self.assertIsNone(producer)

    def test_request_body_becomes_a_producer(self) -> None:
        """
        Test that a request body is wrapped as an IBodyProducer with the
        right length.
        """
        backend = self.backend(FakeTwistedResponse())
        deferred_result(backend.send(Request("https://x.example/", "PUT", body=b"1234")))
        producer = self.agent.calls[0][3]
        self.assertIsInstance(producer, _RequestBodyProducer)
        self.assertEqual(producer.length, 4)

    def framing(
        self, body: Any, **headers: str
    ) -> "tuple[Any, list[str] | None, list[str] | None]":
        """
        Send an upload through the fake agent.

        :param body: the request body
        :param headers: request headers, with ``_`` for ``-``
        :return: the length of the body producer the agent got, and the
                 ``Content-Length`` and ``Transfer-Encoding`` lines
                 among the headers it got
        """
        named = {name.replace("_", "-"): value for name, value in headers.items()}
        backend = self.backend(FakeTwistedResponse())
        request = Request("https://x.example/", "PUT", headers=named, body=body)
        deferred_result(backend.send(request))
        sent, producer = self.agent.calls[0][2:4]
        return (
            producer.length,
            sent.getRawHeaders("Content-Length"),
            sent.getRawHeaders("Transfer-Encoding"),
        )

    def test_a_body_is_framed_by_its_producer(self) -> None:
        """
        Test the usual case: the producer's length is what Twisted
        announces — a number, or "unknown" for a chunked body — and no
        framing header is handed over next to it.
        """
        spool = SpooledBody()
        self.addCleanup(spool.close)
        spool.write(b"abcde")
        self.assertEqual(self.framing(spool), (5, None, None))
        unsized = IterableBody(iter([b"abc", b"de"]))
        self.assertEqual(self.framing(unsized), (UNKNOWN_LENGTH, None, None))

    def test_a_request_can_ask_for_chunked(self) -> None:
        """
        Test a request with a ``Transfer-Encoding`` header of its own:
        the body is sent chunked though its length is known, and Twisted
        alone writes the header (two lines of it would not be chunked
        encoding any more).
        """
        self.assertEqual(
            self.framing(b"abcde", Transfer_Encoding="chunked"), (UNKNOWN_LENGTH, None, None)
        )

    def test_a_length_the_request_sets_is_used(self) -> None:
        """
        Test a request with a ``Content-Length`` of its own: it is the
        length Twisted announces — also where the body cannot say — and
        the line is not sent a second time.
        """
        unsized = IterableBody(iter([b"abc", b"de"]))
        self.assertEqual(self.framing(unsized, Content_Length="5"), (5, None, None))
        self.assertEqual(self.framing(b"abcde", Content_Length="5"), (5, None, None))

    def test_headers_of_a_request_without_a_body_are_untouched(self) -> None:
        """
        Test that the rule is about bodies: without one, nothing is
        left out.
        """
        backend = self.backend(FakeTwistedResponse())
        request = Request("https://x.example/", "POST", headers={"Content-Length": "0"})
        deferred_result(backend.send(request))
        sent, producer = self.agent.calls[0][2:4]
        self.assertIsNone(producer)
        self.assertEqual(sent.getRawHeaders("Content-Length"), ["0"])

    def test_non_ascii_urls_are_encoded(self) -> None:
        """
        Test IDNA and percent-encoding on the wire.
        """
        backend = self.backend(FakeTwistedResponse())
        deferred_result(backend.send(Request("https://bücher.example/a b")))
        uri = self.agent.calls[0][1]
        self.assertEqual(uri, b"https://xn--bcher-kva.example/a%20b")

    def test_failures_are_translated(self) -> None:
        """
        Test that twisted transport failures surface as TransportError
        with the original chained.
        """
        original = DNSLookupError("no such host")
        backend = self.backend(Failure(original))  # type: ignore[no-untyped-call]
        with self.assertRaises(TransportError) as caught:
            deferred_result(backend.send(Request("https://nope.example/")))
        self.assertIs(caught.exception.__cause__, original)

    def test_transmission_and_response_failures_are_translated(self) -> None:
        """
        Test that a connection lost while the request is written
        (``RequestTransmissionFailed``) is translated like one lost
        while the response is read (``ResponseFailed``) — and that
        either one wrapping a timeout becomes a TimeoutError.
        """
        for wrapper in (RequestTransmissionFailed, ResponseFailed):
            with self.subTest(wrapper=wrapper.__name__):
                lost = wrapper([Failure(ConnectionLost("reset"))])  # type: ignore[no-untyped-call]
                backend = self.backend(Failure(lost))  # type: ignore[no-untyped-call]
                with self.assertRaises(TransportError) as caught:
                    deferred_result(backend.send(Request("https://api.example.com/")))
                self.assertNotIsInstance(caught.exception, TimeoutError)
                self.assertIs(caught.exception.__cause__, lost)

                slow = wrapper([Failure(TCPTimedOutError())])  # type: ignore[no-untyped-call]
                backend = self.backend(Failure(slow))  # type: ignore[no-untyped-call]
                with self.assertRaises(TimeoutError):
                    deferred_result(backend.send(Request("https://api.example.com/")))

    def test_timeout_via_the_clock(self) -> None:
        """
        Test that a hanging request times out through the reactor clock
        and surfaces as the library's TimeoutError.
        """
        hanging: "Deferred[Any]" = Deferred()
        backend = self.backend(hanging, timeout=5)
        deferred = backend.send(Request("https://slow.example/"))

        self.clock.advance(6)

        with self.assertRaises(TimeoutError):
            deferred_result(deferred)

    def test_a_number_is_connect_and_read(self) -> None:
        """
        Test what a plain number means — as on every backend, the time
        to connect and the longest silence of the server — and the
        default of 30 seconds for both.
        """
        from twisted.internet import reactor

        created = TwistedBackend(reactor=reactor, timeout=5, follow_redirects=False)
        self.assertEqual(created._timeout, Timeout(connect=5, read=5))
        default = TwistedBackend(reactor=reactor, follow_redirects=False)
        self.assertEqual(default._timeout, Timeout(connect=30, read=30))
        self.assertEqual(twisted_backend.DEFAULT_TIMEOUT, Timeout(connect=30, read=30))

    def test_with_an_agent_passed_in_a_number_is_the_read_timeout(self) -> None:
        """
        Test the same with an agent the backend did not create: it
        cannot make that agent connect any faster, so the number (and
        the default) limits the silence only — and ``None`` nothing.
        """
        import math

        backend = self.backend(Deferred(), timeout=5)
        self.assertEqual(backend._timeout, Timeout(read=5))
        default = TwistedBackend(agent=FakeAgent(Deferred()), reactor=Clock())
        self.assertEqual(default._timeout, Timeout(read=30))
        unlimited = self.backend(Deferred(), timeout=None)
        self.assertEqual(
            unlimited._timeout, Timeout(connect=math.inf, read=math.inf, total=math.inf)
        )

    def test_a_request_sets_its_own_total(self) -> None:
        """
        Test the request's own timeout: its total replaces the
        backend's, shorter and longer — and ``math.inf`` lifts it.
        """
        import math

        class Hanging:
            """An agent that never answers — each request its own Deferred."""

            def request(self, *args: Any, **kwargs: Any) -> "Deferred[Any]":
                return Deferred()

        self.clock = Clock()
        backend = TwistedBackend(agent=Hanging(), reactor=self.clock, timeout=Timeout(total=5))
        hasty = RequestOptions(timeout=Timeout(total=1)).apply(Request("https://slow.example/"))
        patient = RequestOptions(timeout=Timeout(total=60)).apply(Request("https://slow.example/"))
        endless = RequestOptions(timeout=Timeout(total=math.inf)).apply(
            Request("https://slow.example/")
        )
        plain = Request("https://slow.example/")
        sent = [backend.send(request) for request in (hasty, plain, patient, endless)]

        self.clock.advance(2)
        self.assertEqual([deferred.called for deferred in sent], [True, False, False, False])
        with self.assertRaises(TimeoutError):
            deferred_result(sent[0])
        self.clock.advance(4)
        self.assertEqual([deferred.called for deferred in sent], [True, True, False, False])
        self.clock.advance(60)
        self.assertEqual([deferred.called for deferred in sent], [True, True, True, False])

    def test_read_ends_the_wait_for_the_headers(self) -> None:
        """
        Test a server that does not answer: the read timeout ends the
        wait — at the timeout, not before — the request is cancelled,
        and the send fails with the library's TimeoutError.
        """
        cancelled: list[bool] = []
        hanging: "Deferred[Any]" = Deferred(lambda _: cancelled.append(True))
        backend = self.backend(hanging, timeout=Timeout(read=5))
        sent = backend.send(Request("https://slow.example/"))

        self.clock.advance(4.9)
        self.assertFalse(sent.called)
        self.clock.advance(0.2)
        with self.assertRaisesRegex(TimeoutError, "sent nothing"):
            deferred_result(sent)
        self.assertEqual(cancelled, [True])
        self.assertEqual(self.clock.getDelayedCalls(), [])

    def test_an_answer_ends_the_wait(self) -> None:
        """
        Test that nothing is left on the clock when the response has
        arrived: no timer that would fire into a finished request.
        """
        backend = self.backend(FakeTwistedResponse(body=b"ok"), timeout=Timeout(read=5, total=9))
        self.assertEqual(deferred_result(backend.send(Request("https://x.example/"))).body, b"ok")
        self.assertEqual(self.clock.getDelayedCalls(), [])

    def test_the_wait_for_the_headers_allows_for_connecting(self) -> None:
        """
        Test a request without a body on an agent the backend created:
        Twisted does not tell when the connection stands, so the time
        the agent may take to connect is added to the wait — a slow
        connection must not be taken for a silent server.
        """
        self.clock = Clock()
        backend = TwistedBackend(reactor=self.clock, timeout=Timeout(connect=3, read=5))
        backend._agent = FakeAgent(Deferred())
        sent = backend.send(Request("https://slow.example/"))

        self.clock.advance(7.9)
        self.assertFalse(sent.called)
        self.clock.advance(0.2)
        with self.assertRaises(TimeoutError):
            deferred_result(sent)

    def test_with_a_body_the_wait_begins_when_it_is_written(self) -> None:
        """
        Test a request with a body: an upload may take as long as it
        takes, and the silence of the server is counted from the moment
        the body has been written — exactly, also on a created agent.
        """
        self.clock = Clock()
        backend = TwistedBackend(reactor=self.clock, timeout=Timeout(connect=3, read=5))
        self.agent = FakeAgent(Deferred())
        backend._agent = self.agent
        sent = backend.send(Request("https://slow.example/", "PUT", body=b"abc"))

        self.clock.advance(600)  # still uploading
        self.assertFalse(sent.called)
        producer = self.agent.calls[0][3]
        producer._done(None)  # what the write loop reports at its end
        self.clock.advance(4.9)
        self.assertFalse(sent.called)
        self.clock.advance(0.2)
        with self.assertRaises(TimeoutError):
            deferred_result(sent)

    def test_a_response_before_the_end_of_the_upload_is_not_timed(self) -> None:
        """
        Test a server that answers while the body is still being
        written: the write ending afterwards must not start a wait for
        a response that is there already.
        """
        pending: "Deferred[Any]" = Deferred()
        backend = self.backend(pending, timeout=Timeout(read=5))
        sent = backend.send(Request("https://x.example/", "PUT", body=b"abc"))
        pending.callback(FakeTwistedResponse(code=413))
        self.assertEqual(deferred_result(sent).status, 413)

        self.agent.calls[0][3]._done(None)
        self.assertEqual(self.clock.getDelayedCalls(), [])

    def test_a_request_sets_its_own_read_timeout(self) -> None:
        """
        Test the request's own read timeout: it replaces the backend's,
        and ``math.inf`` lifts it.
        """
        import math

        class Hanging:
            """An agent that never answers — each request its own Deferred."""

            def request(self, *args: Any, **kwargs: Any) -> "Deferred[Any]":
                return Deferred()

        self.clock = Clock()
        backend = TwistedBackend(agent=Hanging(), reactor=self.clock, timeout=5)
        hasty = RequestOptions(timeout=Timeout(read=1)).apply(Request("https://slow.example/"))
        endless = RequestOptions(timeout=Timeout(read=math.inf)).apply(
            Request("https://slow.example/")
        )
        sent = [
            backend.send(request) for request in (hasty, Request("https://x.example/"), endless)
        ]

        self.clock.advance(2)
        self.assertEqual([deferred.called for deferred in sent], [True, False, False])
        self.clock.advance(4)
        self.assertEqual([deferred.called for deferred in sent], [True, True, False])
        self.clock.advance(3600)
        self.assertEqual([deferred.called for deferred in sent], [True, True, False])
        for deferred in sent[:2]:
            with self.assertRaises(TimeoutError):
                deferred_result(deferred)

    def test_another_failure_is_not_turned_into_a_timeout(self) -> None:
        """
        Test that only the request the wait itself gave up becomes a
        timeout: a connection that fails in time keeps its error.
        """
        pending: "Deferred[Any]" = Deferred()
        backend = self.backend(pending, timeout=Timeout(read=5))
        sent = backend.send(Request("https://nope.example/"))
        pending.errback(Failure(DNSLookupError("no such host")))  # type: ignore[no-untyped-call]
        with self.assertRaises(TransportError) as caught:
            deferred_result(sent)
        self.assertNotIsInstance(caught.exception, TimeoutError)
        self.assertEqual(self.clock.getDelayedCalls(), [])

    def test_the_connect_timeout_belongs_to_the_agent(self) -> None:
        """
        Test the connect part: it is given to the agent the backend
        creates, refused together with an agent that was passed in, and
        cannot be changed per request.
        """
        from twisted.internet import reactor

        created = TwistedBackend(
            reactor=reactor, timeout=Timeout(connect=3, total=30), follow_redirects=False
        )
        # Any: the agent's attributes are not for the type checker
        agent: Any = created._agent
        self.assertEqual(agent._endpointFactory._connectTimeout, 3)
        default: Any = TwistedBackend(reactor=reactor, follow_redirects=False)._agent
        self.assertEqual(default._endpointFactory._connectTimeout, 30)
        unlimited: Any = TwistedBackend(reactor=reactor, timeout=None, follow_redirects=False)
        self.assertIsNone(unlimited._agent._endpointFactory._connectTimeout)

        with self.assertRaisesRegex(ValueError, "an agent that was passed in"):
            self.backend(Deferred(), timeout=Timeout(connect=3))

        backend = self.backend(Deferred(), timeout=5)
        request = RequestOptions(timeout=Timeout(connect=1)).apply(Request("https://x.example/"))
        with self.assertRaisesRegex(ValueError, "cannot change the connect timeout per request"):
            deferred_result(backend.send(request))

    def test_runner_waits_on_the_backends_reactor(self) -> None:
        """
        Test that portable code run on this backend sleeps on the
        reactor the backend was given, not on the global one.
        """
        backend = self.backend(Deferred())
        self.assertIs(backend.runner.reactor, self.clock)

    def test_agent_construction_honors_follow_redirects(self) -> None:
        """
        Test that created agents are wrapped in a RedirectAgent (or not).
        """
        from twisted.internet import reactor

        following = TwistedBackend(reactor=reactor)
        self.assertIsInstance(following._agent, RedirectAgent)

        plain = TwistedBackend(reactor=reactor, follow_redirects=False)
        self.assertNotIsInstance(plain._agent, RedirectAgent)


class HeaderConversionTestCase(unittest.TestCase):
    """
    tests for :py:func:`action0.client.backends.twisted._twisted_headers`
    """

    def test_lines_survive_conversion(self) -> None:
        """
        Test that repeated lines and casing reach twisted's Headers.
        """
        request = Request(
            "https://example.com/", headers=[("X-A", ["1", "2"]), ("Content-Type", "text/x")]
        )
        headers = _twisted_headers(request)
        self.assertEqual(headers.getRawHeaders("X-A"), ["1", "2"])
        self.assertEqual(headers.getRawHeaders("content-type"), ["text/x"])

    def test_the_framing_header_twisted_writes_is_left_out(self) -> None:
        """
        Test the line Twisted writes itself for a request with a body:
        the request's own would be sent in addition, so it is left out —
        whichever of the two Twisted writes, and only that one.
        """
        sized = Request("https://example.com/", headers={"Content-Length": "5", "X-A": "1"})
        headers = _twisted_headers(sized, "content-length")
        self.assertFalse(headers.hasHeader("Content-Length"))
        self.assertEqual(headers.getRawHeaders("X-A"), ["1"])
        chunked = Request("https://example.com/", headers={"Transfer-Encoding": " Chunked "})
        self.assertFalse(
            _twisted_headers(chunked, "transfer-encoding").hasHeader("Transfer-Encoding")
        )
        # without a body Twisted frames nothing: the headers stay whole
        self.assertEqual(_twisted_headers(sized).getRawHeaders("Content-Length"), ["5"])

    def test_what_twisted_does_not_write_is_passed_on(self) -> None:
        """
        Test the lines that stay: a transfer encoding beyond plain
        "chunked" (leaving it out would drop the other encoding), and a
        ``Content-Length`` that is no number next to a chunked body —
        both for the server to judge.
        """
        encoded = Request("https://example.com/", headers={"Transfer-Encoding": "gzip, chunked"})
        headers = _twisted_headers(encoded, "transfer-encoding")
        self.assertEqual(headers.getRawHeaders("Transfer-Encoding"), ["gzip, chunked"])
        odd = Request("https://example.com/", headers={"Content-Length": "many"})
        headers = _twisted_headers(odd, "transfer-encoding")
        self.assertEqual(headers.getRawHeaders("Content-Length"), ["many"])


class ConsumerStub:
    """Collects everything written to it."""

    def __init__(self) -> None:
        self.written: list[bytes] = []

    def write(self, data: bytes) -> None:
        self.written.append(data)


class RequestBodyProducerTestCase(unittest.TestCase):
    """
    tests for :py:class:`action0.client.backends.twisted._RequestBodyProducer`
    """

    def test_known_length(self) -> None:
        """
        Test that a sized body advertises its length.
        """
        self.assertEqual(_RequestBodyProducer(BytesBody(b"12345"), 5).length, 5)

    def test_unknown_length(self) -> None:
        """
        Test that an unsized body advertises UNKNOWN_LENGTH (chunked).
        """
        producer = _RequestBodyProducer(IterableBody([b"a", b"b"]), None)
        self.assertIs(producer.length, UNKNOWN_LENGTH)

    def test_write_loop_writes_all_chunks(self) -> None:
        """
        Test the cooperative write loop chunk by chunk.
        """
        producer = _RequestBodyProducer(IterableBody([b"a", b"b", b"c"]), None)
        consumer = ConsumerStub()
        steps = list(producer._write(consumer))
        self.assertEqual(consumer.written, [b"a", b"b", b"c"])
        self.assertEqual(len(steps), 3)

    def test_stopped_filters_task_stopped(self) -> None:
        """
        Test that stopping is not treated as an error, other failures are.
        """
        self.assertIsNone(
            _RequestBodyProducer._stopped(Failure(TaskStopped()))  # type: ignore[no-untyped-call]
        )
        boom = Failure(RuntimeError("boom"))  # type: ignore[no-untyped-call]
        self.assertIs(_RequestBodyProducer._stopped(boom), boom)

    def test_lifecycle_without_task_is_a_noop(self) -> None:
        """
        Test pause/resume/stop before production started.
        """
        producer = _RequestBodyProducer(BytesBody(b"x"), 1)
        producer.pauseProducing()
        producer.resumeProducing()
        producer.stopProducing()


class ManualTwistedResponse(FakeTwistedResponse):
    """
    A response whose body the test delivers by hand, chunk by chunk,
    through the protocol the backend registered.
    """

    protocol: Any = None

    transport_class: Any = None
    """The transport to give the protocol (a ``RecordingTransport`` if
    not set)."""

    def deliverBody(self, protocol: Any) -> None:
        self.protocol = protocol
        self.transport = (self.transport_class or RecordingTransport)()
        protocol.makeConnection(self.transport)

    def data(self, chunk: bytes) -> None:
        """Deliver a chunk of the body."""
        self.protocol.dataReceived(chunk)

    def end(self, reason: "Exception | None" = None) -> None:
        """End the body: completely by default, or with the given reason."""
        self.protocol.connectionLost(Failure(reason or ResponseDone("done")))  # type: ignore[no-untyped-call]


class RecordingTransport:
    """The transport of a body protocol, recording what is asked of it."""

    def __init__(self) -> None:
        self.events: list[str] = []

    def pauseProducing(self) -> None:
        self.events.append("pause")

    def resumeProducing(self) -> None:
        self.events.append("resume")

    def abortConnection(self) -> None:
        self.events.append("abort")


class ProxyTransport:
    """
    What a body protocol really gets from Twisted: the proxy for the
    producer side of the connection — which cannot abort, only stop.
    """

    def __init__(self) -> None:
        self.events: list[str] = []

    def pauseProducing(self) -> None:
        self.events.append("pause")

    def resumeProducing(self) -> None:
        self.events.append("resume")

    def stopProducing(self) -> None:
        self.events.append("stop")


class FakeThreadPool:
    """
    A thread pool that runs nothing by itself: the test decides when a
    submitted call "finishes" — so everything that can happen during a
    write is testable deterministically.
    """

    def __init__(self) -> None:
        self.calls: "list[tuple[Callable[..., None], Callable[..., Any], tuple[Any, ...]]]" = []

    def callInThreadWithCallback(
        self, on_result: "Callable[..., None]", function: "Callable[..., Any]", *args: Any
    ) -> None:
        self.calls.append((on_result, function, args))

    def run_next(self) -> None:
        """Run the oldest submitted call and report its outcome."""
        on_result, function, args = self.calls.pop(0)
        try:
            result = function(*args)
        except Exception:
            on_result(False, Failure())  # type: ignore[no-untyped-call]
        else:
            on_result(True, result)


class ThreadedClock(Clock):
    """A test clock that also offers the thread-pool side of a reactor."""

    def __init__(self) -> None:
        super().__init__()
        self.pool = FakeThreadPool()

    def getThreadPool(self) -> FakeThreadPool:
        return self.pool

    def callFromThread(self, function: "Callable[..., Any]", *args: Any) -> None:
        function(*args)


class SpooledBodyTestCase(unittest.TestCase):
    """
    tests for the preloaded and the spooled body mode of
    :py:class:`action0.client.backends.twisted.TwistedBackend`
    """

    URL = "https://api.example.com/feed"

    def request(self, mode: BodyMode = BodyMode.SPOOL, **options: Any) -> Request:
        """
        A request asking for the given body mode.

        :param mode: the body mode
        :param options: further :py:class:`RequestOptions` fields
        :return: the request
        """
        return RequestOptions(body=mode, **options).apply(Request(self.URL))

    def start(
        self, max_memory: int = 4, timeout: "float | Timeout | None" = None
    ) -> "tuple[ManualTwistedResponse, ThreadedClock, list[Any]]":
        """
        Send a spooling request whose body the test delivers by hand, on
        a clock with a (manually driven) thread pool.

        :param max_memory: the spool's memory threshold
        :param timeout: the backend timeout
        :return: the response to feed, the clock, and the list the
                 outcome (a Response or a Failure) is appended to
        """
        fake = ManualTwistedResponse(headers=[("Content-Type", "application/octet-stream")])
        clock = ThreadedClock()
        backend = TwistedBackend(agent=FakeAgent(fake), reactor=clock, timeout=timeout)
        outcome: list[Any] = []
        backend.send(self.request(spool_max_memory=max_memory)).addBoth(outcome.append)
        return fake, clock, outcome

    def recorded_spools(self) -> list[SpooledBody]:
        """
        Record the spools the backend creates for the rest of the test.

        :return: the list the spools are appended to
        """
        spools: list[SpooledBody] = []
        real = _body.new_spool

        def recording(request: Request) -> SpooledBody:
            spools.append(real(request))
            return spools[-1]

        patcher = mock.patch.object(twisted_backend, "new_spool", recording)
        patcher.start()
        self.addCleanup(patcher.stop)
        return spools

    def test_spooled_body(self) -> None:
        """
        Test that a request asking for a spool gets a SpooledBody with
        the whole body, and that the rest of the response is converted
        as usual.
        """
        fake = FakeTwistedResponse(code=206, phrase=b"Partial Content", body=b"spooled data")
        backend = TwistedBackend(agent=FakeAgent(fake), reactor=Clock())
        response = deferred_result(backend.send(self.request()))

        self.assertEqual(response.status, 206)
        body = response.body
        assert isinstance(body, SpooledBody)
        self.assertFalse(body.rolled)
        self.assertEqual(response.body_bytes(), b"spooled data")
        response.close()
        self.assertTrue(body.closed)

    def test_reactor_without_threads_writes_inline(self) -> None:
        """
        Test that on a reactor without a thread pool (a plain test clock)
        the body still reaches the temporary file.
        """
        fake = FakeTwistedResponse(body=b"spooled data")
        backend = TwistedBackend(agent=FakeAgent(fake), reactor=Clock())
        with deferred_result(backend.send(self.request(spool_max_memory=4))) as response:
            body = response.body
            assert isinstance(body, SpooledBody)
            self.assertTrue(body.rolled)
            self.assertEqual(response.body_bytes(), b"spooled data")

    def test_preload_stays_the_default(self) -> None:
        """
        Test that without options (or with PRELOAD) the body is bytes.
        """
        for request in (Request(self.URL), self.request(BodyMode.PRELOAD)):
            fake = FakeTwistedResponse(body=b"plain")
            backend = TwistedBackend(agent=FakeAgent(fake), reactor=Clock())
            self.assertEqual(deferred_result(backend.send(request)).body, b"plain")

    def test_disk_writes_run_in_the_thread_pool(self) -> None:
        """
        Test the no-blocking strategy step by step: in-memory chunks are
        written inline; from the rollover on, writes go to the thread
        pool with the transport paused, data arriving meanwhile is
        batched into the next write, and the transport resumes when the
        writes have caught up.
        """
        fake, clock, outcome = self.start(max_memory=4)

        fake.data(b"abcd")  # fits in memory
        self.assertEqual(clock.pool.calls, [])
        self.assertEqual(fake.transport.events, [])

        fake.data(b"ef")  # exceeds the threshold: a threaded write
        self.assertEqual(len(clock.pool.calls), 1)
        self.assertEqual(fake.transport.events, ["pause"])

        fake.data(b"gh")  # arrives during the write: waits its turn
        fake.data(b"ij")
        self.assertEqual(len(clock.pool.calls), 1)

        clock.pool.run_next()  # the first write is done: the batch follows
        self.assertEqual(len(clock.pool.calls), 1)
        self.assertEqual(clock.pool.calls[0][2], (b"ghij",))
        self.assertEqual(fake.transport.events, ["pause"])

        clock.pool.run_next()  # caught up
        self.assertEqual(fake.transport.events, ["pause", "resume"])
        self.assertEqual(outcome, [])

        fake.end()
        response = outcome[0]
        assert isinstance(response, Response)
        body = response.body
        assert isinstance(body, SpooledBody)
        self.assertTrue(body.rolled)
        self.assertEqual(response.body_bytes(), b"abcdefghij")
        response.close()

    def test_response_ending_during_a_write_waits_for_it(self) -> None:
        """
        Test that the Deferred fires only when the last write has landed,
        although the response ended before.
        """
        fake, clock, outcome = self.start(max_memory=0)
        fake.data(b"abc")
        fake.end()
        self.assertEqual(outcome, [])

        clock.pool.run_next()
        response = outcome[0]
        assert isinstance(response, Response)
        with response:
            self.assertEqual(response.body_bytes(), b"abc")

    def test_incomplete_response_fails_and_discards_the_spool(self) -> None:
        """
        Test that a connection lost midway fails the Deferred with a
        TransportError and closes the half-filled spool.
        """
        spools = self.recorded_spools()
        fake, _clock, outcome = self.start(max_memory=1024)
        fake.data(b"abc")
        fake.end(ConnectionLost("gone"))

        failure = outcome[0]
        assert isinstance(failure, Failure)
        self.assertIsInstance(failure.value, TransportError)
        self.assertTrue(spools[0].closed)

    def test_body_delimited_by_the_connection_end_is_complete(self) -> None:
        """
        Test that PotentialDataLoss — a body without Content-Length,
        ended by closing the connection — counts as complete, like for
        preloaded bodies.
        """
        fake, _clock, outcome = self.start(max_memory=1024)
        fake.data(b"abc")
        fake.end(PotentialDataLoss())
        response = outcome[0]
        assert isinstance(response, Response)
        with response:
            self.assertEqual(response.body_bytes(), b"abc")

    def test_preloaded_body_delimited_by_the_connection_end_is_complete(self) -> None:
        """
        Test the same in the default mode: such a body must not fail
        the send — while a connection that is really lost still does.
        """
        fake = ManualTwistedResponse()
        backend = TwistedBackend(agent=FakeAgent(fake), reactor=Clock())
        sent = backend.send(Request("https://api.example.com/old-style"))
        fake.data(b"hel")
        fake.data(b"lo")
        fake.end(PotentialDataLoss())
        response = deferred_result(sent)
        self.assertEqual(response.status, 200)
        self.assertEqual(response.body_bytes(), b"hello")

        fake = ManualTwistedResponse()
        backend = TwistedBackend(agent=FakeAgent(fake), reactor=Clock())
        sent = backend.send(Request("https://api.example.com/cut-off"))
        fake.data(b"hel")
        fake.end(ConnectionLost("gone"))
        with self.assertRaises(TransportError):
            deferred_result(sent)

    def test_timeout_while_spooling_aborts_the_connection(self) -> None:
        """
        Test that a total also covers the body: it aborts the
        connection, discards the spool and fails with a TimeoutError.
        Data still trickling in is ignored.
        """
        spools = self.recorded_spools()
        fake, clock, outcome = self.start(max_memory=1024, timeout=Timeout(total=5.0))
        fake.data(b"abc")
        clock.advance(5.0)

        failure = outcome[0]
        assert isinstance(failure, Failure)
        self.assertIsInstance(failure.value, TimeoutError)
        self.assertEqual(fake.transport.events, ["abort"])
        self.assertTrue(spools[0].closed)

        fake.data(b"late")
        fake.end()
        self.assertEqual(len(outcome), 1)

    def test_timeout_during_a_write_closes_the_spool_afterwards(self) -> None:
        """
        Test that a spool being written to by a worker thread is not
        closed under it: the cancellation waits for the write to return.
        """
        spools = self.recorded_spools()
        fake, clock, outcome = self.start(max_memory=0, timeout=Timeout(total=5.0))
        fake.data(b"abc")
        clock.advance(5.0)
        self.assertIsInstance(outcome[0].value, TimeoutError)
        self.assertFalse(spools[0].closed)

        clock.pool.run_next()
        self.assertTrue(spools[0].closed)

    def test_failed_write_fails_the_response(self) -> None:
        """
        Test that an error of the file write (here: the directory for the
        temporary file does not exist) aborts the connection and fails
        the Deferred with that error.
        """
        fake = ManualTwistedResponse()
        clock = ThreadedClock()
        backend = TwistedBackend(agent=FakeAgent(fake), reactor=clock, timeout=None)
        request = self.request(spool_max_memory=0, spool_dir="/nonexistent/spool/dir")
        outcome: list[Any] = []
        backend.send(request).addBoth(outcome.append)

        fake.data(b"abc")
        clock.pool.run_next()

        failure = outcome[0]
        assert isinstance(failure, Failure)
        self.assertIsInstance(failure.value, FileNotFoundError)
        self.assertEqual(fake.transport.events, ["pause", "abort"])

    def test_silence_while_spooling_fails_the_response(self) -> None:
        """
        Test the read timeout on a spooled body: data that keeps coming
        keeps the response alive beyond the timeout; a silence of that
        length ends it — connection dropped, spool discarded, what comes
        later ignored.
        """
        spools = self.recorded_spools()
        fake, clock, outcome = self.start(max_memory=1024, timeout=Timeout(read=5))
        for _ in range(3):
            fake.data(b"abc")
            clock.advance(4)
        self.assertEqual(outcome, [])

        clock.advance(1.1)
        failure = outcome[0]
        assert isinstance(failure, Failure)
        self.assertIsInstance(failure.value, TimeoutError)
        self.assertEqual(fake.transport.events, ["abort"])
        self.assertTrue(spools[0].closed)

        fake.data(b"late")
        fake.end()
        self.assertEqual(len(outcome), 1)
        self.assertEqual(clock.getDelayedCalls(), [])

    def test_a_slow_disk_is_not_a_silent_server(self) -> None:
        """
        Test that the read timeout does not run while the protocol
        itself holds the connection back for a file write: however long
        the disk takes, the response does not time out — and the watch
        is back on when the transport is.
        """
        fake, clock, outcome = self.start(max_memory=0, timeout=Timeout(read=5))
        fake.data(b"abc")  # a threaded write: the transport is paused
        fake.data(b"def")  # was on its way already
        clock.advance(600)
        self.assertEqual(outcome, [])

        clock.pool.run_next()
        clock.pool.run_next()
        self.assertEqual(fake.transport.events, ["pause", "resume"])
        clock.advance(4.9)
        self.assertEqual(outcome, [])
        clock.advance(0.2)
        self.assertIsInstance(outcome[0].value, TimeoutError)

    def test_silence_while_preloading_fails_the_response(self) -> None:
        """
        Test the read timeout on a preloaded body: the first piece has
        to come in time, and every further one.
        """
        for pieces in (0, 2):
            with self.subTest(pieces=pieces):
                fake = ManualTwistedResponse()
                clock = Clock()
                backend = TwistedBackend(
                    agent=FakeAgent(fake), reactor=clock, timeout=Timeout(read=5)
                )
                outcome: list[Any] = []
                backend.send(Request(self.URL)).addBoth(outcome.append)
                for _ in range(pieces):
                    fake.data(b"abc")
                    clock.advance(4)
                self.assertEqual(outcome, [])

                clock.advance(5.1)
                failure = outcome[0]
                assert isinstance(failure, Failure)
                self.assertIsInstance(failure.value, TimeoutError)
                self.assertIn("sent nothing", str(failure.value))
                self.assertEqual(fake.transport.events, ["abort"])
                fake.end()  # what Twisted reports after the abort
                self.assertEqual(clock.getDelayedCalls(), [])

    def test_a_total_while_preloading_drops_the_connection(self) -> None:
        """
        Test that a total ending while the body is read does not leave
        the download running: the connection is dropped. (Twisted's own
        ``readBody`` cannot do that on a real connection.)
        """
        fake = ManualTwistedResponse()
        clock = Clock()
        backend = TwistedBackend(agent=FakeAgent(fake), reactor=clock, timeout=Timeout(total=5))
        sent = backend.send(Request(self.URL))
        fake.data(b"abc")
        clock.advance(5)
        with self.assertRaises(TimeoutError):
            deferred_result(sent)
        self.assertEqual(fake.transport.events, ["abort"])

    def test_a_connection_that_cannot_abort_is_stopped(self) -> None:
        """
        Test dropping the connection through the transport Twisted
        really hands to a body protocol — it has no ``abortConnection``.
        """
        fake = ManualTwistedResponse()
        fake.transport_class = ProxyTransport
        clock = Clock()
        backend = TwistedBackend(agent=FakeAgent(fake), reactor=clock, timeout=Timeout(read=5))
        sent = backend.send(self.request())
        clock.advance(5)
        with self.assertRaises(TimeoutError):
            deferred_result(sent)
        self.assertEqual(fake.transport.events, ["stop"])


class StreamedBodyTestCase(unittest.TestCase):
    """
    tests for the streamed body mode of
    :py:class:`action0.client.backends.twisted.TwistedBackend`: the body
    is read in a coroutine while the test delivers it by hand
    """

    def start(
        self, timeout: "float | Timeout | None" = None, buffer: "int | None" = None
    ) -> "tuple[ManualTwistedResponse, Clock, Response]":
        """
        Send a request for a streamed body.

        :param timeout: the backend timeout
        :param buffer: the backend's ``stream_buffer``, if not the default
        :return: the Twisted response to feed, the clock, and the
                 response the send fired with
        """
        fake = ManualTwistedResponse(headers=[("Content-Type", "text/plain")])
        clock = Clock()
        backend = TwistedBackend(agent=FakeAgent(fake), reactor=clock, timeout=timeout)
        if buffer is not None:
            backend.stream_buffer = buffer
        request = RequestOptions(body=BodyMode.STREAM).apply(Request("https://api.example.com/"))
        return fake, clock, deferred_result(backend.send(request))

    def read(self, response: Response) -> "tuple[list[bytes], Deferred[None]]":
        """
        Start reading a streamed body in a coroutine.

        :param response: the response
        :return: the list the chunks are appended to as they are read,
                 and the Deferred of the coroutine — firing at the end
                 of the body, failing with what the read raised
        """
        chunks: list[bytes] = []

        async def consume() -> None:
            producer = response.body_producer()
            assert producer is not None
            async for chunk in producer.achunks():
                chunks.append(chunk)

        return chunks, ensureDeferred(consume())

    def test_streaming_can_be_the_default_of_the_backend(self) -> None:
        """
        Test ``stream=True``: bodies are streamed unless the request
        says otherwise.
        """
        for request, streamed in (
            (Request("https://api.example.com/"), True),
            (
                RequestOptions(body=BodyMode.PRELOAD).apply(Request("https://api.example.com/")),
                False,
            ),
        ):
            with self.subTest(streamed=streamed):
                fake = FakeTwistedResponse(body=b"abc")
                backend = TwistedBackend(agent=FakeAgent(fake), reactor=Clock(), stream=True)
                response = deferred_result(backend.send(request))
                self.assertEqual(isinstance(response.body, AsyncIterableBody), streamed)
                read = deferred_result(ensureDeferred(response.abody_bytes()))
                self.assertEqual(read, b"abc")

    def test_saving_to_a_file_needs_a_spool_here(self) -> None:
        """
        Pin a limit of the streamed mode on Twisted: ``asave_body()``
        does its file writes in worker threads of asyncio or trio, and
        says so when neither is running. (``BodyMode.SPOOL`` writes the
        file in the reactor's thread pool.)
        """
        import tempfile
        from pathlib import Path

        fake, _clock, response = self.start()
        with tempfile.TemporaryDirectory() as directory:
            saving = ensureDeferred(response.asave_body(Path(directory) / "body.bin"))
            fake.data(b"abc")
            fake.end()
            with self.assertRaises(RuntimeError):
                deferred_result(saving)

    def test_send_fires_with_the_headers(self) -> None:
        """
        Test that the response is there before any of its body: status
        and headers can be looked at, the body is a producer for
        ``async for``.
        """
        fake, _clock, response = self.start()
        self.assertEqual(response.status, 200)
        self.assertEqual(response.headers["Content-Type"], "text/plain")
        self.assertIsInstance(response.body, AsyncIterableBody)
        self.assertEqual(fake.transport.events, [])

    def test_chunks_are_handed_over_as_they_arrive(self) -> None:
        """
        Test the reading: each piece reaches the consumer when it
        arrives, and the read ends with the body.
        """
        fake, _clock, response = self.start()
        chunks, reading = self.read(response)
        self.assertEqual(chunks, [])
        fake.data(b"first, ")
        self.assertEqual(chunks, [b"first, "])
        fake.data(b"second")
        self.assertEqual(chunks, [b"first, ", b"second"])
        self.assertFalse(reading.called)
        fake.end()
        deferred_result(reading)
        self.assertEqual(fake.transport.events, [])

    def test_what_arrived_before_is_kept_for_the_consumer(self) -> None:
        """
        Test a consumer that starts late: nothing is lost — not the
        pieces, and not the end of the body.
        """
        fake, _clock, response = self.start()
        fake.data(b"first, ")
        fake.data(b"second")
        fake.end()
        chunks, reading = self.read(response)
        deferred_result(reading)
        self.assertEqual(chunks, [b"first, ", b"second"])

    def test_the_whole_body_can_be_awaited(self) -> None:
        """
        Test the shortcut of the response: ``abody_bytes()``.
        """
        fake, _clock, response = self.start()
        joined = ensureDeferred(response.abody_bytes())
        fake.data(b"first, ")
        fake.data(b"second")
        fake.end(PotentialDataLoss())  # delimited by the end of the connection
        self.assertEqual(deferred_result(joined), b"first, second")

    def test_a_consumer_that_is_behind_makes_the_connection_wait(self) -> None:
        """
        Test the bound on memory: when more than ``stream_buffer`` bytes
        wait for the consumer the transport is paused, and resumed once
        the consumer is down to half of that.
        """
        fake, _clock, response = self.start(buffer=8)
        fake.data(b"abc")
        self.assertEqual(fake.transport.events, [])
        fake.data(b"defgh")  # 8 bytes held
        self.assertEqual(fake.transport.events, ["pause"])
        fake.data(b"ij")  # was on its way already: no second pause
        self.assertEqual(fake.transport.events, ["pause"])

        chunks, reading = self.read(response)  # reads all that is there
        self.assertEqual(chunks, [b"abc", b"defgh", b"ij"])
        self.assertEqual(fake.transport.events, ["pause", "resume"])
        fake.end()
        deferred_result(reading)

    def test_silence_ends_the_stream(self) -> None:
        """
        Test the read timeout on a streamed body: data that keeps
        coming keeps it alive; a silence ends it with a TimeoutError —
        raised where the body is read, after the pieces that did
        arrive — and drops the connection.
        """
        fake, clock, response = self.start(timeout=Timeout(read=5))
        chunks, reading = self.read(response)
        for _ in range(3):
            fake.data(b"abc")
            clock.advance(4)
        self.assertFalse(reading.called)

        clock.advance(1.1)
        with self.assertRaisesRegex(TimeoutError, "sent nothing"):
            deferred_result(reading)
        self.assertEqual(chunks, [b"abc"] * 3)
        self.assertEqual(fake.transport.events, ["abort"])
        fake.end(ConnectionLost("aborted"))  # what Twisted reports afterwards
        self.assertEqual(clock.getDelayedCalls(), [])

    def test_a_silence_nobody_waited_through_shows_at_the_next_read(self) -> None:
        """
        Test a stream that timed out while the consumer was busy: the
        consumer gets what arrived, then the error.
        """
        fake, clock, response = self.start(timeout=Timeout(read=5))
        fake.data(b"abc")
        clock.advance(5)
        chunks, reading = self.read(response)
        with self.assertRaises(TimeoutError):
            deferred_result(reading)
        self.assertEqual(chunks, [b"abc"])

    def test_a_slow_consumer_is_not_a_silent_server(self) -> None:
        """
        Test that the read timeout does not run while the transport is
        paused for the consumer: a consumer may take its time — and the
        watch is back on when the transport is.
        """
        fake, clock, response = self.start(timeout=Timeout(read=5), buffer=4)
        fake.data(b"abcd")
        self.assertEqual(fake.transport.events, ["pause"])
        clock.advance(600)

        chunks, reading = self.read(response)
        self.assertEqual(chunks, [b"abcd"])
        self.assertEqual(fake.transport.events, ["pause", "resume"])
        clock.advance(4.9)
        self.assertFalse(reading.called)
        clock.advance(0.2)
        with self.assertRaises(TimeoutError):
            deferred_result(reading)

    def test_the_total_ends_with_the_headers(self) -> None:
        """
        Test the contract for streamed bodies: the total covers the
        send, not the reading — nothing is left on the clock for it.
        """
        fake, clock, response = self.start(timeout=Timeout(total=5))
        self.assertEqual(clock.getDelayedCalls(), [])
        chunks, reading = self.read(response)
        clock.advance(600)
        fake.data(b"late but fine")
        fake.end()
        deferred_result(reading)
        self.assertEqual(chunks, [b"late but fine"])

    def test_a_broken_stream_raises_a_translated_error(self) -> None:
        """
        Test a connection lost midway: the pieces that arrived are
        handed over, then the read fails with a TransportError.
        """
        fake, _clock, response = self.start()
        chunks, reading = self.read(response)
        fake.data(b"abc")
        fake.end(ResponseFailed([Failure(ConnectionLost("reset"))]))  # type: ignore[no-untyped-call]
        with self.assertRaises(TransportError) as caught:
            deferred_result(reading)
        self.assertNotIsInstance(caught.exception, TimeoutError)
        self.assertEqual(chunks, [b"abc"])

    def test_closing_an_unread_body_drops_the_connection(self) -> None:
        """
        Test ``aclose()`` on a response whose body nobody read: the
        connection is dropped instead of the body downloaded, and what
        still arrives is ignored.
        """
        fake, clock, response = self.start(timeout=Timeout(read=5))
        fake.data(b"abc")
        deferred_result(ensureDeferred(response.aclose()))
        self.assertEqual(fake.transport.events, ["abort"])
        self.assertEqual(clock.getDelayedCalls(), [])
        fake.data(b"late")
        fake.end(ConnectionLost("aborted"))

    def test_closing_a_body_read_to_its_end_keeps_the_connection(self) -> None:
        """
        Test that a body that was consumed completely leaves its
        connection alone — it can serve the next request.
        """
        fake, _clock, response = self.start()
        chunks, reading = self.read(response)
        fake.data(b"abc")
        fake.end()
        deferred_result(reading)
        deferred_result(ensureDeferred(response.aclose()))
        self.assertEqual(fake.transport.events, [])

    def test_a_response_nobody_wants_drops_the_connection(self) -> None:
        """
        Test the last resort: a streamed response that is neither read
        nor closed, just dropped, does not keep its connection — and one
        that was read to its end is not touched then either.
        """
        fake, _clock, response = self.start()
        fake.data(b"abc")
        del response
        self.assertEqual(fake.transport.events, ["abort"])

        fake, _clock, response = self.start()
        _chunks, reading = self.read(response)
        fake.data(b"abc")
        fake.end()
        deferred_result(reading)
        del response, reading
        self.assertEqual(fake.transport.events, [])

    def test_a_consumer_that_gives_up_drops_the_connection(self) -> None:
        """
        Test a read that is cancelled while it waits for data: the
        connection is dropped, and data arriving afterwards does not
        trip over the wait that is gone.
        """
        fake, _clock, response = self.start()
        chunks, reading = self.read(response)
        fake.data(b"abc")
        reading.addErrback(lambda failure: None)
        reading.cancel()
        self.assertEqual(fake.transport.events, ["abort"])
        fake.data(b"late")
        fake.end(ConnectionLost("aborted"))
        self.assertEqual(chunks, [b"abc"])

    def test_a_stream_leaves_nothing_for_the_cycle_collector(self) -> None:
        """
        Test that a streamed response — read to its end, or ended by an
        error — is freed by reference counting alone: under load the
        cycle collector is what a client can least afford.
        """
        import gc

        for reason in (None, ConnectionLost("reset")):
            with self.subTest(reason=reason):
                gc.collect()
                gc.disable()
                self.addCleanup(gc.enable)
                try:
                    fake, _clock, response = self.start(timeout=Timeout(read=5))
                    chunks, reading = self.read(response)
                    fake.data(b"abc")
                    fake.end(reason)
                    reading.addErrback(lambda failure: None)
                    del fake, _clock, response, chunks, reading
                    self.assertEqual(gc.collect(), 0)
                finally:
                    gc.enable()
