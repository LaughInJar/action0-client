"""
The `Twisted <https://twisted.org/>`_ backend — a
:py:data:`~action0.client.backend.DeferredBackend` driving a
:py:class:`twisted.web.client.Agent`.

Requires the ``twisted`` extra: ``pip install "action0-client[twisted]"``
(which includes Twisted's ``tls`` extra, so ``https://`` URLs work).
"""

from __future__ import annotations

import weakref
from collections import deque
from typing import TYPE_CHECKING
from typing import Any
from typing import AsyncIterator
from typing import Callable
from typing import Iterable
from typing import Iterator
from typing import TypeVar

from twisted.internet import defer
from twisted.internet import error as internet_error
from twisted.internet.protocol import Protocol
from twisted.internet.protocol import connectionDone
from twisted.internet.task import TaskStopped
from twisted.internet.task import cooperate
from twisted.internet.threads import deferToThreadPool
from twisted.python.failure import Failure
from twisted.web.client import Agent
from twisted.web.client import RedirectAgent
from twisted.web.client import RequestTransmissionFailed
from twisted.web.client import ResponseDone
from twisted.web.client import ResponseFailed
from twisted.web.http import PotentialDataLoss
from twisted.web.http_headers import Headers as TwistedHeaders
from twisted.web.iweb import UNKNOWN_LENGTH
from twisted.web.iweb import IBodyProducer
from zope.interface import implementer  # type: ignore[import-untyped]

from action0.req import Header
from action0.req import Request
from action0.req import Response
from action0.req.body import AsyncIterableBody
from action0.req.body import BodyProducer
from action0.req.body import BodyTypes
from action0.req.body import SpooledBody

from ..backend import BaseDeferredBackend
from ..errors import TimeoutError
from ..errors import TransportError
from ..flow import DeferredRunner
from ..hooks import Hook
from ..options import BodyMode
from ..options import RequestOptions
from ..options import Timeout
from ._body import _atranslated
from ._body import body_mode
from ._body import new_spool
from ._body import producer_length
from ._body import spool_memory
from ._timeouts import DEFAULT_TIMEOUT as _DEFAULT_TIMEOUT
from ._timeouts import NO_LIMITS
from ._timeouts import UNSET
from ._timeouts import Unset
from ._timeouts import seconds

if TYPE_CHECKING:
    from twisted.internet.defer import Deferred
    from twisted.internet.task import CooperativeTask

_T = TypeVar("_T")

DEFAULT_TIMEOUT = _DEFAULT_TIMEOUT
"""The timeout of a backend that is not given one: 30 seconds to
connect, and no silence of the server longer than 30 seconds — as on
the other backends. (With an agent that was passed in, only the silence:
connecting is the agent's business.)"""

STREAM_BUFFER = 262144
"""How many bytes of a streamed body are held for a consumer that is
behind before the connection is told to wait (256 KiB) — the default of
:py:attr:`TwistedBackend.stream_buffer`."""

_SILENT = "the server sent nothing for longer than the read timeout"
"""The message of the timeout error for a silence of the server."""

_OVER = Failure(ResponseDone("the body was read"))  # type: ignore[no-untyped-call]
"""What a streaming protocol remembers of a body that has been read to
its end, whatever that end was (see :py:meth:`_StreamingProtocol.chunks`)."""


class _IdleTimer:
    """
    Notices a silence: calls ``expired`` once ``seconds`` have passed
    without a :py:meth:`touch`. The ``read`` part of a timeout is such a
    limit — the longest the server may say nothing — and Twisted has no
    timer for it: its own timeouts are for connecting and (via
    ``addTimeout``) for a whole Deferred.

    One timer serves a wait from its start to its end: touching it
    pushes the pending call out instead of making a new one, which is
    what makes a touch per piece of the body cheap.
    """

    __slots__ = ("_call", "_clock", "_expired", "_seconds")

    def __init__(self, clock: Any, seconds: float | None, expired: Callable[[], None]) -> None:
        """
        :param clock: the reactor (``IReactorTime``) that keeps the time
        :param seconds: the longest silence; ``None`` for no limit (every
                        method is then a no-op)
        :param expired: called when the silence has lasted that long
        """
        self._clock = clock
        self._seconds = seconds
        self._expired: Callable[[], None] | None = expired
        self._call: Any = None

    def touch(self) -> None:
        """Something arrived (or the wait begins): the silence starts anew."""
        seconds = self._seconds
        if seconds is None or self._expired is None:
            return
        call = self._call
        if call is not None and call.active():
            call.reset(seconds)
        else:
            self._call = self._clock.callLater(seconds, self._fire)

    def stop(self) -> None:
        """Stop watching — until the next :py:meth:`touch`."""
        call = self._call
        if call is not None:
            self._call = None
            if call.active():
                call.cancel()

    def close(self) -> None:
        """
        Stop watching for good. Also lets go of the callback: it is a
        method of the object that owns this timer, and the two would
        otherwise keep each other alive until the cycle collector runs.
        """
        self.stop()
        self._expired = None

    def _fire(self) -> None:
        """The delayed call: the silence has lasted too long."""
        self._call = None
        expired = self._expired
        if expired is not None:
            expired()


class _HeadersWait:
    """
    The wait for the response headers under the ``read`` timeout: when
    the server has said nothing for too long, the request is cancelled
    and fails with a timeout error.

    When the wait begins is for the caller to say (:py:meth:`start`):
    Twisted does not tell when the connection stands or the request has
    been written — only a request body's producer learns that it is
    done.
    """

    def __init__(self, clock: Any, limit: float, sending: Deferred[Any]) -> None:
        """
        :param clock: the reactor that keeps the time
        :param limit: the seconds to wait
        :param sending: the Deferred of ``agent.request()``, cancelled
                        when the wait has lasted too long
        """
        self._sending = sending
        self._expired = False
        self._over = False
        self._silence = _IdleTimer(clock, limit, self._silent)

    def start(self) -> None:
        """Begin (or begin anew) to wait for the headers."""
        if not self._over:
            self._silence.touch()

    def _silent(self) -> None:
        """Nothing came in time: give the request up."""
        self._expired = True
        self._sending.cancel()

    def over(self, result: _T) -> _T | Failure:
        """
        The callback and errback that ends the wait.

        :param result: the response, or the failure of the request
        :return: the same — except for the failure of a request this
                 wait has cancelled, which Twisted reports as a
                 cancellation: that becomes the timeout it was
        """
        self._over = True
        self._silence.close()
        if self._expired and isinstance(result, Failure):
            return Failure(defer.TimeoutError(_SILENT))  # type: ignore[no-untyped-call]
        return result


@implementer(IBodyProducer)
class _RequestBodyProducer:
    """
    Adapts an :py:class:`action0.req.body.BodyProducer` to Twisted's
    ``IBodyProducer``: the chunks are written to the consumer through a
    cooperative task (pausable, resumable, stoppable), modeled after
    Twisted's own ``FileBodyProducer``.
    """

    def __init__(self, producer: BodyProducer, length: int | None) -> None:
        """
        :param producer: the body producer to stream
        :param length: the number of bytes to announce — Twisted then
                       writes the ``Content-Length`` and checks that
                       exactly that much is produced; ``None`` for a
                       body sent chunked
        """
        self.length = UNKNOWN_LENGTH if length is None else length
        self.written: Callable[[], None] | None = None
        """Called when the body has been written completely — the
        moment from which the server is waited for."""
        self._producer = producer
        self._task: CooperativeTask[Iterator[None]] | None = None

    def startProducing(self, consumer: Any) -> Deferred[None]:
        """
        Start writing the chunks to the consumer.

        :param consumer: the ``IConsumer`` (the request transport) to write
                         to — typed loosely because zope interfaces and
                         static checkers don't mix
        :return: a Deferred firing (with ``None``) once all chunks are
                 written
        """
        self._task = cooperate(self._write(consumer))
        done = self._task.whenDone()
        return done.addCallbacks(self._done, self._stopped)

    def _done(self, _: object) -> None:
        """
        All chunks are written: tell whoever waits for the response.
        """
        written = self.written
        if written is not None:
            written()

    def _write(self, consumer: Any) -> Iterator[None]:
        """
        The cooperative write loop: one chunk per iteration.

        :param consumer: the ``IConsumer`` to write to
        :return: an iterator yielding after every written chunk
        """
        for chunk in self._producer.chunks():
            consumer.write(chunk)
            yield None

    @staticmethod
    def _stopped(reason: Failure) -> Failure | None:
        """
        Swallow the failure a stopped task reports — stopping is normal
        request cancellation, not an error.

        :param reason: the task failure
        :return: ``None`` for a stop, the failure otherwise
        """
        if reason.check(TaskStopped):  # type: ignore[no-untyped-call]
            return None
        return reason

    def pauseProducing(self) -> None:
        """Pause the write loop (transport buffer is full)."""
        if self._task is not None:
            self._task.pause()

    def resumeProducing(self) -> None:
        """Resume the paused write loop."""
        if self._task is not None:
            self._task.resume()

    def stopProducing(self) -> None:
        """Abort the write loop (the request was cancelled)."""
        if self._task is not None:
            self._task.stop()


class _BodyProtocol(Protocol):
    """
    What the receiving ends of ``response.deliverBody()`` share: the
    watch over the ``read`` timeout while the body arrives, holding the
    connection back, and dropping it.
    """

    def __init__(self, clock: Any, read: float | None) -> None:
        """
        :param clock: the reactor that keeps the time
        :param read: the longest silence of the server, in seconds;
                     ``None`` for no limit
        """
        self._paused = False
        self._silence = _IdleTimer(clock, read, self._silent)
        # the first piece of the body has to come in time as well
        self._silence.touch()

    def _silent(self) -> None:
        """The server has sent nothing for too long: fail the body."""
        raise NotImplementedError

    def _pause(self, paused: bool) -> None:
        """
        Stop or restart the delivery of body data.

        :param paused: whether the transport should hold back
        """
        if paused == self._paused:
            return
        self._paused = paused
        # Any: the transport of a body protocol is a producer proxy that
        # ITransport does not describe
        transport: Any = self.transport
        if paused:
            # the silence that follows is this side's doing, not the
            # server's: it must not run into the read timeout
            self._silence.stop()
            if transport is not None:
                transport.pauseProducing()
        else:
            if transport is not None:
                transport.resumeProducing()
            self._silence.touch()

    def _drop(self) -> None:
        """
        Drop the connection the body is arriving on, if there is one —
        a body that nobody wants any more would otherwise be downloaded
        to its end.

        The transport of a body protocol is Twisted's proxy for the
        producer side of the connection: it has no ``abortConnection()``,
        and ``stopProducing()`` is what closes the connection there. A
        transport that can abort is asked to.
        """
        transport: Any = self.transport
        if transport is None:
            return
        drop = getattr(transport, "abortConnection", None)
        if drop is None:
            drop = getattr(transport, "stopProducing", None)
        if drop is not None:
            drop()


class _CollectingProtocol(_BodyProtocol):
    """
    The receiving end of ``response.deliverBody()`` for a preloaded
    body: collects the pieces and fires :py:attr:`finished` with the
    bytes once the response is complete.

    (Twisted's own ``readBody`` does the same, but cannot be given a
    read timeout — and its cancellation does not close the connection.)
    """

    def __init__(self, clock: Any, read: float | None) -> None:
        """
        :param clock: the reactor that keeps the time
        :param read: the longest silence of the server, in seconds;
                     ``None`` for no limit
        """
        super().__init__(clock, read)
        self.finished: Deferred[bytes] = defer.Deferred(self._cancel)
        """Fires with the body, or fails with the reason the response
        ended early. Cancelling it drops the connection."""
        self._pieces: list[bytes] = []
        self._done = False

    def dataReceived(self, data: bytes) -> None:
        """
        Take a chunk of the body.

        :param data: the bytes that arrived
        """
        self._silence.touch()
        self._pieces.append(data)

    def connectionLost(self, reason: Failure = connectionDone) -> None:
        """
        The body ended: completely (``ResponseDone``, or
        ``PotentialDataLoss`` for a body delimited by the end of the
        connection — no ``Content-Length``, not chunked, the HTTP/1.0
        way, which Twisted cannot tell from one that was cut off and
        every other backend returns), or not.

        :param reason: why no more data is coming
        """
        self._silence.close()
        if self._done:
            return
        self._done = True
        if reason.check(ResponseDone, PotentialDataLoss):  # type: ignore[no-untyped-call]
            self.finished.callback(b"".join(self._pieces))
        else:
            self.finished.errback(reason)

    def _silent(self) -> None:
        """The server has sent nothing for too long: fail the response."""
        self._give_up()
        self.finished.errback(
            Failure(defer.TimeoutError(_SILENT))  # type: ignore[no-untyped-call]
        )

    def _cancel(self, _: Deferred[bytes]) -> None:
        """
        The canceller of :py:attr:`finished` (a total timeout, or the
        caller giving up).
        """
        self._give_up()

    def _give_up(self) -> None:
        """Stop collecting and drop the connection."""
        self._done = True
        self._silence.close()
        self._pieces.clear()
        self._drop()


class _StreamingProtocol(_BodyProtocol):
    """
    The receiving end of ``response.deliverBody()`` for a streamed
    body: hands the pieces to whoever iterates over :py:meth:`chunks`,
    as they arrive.

    A consumer that is behind does not make the body pile up in memory:
    beyond ``buffer`` bytes the transport is paused — the server then
    has to wait, as with a blocking read — and resumed when the consumer
    has caught up to half of that.
    """

    def __init__(self, clock: Any, read: float | None, buffer: int) -> None:
        """
        :param clock: the reactor that keeps the time
        :param read: the longest silence of the server, in seconds;
                     ``None`` for no limit
        :param buffer: how many bytes to hold for the consumer before
                       the transport is paused
        """
        super().__init__(clock, read)
        self._buffer = buffer
        self._chunks: deque[bytes] = deque()
        self._held = 0
        self._waiting: Deferred[bytes | None] | None = None
        self._ended: Failure | None = None
        self._abandoned = False

    def dataReceived(self, data: bytes) -> None:
        """
        Take a chunk of the body: straight to a consumer that waits for
        it, else into the buffer.

        :param data: the bytes that arrived
        """
        if self._abandoned:
            return
        if not self._paused:
            # (what still arrives after pausing was on its way already)
            self._silence.touch()
        waiting = self._waiting
        if waiting is not None:
            self._waiting = None
            waiting.callback(data)
            return
        self._chunks.append(data)
        self._held += len(data)
        if self._held >= self._buffer:
            self._pause(True)

    def connectionLost(self, reason: Failure = connectionDone) -> None:
        """
        The body ended — the consumer learns how when it has read what
        is buffered.

        :param reason: why no more data is coming
        """
        self._silence.close()
        if self._ended is None:
            self._ended = reason
        self._wake()

    def _silent(self) -> None:
        """
        The server has sent nothing for too long: the body ends with a
        timeout error, and the connection is dropped.
        """
        self._ended = Failure(defer.TimeoutError(_SILENT))  # type: ignore[no-untyped-call]
        self._silence.close()
        self._drop()
        self._wake()

    def _wake(self) -> None:
        """Let a consumer that waits for data look at the state again."""
        waiting = self._waiting
        if waiting is not None:
            self._waiting = None
            waiting.callback(None)

    async def chunks(self) -> AsyncIterator[bytes]:
        """
        The body, piece by piece — for ``async for`` in a coroutine that
        Twisted runs (``ensureDeferred``): between the pieces it awaits
        a Deferred.

        :return: the chunks as they arrive
        :raises BaseException: what the response ended with, if it did
                               not end completely — after the chunks
                               that arrived before
        """
        try:
            while True:
                if self._chunks:
                    chunk = self._chunks.popleft()
                    self._held -= len(chunk)
                    if self._paused and self._held <= self._buffer // 2:
                        self._pause(False)
                    yield chunk
                elif self._ended is not None:
                    ended = self._ended
                    # From here on the protocol only knows THAT the body
                    # is over. The error raised below refers to this
                    # frame through its traceback, and this frame to the
                    # protocol: a protocol that kept the error would be
                    # a reference cycle, freed only by the cycle
                    # collector — which is expensive under load.
                    self._ended = _OVER
                    if ended.check(ResponseDone, PotentialDataLoss):  # type: ignore[no-untyped-call]
                        return
                    error = ended.value
                    del ended
                    try:
                        assert error is not None  # a failure carries its exception
                        raise error
                    finally:
                        del error
                else:
                    waiting: Deferred[bytes | None] = defer.Deferred()
                    self._waiting = waiting
                    arrived = await waiting
                    del waiting
                    if arrived is not None:
                        yield arrived
        finally:
            self._abandon()

    async def aclose(self) -> None:
        """
        Close the body: one that has not been read to its end takes its
        connection with it.
        """
        self._abandon()

    def _abandon(self) -> None:
        """
        Nobody reads on: forget what is buffered and — unless the body
        has arrived completely, which leaves the connection usable for
        the next request — drop the connection.
        """
        self._silence.close()
        self._waiting = None
        self._chunks.clear()
        self._held = 0
        if self._ended is None and not self._abandoned:
            self._abandoned = True
            self._drop()


class _SpoolingProtocol(_BodyProtocol):
    """
    The receiving end of ``response.deliverBody()`` for a spooled body:
    writes the body into a :py:class:`~action0.req.body.SpooledBody`
    while it arrives and fires :py:attr:`finished` with the spool once
    the response is complete.

    The reactor is never blocked by file I/O: while the body fits in
    memory, chunks are appended inline; once it is in the temporary file
    every write runs in the reactor's thread pool. During such a write
    the transport is paused, and what still arrives is collected for the
    next write — so writes never overlap and memory use stays bounded by
    the transport's own buffering.
    """

    def __init__(
        self, spool: SpooledBody, max_memory: int, reactor: Any, read: float | None = None
    ) -> None:
        """
        :param spool: the (empty) spool to fill
        :param max_memory: the spool's memory threshold — up to it the
                           writes are known not to touch the disk
        :param reactor: the reactor whose thread pool does the file
                        writes; one without a thread pool (a test clock)
                        makes them happen inline. It also keeps the time
        :param read: the longest silence of the server, in seconds;
                     ``None`` for no limit
        """
        super().__init__(reactor, read)
        self.finished: Deferred[SpooledBody] = defer.Deferred(self._cancel)
        """Fires with the filled spool, or fails with the reason the
        response ended early. Cancelling it aborts the connection."""
        self._spool = spool
        self._max_memory = max_memory
        self._reactor = reactor
        self._pending: list[bytes] = []
        self._writing = False
        self._lost: Failure | None = None
        self._cancelled = False

    def dataReceived(self, data: bytes) -> None:
        """
        Take a chunk of the body.

        :param data: the bytes that arrived
        """
        if self._cancelled:
            return
        if not self._paused:
            # (while a write is under way the transport is paused, and
            # what still arrives was on its way already)
            self._silence.touch()
        in_memory = not self._spool.rolled and self._size() + len(data) <= self._max_memory
        if in_memory and not self._writing:
            self._spool.write(data)
            return
        self._pending.append(data)
        if not self._writing:
            self._write_pending()

    def _size(self) -> int:
        """
        :return: the number of bytes in the spool so far
        """
        return self._spool.content_length() or 0

    def _write_pending(self) -> None:
        """
        Hand everything collected so far to the thread pool as one write
        and pause the transport until it is done.
        """
        data = b"".join(self._pending)
        self._pending.clear()
        get_pool = getattr(self._reactor, "getThreadPool", None)
        if get_pool is None:
            self._spool.write(data)
            return
        self._writing = True
        self._pause(True)
        written = deferToThreadPool(self._reactor, get_pool(), self._spool.write, data)
        written.addCallbacks(self._written, self._write_failed)

    def _written(self, _: int) -> None:
        """
        A write finished: continue with what arrived meanwhile, finish if
        the response ended meanwhile, otherwise let the transport go on.
        """
        self._writing = False
        if self._cancelled:
            self._spool.close()
        elif self._pending:
            self._write_pending()
        elif self._lost is not None:
            self._finish(self._lost)
        else:
            self._pause(False)

    def _write_failed(self, failure: Failure) -> None:
        """
        A write failed (disk full, ...): give up on the response.

        :param failure: what the write raised
        """
        self._writing = False
        self._spool.close()
        if self._cancelled:
            return
        self._cancelled = True
        self._silence.close()
        self._drop()
        self.finished.errback(failure)

    def connectionLost(self, reason: Failure = connectionDone) -> None:
        """
        The body ended — completely or not, see :py:meth:`_finish`.

        :param reason: why no more data is coming
        """
        if self._cancelled:
            return
        self._silence.close()
        if self._writing:
            # the last write is still running: finish when it is done
            self._lost = reason
        else:
            self._finish(reason)

    def _finish(self, reason: Failure) -> None:
        """
        Fire :py:attr:`finished`: with the spool if the response was
        delivered in full (``ResponseDone``, or ``PotentialDataLoss`` for
        a body delimited by the end of the connection — which the
        preloading path accepts as well, see
        :py:meth:`_CollectingProtocol.connectionLost`), otherwise with
        the reason.

        :param reason: why no more data is coming
        """
        if reason.check(ResponseDone, PotentialDataLoss):  # type: ignore[no-untyped-call]
            self.finished.callback(self._spool)
        else:
            self._spool.close()
            self.finished.errback(reason)

    def _cancel(self, _: Deferred[SpooledBody]) -> None:
        """
        The canceller of :py:attr:`finished` (a total timeout, or the
        caller giving up): drop the connection and discard the spool.
        """
        self._give_up()

    def _silent(self) -> None:
        """The server has sent nothing for too long: fail the response."""
        self._give_up()
        self.finished.errback(
            Failure(defer.TimeoutError(_SILENT))  # type: ignore[no-untyped-call]
        )

    def _give_up(self) -> None:
        """Stop spooling, drop the connection and discard the spool."""
        self._cancelled = True
        self._silence.close()
        self._drop()
        if not self._writing:
            # otherwise the running write's callback closes it
            self._spool.close()


# what Twisted raises for a timeout: of a Deferred (addTimeout), of
# connecting, and of an established TCP connection
_TIMEOUTS = (defer.TimeoutError, internet_error.TimeoutError, internet_error.TCPTimedOutError)


def _timed_out(error: Exception) -> bool:
    """
    :param error: a ``ResponseFailed`` or ``RequestTransmissionFailed``,
                  which wrap the failures of the connection
    :return: whether one of the wrapped failures is a timeout
    """
    reasons = getattr(error, "reasons", None) or ()
    return any(isinstance(getattr(reason, "value", None), _TIMEOUTS) for reason in reasons)


_LENGTH_FIELD = Header.CONTENT_LENGTH.lower()
_ENCODING_FIELD = Header.TRANSFER_ENCODING.lower()


def _twisted_headers(request: Request, written: str | None = None) -> TwistedHeaders:
    """
    The request headers as Twisted's ``Headers``, line by line so multiple
    lines per field stay intact. (``Agent`` adds the ``Host`` header from
    the URL itself if none is set.)

    For a request with a body, Twisted writes the header that frames it
    — ``Content-Length`` or ``Transfer-Encoding: chunked``, depending on
    the length of the body producer — and writes the request's headers
    in addition. A request that sets that header itself would go out
    with the line twice, so the request's own is left out: it has done
    its work by deciding the producer's length
    (:py:func:`~action0.client.backends._body.producer_length`).

    :param request: the request whose headers to convert
    :param written: the lower-case name of the framing header Twisted
                    writes for this request's body; ``None`` for a
                    request without a body
    :return: the converted headers
    """
    headers = TwistedHeaders()
    for name, value in request.headers.as_lines():
        if written is not None and name.lower() == written:
            # of the transfer encodings only plain "chunked" is what
            # Twisted writes; anything else is passed on as it is
            if written == _LENGTH_FIELD or value.strip().lower() == "chunked":
                continue
        headers.addRawHeader(name, value)
    return headers


class TwistedBackend(BaseDeferredBackend):
    """
    A Twisted backend: :py:meth:`~action0.client.backend.BaseDeferredBackend.send`
    returns a ``Deferred[Response]`` driven by a
    :py:class:`twisted.web.client.Agent`.

    Example::

        from twisted.internet import reactor
        from action0.client import Client
        from action0.client.backends.twisted import TwistedBackend
        from action0.req import Request

        client = Client(TwistedBackend())
        deferred = client.send(Request("https://example.com/"))
        deferred.addCallback(lambda response: print(response.status))
        deferred.addBoth(lambda _: reactor.stop())
        reactor.run()

    Streaming request bodies work: a
    :py:class:`~action0.req.body.BodyProducer` body is streamed through a
    cooperative task.

    The response body is handed over in the mode the request asks for
    (:py:class:`~action0.client.options.BodyMode`): read into memory
    before the Deferred fires (the default); written into a
    :py:class:`~action0.req.body.SpooledBody`, with the file writes
    done in the reactor's thread pool so the reactor is never blocked;
    or streamed — the Deferred then fires when the headers have arrived,
    and the body is an :py:class:`~action0.req.body.AsyncIterableBody`
    to read with ``async for`` in a coroutine that Twisted runs::

        async def tail(client: Client[Deferred[Response]]) -> None:
            request = Request("https://example.com/feed")
            RequestOptions(body=BodyMode.STREAM).apply(request)
            response = await client.send(request)
            async for chunk in response.body_producer().achunks():
                print(chunk)


        ensureDeferred(tail(client))

    A consumer that is behind makes the connection wait instead of the
    body pile up (see :py:attr:`stream_buffer`); a body that is closed
    or abandoned before its end takes its connection with it.
    """

    stream_buffer: int = STREAM_BUFFER
    """How many bytes of a streamed body are held for a consumer that
    is behind before the connection is paused; it is resumed at half of
    that. Set it on a subclass or on the instance."""

    def __init__(
        self,
        agent: Any = None,
        *,
        reactor: Any = None,
        timeout: float | Timeout | None | Unset = UNSET,
        follow_redirects: bool = True,
        stream: bool = False,
        hooks: Iterable[Hook] = (),
    ) -> None:
        """
        :param agent: the ``IAgent`` to send through — configure connection
                      pooling, proxies, custom TLS policies etc. there;
                      ``None`` creates a plain ``Agent`` (wrapped in a
                      ``RedirectAgent`` if ``follow_redirects`` — the
                      argument only applies to the created agent). Typed
                      loosely because zope interfaces and static checkers
                      don't mix.
        :param reactor: the reactor for the created agent and the timeout
                        clock; ``None`` uses the global reactor (imported
                        lazily here, not at module import time)
        :param timeout: how long a request may take — a
                        :py:class:`~action0.client.options.Timeout`, a
                        number of seconds (for connecting, and for the
                        longest silence of the server) or ``None`` for
                        no limit. The default is 30 seconds. The
                        ``connect`` part belongs to the agent: it is
                        used for the agent created here and cannot be
                        changed per request. For an agent that was
                        passed in, a number (and the default) therefore
                        limits the silence only, and connecting is timed
                        as that agent was told (its ``connectTimeout``).
                        A request's own
                        :py:attr:`~action0.client.options.RequestOptions.timeout`
                        may set other ``read`` and ``total`` parts
        :raises ValueError: for a :py:class:`~action0.client.options.Timeout`
                            with a ``connect`` part together with an
                            agent that was passed in
        :param follow_redirects: whether 3xx responses are followed
        :param stream: whether response bodies are streamed by default
                       (the Deferred of ``send`` then fires at headers
                       arrival); a request's own
                       :py:attr:`~action0.client.options.RequestOptions.body`
                       option takes precedence
        :param hooks: the instrumentation hooks to run around every send
        """
        super().__init__(hooks)
        if reactor is None:
            # deliberately imported here: importing the global reactor at
            # module import time would install it as a side effect
            from twisted.internet import reactor as global_reactor

            reactor = global_reactor
        self._clock = reactor
        # (the name the mock router looks for, as on the other backends)
        self._stream = stream
        if isinstance(timeout, Timeout):
            default = timeout
        elif timeout is None:
            default = NO_LIMITS
        else:
            # a number, or nothing: connect and read as on every backend
            # — but only what this backend can keep. It cannot make an
            # agent it was given connect any faster, so there the number
            # is the read timeout alone.
            given = DEFAULT_TIMEOUT if timeout is UNSET else Timeout(connect=timeout, read=timeout)
            default = given if agent is None else Timeout(read=given.read)
        connect = seconds(default.connect)
        if agent is not None and connect is not None:
            raise ValueError(
                "TwistedBackend cannot apply a connect timeout to an agent that was passed"
                " in: give it to the agent (Agent(reactor, connectTimeout=...))"
            )
        self._timeout = default
        if agent is None:
            agent = Agent(reactor, connectTimeout=connect)  # type: ignore[no-untyped-call]
            if follow_redirects:
                # ty ignore: it cannot see that @implementer(IAgent) classes
                # provide the zope interface
                agent = RedirectAgent(agent)  # ty: ignore[invalid-argument-type]
        self._agent = agent

    def _send(self, request: Request) -> Deferred[Response]:
        """
        Start the request via the agent; the returned Deferred fires once
        the response has arrived — with its body, or for a streamed body
        with its headers.

        :param request: the request to send
        :return: a Deferred firing with the response
        """
        mode = body_mode(request, self._stream)
        timeout = self._timeout
        own = RequestOptions.of(request).timeout
        if own is not None:
            # what the request asks for must be something this backend
            # can do — refused before anything is sent, not ignored
            if own.connect is not None and own.connect != timeout.connect:
                raise ValueError(
                    "TwistedBackend cannot change the connect timeout per request: it"
                    " belongs to the agent (TwistedBackend(timeout=Timeout(connect=...)))"
                )
            timeout = own.over(timeout)
        read = seconds(timeout.read)
        total = seconds(timeout.total)
        body = request.body_producer()
        if body is None:
            producer = None
            headers = _twisted_headers(request)
        else:
            # the same rule as on the other backends: the request's own
            # Content-Length or Transfer-Encoding header decides, else
            # the body does. Twisted writes the header itself, from the
            # producer's length.
            length = producer_length(request, body)
            producer = _RequestBodyProducer(body, length)
            headers = _twisted_headers(
                request, _ENCODING_FIELD if length is None else _LENGTH_FIELD
            )
        deferred = self._agent.request(
            request.method.encode("ascii"),
            # as_str() percent-encodes and IDNA-encodes, so ascii is safe
            request.url.as_str().encode("ascii"),
            headers,
            # ty ignore: it cannot see that @implementer(IBodyProducer)
            # classes provide the zope interface
            producer,  # ty: ignore[invalid-argument-type]
        )
        if read is not None:
            self._await_headers(deferred, read, producer)
        # ty ignore: a callback may return a Deferred, which the chain
        # then waits for — ty does not see through that
        result: Deferred[Response] = deferred.addCallback(  # ty: ignore[invalid-assignment]
            self._read_body, request, mode, read
        )
        if total is not None:
            result.addTimeout(total, self._clock)
        return result

    def _await_headers(
        self, sending: Deferred[Any], read: float, producer: _RequestBodyProducer | None
    ) -> None:
        """
        Put the wait for the response headers under the read timeout.

        The silence of the server begins when the request has been
        written. Twisted tells that for a request with a body only (its
        producer is done), so:

        - with a body, the wait begins then, and lasts ``read`` seconds;
        - without one, it begins now — before the connection stands,
          for all this backend can know. So that a connection that
          takes its allowed time is not mistaken for a silent server,
          the connect timeout this backend gave its agent is added. A
          silent server is then noticed up to that much later.

        (With redirects followed by the agent, the wait spans all of
        them: what happens inside the agent is not visible here.)

        :param sending: the Deferred of ``agent.request()``
        :param read: the read timeout in seconds
        :param producer: the producer of the request body, if any
        """
        if producer is None:
            wait = _HeadersWait(
                self._clock, read + (seconds(self._timeout.connect) or 0.0), sending
            )
            wait.start()
        else:
            wait = _HeadersWait(self._clock, read, sending)
            producer.written = wait.start
        sending.addBoth(wait.over)

    @property
    def runner(self) -> DeferredRunner:
        """How this backend runs portable multi-request code (see
        :py:mod:`action0.client.flow`): as a coroutine wrapped in a
        Deferred, waiting on this backend's reactor."""
        return DeferredRunner(self.send, self._clock)

    def _read_body(
        self, answer: Any, request: Request, mode: BodyMode, read: float | None
    ) -> Deferred[Response] | Response:
        """
        Take the response body in the mode the request asked for and
        convert the response.

        :param answer: the Twisted ``IResponse`` (headers arrived, body
                       pending) — typed loosely because zope interfaces
                       and static checkers don't mix
        :param request: the request that produced it
        :param mode: the body mode
        :param read: the longest silence of the server while the body
                     arrives, in seconds; ``None`` for no limit
        :return: the converted response — at once for a streamed body,
                 as a Deferred firing when the body has arrived for the
                 other modes
        """
        if mode is BodyMode.STREAM:
            streaming = _StreamingProtocol(self._clock, read, self.stream_buffer)
            answer.deliverBody(streaming)
            # errors midway are translated like those of a send; closing
            # the body unread drops the connection
            chunks = _atranslated(streaming.chunks(), request, self.translate_error)
            streamed = AsyncIterableBody(chunks, aclose=streaming.aclose)
            # A response that is dropped without having been read or
            # closed must not keep its connection — paused for good, once
            # the buffer is full. Nothing refers back to the body, so
            # this runs the moment the last reference to it goes, without
            # waiting for the cycle collector. (Not at interpreter exit:
            # there is no reactor to close anything then.)
            # type ignore: a property with a setter, which the stubs'
            # empty __slots__ hide from mypy
            weakref.finalize(streamed, streaming._abandon).atexit = False  # type: ignore[misc]
            return self._convert(streamed, answer, request)
        protocol: _SpoolingProtocol | _CollectingProtocol
        if mode is BodyMode.SPOOL:
            protocol = _SpoolingProtocol(
                new_spool(request), spool_memory(request), self._clock, read
            )
        else:
            protocol = _CollectingProtocol(self._clock, read)
        answer.deliverBody(protocol)
        finished: Deferred[Any] = protocol.finished
        return finished.addCallback(self._convert, answer, request)

    def _convert(self, body: BodyTypes, answer: Any, request: Request) -> Response:
        """
        Convert a Twisted response into an
        :py:class:`~action0.req.response.Response`.

        :param body: the response body: bytes, the filled spool, or the
                     producer of a streamed body
        :param answer: the Twisted ``IResponse``
        :param request: the request that produced it
        :return: the converted response
        """
        name, major, minor = answer.version
        header_lines = [
            (header_name.decode("latin-1"), value.decode("latin-1"))
            for header_name, values in answer.headers.getAllRawHeaders()
            for value in values
        ]
        return Response(
            answer.code,
            headers=header_lines,
            body=body,
            reason=answer.phrase.decode("latin-1") or None,
            http_version=f"{name.decode('latin-1')}/{major}.{minor}",
            request=request,
        )

    def translate_error(self, error: Exception, request: Request) -> BaseException:
        """
        Normalize Twisted's exceptions into the
        :py:class:`~action0.client.errors.TransportError` family.

        :param error: the exception the send failed with
        :param request: the request that was being sent
        :return: the normalized exception (unknown types pass through)
        """
        if isinstance(error, _TIMEOUTS):
            return TimeoutError(str(error) or type(error).__name__, request=request)
        # the connection failing while the request is written, or while
        # the response is read: two sibling classes, neither derives from
        # the other
        wrappers = (ResponseFailed, RequestTransmissionFailed)
        if isinstance(error, wrappers) and _timed_out(error):
            return TimeoutError(str(error) or type(error).__name__, request=request)
        if isinstance(
            error,
            (
                internet_error.ConnectError,
                internet_error.ConnectionClosed,
                internet_error.ConnectingCancelledError,
                internet_error.DNSLookupError,
                ResponseFailed,
                RequestTransmissionFailed,
            ),
        ):
            return TransportError(str(error) or type(error).__name__, request=request)
        return error

    def __repr__(self) -> str:
        """
        :return: the backend class name (no configuration secrets)
        """
        return f"{self.__class__.__name__}()"
