"""
The `aiohttp <https://docs.aiohttp.org/>`_ backend — an
:py:data:`~action0.client.backend.AsyncBackend`.

Requires the ``aiohttp`` extra: ``pip install "action0-client[aiohttp]"``.
"""

import asyncio
from typing import Any
from typing import Callable
from typing import Iterable

import aiohttp

from action0.req import Header
from action0.req import Request
from action0.req import Response
from action0.req.body import BodyTypes

from ..backend import BaseAsyncBackend
from ..errors import TimeoutError
from ..errors import TransportError
from ..hooks import Hook
from ..options import BodyMode
from ..options import Timeout
from ._body import CHUNK_SIZE
from ._body import adeliver
from ._body import body_mode
from ._body import length_header
from ._loops import LoopBound
from ._loops import PerLoop
from ._timeouts import DEFAULT_TIMEOUT as _DEFAULT_TIMEOUT
from ._timeouts import NOT_DECIDED
from ._timeouts import UNSET
from ._timeouts import Unset
from ._timeouts import backend_timeout
from ._timeouts import seconds
from ._timeouts import timeout_for

DEFAULT_TIMEOUT = _DEFAULT_TIMEOUT
"""The timeout of a backend that creates its own sessions and is not
given one: 30 seconds to connect, and no silence of the server longer
than 30 seconds."""


def _library_timeout(
    own: "aiohttp.ClientTimeout | None", timeout: Timeout, *, with_total: bool
) -> aiohttp.ClientTimeout:
    """
    A timeout in aiohttp's own form: ``sock_connect`` for the connect
    part, ``sock_read`` for the read part, ``total`` for the total.

    :param own: the timeout a session that was passed in is configured
                with — it stays in force for every part that is not
                decided (and for what has no part here: the wait for a
                free connection in the pool); ``None`` when there is no
                such session
    :param timeout: the timeout to express
    :param with_total: whether aiohttp keeps the total. Not for a
                       streamed body: aiohttp's total runs for as long
                       as the body is being read, ours ends when
                       ``send()`` returns
    :return: the ``ClientTimeout``
    """

    def wait(part: "float | None", inherited: str) -> "float | None":
        return getattr(own, inherited, None) if part is None else seconds(part)

    parts: "dict[str, Any]" = {
        "total": wait(timeout.total, "total") if with_total else None,
        "connect": getattr(own, "connect", None),
        "sock_connect": wait(timeout.connect, "sock_connect"),
        "sock_read": wait(timeout.read, "sock_read"),
    }
    if own is not None and hasattr(own, "ceil_threshold"):
        parts["ceil_threshold"] = own.ceil_threshold
    return aiohttp.ClientTimeout(**parts)


_CHUNKED_FIELD = Header.TRANSFER_ENCODING.lower()
"""The name of the header line aiohttp wants to write itself."""


def _asks_for_chunked(request: Request) -> bool:
    """
    :param request: a request with a producer body
    :return: whether the request asks for chunked transfer encoding and
             nothing else with a ``Transfer-Encoding`` header of its own
             — what aiohttp does anyway for such a body, but will not be
             told. (Any other value is passed on, for aiohttp to judge.)
    """
    headers = request.headers
    if Header.CONTENT_LENGTH in headers:
        return False
    return (headers.get(Header.TRANSFER_ENCODING) or "").strip().lower() == "chunked"


class AiohttpBackend(BaseAsyncBackend):
    """
    An asyncio backend driving an :py:class:`aiohttp.ClientSession`.

    Example::

        import asyncio
        from action0.client import Client
        from action0.client.backends.aiohttp import AiohttpBackend
        from action0.req import Request


        async def main() -> None:
            async with AiohttpBackend() as backend:
                response = await Client(backend).send(Request("https://example.com/"))
                print(response.status)


        asyncio.run(main())

    **Event loops.** An ``aiohttp.ClientSession`` is bound to the event
    loop it was created in. A backend created without a session
    therefore keeps one session *per event loop* — created on first use
    in a loop, closed when that loop shuts down — and can be shared
    freely: by code that calls ``asyncio.run()`` for every request, and
    by threads that each run their own loop. Pass ``session_factory=``
    to configure those sessions. A backend given a single ``session=``
    belongs to that session's loop; using it from another loop raises a
    :py:class:`RuntimeError` saying so.

    Streaming request bodies work: a
    :py:class:`~action0.req.body.BodyProducer` body is handed to aiohttp
    as its async chunk iterator.

    The response body is preloaded bytes by default. A request asks for a
    streamed or a spooled body with
    :py:attr:`RequestOptions.body <action0.client.options.RequestOptions.body>`
    (see :py:class:`~action0.client.options.BodyMode`); ``stream=True``
    makes streaming this backend's default.
    """

    def __init__(
        self,
        session: "aiohttp.ClientSession | None" = None,
        *,
        session_factory: "Callable[[], aiohttp.ClientSession] | None" = None,
        timeout: "float | Timeout | None | Unset" = UNSET,
        follow_redirects: bool = True,
        stream: bool = False,
        hooks: Iterable[Hook] = (),
    ) -> None:
        """
        :param session: a single session to send through. It stays the
                        caller's: the backend never closes it. A session
                        is bound to the event loop it was created in, and
                        so is a backend given one — using it from another
                        loop raises a :py:class:`RuntimeError`.
        :param session_factory: creates the sessions this backend owns —
                                one per event loop, inside that loop on
                                first use, closed when the loop shuts
                                down. The way to configure connectors,
                                proxies, cookie jars etc. for a backend
                                that is shared between event loops.
                                Cannot be combined with ``session``.
        :param timeout: how long a request may take — a
                        :py:class:`~action0.client.options.Timeout`; a
                        number of seconds, which limits the connect and
                        every silence of the server; or ``None`` for no
                        limit. Not given, the sessions the backend
                        creates get 30 seconds for both, and sessions
                        that were passed in or come from
                        ``session_factory`` keep their own timeouts. A
                        request's own
                        :py:attr:`~action0.client.options.RequestOptions.timeout`
                        is laid over it. A ``total`` ends when ``send``
                        returns: a streamed body, read afterwards, is
                        limited by ``read`` only
        :param follow_redirects: whether 3xx responses are followed
        :param stream: whether response bodies are streamed by default
                       (``send`` then returns at headers arrival); a
                       request's own
                       :py:attr:`~action0.client.options.RequestOptions.body`
                       option takes precedence
        :param hooks: the instrumentation hooks to run around every send
        :raises TypeError: if both ``session`` and ``session_factory`` are
                           given
        """
        super().__init__(hooks)
        if session is not None and session_factory is not None:
            raise TypeError("pass either session or session_factory, not both")
        creates_sessions = session is None and session_factory is None
        self._timeout = backend_timeout(timeout, own_client=creates_sessions)
        # What the sessions time by themselves: the backend's timeout if
        # the backend makes the sessions, their own settings if nothing
        # was decided on top of them. A request with exactly this timeout
        # needs no timeout argument of its own.
        self._configured: "Timeout | None" = (
            self._timeout if creates_sessions or self._timeout is NOT_DECIDED else None
        )
        self._follow_redirects = follow_redirects
        self._stream = stream
        self._session = session
        self._bound: "LoopBound | None" = None
        self._sessions: "PerLoop[aiohttp.ClientSession] | None" = None
        if session is not None:
            self._bound = LoopBound(
                f"The aiohttp.ClientSession passed to {type(self).__name__}",
                "pass session_factory=... instead of session=... (or neither)",
            )
        else:

            def default_session() -> aiohttp.ClientSession:
                return aiohttp.ClientSession(
                    timeout=_library_timeout(None, self._timeout, with_total=True)
                )

            self._sessions = PerLoop(session_factory or default_session, _close_session)

    async def current_session(self) -> aiohttp.ClientSession:
        """
        The session used for the running event loop: the one that was
        passed in, or this loop's own session — created now if the
        backend has not sent anything on this loop yet.

        :return: the session
        :raises RuntimeError: if a single session was passed in and this
                              is not the loop it is bound to
        """
        if self._sessions is not None:
            return await self._sessions.get()
        assert self._bound is not None and self._session is not None
        self._bound.check()
        return self._session

    async def _send(self, request: Request) -> Response:
        """
        Send via the session and convert the response back.

        :param request: the request to send
        :return: (an awaitable of) the response
        """
        body: Any = None
        # a list of pairs keeps multiple lines per field intact
        headers = request.headers.as_lines()
        if request.body is not None:
            if isinstance(request.body, (bytes, str)):
                body = request.body_bytes()
            else:
                body = request.body.achunks()
                # a producer that knows its length: with the header,
                # aiohttp sends the chunks as they are instead of chunked
                length = length_header(request)
                if length is not None:
                    headers.append(length)
                elif _asks_for_chunked(request):
                    # aiohttp chunks a body without a length by itself and
                    # REFUSES the header that asks for just that
                    # (ValueError): leave the line out, aiohttp writes it
                    headers = [line for line in headers if line[0].lower() != _CHUNKED_FIELD]

        mode = body_mode(request, self._stream)
        session = await self.current_session()
        timeout = timeout_for(request, self._timeout)
        # A streamed body is read after send() has returned, at the pace
        # of its reader: the total ends with the headers, and is kept
        # here — aiohttp's own total would keep running while the body is
        # read and cut a long download off.
        until_headers = seconds(timeout.total) if mode is BodyMode.STREAM else None
        arguments: "dict[str, Any]" = {}
        if timeout is not self._configured or until_headers is not None:
            arguments["timeout"] = _library_timeout(
                session.timeout, timeout, with_total=mode is not BodyMode.STREAM
            )
        sending = session.request(
            request.method,
            request.url.as_str(),
            headers=headers,
            data=body,
            allow_redirects=self._follow_redirects,
            **arguments,
        )
        if until_headers is None:
            answer = await sending
        else:
            waiting = asyncio.timeout(until_headers)
            try:
                async with waiting:
                    answer = await sending
            except asyncio.TimeoutError:
                if waiting.expired():
                    raise TimeoutError(
                        f"the request took longer than its total timeout of {until_headers:g} s",
                        request=request,
                    ) from None
                raise  # one of aiohttp's own timeouts
        content: BodyTypes
        if mode is BodyMode.PRELOAD:
            try:
                content = await answer.read()
            finally:
                answer.release()
        else:

            async def release() -> None:
                # aiohttp's release is safe in every state: it keeps the
                # connection only if the body was read to its end
                answer.release()

            # a streamed body keeps the connection until it is consumed
            # or closed, a spooled one releases it before returning
            content = await adeliver(
                request,
                mode,
                answer.content.iter_chunked(CHUNK_SIZE),
                release,
                self.translate_error,
            )
        version = answer.version
        return Response(
            answer.status,
            # aiohttp's CIMultiDict keeps multiple lines per field
            headers=list(answer.headers.items()),
            body=content,
            reason=answer.reason,
            http_version=f"HTTP/{version.major}.{version.minor}"
            if version is not None
            else "HTTP/1.1",
            request=request,
        )

    def translate_error(self, error: Exception, request: Request) -> BaseException:
        """
        Normalize aiohttp's exceptions into the
        :py:class:`~action0.client.errors.TransportError` family.

        :param error: the exception raised while sending
        :param request: the request that was being sent
        :return: the normalized exception (unknown types pass through)
        """
        # timeouts first: aiohttp's timeout errors subclass TimeoutError
        # (and some of them ClientError as well)
        if isinstance(error, asyncio.TimeoutError):
            return TimeoutError(str(error) or type(error).__name__, request=request)
        if isinstance(error, aiohttp.ClientError):
            return TransportError(str(error) or type(error).__name__, request=request)
        return error

    async def aclose(self) -> None:
        """
        Close the session this backend created for the running event
        loop. Sessions of other loops are closed when their loop shuts
        down (or by calling this inside that loop); a session that was
        passed in is left to its owner.
        """
        if self._sessions is not None:
            await self._sessions.aclose()

    async def __aenter__(self) -> "AiohttpBackend":
        """
        :return: the backend itself, closed again when the ``async with``
                 block ends
        """
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        """
        Close the backend on leaving the ``async with`` block.

        :param exc_info: the exception leaving the block, if any (ignored)
        """
        await self.aclose()

    def __repr__(self) -> str:
        """
        :return: the backend class name (no configuration secrets)
        """
        return f"{self.__class__.__name__}()"


async def _close_session(session: aiohttp.ClientSession) -> None:
    """
    Close an aiohttp session.

    :param session: the session to close
    """
    await session.close()
