"""
The stdlib `urllib <https://docs.python.org/3/library/urllib.request.html>`_
backend — a :py:data:`~action0.client.backend.SyncBackend` without any
third-party dependency, so a bare ``pip install action0-client`` can
already talk HTTP.

For anything demanding (connection pooling, retries, cookies, proxies
beyond the environment defaults), prefer the requests or httpx backend.
"""

import errno
import http.client
import socket
import urllib.error
import urllib.request
from typing import Any
from typing import Iterable
from typing import Iterator

from action0.req import Header
from action0.req import Request
from action0.req import Response
from action0.req.body import BodyTypes

from ..backend import BaseSyncBackend
from ..errors import TimeoutError
from ..errors import TransportError
from ..hooks import Hook
from ..options import BodyMode
from ..options import Timeout
from ._body import CHUNK_SIZE
from ._body import body_mode
from ._body import deliver
from ._body import length_header
from ._headers import clean_headers
from ._timeouts import DEFAULT_TIMEOUT as _DEFAULT_TIMEOUT
from ._timeouts import UNSET
from ._timeouts import Deadline
from ._timeouts import Unset
from ._timeouts import backend_timeout
from ._timeouts import timeout_for

DEFAULT_TIMEOUT = _DEFAULT_TIMEOUT
"""The timeout of a backend that is not given one: 30 seconds to connect,
and no silence of the server longer than 30 seconds."""

_READ_TIMEOUT = "_action0_read_timeout"
"""The attribute a ``urllib.request.Request`` carries its read timeout
in, from the backend to the handlers that open the connection."""

# http.client reports the HTTP version of the response as an int
_HTTP_VERSIONS = {9: "HTTP/0.9", 10: "HTTP/1.0", 11: "HTTP/1.1"}

# TLS failures while a response is read arrive bare, not wrapped in a
# URLError like the ones while connecting
_SSL_ERRORS: tuple[type[BaseException], ...]
try:
    import ssl

    _SSL_ERRORS = (ssl.SSLError,)
except ImportError:  # pragma: no cover — a Python built without OpenSSL
    _SSL_ERRORS = ()

# The network failures Python has no exception class of their own for:
# they arrive as a plain OSError with one of these error numbers. (Every
# other OSError is left alone — it may as well come from reading the
# file behind a request body.)
_NETWORK_ERRNOS = frozenset(
    number
    for number in (
        getattr(errno, name, None)
        for name in ("ENETDOWN", "ENETUNREACH", "ENETRESET", "EHOSTDOWN", "EHOSTUNREACH")
    )
    if number is not None
)


class _NoRedirects(urllib.request.HTTPRedirectHandler):
    """A redirect handler that doesn't: 3xx responses are returned as-is."""

    def redirect_request(self, *args: object, **kwargs: object) -> "urllib.request.Request | None":
        """
        :param args: the redirect details (ignored)
        :param kwargs: the redirect details (ignored)
        :return: always ``None`` — urllib then raises the 3xx as an
                 ``HTTPError``, which the backend converts to a Response
        """
        return None


class _Redirects(urllib.request.HTTPRedirectHandler):
    """
    The stdlib's redirect handler, passing the read timeout on: urllib
    builds a new request for the redirect target and copies its own
    ``timeout`` to it, but knows nothing of ours.
    """

    def redirect_request(
        self, req: urllib.request.Request, *args: Any, **kwargs: Any
    ) -> "urllib.request.Request | None":
        """
        :param req: the request that was answered with a redirect
        :param args: the redirect details
        :param kwargs: the redirect details
        :return: the request for the redirect target, with the read
                 timeout of the original one
        """
        following = super().redirect_request(req, *args, **kwargs)
        if following is not None and hasattr(req, _READ_TIMEOUT):
            setattr(following, _READ_TIMEOUT, getattr(req, _READ_TIMEOUT))
        return following


class _ReadTimeoutAfterConnect:
    """
    Mixed into the stdlib's connection classes: once the connection
    stands, the socket's timeout is switched from the connect timeout to
    the read timeout.

    urllib knows one timeout per request and uses it for connecting and
    for every read alike. The two have different jobs — a connection
    that does not come about within a few seconds will not, while a
    server may well take minutes to answer — and with this, the one that
    urllib is given is the connect timeout and the read timeout takes
    over from there.
    """

    #: set per connection, see _connection_factory
    _action0_read_timeout: "float | None" = None

    def connect(self) -> None:
        """Connect (within the connect timeout), then set the read timeout."""
        # super() is the stdlib connection class this is mixed into
        super().connect()  # type: ignore[misc]  # ty: ignore[unresolved-attribute]
        sock = getattr(self, "sock", None)
        if sock is not None:
            sock.settimeout(self._action0_read_timeout)


_SWITCHING: "dict[type, type]" = {}
"""The connection classes with the mixin, by the stdlib class they extend
— made once: a class per request would be a lot of garbage."""


def _connection_factory(http_class: Any, read: "float | None") -> Any:
    """
    What a handler hands to ``do_open`` in place of the connection
    class: makes a connection that switches to the given read timeout
    after connecting.

    :param http_class: the stdlib connection class (or whatever a caller
                       of ``do_open`` passes)
    :param read: the read timeout in seconds, ``None`` for no limit
    :return: a callable with the signature of the connection class
    """
    if not isinstance(http_class, type):
        return http_class  # a factory of someone else's: left alone
    switching = _SWITCHING.get(http_class)
    if switching is None:
        switching = type(http_class.__name__, (_ReadTimeoutAfterConnect, http_class), {})
        _SWITCHING[http_class] = switching

    def connection(*args: Any, **kwargs: Any) -> Any:
        made = switching(*args, **kwargs)
        made._action0_read_timeout = read
        return made

    return connection


class _SplitTimeouts:
    """
    Mixed into the stdlib's HTTP(S) handlers: connections are opened
    with the request's connect timeout and read with its read timeout
    (see :py:class:`_ReadTimeoutAfterConnect`).
    """

    def do_open(self, http_class: Any, req: urllib.request.Request, **http_conn_args: Any) -> Any:
        """
        :param http_class: the connection class
        :param req: the request, carrying its read timeout
        :param http_conn_args: passed on to the connection
        :return: the response
        """
        if hasattr(req, _READ_TIMEOUT):
            http_class = _connection_factory(http_class, getattr(req, _READ_TIMEOUT))
        # the stdlib handler class, mixed in below
        return super().do_open(http_class, req, **http_conn_args)  # type: ignore[misc]  # ty: ignore[unresolved-attribute]


class _HTTPHandler(_SplitTimeouts, urllib.request.HTTPHandler):
    """The stdlib's HTTP handler with separate connect and read timeouts."""


_handlers: "list[type]" = [_HTTPHandler]
if hasattr(urllib.request, "HTTPSHandler"):  # absent in a Python built without OpenSSL

    class _HTTPSHandler(_SplitTimeouts, urllib.request.HTTPSHandler):
        """The stdlib's HTTPS handler with separate connect and read timeouts."""

    _handlers.append(_HTTPSHandler)


def _one_timer(connect: "float | None", read: "float | None") -> "float | None":
    """
    The single timeout for an opener that cannot tell connecting from
    reading (one that was passed in): the longer of the two, so that
    neither is cut short.

    :param connect: the connect timeout in seconds, ``None`` for no limit
    :param read: the read timeout in seconds, ``None`` for no limit
    :return: the seconds for both, ``None`` for no limit
    """
    if connect is None or read is None:
        return None
    return max(connect, read)


class UrllibBackend(BaseSyncBackend):
    """
    A synchronous backend driving a stdlib
    :py:class:`urllib.request.OpenerDirector` — zero dependencies.

    Example::

        from action0.client import Client
        from action0.client.backends.urllib import UrllibBackend
        from action0.req import Request

        response = Client(UrllibBackend()).send(Request("https://example.com/"))
        print(response.status)

    Notes on fidelity:

    - Non-2xx statuses are returned as responses (urllib's ``HTTPError``
      is converted back), matching the other backends — status policy
      belongs to the operation layer.
    - Streaming request bodies work: a
      :py:class:`~action0.req.body.BodyProducer` body is handed to urllib
      as a chunk iterator (sent with chunked transfer encoding).
    - The response body is preloaded bytes by default. A request asks for
      a streamed or a spooled body with
      :py:attr:`RequestOptions.body <action0.client.options.RequestOptions.body>`
      (see :py:class:`~action0.client.options.BodyMode`); ``stream=True``
      makes streaming this backend's default.
    - Multiple response header lines with the same name are preserved.
    - Multiple *request* header lines are merged into one comma-separated
      line, and urllib normalizes request header casing (``X-Api-key``
      style) — semantically equivalent per RFC 9110.
    - A request with a body but without a ``Content-Type`` is sent as
      ``application/octet-stream``. The other backends send no
      ``Content-Type`` then; urllib cannot, and would label the body as
      an HTML form (``application/x-www-form-urlencoded``) instead.
    """

    def __init__(
        self,
        opener: "urllib.request.OpenerDirector | None" = None,
        *,
        timeout: "float | Timeout | None | Unset" = UNSET,
        follow_redirects: bool = True,
        stream: bool = False,
        hooks: Iterable[Hook] = (),
    ) -> None:
        """
        :param opener: the opener to send through — configure proxy or
                       auth handlers there; ``None`` builds a default one.
                       The ``follow_redirects`` argument only applies to
                       the built opener.
        :param timeout: how long a request may take — a
                        :py:class:`~action0.client.options.Timeout`; a
                        number of seconds, which limits the connect and
                        every silence of the server; or ``None`` for no
                        limit. The default is 30 seconds for connect and
                        read. A request's own
                        :py:attr:`~action0.client.options.RequestOptions.timeout`
                        is laid over it. An opener that was passed in
                        cannot tell connecting from reading: it gets the
                        longer of the two for both. A ``total`` is kept
                        by capping the waits and checking the clock
                        between the pieces of the body (urllib has no
                        total), so it can be overrun by one read wait
        :param follow_redirects: whether 3xx responses are followed
        :param stream: whether response bodies are streamed by default
                       (``send`` then returns at headers arrival); a
                       request's own
                       :py:attr:`~action0.client.options.RequestOptions.body`
                       option takes precedence
        :param hooks: the instrumentation hooks to run around every send
        """
        super().__init__(hooks)
        # only the handlers of an opener built here time connecting and
        # reading separately
        self._splits_timeouts = opener is None
        if opener is None:
            redirects = _Redirects() if follow_redirects else _NoRedirects()
            opener = urllib.request.build_opener(redirects, *(handler() for handler in _handlers))
        self._opener = opener
        self._timeout = backend_timeout(timeout, own_client=True)
        self._stream = stream

    def _send(self, request: Request) -> Response:
        """
        Send via the opener and convert the response back — including
        ``HTTPError``, which urllib raises for every non-2xx status but
        which *is* the response.

        :param request: the request to send
        :return: the response
        """
        raw = urllib.request.Request(
            request.url.as_str(),
            method=request.method,
            headers=_merged_headers(request),
            data=_request_data(request),
        )
        timeout = timeout_for(request, self._timeout)
        deadline = Deadline(timeout.total, request)
        connect, read = deadline.cap(timeout.connect), deadline.cap(timeout.read)
        if self._splits_timeouts:
            # urllib's one timeout is the connect timeout; the read
            # timeout travels on the request to the connection
            setattr(raw, _READ_TIMEOUT, read)
        else:
            connect = _one_timer(connect, read)
        try:
            answer = self._opener.open(raw, timeout=connect)
        except urllib.error.HTTPError as error:
            answer = error
        if deadline.active:
            try:
                deadline.check()  # connect and the wait for the headers, together
            except BaseException:
                answer.close()
                raise
        mode = body_mode(request, self._stream)
        body: BodyTypes
        if mode is BodyMode.PRELOAD:
            if deadline.active:
                # with a total to keep, the body is read chunk by chunk
                # with an eye on the clock
                body = deadline.preload(_chunks(answer, arriving=True), answer.close)
            else:
                try:
                    body = answer.read()
                finally:
                    answer.close()
        elif mode is BodyMode.SPOOL:
            # the body is read inside send(): the total covers it
            body = deliver(
                request,
                mode,
                deadline.watch(_chunks(answer, arriving=deadline.active)),
                answer.close,
                self.translate_error,
            )
        else:
            # a streamed body keeps the connection until it is consumed
            # or closed
            body = deliver(request, mode, _chunks(answer), answer.close, self.translate_error)
        status = answer.status
        assert status is not None  # always set for HTTP responses
        return Response(
            status,
            # Message.items() keeps multiple lines per field intact — and
            # a folded value as it was sent, line break included
            headers=clean_headers(answer.headers.items()),
            body=body,
            reason=answer.reason if isinstance(answer.reason, str) else None,
            http_version=_HTTP_VERSIONS.get(getattr(answer, "version", 11), "HTTP/1.1"),
            request=request,
        )

    def translate_error(self, error: Exception, request: Request) -> BaseException:
        """
        Normalize urllib's exceptions into the
        :py:class:`~action0.client.errors.TransportError` family.

        :param error: the exception raised while sending
        :param request: the request that was being sent
        :return: the normalized exception (unknown types pass through)
        """
        # socket.timeout is the built-in TimeoutError; urllib raises it
        # bare or wrapped in a URLError, depending on where it hits
        if isinstance(error, socket.timeout):
            return TimeoutError(str(error) or "timed out", request=request)
        if isinstance(error, urllib.error.URLError):
            if isinstance(error.reason, socket.timeout):
                return TimeoutError(str(error.reason) or "timed out", request=request)
            return TransportError(str(error.reason), request=request)
        if isinstance(error, (http.client.HTTPException, ConnectionError, *_SSL_ERRORS)):
            return TransportError(str(error) or type(error).__name__, request=request)
        if isinstance(error, OSError) and error.errno in _NETWORK_ERRNOS:
            return TransportError(str(error) or type(error).__name__, request=request)
        return error

    def close(self) -> None:
        """
        Close the opener (and with it any handler-held connections).
        """
        self._opener.close()

    def __enter__(self) -> "UrllibBackend":
        """
        :return: the backend itself, closed again when the ``with`` block
                 ends
        """
        return self

    def __exit__(self, *exc_info: object) -> None:
        """
        Close the backend on leaving the ``with`` block.

        :param exc_info: the exception leaving the block, if any (ignored)
        """
        self.close()

    def __repr__(self) -> str:
        """
        :return: the backend class name (no configuration secrets)
        """
        return f"{self.__class__.__name__}()"


def _chunks(answer: Any, *, arriving: bool = False) -> Iterator[bytes]:
    """
    The body of an open response, read from the connection chunk by
    chunk.

    :param answer: the open urllib response (an ``addinfourl`` or an
                   ``HTTPError`` — both read alike, and neither is
                   precisely typed in typeshed, hence ``Any``)
    :param arriving: hand the body over in the pieces it arrives in
                     instead of full chunks — for a request with a total
                     timeout, whose clock is looked at after every
                     piece: a full chunk of a slowly arriving body would
                     come 64 KiB late, or never
    :return: the chunk iterator
    :raises http.client.IncompleteRead: if the connection ends before the
                                        announced Content-Length arrived
    """
    read = answer.read1 if arriving else answer.read
    while chunk := read(CHUNK_SIZE):
        yield chunk
    # http.client only checks the Content-Length when a body is read in
    # one go; read(amount) just returns b"" when the peer hangs up early.
    # Its countdown of the bytes still expected tells the two apart. (An
    # HTTPError wraps the actual response as .fp.)
    for source in (answer, getattr(answer, "fp", None)):
        missing = getattr(source, "length", None)
        if isinstance(missing, int) and missing > 0:
            raise http.client.IncompleteRead(b"", missing)


def _merged_headers(request: Request) -> dict[str, str]:
    """
    The request headers as the mapping urllib wants: multiple lines of
    one field are merged into a single comma-separated value (RFC 9110
    list syntax). A request with a body but without a ``Content-Type``
    gets ``application/octet-stream``, see below.

    :param request: the request whose headers to convert
    :return: the headers as a plain dictionary
    """
    headers = {name: ", ".join(values) for name, values in request.headers.as_dict().items()}
    if request.body is not None and Header.CONTENT_TYPE not in request.headers:
        # urllib labels every body without a Content-Type as an HTML form
        # ("application/x-www-form-urlencoded") and offers no way to send
        # none. This is the label that says the same as none: just bytes
        # (RFC 9110, section 8.3).
        headers[Header.CONTENT_TYPE] = "application/octet-stream"
    # a producer body that knows its length: with the header, http.client
    # sends it as it is instead of chunked
    length = length_header(request)
    if length is not None:
        headers[length[0]] = length[1]
    return headers


def _request_data(request: Request) -> "bytes | Iterator[bytes] | None":
    """
    The request body in the form urllib sends most faithfully: in-memory
    bodies as bytes, streaming producers as their chunk iterator
    (http.client sends iterables chunked, unless the headers announce
    their length).

    :param request: the request whose body to convert
    :return: the body for ``urllib.request.Request(data=...)``
    """
    if request.body is None:
        return None
    if isinstance(request.body, (bytes, str)):
        return request.body_bytes()
    return request.body.chunks()
