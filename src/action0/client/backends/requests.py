"""
The `requests <https://requests.readthedocs.io/>`_ backend — a
:py:data:`~action0.client.backend.SyncBackend`.

Requires the ``requests`` extra: ``pip install "action0-client[requests]"``.
"""

from typing import Iterable
from typing import Iterator

import requests
import urllib3

from action0.req import BodyProducer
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
from ._body import body_length
from ._body import body_mode
from ._body import deliver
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

# requests reports the HTTP version of the response as a urllib3 int
_HTTP_VERSIONS = {9: "HTTP/0.9", 10: "HTTP/1.0", 11: "HTTP/1.1", 20: "HTTP/2"}


def _read_timed_out(error: Exception) -> bool:
    """
    Whether an error is a read timeout in disguise. While a body is
    read, the server falling silent is reported by urllib3 as a
    ``ReadTimeoutError`` — which requests wraps into a
    ``ConnectionError``, not into one of its timeout errors.

    :param error: the exception raised while sending or reading
    :return: whether it is a read timeout
    """
    if isinstance(error, urllib3.exceptions.ReadTimeoutError):
        return True
    return (
        isinstance(error, requests.ConnectionError)
        and bool(error.args)
        and isinstance(error.args[0], urllib3.exceptions.ReadTimeoutError)
    )


def _arriving(answer: requests.Response) -> Iterator[bytes]:
    """
    The body of an open response in the pieces it arrives in — for a
    request with a total timeout, whose clock is looked at after every
    piece. requests' own ``iter_content`` hands a piece over only when
    it is full: a body that comes in slowly would be noticed as overdue
    64 KiB later, or never.

    :param answer: the open response (sent with ``stream=True``)
    :return: the chunk iterator, decoded like ``iter_content``
    """
    raw = answer.raw
    read1 = getattr(raw, "read1", None)
    if read1 is None or not isinstance(raw, urllib3.BaseHTTPResponse):
        # urllib3 before 2.0, or the raw object of a transport adapter of
        # someone's own: the full pieces will have to do
        yield from answer.iter_content(CHUNK_SIZE)
        return
    while chunk := read1(CHUNK_SIZE, decode_content=True):
        yield chunk


class RequestsBackend(BaseSyncBackend):
    """
    A synchronous backend driving a :py:class:`requests.Session`.

    Example::

        from action0.client import Client
        from action0.client.backends.requests import RequestsBackend
        from action0.req import Request

        with RequestsBackend() as backend:
            response = Client(backend).send(Request("https://example.com/"))
            print(response.status)

    Notes on fidelity:

    - Streaming request bodies work: a
      :py:class:`~action0.req.body.BodyProducer` body is handed to requests
      as a chunk iterator (sent with chunked transfer encoding).
    - The response body is preloaded bytes by default. A request asks for
      a streamed or a spooled body with
      :py:attr:`RequestOptions.body <action0.client.options.RequestOptions.body>`
      (see :py:class:`~action0.client.options.BodyMode`); ``stream=True``
      makes streaming this backend's default.
    - The environment is honoured like by ``requests.get()``: proxies
      and the CA bundle named by ``REQUESTS_CA_BUNDLE`` /
      ``CURL_CA_BUNDLE`` apply, unless the session sets
      ``trust_env = False``.
    - Multiple response header lines with the same name are preserved when
      urllib3's raw headers are available; requests itself would merge them.
    - Multiple *request* header lines with the same name are merged into
      one comma-separated line, because requests only accepts a mapping.
      (``Cookie`` is the only field where this could matter in practice.)
    """

    def __init__(
        self,
        session: "requests.Session | None" = None,
        *,
        timeout: "float | tuple[float, float] | Timeout | None | Unset" = UNSET,
        follow_redirects: bool = True,
        stream: bool = False,
        hooks: Iterable[Hook] = (),
    ) -> None:
        """
        :param session: the session to send through — configure retries,
                        proxies, certificates etc. there; ``None`` creates
                        (and owns) a fresh one, closed again by
                        :py:meth:`close`
        :param timeout: how long a request may take — a
                        :py:class:`~action0.client.options.Timeout`; a
                        number of seconds, which limits the connect and
                        every silence of the server (a ``(connect,
                        read)`` tuple gives the two separately); or
                        ``None`` for no limit. The default is 30
                        seconds for connect and read. A request's own
                        :py:attr:`~action0.client.options.RequestOptions.timeout`
                        is laid over it. A ``total`` is kept by capping
                        the waits and checking the clock between the
                        pieces of the body (requests has no total of its
                        own), so it can be overrun by one read wait
        :param follow_redirects: whether 3xx responses are followed
                                 (transparently, like a browser)
        :param stream: whether response bodies are streamed by default
                       (``send`` then returns at headers arrival); a
                       request's own
                       :py:attr:`~action0.client.options.RequestOptions.body`
                       option takes precedence
        :param hooks: the instrumentation hooks to run around every send
        """
        super().__init__(hooks)
        self._session = session if session is not None else requests.Session()
        self._owns_session = session is None
        if isinstance(timeout, tuple):
            connect, read = timeout
            timeout = Timeout(connect=connect, read=read)
        # a requests session has no timeout of its own: the default
        # applies to a session that was passed in as well
        self._timeout = backend_timeout(timeout, own_client=True)
        self._follow_redirects = follow_redirects
        self._stream = stream

    def _send(self, request: Request) -> Response:
        """
        Send via the session: build a ``PreparedRequest`` from the given
        request and convert the ``requests.Response`` back.

        :param request: the request to send
        :return: the response
        """
        prepared = self._session.prepare_request(
            requests.Request(
                method=request.method,
                url=request.url.as_str(),
                headers=_merged_headers(request),
                data=_request_data(request),
            )
        )
        mode = body_mode(request, self._stream)
        timeout = timeout_for(request, self._timeout)
        deadline = Deadline(timeout.total, request)
        # With a total to keep, also a preloaded body is read here, chunk
        # by chunk with an eye on the clock: requests' own "read it all"
        # only returns when the last byte is there.
        chunked = mode is not BodyMode.PRELOAD or deadline.active
        # What Session.request() does between preparing and sending, and
        # Session.send() alone does not: take the proxies and the CA
        # bundle (REQUESTS_CA_BUNDLE / CURL_CA_BUNDLE) from the
        # environment and merge them with the session's own settings.
        settings = self._session.merge_environment_settings(
            prepared.url or request.url.as_str(), {}, chunked, None, None
        )
        answer = self._session.send(
            prepared,
            timeout=(deadline.cap(timeout.connect), deadline.cap(timeout.read)),
            allow_redirects=self._follow_redirects,
            **settings,
        )
        if deadline.active:
            try:
                deadline.check()  # connect and the wait for the headers, together
            except BaseException:
                answer.close()
                raise
        body: BodyTypes
        if mode is BodyMode.PRELOAD:
            if deadline.active:
                body = deadline.preload(_arriving(answer), answer.close)
            else:
                body = answer.content
        elif mode is BodyMode.SPOOL:
            # the body is read inside send(): the total covers it
            body = deliver(
                request,
                mode,
                deadline.watch(_arriving(answer))
                if deadline.active
                else answer.iter_content(CHUNK_SIZE),
                answer.close,
                self.translate_error,
            )
        else:
            # requests' close is safe in every state: a fully read body
            # was already released to the pool, a partial one is dropped
            body = deliver(
                request,
                mode,
                answer.iter_content(CHUNK_SIZE),
                answer.close,
                self.translate_error,
            )
        return Response(
            answer.status_code,
            headers=_response_headers(answer),
            body=body,
            reason=answer.reason,
            # a transport adapter other than the HTTP one may hand over
            # a raw object that knows no version (or none at all)
            http_version=_HTTP_VERSIONS.get(getattr(answer.raw, "version", 11), "HTTP/1.1"),
            request=request,
        )

    def translate_error(self, error: Exception, request: Request) -> BaseException:
        """
        Normalize requests' exceptions into the
        :py:class:`~action0.client.errors.TransportError` family.

        :param error: the exception raised while sending
        :param request: the request that was being sent
        :return: the normalized exception (unknown types pass through)
        """
        if isinstance(error, requests.Timeout) or _read_timed_out(error):
            return TimeoutError(str(error), request=request)
        # urllib3's own errors arrive bare when the body is read from
        # the raw response (see _arriving)
        if isinstance(error, (requests.RequestException, urllib3.exceptions.HTTPError)):
            return TransportError(str(error), request=request)
        return error

    def close(self) -> None:
        """
        Close the underlying session — but only if this backend created it;
        a session that was passed in is left to its owner.
        """
        if self._owns_session:
            self._session.close()

    def __enter__(self) -> "RequestsBackend":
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


def _merged_headers(request: Request) -> dict[str, str]:
    """
    The request headers as the mapping requests wants: multiple lines of
    one field are merged into a single comma-separated value (RFC 9110
    list syntax).

    :param request: the request whose headers to convert
    :return: the headers as a plain dictionary
    """
    return {name: ", ".join(values) for name, values in request.headers.as_dict().items()}


class _SizedChunks:
    """
    The chunks of a producer body together with their total length — the
    one form in which requests sends a streamed body with a
    ``Content-Length``. requests asks the body object for its length and
    ignores the header: an iterator without one is announced as chunked
    even when the headers carry a ``Content-Length``, and then sent
    unchunked, which no server can read.
    """

    def __init__(self, body: BodyProducer, length: int) -> None:
        """
        :param body: the producer
        :param length: the number of bytes it produces
        """
        self._body = body
        self._length = length

    def __iter__(self) -> Iterator[bytes]:
        """
        :return: the producer's chunks — read anew for every iteration,
                 so a body that can be read again is also there for a
                 redirect that repeats the request
        """
        return iter(self._body.chunks())

    def __len__(self) -> int:
        """
        :return: the total number of bytes
        """
        return self._length


def _request_data(request: Request) -> "bytes | Iterator[bytes] | _SizedChunks | None":
    """
    The request body in the form requests sends most faithfully: in-memory
    bodies as bytes, streaming producers as their chunk iterator — with
    their length where it is known (sent with a ``Content-Length``),
    bare otherwise (sent chunked).

    :param request: the request whose body to convert
    :return: the body for ``requests.Request(data=...)``
    """
    body = request.body
    if body is None:
        return None
    if isinstance(body, (bytes, str)):
        return request.body_bytes()
    length = body_length(request)
    if length is None:
        return body.chunks()
    if length == 0:
        # requests takes an empty sized body for "no length known" and
        # falls back to chunked: plain empty bytes say it right
        return b""
    return _SizedChunks(body, length)


def _response_headers(answer: requests.Response) -> list[tuple[str, str]]:
    """
    The response header lines, preserving repeated fields when urllib3
    exposes the raw lines (requests' own view merges repeated fields).

    :param answer: the requests response
    :return: the header lines as name/value tuples
    """
    raw = getattr(answer, "raw", None)
    raw_headers = getattr(raw, "headers", None)
    lines = raw_headers.items() if raw_headers is not None else answer.headers.items()
    # urllib3 passes a folded value on as it was sent, line break included
    return clean_headers(lines)
