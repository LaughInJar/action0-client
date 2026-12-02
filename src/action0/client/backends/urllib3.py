"""
The `urllib3 <https://urllib3.readthedocs.io/>`_ backend — a
:py:data:`~action0.client.backend.SyncBackend` for projects that use
urllib3's pools directly, without requests on top.

Requires the ``urllib3`` extra: ``pip install "action0-client[urllib3]"``.
"""

from typing import Any
from typing import Callable
from typing import Iterable
from typing import Iterator

import urllib3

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

# urllib3 reports the HTTP version of the response as an int
_HTTP_VERSIONS = {9: "HTTP/0.9", 10: "HTTP/1.0", 11: "HTTP/1.1", 20: "HTTP/2"}


class Urllib3Backend(BaseSyncBackend):
    """
    A synchronous backend driving a :py:class:`urllib3.PoolManager`.

    Example::

        from action0.client import Client
        from action0.client.backends.urllib3 import Urllib3Backend
        from action0.req import Request

        with Urllib3Backend() as backend:
            response = Client(backend).send(Request("https://example.com/"))
            print(response.status)

    Notes on fidelity:

    - Non-2xx statuses are returned as responses (urllib3 never raises for
      them) — status policy belongs to the operation layer.
    - Streaming request bodies work: a
      :py:class:`~action0.req.body.BodyProducer` body is handed to urllib3
      as a chunk iterator.
    - The response body is preloaded bytes by default. A request asks for
      a streamed or a spooled body with
      :py:attr:`RequestOptions.body <action0.client.options.RequestOptions.body>`
      (see :py:class:`~action0.client.options.BodyMode`); ``stream=True``
      makes streaming this backend's default.
    - Multiple response header lines with the same name are preserved
      (urllib3's header dict keeps them apart).
    - Multiple *request* header lines are merged into one comma-separated
      line, because urllib3 only accepts a mapping.
    """

    def __init__(
        self,
        pool: "urllib3.PoolManager | None" = None,
        *,
        timeout: "float | Timeout | None | Unset" = UNSET,
        follow_redirects: bool = True,
        retries: "urllib3.Retry | bool | int | None" = None,
        stream: bool = False,
        hooks: Iterable[Hook] = (),
    ) -> None:
        """
        :param pool: the pool manager to send through — configure
                     connection limits, TLS, proxies etc. there; ``None``
                     creates (and owns) a default one, emptied again by
                     :py:meth:`close`
        :param timeout: how long a request may take — a
                        :py:class:`~action0.client.options.Timeout`; a
                        number of seconds, which limits the connect and
                        every silence of the server; or ``None`` for no
                        limit. The default is 30 seconds for connect and
                        read. It is passed with every request, so it
                        takes the place of a timeout configured on a
                        pool that was passed in. A request's own
                        :py:attr:`~action0.client.options.RequestOptions.timeout`
                        is laid over it. A ``total`` is kept by capping
                        the waits and checking the clock between the
                        pieces of the body — urllib3's own "total" is a
                        budget for the single waits, not a deadline — so
                        it can be overrun by one read wait
        :param follow_redirects: whether 3xx responses are followed
        :param retries: urllib3's retry policy, passed through per request
                        (a :py:class:`urllib3.util.Retry`, a count, or
                        ``False`` to raise transport errors immediately);
                        ``None`` uses urllib3's default
        :param stream: whether response bodies are streamed by default
                       (``send`` then returns at headers arrival); a
                       request's own
                       :py:attr:`~action0.client.options.RequestOptions.body`
                       option takes precedence
        :param hooks: the instrumentation hooks to run around every send
        """
        super().__init__(hooks)
        self._pool = pool if pool is not None else urllib3.PoolManager()
        self._owns_pool = pool is None
        self._timeout = backend_timeout(timeout, own_client=True)
        self._follow_redirects = follow_redirects
        self._retries = retries
        self._stream = stream

    def _send(self, request: Request) -> Response:
        """
        Send via the pool manager and convert the response back.

        :param request: the request to send
        :return: the response
        """
        mode = body_mode(request, self._stream)
        timeout = timeout_for(request, self._timeout)
        deadline = Deadline(timeout.total, request)
        # with a total to keep, also a preloaded body is read here, chunk
        # by chunk with an eye on the clock
        preloaded_by_urllib3 = mode is BodyMode.PRELOAD and not deadline.active
        arguments: dict[str, Any] = {
            "body": _request_data(request),
            "headers": _merged_headers(request),
            "timeout": urllib3.Timeout(
                connect=deadline.cap(timeout.connect), read=deadline.cap(timeout.read)
            ),
            "redirect": self._follow_redirects,
            "preload_content": preloaded_by_urllib3,
        }
        if self._retries is not None:
            arguments["retries"] = self._retries
        answer = self._pool.urlopen(request.method, request.url.as_str(), **arguments)
        body: BodyTypes
        if preloaded_by_urllib3:
            body = answer.data
        else:
            chunks, close = _open_stream(answer, arriving=deadline.active)
            if deadline.active:
                try:
                    deadline.check()  # connect and the wait for the headers, together
                except BaseException:
                    close()
                    raise
            if mode is BodyMode.PRELOAD:
                body = deadline.preload(chunks, close)
            elif mode is BodyMode.SPOOL:
                # the body is read inside send(): the total covers it
                body = deliver(request, mode, deadline.watch(chunks), close, self.translate_error)
            else:
                body = deliver(request, mode, chunks, close, self.translate_error)
        return Response(
            answer.status,
            # urllib3's HTTPHeaderDict keeps multiple lines per field —
            # and a folded value as it was sent, line break included
            headers=clean_headers(answer.headers.items()),
            body=body,
            reason=answer.reason,
            http_version=_HTTP_VERSIONS.get(answer.version, "HTTP/1.1"),
            request=request,
        )

    def translate_error(self, error: Exception, request: Request) -> BaseException:
        """
        Normalize urllib3's exceptions into the
        :py:class:`~action0.client.errors.TransportError` family.

        :param error: the exception raised while sending
        :param request: the request that was being sent
        :return: the normalized exception (unknown types pass through)
        """
        # both may arrive bare or wrapped in a MaxRetryError once the retry
        # budget is exhausted
        reason = error.reason if isinstance(error, urllib3.exceptions.MaxRetryError) else error
        # a connection that could not be established (refused, host not
        # found) is no timeout, although urllib3 derives its
        # NewConnectionError from ConnectTimeoutError — checked first
        if isinstance(reason, urllib3.exceptions.NewConnectionError):
            return TransportError(str(reason) or type(reason).__name__, request=request)
        if isinstance(error, urllib3.exceptions.TimeoutError):
            return TimeoutError(str(error) or type(error).__name__, request=request)
        if isinstance(error, urllib3.exceptions.MaxRetryError) and isinstance(
            error.reason, urllib3.exceptions.TimeoutError
        ):
            return TimeoutError(str(error.reason), request=request)
        if isinstance(error, urllib3.exceptions.HTTPError):
            return TransportError(str(error) or type(error).__name__, request=request)
        return error

    def close(self) -> None:
        """
        Empty the pool manager (closing its kept-alive connections) — but
        only if this backend created it; a pool that was passed in is left
        to its owner.
        """
        if self._owns_pool:
            self._pool.clear()

    def __enter__(self) -> "Urllib3Backend":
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


def _open_stream(
    answer: urllib3.BaseHTTPResponse, *, arriving: bool = False
) -> "tuple[Iterator[bytes], Callable[[], None]]":
    """
    The body of an open response as a chunk iterator, with the matching
    cleanup: a body read to its end releases the connection back into
    the pool, anything less closes it (a partially read connection must
    never be reused).

    :param answer: the urllib3 response (with ``preload_content=False``)
    :param arriving: hand the body over in the pieces it arrives in
                     instead of full chunks — for a request with a total
                     timeout, whose clock is looked at after every
                     piece: a full chunk of a slowly arriving body would
                     come 64 KiB late, or never
    :return: the chunk iterator and the function releasing the connection
    """
    completed = False

    def chunks() -> Iterator[bytes]:
        nonlocal completed
        if arriving:
            while chunk := answer.read1(CHUNK_SIZE, decode_content=True):
                yield chunk
        else:
            yield from answer.stream(CHUNK_SIZE)
        completed = True

    def close() -> None:
        if completed:
            answer.release_conn()
        else:
            answer.close()

    return chunks(), close


def _merged_headers(request: Request) -> dict[str, str]:
    """
    The request headers as the mapping urllib3 wants: multiple lines of
    one field are merged into a single comma-separated value (RFC 9110
    list syntax).

    A producer body that knows its length gets its ``Content-Length``
    here: urllib3 then sends it as it is instead of chunked.

    :param request: the request whose headers to convert
    :return: the headers as a plain dictionary
    """
    headers = {name: ", ".join(values) for name, values in request.headers.as_dict().items()}
    length = length_header(request)
    if length is not None:
        headers[length[0]] = length[1]
    return headers


def _request_data(request: Request) -> "bytes | Iterator[bytes] | None":
    """
    The request body in the form urllib3 sends most faithfully: in-memory
    bodies as bytes, streaming producers as their chunk iterator (sent
    chunked, unless the headers announce its length).

    :param request: the request whose body to convert
    :return: the body for ``urlopen(body=...)``
    """
    if request.body is None:
        return None
    if isinstance(request.body, (bytes, str)):
        return request.body_bytes()
    return request.body.chunks()
