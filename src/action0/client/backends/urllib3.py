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
from ._body import CHUNK_SIZE
from ._body import body_mode
from ._body import deliver
from ._headers import clean_headers

DEFAULT_TIMEOUT = 30.0
"""The default total number of seconds to wait for connect + read."""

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
        timeout: "float | None" = DEFAULT_TIMEOUT,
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
        :param timeout: the total seconds to wait for connect + read;
                        ``None`` waits forever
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
        self._timeout = timeout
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
        arguments: dict[str, Any] = {
            "body": _request_data(request),
            "headers": _merged_headers(request),
            "timeout": urllib3.Timeout(total=self._timeout),
            "redirect": self._follow_redirects,
            "preload_content": mode is BodyMode.PRELOAD,
        }
        if self._retries is not None:
            arguments["retries"] = self._retries
        answer = self._pool.urlopen(request.method, request.url.as_str(), **arguments)
        body: BodyTypes
        if mode is BodyMode.PRELOAD:
            body = answer.data
        else:
            chunks, close = _open_stream(answer)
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
    answer: urllib3.BaseHTTPResponse,
) -> "tuple[Iterator[bytes], Callable[[], None]]":
    """
    The body of an open response as a chunk iterator, with the matching
    cleanup: a body read to its end releases the connection back into
    the pool, anything less closes it (a partially read connection must
    never be reused).

    :param answer: the urllib3 response (with ``preload_content=False``)
    :return: the chunk iterator and the function releasing the connection
    """
    completed = False

    def chunks() -> Iterator[bytes]:
        nonlocal completed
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

    :param request: the request whose headers to convert
    :return: the headers as a plain dictionary
    """
    return {name: ", ".join(values) for name, values in request.headers.as_dict().items()}


def _request_data(request: Request) -> "bytes | Iterator[bytes] | None":
    """
    The request body in the form urllib3 sends most faithfully: in-memory
    bodies as bytes, streaming producers as their chunk iterator (sent
    chunked).

    :param request: the request whose body to convert
    :return: the body for ``urlopen(body=...)``
    """
    if request.body is None:
        return None
    if isinstance(request.body, (bytes, str)):
        return request.body_bytes()
    return request.body.chunks()
