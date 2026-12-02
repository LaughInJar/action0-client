"""
The generic API client (:py:class:`APIClient`): binds a backend, a base URL
and default headers, and sends typed
:py:class:`~action0.client.operation.Operation` instances.
"""

from __future__ import annotations

from concurrent.futures import Future
from typing import TYPE_CHECKING
from typing import Any
from typing import AsyncIterator
from typing import Awaitable
from typing import Callable
from typing import Concatenate
from typing import Coroutine
from typing import Generic
from typing import Iterator
from typing import ParamSpec
from typing import TypeVar
from typing import overload

from action0.req import Headers
from action0.req import Request
from action0.req import Response
from action0.req.headers import HeaderTypes
from action0.url import Url

from ._parse import PARSE_KEY
from ._parse import ParseOnce
from ._redact import redacted_url
from .backend import Backend
from .backend import BackendT_co
from .flow import Steps
from .operation import Operation

if TYPE_CHECKING:
    # twisted is an optional dependency: only the type checker sees this
    from twisted.internet.defer import Deferred

R = TypeVar("R")
"""The parsed result type of the operation being sent."""

P = ParamSpec("P")
"""The parameters of a portable function, behind its :py:class:`~action0.client.flow.Steps`."""


class APIClient(Generic[BackendT_co]):
    """
    A client for one HTTP API: it holds the backend, the base URL and the
    default headers, and :py:meth:`send` turns an
    :py:class:`~action0.client.operation.Operation` into a request, sends
    it and parses the response — through :py:meth:`Operation.parse
    <action0.client.operation.Operation.parse>`, attached via the backend's
    ``map``.

    The result type follows the operation *and* the backend: for an
    ``Operation[Item]``, ``send`` returns

    - ``Item`` with a sync backend,
    - ``Awaitable[Item]`` with an async backend,
    - ``Deferred[Item]`` with a Twisted backend

    — and the type checker knows it. The same client class serves every
    execution model; only the backend changes. (The three shipped models
    are typed precisely; a backend with any other wrapper type works the
    same way at runtime, its ``send`` result is just typed ``Any`` — see
    :py:meth:`send`.)

    Example (with the test-double backend standing in for a real one)::

        >>> from typing import Any
        >>> from action0.client import JsonOperation, query
        >>> from action0.client.testing import StubBackend
        >>> from action0.req import Response
        >>>
        >>> class SearchItems(JsonOperation[Any]):
        ...     path = "/items"
        ...     q: str = query()
        >>>
        >>> backend = StubBackend(Response(200, body='{"hits": 2}'))
        >>> client = APIClient(backend, "https://api.example.com/v1")
        >>> client.send(SearchItems(q="thing"))
        {'hits': 2}
        >>> backend.requests[0].url.as_str()
        'https://api.example.com/v1/items?q=thing'

    The same operations sent asynchronously — only the backend differs::

        >>> import asyncio
        >>> from action0.client.testing import AsyncStubBackend
        >>>
        >>> client = APIClient(AsyncStubBackend(Response(200, body="[]")), "https://api.example.com/v1")
        >>> asyncio.run(client.send(SearchItems(q="thing")))
        []

    Real API clients usually subclass, fixing base URL and auth (keep the
    backend type variable so the typed overloads keep working)::

        class ExampleClient(APIClient[BackendT_co]):
            def __init__(self, backend: BackendT_co, token: str) -> None:
                super().__init__(
                    backend,
                    "https://api.example.com/v1",
                    headers={"Authorization": f"Bearer {token}"},
                )
    """

    def __init__(
        self,
        backend: BackendT_co,
        base_url: str | Url,
        *,
        headers: HeaderTypes | None = None,
    ) -> None:
        """
        :param backend: the backend performing the HTTP I/O — any
                        implementation of the
                        :py:class:`~action0.client.backend.Backend`
                        protocol, whatever its execution model
        :param base_url: the URL the operations' paths are appended to,
                         e.g. ``"https://api.example.com/v2"`` (a given
                         ``Url`` instance is copied). A URL with a host
                         needs its scheme: ``"//api.example.com/v2"`` is
                         refused
        :param headers: default header lines added to every request that
                        does not set them itself — the typical place for
                        credentials that never change (an API key)
        :raises ValueError: if the base URL names a host without a scheme
        """
        self._backend = backend
        self.base_url = Url(base_url) if isinstance(base_url, str) else base_url.copy()
        if self.base_url.hostname is not None and not self.base_url.scheme:
            # "//api.example.com/v2": no backend can send to that
            raise ValueError(
                f"the base URL {redacted_url(self.base_url)!r} has a host but no scheme"
                ' — write it out, e.g. "https://api.example.com/v2"'
            )
        """The URL every operation path is appended to."""
        self.headers = Headers(headers)
        """The default headers, added to requests that don't set them."""

    @property
    def backend(self) -> BackendT_co:
        """The backend this client sends through (as its concrete type)."""
        return self._backend

    def prepare(self, request: Request) -> Request:
        """
        Last touches before a request is sent: the default
        :py:attr:`headers` are added — per header field, only if the
        request does not set that field itself.

        Override this for per-request work that is done once per send
        (call ``super().prepare(request)`` to keep the default-header
        behavior)::

            class TracedClient(APIClient[BackendT_co]):
                def prepare(self, request: Request) -> Request:
                    request = super().prepare(request)
                    request.headers["X-Request-ID"] = uuid.uuid4().hex
                    return request

        Not the place for signatures and tokens: this runs once, before
        any retry, while a signature has to be made — and a token has to
        be valid — for every attempt. That is what the auth backends are
        for, see :py:mod:`action0.client.auth`.

        :param request: the request built from an operation
        :return: the request to actually send
        """
        for name in self.headers:
            if name not in request.headers:
                request.headers.add(name, self.headers.get_all(name))
        return request

    # The implementation below is execution-model-agnostic; only this
    # typing facade is not: "the backend's wrapper, around R" cannot be
    # expressed for an arbitrary wrapper (Python has no higher-kinded
    # types), so the shipped execution models are spelled out as overloads
    # — Deferred before Awaitable, because a Deferred *is* awaitable and
    # the narrower claim must win. Every other wrapper type falls through
    # to the last overload and is typed Any.
    @overload
    def send(self: APIClient[Backend[Response]], operation: Operation[R]) -> R: ...

    @overload
    def send(
        self: APIClient[Backend[Deferred[Response]]], operation: Operation[R]
    ) -> Deferred[R]: ...

    @overload
    def send(
        self: APIClient[Backend[Awaitable[Response]]], operation: Operation[R]
    ) -> Awaitable[R]: ...

    @overload
    def send(self: APIClient[Backend[Future[Response]]], operation: Operation[R]) -> Future[R]: ...

    @overload
    def send(self, operation: Operation[R]) -> Any: ...

    def send(self, operation: Operation[Any]) -> Any:
        """
        Send an operation: build its request (:py:meth:`Operation.as_request
        <action0.client.operation.Operation.as_request>` with this client's
        base URL, then :py:meth:`prepare`), send it through the backend,
        and parse the response via :py:meth:`Operation.parse
        <action0.client.operation.Operation.parse>` — attached with the
        backend's ``map``, so it runs inside whatever wrapper the backend
        returns.

        :param operation: the operation to execute
        :return: the parsed result, wrapped according to the backend's
                 execution model: plain for a sync backend, awaitable for
                 an async backend, a Deferred for a Twisted backend, a
                 Future for a thread-pool backend — those four are typed
                 precisely; any other execution model works the same way
                 but is typed ``Any`` (for precise typing of a custom
                 wrapper, subclass and re-declare ``send`` — see the
                 *Other execution models* section of the guide)
        :raises action0.client.errors.ClientError: transport failures and
                response parsing failures (for async and Twisted backends
                they arrive at ``await`` time / in the errback instead of
                being raised here)
        """
        request = self.prepare(operation.as_request(self.base_url))
        # the parse step rides along on the request, so that retrying and
        # caching wrappers can ask whether a response is usable; the memo
        # makes sure parsing still runs once per response
        parse = ParseOnce(operation.parse)
        request.meta[PARSE_KEY] = parse
        backend = self._backend
        return backend.map(backend.send(request), parse)

    def _steps(self) -> tuple[Any, Steps]:
        """
        What portable code runs with on this client's backend.

        :return: the backend's runner and the steps built on it
        :raises TypeError: if the backend cannot run portable code
        """
        runner = getattr(self._backend, "runner", None)
        if runner is None:
            raise TypeError(
                f"{self._backend!r} cannot run portable code: it has no runner. Backends"
                " built on the base classes and on the wrapper base classes have one; a"
                " backend of your own needs a `runner` property returning the runner of"
                " its execution model (see action0.client.flow)"
            )
        return runner, Steps(self, runner)

    # The typing facade of run() and iterate() mirrors send(): what comes
    # back is wrapped the way the backend wraps things, which only
    # overloads on the self type can say (see send()).
    #
    # (For their docstrings: the documentation tool inserts the list of
    # overloads after the FIRST paragraph, so that one must not end in
    # "::" with its code block following.)
    @overload
    def run(
        self: APIClient[Backend[Response]],
        flow: Callable[Concatenate[Steps, P], Coroutine[Any, Any, R]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...

    @overload
    def run(
        self: APIClient[Backend[Deferred[Response]]],
        flow: Callable[Concatenate[Steps, P], Coroutine[Any, Any, R]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Deferred[R]: ...

    @overload
    def run(
        self: APIClient[Backend[Awaitable[Response]]],
        flow: Callable[Concatenate[Steps, P], Coroutine[Any, Any, R]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Awaitable[R]: ...

    @overload
    def run(
        self: APIClient[Backend[Future[Response]]],
        flow: Callable[Concatenate[Steps, P], Coroutine[Any, Any, R]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Future[R]: ...

    @overload
    def run(
        self,
        flow: Callable[Concatenate[Steps, P], Coroutine[Any, Any, R]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Any: ...

    def run(self, flow: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """
        Run portable code: a coroutine function that takes a
        :py:class:`~action0.client.flow.Steps` first and awaits only
        what that offers — logic over several requests, written once
        for every execution model (see :py:mod:`action0.client.flow`).

        Example::

            async def all_items(api: Steps, shelf: str) -> list[Item]:
                items: list[Item] = []
                page = await api.send(ListItems(shelf=shelf))
                while True:
                    items += page.items
                    if page.next_url is None:
                        return items
                    page = await api.send(follow(ListItems(shelf=shelf), page.next_url))


            items = client.run(all_items, "a")  # with a sync backend
            items = await client.run(all_items, "a")  # with an async backend

        :param flow: the coroutine function
        :param \\*args: its arguments after the steps
        :param \\*\\*kwargs: its keyword arguments
        :return: what it returns, wrapped according to the backend's
                 execution model, like the result of :py:meth:`send`:
                 plain for a sync backend, awaitable for an async one,
                 a Deferred for Twisted, a Future for the thread pool
        :raises TypeError: if the backend cannot run portable code
        :raises RuntimeError: on a backend without an event loop, if the
                              code awaits something other than its steps
        """
        runner, steps = self._steps()
        return runner.run(flow(steps, *args, **kwargs))

    @overload
    def iterate(
        self: APIClient[Backend[Response]],
        flow: Callable[Concatenate[Steps, P], AsyncIterator[R]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Iterator[R]: ...

    @overload
    def iterate(
        self: APIClient[Backend[Deferred[Response]]],
        flow: Callable[Concatenate[Steps, P], AsyncIterator[R]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> AsyncIterator[R]: ...

    @overload
    def iterate(
        self: APIClient[Backend[Awaitable[Response]]],
        flow: Callable[Concatenate[Steps, P], AsyncIterator[R]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> AsyncIterator[R]: ...

    @overload
    def iterate(
        self: APIClient[Backend[Future[Response]]],
        flow: Callable[Concatenate[Steps, P], AsyncIterator[R]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Iterator[R]: ...

    @overload
    def iterate(
        self,
        flow: Callable[Concatenate[Steps, P], AsyncIterator[R]],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Any: ...

    def iterate(self, flow: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """
        Iterate over what portable code yields: an async generator
        function that takes a :py:class:`~action0.client.flow.Steps`
        first — for results that should arrive as they are fetched
        instead of all at once.

        Example::

            async def each_item(api: Steps, shelf: str) -> AsyncIterator[Item]:
                page = await api.send(ListItems(shelf=shelf))
                while True:
                    for item in page.items:
                        yield item
                    if page.next_url is None:
                        return
                    page = await api.send(follow(ListItems(shelf=shelf), page.next_url))


            for item in client.iterate(each_item, "a"):  # sync backend
                ...
            async for item in client.iterate(each_item, "a"):  # async backend
                ...

        Requests are made as the items are asked for: a loop that stops
        early leaves the remaining pages unfetched.

        :param flow: the async generator function
        :param \\*args: its arguments after the steps
        :param \\*\\*kwargs: its keyword arguments
        :return: an iterator for a sync or thread-pool backend (which
                 blocks while a request is made), an async iterator for
                 an async or Twisted backend
        :raises TypeError: if the backend cannot run portable code
        """
        runner, steps = self._steps()
        return runner.iterate(flow(steps, *args, **kwargs))

    def __repr__(self) -> str:
        """
        :return: the client with its base URL and backend, e.g.
                 ``APIClient(https://api.example.com/v1 via StubBackend())``
                 — a password and secret query parameters in the base
                 URL are shown as ``***``, like in the ``repr()`` of a
                 request
        """
        return f"{self.__class__.__name__}({redacted_url(self.base_url)} via {self._backend!r})"
