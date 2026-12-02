"""
Follow-up requests: logic that takes several requests — all pages of a
listing, a job that is started and then polled, a download in parts —
written **once** and run on whatever execution model the backend has.

:py:meth:`APIClient.send <action0.client.api.APIClient.send>` sends one
operation, and its result arrives the way the backend delivers things: a
value, an awaitable, a Deferred, a Future. Application code knows which
and can simply loop. A library of API clients does not: its "fetch all
pages" would have to exist once per execution model.

Here it exists once, as an ordinary coroutine function that gets a
:py:class:`Steps` object and awaits only what that offers::

    >>> from typing import Any
    >>> from action0.client import APIClient, JsonOperation, query
    >>> from action0.client.testing import StubBackend, AsyncStubBackend
    >>> from action0.req import Request, Response
    >>>
    >>> class ListItems(JsonOperation[Any]):
    ...     path = "/items"
    ...     page: int = query(default=1)
    >>>
    >>> async def all_items(api: Steps, first_page: int = 1) -> list[int]:
    ...     items: list[int] = []
    ...     page = first_page
    ...     while page is not None:
    ...         listing = await api.send(ListItems(page=page))
    ...         items += listing["items"]
    ...         page = listing["next"]
    ...     return items
    >>>
    >>> def server(request: Request) -> Response:
    ...     page = int(request.url.query["page"])
    ...     following = page + 1 if page < 3 else "null"
    ...     return Response(200, body=f'{{"items": [{page}], "next": {following}}}')

The client runs it — and returns the result the way its backend
delivers results::

    >>> APIClient(StubBackend(server), "https://api.example.com").run(all_items)
    [1, 2, 3]
    >>> import asyncio
    >>> client = APIClient(AsyncStubBackend(server), "https://api.example.com")
    >>> asyncio.run(client.run(all_items, first_page=2))
    [2, 3]

How that works: on an asyncio backend the coroutine is what it looks
like, and is handed to the caller to await. On a Twisted backend it is
wrapped in a Deferred. On a synchronous backend every ``api.send()``
does its request on the spot and returns an awaitable that is already
done — the coroutine never has to wait, so it runs to its end right
inside ``client.run()``. The price is one rule: **such a function may
only await what its** :py:class:`Steps` **gives it**. Anything else
(``asyncio.sleep``, a lock, a queue) needs an event loop, which a
synchronous backend does not have.

:py:func:`follow` covers the one thing an operation cannot express on
its own: a request to a URL that a response handed out, like the link
to the next page.
"""

from __future__ import annotations

import time
from concurrent.futures import Executor
from concurrent.futures import Future
from typing import TYPE_CHECKING
from typing import Any
from typing import AsyncIterator
from typing import Awaitable
from typing import Callable
from typing import Coroutine
from typing import Generator
from typing import Generic
from typing import Iterator
from typing import TypeVar
from typing import cast

from action0.req import Request
from action0.req import Response
from action0.url import Url

from ._parse import PARSE_KEY
from ._parse import ParseOnce
from .backends._loops import running_loop
from .operation import Operation

if TYPE_CHECKING:
    # twisted is an optional dependency: only the type checker sees this
    from twisted.internet.defer import Deferred

    from .api import APIClient

T = TypeVar("T")
R = TypeVar("R")


class _Done(Generic[T]):
    """
    An awaitable that already has its value: awaiting it never suspends.
    What the steps of a synchronous backend return — the request was
    made before the ``await`` is even evaluated.
    """

    __slots__ = ("_value",)

    def __init__(self, value: T) -> None:
        """
        :param value: what awaiting gives
        """
        self._value = value

    def __await__(self) -> Generator[Any, None, T]:
        """
        :return: a generator that ends at once, with the value
        """
        return self._value
        yield  # never reached: its presence makes this a generator function


_ONLY_STEPS = (
    "portable code awaited something that does not come from its Steps: on a backend"
    " without an event loop, only api.send() and api.sleep() can be awaited"
)
"""The error for code that breaks the one rule of portable code."""


def _finish(coroutine: Coroutine[Any, Any, T]) -> T:
    """
    Run a coroutine that never really suspends to its end, right here —
    how portable code is driven without an event loop. One ``send`` does
    it: with every ``await`` already done, the coroutine goes straight
    through to its ``return``.

    :param coroutine: the coroutine to run
    :return: what it returns
    :raises RuntimeError: if it did suspend — it awaited something other
                          than its steps
    """
    try:
        coroutine.send(None)
    except StopIteration as stop:
        return cast("T", stop.value)
    except RuntimeError as error:
        if "no running event loop" in str(error):
            # what asyncio's own functions (sleep, locks, queues) say when
            # they are awaited here: true, but not what the author of the
            # code needs to hear
            raise RuntimeError(_ONLY_STEPS) from error
        raise
    # it is waiting for something nobody here will ever deliver
    coroutine.close()
    raise RuntimeError(_ONLY_STEPS)


class SyncRunner:
    """
    Runs portable code on a synchronous backend: every step is carried
    out on the spot, so the code runs to its end inside the call.

    This is what the ``runner`` property of the synchronous backends
    returns; a backend of your own that is not built on the base
    classes offers portable code by having such a property too.
    """

    def __init__(
        self,
        send: Callable[[Request], Response],
        *,
        sleep: "Callable[[float], None] | None" = None,
    ) -> None:
        """
        :param send: the backend's ``send``
        :param sleep: how to wait; ``None`` uses :py:func:`time.sleep`
        """
        self._send = send
        self._sleep = sleep if sleep is not None else time.sleep

    def send(self, request: Request) -> Awaitable[Response]:
        """
        Send a request — now.

        :param request: the request to send
        :return: an awaitable that is already done, holding the response
        """
        return _Done(self._send(request))

    def sleep(self, seconds: float) -> Awaitable[None]:
        """
        Wait — now, blocking the thread.

        :param seconds: how long
        :return: an awaitable that is already done
        """
        self._sleep(seconds)
        return _Done(None)

    def run(self, coroutine: Coroutine[Any, Any, T]) -> T:
        """
        Run portable code to its end.

        :param coroutine: the code, called with its steps
        :return: its result
        """
        return _finish(coroutine)

    def iterate(self, items: AsyncIterator[T]) -> Iterator[T]:
        """
        Turn the items portable code yields into an ordinary iterator.
        Each ``next()`` runs the code up to its next ``yield`` — requests
        are made as the items are asked for, not ahead of them.

        :param items: the code, called with its steps
        :return: an iterator over what it yields; closing it (or
                 abandoning the loop over it) ends the code there
        """
        # typing knows these two methods as returning awaitables; for an
        # async generator, which is what portable code is, they are
        # coroutines
        advance = cast("Callable[[], Coroutine[Any, Any, T]]", items.__anext__)
        aclose = cast("Callable[[], Coroutine[Any, Any, None]]", getattr(items, "aclose", None))
        try:
            while True:
                try:
                    item = _finish(advance())
                except StopAsyncIteration:
                    return
                yield item
        finally:
            if aclose is not None:
                # runs the code's own cleanup (its finally blocks) when the
                # iteration is given up before the end
                _finish(aclose())


class FutureRunner(SyncRunner):
    """
    Runs portable code for a thread-pool backend: in one thread of the
    pool, step by step on the wrapped synchronous backend. (Not through
    the pool's own ``send`` — a thread of the pool waiting for another
    one to do its request can leave the pool with no thread to do it.)
    """

    def __init__(
        self,
        send: Callable[[Request], Response],
        pool: Executor,
        *,
        sleep: "Callable[[float], None] | None" = None,
    ) -> None:
        """
        :param send: the ``send`` of the wrapped synchronous backend
        :param pool: the executor the code runs on
        :param sleep: how to wait; ``None`` uses :py:func:`time.sleep`
        """
        super().__init__(send, sleep=sleep)
        self._pool = pool

    def run(  # type: ignore[override]  # pyright: ignore[reportIncompatibleMethodOverride]
        self, coroutine: Coroutine[Any, Any, T]
    ) -> "Future[T]":
        """
        Run portable code on the pool. (The one method that differs from
        the synchronous runner — in what it returns, on purpose.)

        :param coroutine: the code, called with its steps
        :return: a Future of its result
        """
        # ty does not carry the type variable through submit()
        return self._pool.submit(_finish, coroutine)  # ty: ignore[invalid-return-type]


class AsyncRunner:
    """
    Runs portable code on an async backend — where it is simply what it
    looks like: a coroutine for the caller to await.
    """

    def __init__(self, send: Callable[[Request], Awaitable[Response]]) -> None:
        """
        :param send: the backend's ``send``
        """
        self._send = send

    def send(self, request: Request) -> Awaitable[Response]:
        """
        :param request: the request to send
        :return: the awaitable of the backend's ``send``
        """
        return self._send(request)

    def sleep(self, seconds: float) -> Awaitable[None]:
        """
        Wait without blocking the event loop: with
        :py:func:`asyncio.sleep`, or — where no asyncio loop is running
        — with ``trio.sleep``.

        :param seconds: how long
        :return: the awaitable of the wait
        """
        if running_loop() is None:
            # not asyncio: the other event loop the async backends run on
            import trio

            return cast("Awaitable[None]", trio.sleep(seconds))
        import asyncio

        return asyncio.sleep(seconds)

    def run(self, coroutine: Coroutine[Any, Any, T]) -> Awaitable[T]:
        """
        :param coroutine: the code, called with its steps
        :return: the coroutine itself, to be awaited
        """
        return coroutine

    def iterate(self, items: AsyncIterator[T]) -> AsyncIterator[T]:
        """
        :param items: the code, called with its steps
        :return: the async iterator itself, for ``async for``
        """
        return items


class DeferredRunner:
    """
    Runs portable code on a Twisted backend: as a coroutine that awaits
    Deferreds, wrapped in a Deferred by ``ensureDeferred``.
    """

    def __init__(
        self, send: "Callable[[Request], Deferred[Response]]", reactor: Any = None
    ) -> None:
        """
        :param send: the backend's ``send``
        :param reactor: the clock for :py:meth:`sleep`; ``None`` uses
                        the global reactor (imported on the first sleep)
        """
        self._send = send
        self.reactor = reactor
        """The reactor waits are scheduled on, ``None`` for the global one."""

    def send(self, request: Request) -> Awaitable[Response]:
        """
        :param request: the request to send
        :return: the Deferred of the backend's ``send``
        """
        return self._send(request)

    def sleep(self, seconds: float) -> Awaitable[None]:
        """
        Wait on the reactor.

        :param seconds: how long
        :return: a Deferred firing when the time is over
        """
        from twisted.internet.task import deferLater

        if self.reactor is None:
            # deliberately imported here: importing the global reactor at
            # module import time would install it as a side effect
            from twisted.internet import reactor as global_reactor

            self.reactor = global_reactor
        return cast("Awaitable[None]", deferLater(self.reactor, seconds))

    def run(self, coroutine: Coroutine[Any, Any, T]) -> "Deferred[T]":
        """
        :param coroutine: the code, called with its steps
        :return: a Deferred firing with its result
        """
        from twisted.internet.defer import ensureDeferred

        return ensureDeferred(coroutine)

    def iterate(self, items: AsyncIterator[T]) -> AsyncIterator[T]:
        """
        :param items: the code, called with its steps
        :return: the async iterator itself — for ``async for`` inside a
                 coroutine that Twisted runs (``ensureDeferred``,
                 ``react``)
        """
        return items


class Steps:
    """
    What portable code works with: it sends operations through the
    client that runs it, and waits. An instance is passed as the first
    argument to the function given to :py:meth:`APIClient.run
    <action0.client.api.APIClient.run>` or :py:meth:`APIClient.iterate
    <action0.client.api.APIClient.iterate>`.

    Both methods return awaitables on every execution model, so the
    intermediate results are typed precisely — ``await api.send(op)``
    is the operation's result type, whatever the backend.
    """

    def __init__(self, client: "APIClient[Any]", runner: Any) -> None:
        """
        :param client: the client the code runs on
        :param runner: the backend's runner
        """
        self._client = client
        self._runner = runner

    @property
    def client(self) -> "APIClient[Any]":
        """The client the code runs on — for its base URL, say. Do not
        call its ``send`` from portable code: what that returns depends
        on the backend, which is exactly what :py:meth:`send` here
        spares you."""
        return self._client

    async def send(self, operation: Operation[R]) -> R:
        """
        Send an operation, like :py:meth:`APIClient.send
        <action0.client.api.APIClient.send>` does — the client's
        ``prepare()``, the backend with all its wrappers, the
        operation's ``parse()`` — and get its result by awaiting.

        :param operation: the operation to execute
        :return: the parsed result
        :raises action0.client.errors.ClientError: transport failures
                and response parsing failures
        """
        client = self._client
        request = client.prepare(operation.as_request(client.base_url))
        # as in APIClient.send: the parse step rides along on the request
        # for the retrying and caching wrappers, and is taken out of its
        # memo by the call below
        parse = ParseOnce(operation.parse)
        request.meta[PARSE_KEY] = parse
        return cast("R", parse(await self._runner.send(request)))

    def sleep(self, seconds: float) -> Awaitable[None]:
        """
        Wait, the way the execution model waits: blocking on a
        synchronous backend, with the event loop's or the reactor's
        timer otherwise. For polling.

        :param seconds: how long to wait
        :return: an awaitable of the wait
        """
        return cast("Awaitable[None]", self._runner.sleep(seconds))


class _Followed(Operation[R]):
    """
    An operation sent to a URL taken from a response — what
    :py:func:`follow` returns. (Defined here and not next to
    ``Operation``: the public names of the classes in that module are
    reserved as field names for every operation.)
    """

    operation: Any
    url: Any
    allow_other_origin: bool = False

    def as_request(self, base_url: "str | Url | None" = None) -> Request:
        """
        :param base_url: the base URL of the client
        :return: the request of the wrapped operation, with the URL to
                 follow in place of its own
        :raises ValueError: if the URL is on another origin and that
                            was not allowed
        """
        request = cast("Request", self.operation.as_request(base_url))
        # a relative link is relative to the URL the operation itself
        # asks, the way a link on a page is relative to that page
        target = request.url.join(self.url)
        if not self.allow_other_origin and target.origin() != request.url.origin():
            raise ValueError(
                f"the URL to follow is on another origin ({target.origin().as_str()}) than"
                f" the operation's ({request.url.origin().as_str()}): the request would"
                " carry this API's credentials there. Pass allow_other_origin=True if"
                " that is intended"
            )
        request.url = target
        return request

    def check(self, response: Response) -> None:
        """
        :param response: the response to the followed URL
        :raises action0.client.errors.APIError: what the wrapped
                operation's ``check`` raises
        """
        self.operation.check(response)

    def load(self, response: Response) -> R:
        """
        :param response: the response to the followed URL
        :return: what the wrapped operation's ``load`` makes of it
        """
        return cast("R", self.operation.load(response))


def follow(
    operation: Operation[R], url: "str | Url", *, allow_other_origin: bool = False
) -> Operation[R]:
    """
    The same operation, sent to a URL that a response handed out: the
    link to the next page, the location of a created resource, the
    address of a report that is ready.

    The request is the operation's own — method, headers, body, request
    options — with the given URL in place of the one the operation
    would build; the response is checked and parsed by the operation.
    So the result type is the operation's::

        >>> from typing import Any
        >>> from action0.client import JsonOperation, query
        >>>
        >>> class ListItems(JsonOperation[Any]):
        ...     path = "/items"
        ...     accept = "application/json"
        ...     page_size: int = query("pageSize", default=50)
        >>>
        >>> first = ListItems()
        >>> first.as_request("https://api.example.com/v1").url.as_str()
        'https://api.example.com/v1/items?pageSize=50'
        >>> following = follow(first, "https://api.example.com/v1/items?cursor=b3")
        >>> request = following.as_request("https://api.example.com/v1")
        >>> request.url.as_str()
        'https://api.example.com/v1/items?cursor=b3'
        >>> request.headers["Accept"]
        'application/json'

    A relative URL is resolved against the operation's own URL, the way
    a link on a page is::

        >>> follow(first, "?cursor=c4").as_request("https://api.example.com/v1").url.as_str()
        'https://api.example.com/v1/items?cursor=c4'

    A URL on another origin (scheme, host, port) is refused: the
    request carries the client's default headers and, through an auth
    backend, its credentials — which must not follow a link to wherever
    a response points. Allow it where it is meant::

        >>> follow(first, "https://cdn.example.net/items").as_request("https://api.example.com/v1")
        Traceback (most recent call last):
        ...
        ValueError: the URL to follow is on another origin (https://cdn.example.net) than the operation's (https://api.example.com): the request would carry this API's credentials there. Pass allow_other_origin=True if that is intended

    :param operation: the operation whose request and parsing to use
    :param url: the URL to send it to, absolute or relative
    :param allow_other_origin: send it to another origin than the
                               operation's as well
    :return: an operation with the same result type
    """
    return _Followed(operation=operation, url=url, allow_other_origin=allow_other_origin)
