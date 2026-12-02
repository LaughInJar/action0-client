"""
Static typing assertions — the core promise of this library is that the
return type of ``send`` is derived from the backend, so that promise is
pinned here with :py:func:`typing.assert_type` and verified by every type
checker run (mypy, pyright and ty all check ``tests/``).

The ``check_*`` functions are deliberately *never executed* (they would
perform network I/O): ``assert_type`` is a static assertion, the functions
merely give the checkers call sites to analyze. pytest collects this
module but finds no ``test_*`` functions in it.
"""

from concurrent.futures import Future
from dataclasses import dataclass
from typing import Any
from typing import AsyncIterator
from typing import Awaitable
from typing import Callable
from typing import Generic
from typing import Iterator
from typing import TypeVar
from typing import assert_type
from typing import cast

import httpx
import httpx2
from twisted.internet.defer import Deferred

from action0.client import APIClient
from action0.client import AsyncBackendWrapper
from action0.client import AuthAsyncBackend
from action0.client import AuthDeferredBackend
from action0.client import AuthSyncBackend
from action0.client import Backend
from action0.client import Client
from action0.client import DeferredBackendWrapper
from action0.client import JsonOperation
from action0.client import JWTSigner
from action0.client import OAuth2ClientCredentials
from action0.client import Operation
from action0.client import Steps
from action0.client import SyncBackendWrapper
from action0.client import follow
from action0.client import path_param
from action0.client.backends.aiohttp import AiohttpBackend
from action0.client.backends.futures import ThreadPoolBackend
from action0.client.backends.httpx import AsyncHttpxBackend
from action0.client.backends.httpx import HttpxBackend
from action0.client.backends.httpx2 import AsyncHttpx2Backend
from action0.client.backends.httpx2 import Httpx2Backend
from action0.client.backends.requests import RequestsBackend
from action0.client.backends.twisted import TwistedBackend
from action0.client.backends.urllib import UrllibBackend
from action0.client.backends.urllib3 import Urllib3Backend
from action0.client.caching import CachingAsyncBackend
from action0.client.caching import CachingDeferredBackend
from action0.client.caching import CachingSyncBackend
from action0.client.retry import RetryingAsyncBackend
from action0.client.retry import RetryingDeferredBackend
from action0.client.retry import RetryingSyncBackend
from action0.client.testing import AsyncStubBackend
from action0.client.testing import DeferredStubBackend
from action0.client.testing import StubBackend
from action0.req import Request
from action0.req import Response

T = TypeVar("T")
S = TypeVar("S")
R = TypeVar("R")


@dataclass
class Item:
    """The parsed result the example operation produces."""

    id: int
    name: str


class GetItem(JsonOperation[Item]):
    """The example operation: fetch one item."""

    path = "/items/{item_id}"

    item_id: int = path_param()

    def load_json(self, data: Any) -> Item:
        """
        :param data: the decoded JSON payload
        :return: the payload as an Item
        """
        return Item(id=data["id"], name=data["name"])


class Box(Generic[T]):
    """A wrapper type of its own — no shipped overload knows it."""

    def __init__(self, value: T) -> None:
        self._value = value

    def unwrap(self) -> T:
        """
        :return: the wrapped value
        """
        return self._value


class BoxBackend:
    """
    A backend with an execution model this library has never heard of —
    the openness regression test: it must satisfy the ``Backend`` protocol
    and flow through the clients without any core code knowing its
    wrapper type.
    """

    def send(self, request: Request) -> "Box[Response]":
        """
        :param request: the request to send
        :return: a Box of the response
        """
        raise NotImplementedError

    def map(self, result: "Box[T]", fn: Callable[[T], S]) -> "Box[S]":
        """
        :param result: a Box as returned by :py:meth:`send`
        :param fn: the function to apply to the boxed value
        :return: a Box of the return value of ``fn``
        """
        raise NotImplementedError


def check_client_sync(request: Request) -> None:
    """A sync backend makes Client.send return the plain Response."""
    assert_type(Client(RequestsBackend()).send(request), Response)
    assert_type(Client(HttpxBackend()).send(request), Response)
    assert_type(Client(UrllibBackend()).send(request), Response)
    assert_type(Client(Urllib3Backend()).send(request), Response)
    assert_type(Client(StubBackend()).send(request), Response)
    # the client is generic over the wrapper, so the backend is exposed
    # as the protocol, not its concrete class
    assert_type(Client(RequestsBackend()).backend, Backend[Response])


async def check_client_async(request: Request) -> None:
    """Awaiting an async backend's send yields the plain Response."""
    response = await Client(AsyncHttpxBackend()).send(request)
    assert_type(response, Response)
    aio_response = await Client(AiohttpBackend()).send(request)
    assert_type(aio_response, Response)
    stubbed = await Client(AsyncStubBackend()).send(request)
    assert_type(stubbed, Response)


def check_client_deferred(request: Request) -> None:
    """A Twisted backend makes Client.send return a Deferred Response."""
    assert_type(Client(TwistedBackend()).send(request), Deferred[Response])
    assert_type(Client(DeferredStubBackend()).send(request), Deferred[Response])


def check_client_future(request: Request) -> None:
    """A thread-pool backend makes Client.send return a Future Response."""
    assert_type(Client(ThreadPoolBackend(StubBackend())).send(request), Future[Response])


def check_retrying_wrappers_preserve_types(request: Request) -> None:
    """The retry wrappers keep their inner backend's execution model."""
    assert_type(Client(RetryingSyncBackend(StubBackend())).send(request), Response)
    sync_client = APIClient(RetryingSyncBackend(RequestsBackend()), "https://api.example.com")
    assert_type(sync_client.send(GetItem(item_id=1)), Item)
    async_client = APIClient(RetryingAsyncBackend(AsyncStubBackend()), "https://api.example.com")
    assert_type(async_client.send(GetItem(item_id=1)), Awaitable[Item])
    deferred_client = APIClient(
        RetryingDeferredBackend(DeferredStubBackend()), "https://api.example.com"
    )
    assert_type(deferred_client.send(GetItem(item_id=1)), Deferred[Item])


def check_auth_wrappers_preserve_types(request: Request) -> None:
    """The auth wrappers keep their inner backend's execution model."""
    auth = OAuth2ClientCredentials("https://auth.example.com/token", "id", "secret")
    assert_type(Client(AuthSyncBackend(StubBackend(), auth)).send(request), Response)
    sync_client = APIClient(AuthSyncBackend(RequestsBackend(), auth), "https://api.example.com")
    assert_type(sync_client.send(GetItem(item_id=1)), Item)
    async_client = APIClient(
        AuthAsyncBackend(AsyncStubBackend(), JWTSigner("key")), "https://api.example.com"
    )
    assert_type(async_client.send(GetItem(item_id=1)), Awaitable[Item])
    deferred_client = APIClient(
        AuthDeferredBackend(DeferredStubBackend(), auth), "https://api.example.com"
    )
    assert_type(deferred_client.send(GetItem(item_id=1)), Deferred[Item])
    # inside a retrying wrapper, as documented
    stacked = APIClient(
        RetryingAsyncBackend(AuthAsyncBackend(AsyncStubBackend(), auth)),
        "https://api.example.com",
    )
    assert_type(stacked.send(GetItem(item_id=1)), Awaitable[Item])


def check_caching_wrappers_preserve_types(request: Request) -> None:
    """The caching wrappers keep their inner backend's execution model."""
    assert_type(Client(CachingSyncBackend(StubBackend())).send(request), Response)
    sync_client = APIClient(CachingSyncBackend(RequestsBackend()), "https://api.example.com")
    assert_type(sync_client.send(GetItem(item_id=1)), Item)
    async_client = APIClient(CachingAsyncBackend(AsyncStubBackend()), "https://api.example.com")
    assert_type(async_client.send(GetItem(item_id=1)), Awaitable[Item])
    deferred_client = APIClient(
        CachingDeferredBackend(DeferredStubBackend()), "https://api.example.com"
    )
    assert_type(deferred_client.send(GetItem(item_id=1)), Deferred[Item])


def check_wrapper_bases_preserve_types(request: Request) -> None:
    """The public wrapper base classes are backends of their execution model."""
    assert_type(Client(SyncBackendWrapper(StubBackend())).send(request), Response)
    assert_type(SyncBackendWrapper(RequestsBackend()).inner, Backend[Response])
    assert_type(SyncBackendWrapper(StubBackend()).map(1, str), str)
    sync_client = APIClient(SyncBackendWrapper(RequestsBackend()), "https://api.example.com")
    assert_type(sync_client.send(GetItem(item_id=1)), Item)

    async_backend = AsyncBackendWrapper(AsyncStubBackend())
    assert_type(async_backend.inner, Backend[Awaitable[Response]])
    async_client = APIClient(async_backend, "https://api.example.com")
    assert_type(async_client.send(GetItem(item_id=1)), Awaitable[Item])

    deferred_backend = DeferredBackendWrapper(DeferredStubBackend())
    assert_type(deferred_backend.send(request), Deferred[Response])
    deferred_client = APIClient(deferred_backend, "https://api.example.com")
    assert_type(deferred_client.send(GetItem(item_id=1)), Deferred[Item])


class _Throttled(AsyncBackendWrapper):
    """A user-defined wrapper: overriding ``send`` must keep the typing."""

    async def send(self, request: Request) -> Response:
        return await self.inner.send(request)


def check_wrapper_subclass_preserves_types() -> None:
    """A subclass overriding ``send`` still resolves the client overloads."""
    client = APIClient(_Throttled(AsyncHttpxBackend()), "https://api.example.com")
    assert_type(client.send(GetItem(item_id=1)), Awaitable[Item])
    assert_type(client.backend, _Throttled)


def check_httpx_family_backends_keep_their_library() -> None:
    """Each backend takes and hands out the client classes of ITS library."""
    assert_type(HttpxBackend(httpx.Client()).client, httpx.Client)
    assert_type(Httpx2Backend(httpx2.Client()).client, httpx2.Client)
    assert_type(Httpx2Backend().client, httpx2.Client)
    AsyncHttpxBackend(httpx.AsyncClient())
    AsyncHttpx2Backend(httpx2.AsyncClient())
    AsyncHttpx2Backend(client_factory=httpx2.AsyncClient)
    AsyncHttpx2Backend(client_factory=lambda: httpx2.AsyncClient(http2=False))

    # the other library's clients are type errors, in both directions
    Httpx2Backend(httpx.Client())  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    HttpxBackend(httpx2.Client())  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    AsyncHttpx2Backend(httpx.AsyncClient())  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    AsyncHttpx2Backend(client_factory=httpx.AsyncClient)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]


async def check_httpx_family_async_clients() -> None:
    """The async backends hand out their library's async client."""
    assert_type(await AsyncHttpxBackend().current_client(), httpx.AsyncClient)
    assert_type(await AsyncHttpx2Backend().current_client(), httpx2.AsyncClient)
    async with AsyncHttpx2Backend() as backend:
        assert_type(backend, AsyncHttpx2Backend)
    with Httpx2Backend() as sync_backend:
        assert_type(sync_backend, Httpx2Backend)


def check_httpx2_backends_resolve_the_client_overloads(request: Request) -> None:
    """The httpx2 backends type like the httpx ones in both clients."""
    assert_type(Client(Httpx2Backend()).send(request), Response)
    sync_client = APIClient(Httpx2Backend(), "https://api.example.com")
    assert_type(sync_client.send(GetItem(item_id=1)), Item)
    assert_type(sync_client.backend, Httpx2Backend)
    async_client = APIClient(AsyncHttpx2Backend(), "https://api.example.com")
    assert_type(async_client.send(GetItem(item_id=1)), Awaitable[Item])
    assert_type(async_client.backend, AsyncHttpx2Backend)


def check_client_custom_wrapper(request: Request) -> None:
    """
    An execution model the library has never heard of flows through
    Client fully typed — the return type is derived from the backend,
    not enumerated in the client.
    """
    assert_type(Client(BoxBackend()).send(request), Box[Response])


def check_api_client_sync() -> None:
    """A sync backend makes APIClient.send return the parsed result."""
    client = APIClient(RequestsBackend(), "https://api.example.com")
    assert_type(client.send(GetItem(item_id=1)), Item)
    assert_type(
        APIClient(UrllibBackend(), "https://api.example.com").send(GetItem(item_id=1)), Item
    )
    # unlike Client, APIClient keeps the backend's concrete type
    assert_type(client.backend, RequestsBackend)


def check_api_client_async() -> None:
    """An async backend wraps the parsed result in an awaitable."""
    client = APIClient(AsyncHttpxBackend(), "https://api.example.com")
    assert_type(client.send(GetItem(item_id=1)), Awaitable[Item])
    aio_client = APIClient(AiohttpBackend(), "https://api.example.com")
    assert_type(aio_client.send(GetItem(item_id=1)), Awaitable[Item])


async def check_api_client_awaited() -> None:
    """Awaiting the async result yields the parsed result."""
    client = APIClient(AiohttpBackend(), "https://api.example.com")
    item = await client.send(GetItem(item_id=1))
    assert_type(item, Item)


def check_api_client_deferred() -> None:
    """A Twisted backend wraps the parsed result in a Deferred."""
    client = APIClient(TwistedBackend(), "https://api.example.com")
    assert_type(client.send(GetItem(item_id=1)), Deferred[Item])


def check_api_client_future() -> None:
    """A thread-pool backend wraps the parsed result in a Future."""
    client = APIClient(ThreadPoolBackend(StubBackend()), "https://api.example.com")
    assert_type(client.send(GetItem(item_id=1)), Future[Item])


def check_api_client_custom_wrapper() -> None:
    """
    Unknown execution models are *usable* on APIClient — the send result
    falls back to Any (the wrapper-around-R rewrite is inexpressible
    without higher-kinded types) instead of being rejected.
    """
    client = APIClient(BoxBackend(), "https://api.example.com")
    assert_type(client.send(GetItem(item_id=1)), Any)


BoxBackendT_co = TypeVar("BoxBackendT_co", bound="Backend[Box[Response]]", covariant=True)


class BoxAPIClient(APIClient[BoxBackendT_co]):
    """
    The documented escape hatch for custom execution models: subclass
    APIClient and re-declare send() with the wrapper spelled out — the one
    cast is the price of the missing higher-kinded types.
    """

    # pyright ignore: its override check compares against every parent
    # overload without filtering by this subclass's self type (none of the
    # shipped-wrapper overloads can ever apply to a Box backend)
    def send(  # pyright: ignore[reportIncompatibleMethodOverride]
        self, operation: "Operation[R]"
    ) -> "Box[R]":
        """
        :param operation: the operation to execute
        :return: a Box of the parsed result
        """
        return cast("Box[R]", super().send(operation))


def check_api_client_subclass_escape_hatch() -> None:
    """A re-typed subclass makes a custom wrapper precise on ring 1 too."""
    client = BoxAPIClient(BoxBackend(), "https://api.example.com")
    assert_type(client.send(GetItem(item_id=1)), Box[Item])
    # the concrete backend type survives the subclass
    assert_type(client.backend, BoxBackend)


async def _all_items(api: Steps, shelf: str, limit: int = 10) -> list[Item]:
    """Portable code: a coroutine function over the steps."""
    first = await api.send(GetItem(item_id=1))
    assert_type(first, Item)  # intermediate results are typed on every backend
    assert_type(await api.send(follow(GetItem(item_id=1), "/items/2")), Item)
    assert_type(api.sleep(1.0), Awaitable[None])
    return [first]


async def _each_item(api: Steps, shelf: str) -> AsyncIterator[Item]:
    """Portable code that yields."""
    yield await api.send(GetItem(item_id=1))


def check_run_follows_the_backend() -> None:
    """run() wraps the result of portable code the way send() wraps results."""
    sync_client = APIClient(RequestsBackend(), "https://api.example.com")
    assert_type(sync_client.run(_all_items, "a"), list[Item])
    assert_type(sync_client.run(_all_items, "a", limit=5), list[Item])
    async_client = APIClient(AsyncHttpxBackend(), "https://api.example.com")
    assert_type(async_client.run(_all_items, "a"), Awaitable[list[Item]])
    deferred_client = APIClient(TwistedBackend(), "https://api.example.com")
    assert_type(deferred_client.run(_all_items, "a"), Deferred[list[Item]])
    pool_client = APIClient(ThreadPoolBackend(RequestsBackend()), "https://api.example.com")
    assert_type(pool_client.run(_all_items, "a"), Future[list[Item]])
    # through wrappers
    retrying = APIClient(RetryingAsyncBackend(AsyncStubBackend()), "https://api.example.com")
    assert_type(retrying.run(_all_items, "a"), Awaitable[list[Item]])
    # the arguments behind the steps are checked against the function
    sync_client.run(_all_items)  # type: ignore[call-overload]  # pyright: ignore[reportCallIssue]  # ty: ignore[no-matching-overload]
    sync_client.run(_all_items, 1)  # type: ignore[call-overload]  # pyright: ignore[reportArgumentType]  # ty: ignore[no-matching-overload]


def check_iterate_follows_the_backend() -> None:
    """iterate() gives a blocking iterator or an async one, by backend."""
    sync_client = APIClient(RequestsBackend(), "https://api.example.com")
    assert_type(sync_client.iterate(_each_item, "a"), Iterator[Item])
    async_client = APIClient(AsyncHttpxBackend(), "https://api.example.com")
    assert_type(async_client.iterate(_each_item, "a"), AsyncIterator[Item])
    deferred_client = APIClient(TwistedBackend(), "https://api.example.com")
    assert_type(deferred_client.iterate(_each_item, "a"), AsyncIterator[Item])
    pool_client = APIClient(ThreadPoolBackend(RequestsBackend()), "https://api.example.com")
    assert_type(pool_client.iterate(_each_item, "a"), Iterator[Item])


def check_follow_keeps_the_result_type() -> None:
    """follow() gives an operation of the same result type."""
    assert_type(follow(GetItem(item_id=1), "/items/2"), Operation[Item])
    sync_client = APIClient(RequestsBackend(), "https://api.example.com")
    assert_type(sync_client.send(follow(GetItem(item_id=1), "/items/2")), Item)


def check_only_backends_accepted() -> None:
    """Things that aren't backends are rejected at construction."""
    Client(object())  # type: ignore
    APIClient(object(), "https://api.example.com")  # type: ignore
