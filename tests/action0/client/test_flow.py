import asyncio
import threading
import unittest
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any
from typing import ClassVar
from typing import cast
from unittest import mock

from twisted.internet.defer import Deferred
from twisted.internet.defer import ensureDeferred
from twisted.internet.task import Clock

from action0.client import APIClient
from action0.client import APIError
from action0.client import AsyncRunner
from action0.client import AuthSyncBackend
from action0.client import BackendT_co
from action0.client import BaseDeferredBackend
from action0.client import DeferredBackendWrapper
from action0.client import DeferredRunner
from action0.client import FutureRunner
from action0.client import JsonOperation
from action0.client import OAuth2ClientCredentials
from action0.client import PayloadError
from action0.client import RequestOptions
from action0.client import RetryPolicy
from action0.client import Steps
from action0.client import SyncBackendWrapper
from action0.client import SyncRunner
from action0.client import follow
from action0.client import header
from action0.client import json_field
from action0.client import query
from action0.client.backends.futures import ThreadPoolBackend
from action0.client.caching import CachingDeferredBackend
from action0.client.caching import CachingSyncBackend
from action0.client.retry import RetryingAsyncBackend
from action0.client.retry import RetryingSyncBackend
from action0.client.testing import AsyncStubBackend
from action0.client.testing import DeferredStubBackend
from action0.client.testing import StubBackend
from action0.client.testing import deferred_result
from action0.req import Request
from action0.req import Response
from action0.url import Url

BASE_URL = "https://api.example.com/v1"


@dataclass
class Page:
    """One page of a listing."""

    items: list[int]
    next_url: "str | None"


class ListItems(JsonOperation[Page]):
    """A paginated listing: each page links to the next one."""

    path = "/items"
    page: int = query(default=1)

    def load_json(self, data: Any) -> Page:
        return Page(data["items"], data["next"])


class JobState(JsonOperation[str]):
    """The state of a job that takes a while."""

    path = "/job"

    def load_json(self, data: Any) -> str:
        return str(data["state"])


class Listing:
    """
    The server of these tests: a listing of three pages of two items
    each, every page linking to the next, and a job that is done at
    every third look.
    """

    def __init__(self) -> None:
        self.looks = 0
        """How often the job's state was asked for."""

    def __call__(self, request: Request) -> Response:
        """
        :param request: the request to answer
        :return: the page asked for, or the job's state
        """
        if request.url.path.endswith("/job"):
            self.looks += 1
            state = "done" if self.looks % 3 == 0 else "running"
            return Response(200, body=f'{{"state": "{state}"}}')
        page = int(request.url.query["page"])
        following = f'"{BASE_URL}/items?page={page + 1}"' if page < 3 else "null"
        return Response(200, body=f'{{"items": [{page}0, {page}1], "next": {following}}}')


listing = Listing()


# ---- the portable code under test: written once, run on every backend


async def all_items(api: Steps, first_page: int = 1, *, limit: "int | None" = None) -> list[int]:
    """Collect the items of all pages, following the links."""
    items: list[int] = []
    operation = ListItems(page=first_page)
    page = await api.send(operation)
    while True:
        items += page.items
        if page.next_url is None or (limit is not None and len(items) >= limit):
            return items
        page = await api.send(follow(operation, page.next_url))


async def each_item(api: Steps, cleanup: "list[str] | None" = None) -> AsyncIterator[int]:
    """Yield the items page by page."""
    operation = ListItems()
    try:
        page = await api.send(operation)
        while True:
            for item in page.items:
                yield item
            if page.next_url is None:
                return
            page = await api.send(follow(operation, page.next_url))
    finally:
        if cleanup is not None:
            cleanup.append("closed")


async def wait_for_job(api: Steps, interval: float) -> str:
    """Poll the job until it is no longer running."""
    while True:
        state = await api.send(JobState())
        if state != "running":
            return state
        await api.sleep(interval)


class BareBackend:
    """A backend that implements the protocol and nothing else."""

    def send(self, request: Request) -> Response:
        return listing(request)

    def map(self, result: Any, fn: Any) -> Any:
        return fn(result)


class ReactorBackend(BaseDeferredBackend):
    """A Twisted backend that keeps a reactor, like the real one."""

    def __init__(self, reactor: Any) -> None:
        super().__init__()
        self._reactor = reactor

    def _send(self, request: Request) -> "Deferred[Response]":
        from twisted.internet.defer import succeed

        return succeed(listing(request))


class RunTestCase(unittest.IsolatedAsyncioTestCase):
    """
    tests for :py:meth:`action0.client.api.APIClient.run`: the same
    portable code on every execution model
    """

    def test_sync(self) -> None:
        """
        Test a sync backend: the code runs to its end inside the call
        and the result is returned as it is.
        """
        stub = StubBackend(listing)
        client = APIClient(stub, BASE_URL)
        self.assertEqual(client.run(all_items), [10, 11, 20, 21, 30, 31])
        self.assertEqual(
            [request.url.as_str() for request in stub.requests],
            [f"{BASE_URL}/items?page={page}" for page in (1, 2, 3)],
        )

    def test_arguments_are_passed_on(self) -> None:
        """
        Test positional and keyword arguments behind the steps.
        """
        client = APIClient(StubBackend(listing), BASE_URL)
        self.assertEqual(client.run(all_items, 2), [20, 21, 30, 31])
        self.assertEqual(client.run(all_items, first_page=3), [30, 31])
        self.assertEqual(client.run(all_items, limit=3), [10, 11, 20, 21])

    async def test_async(self) -> None:
        """
        Test an async backend: ``run`` returns the awaitable, and
        nothing is sent before it is awaited.
        """
        stub = AsyncStubBackend(listing)
        client = APIClient(stub, BASE_URL)
        pending = client.run(all_items)
        self.assertEqual(stub.requests, [])
        self.assertEqual(await pending, [10, 11, 20, 21, 30, 31])
        self.assertEqual(len(stub.requests), 3)

    def test_deferred(self) -> None:
        """
        Test a Twisted backend: ``run`` returns a Deferred of the result.
        """
        stub = DeferredStubBackend(listing)
        ran = APIClient(stub, BASE_URL).run(all_items)
        self.assertIsInstance(ran, Deferred)
        self.assertEqual(deferred_result(ran), [10, 11, 20, 21, 30, 31])
        self.assertEqual(len(stub.requests), 3)

    def test_thread_pool(self) -> None:
        """
        Test the thread-pool backend: ``run`` returns a Future, the code
        runs in a pool thread — and a pool of a single thread is enough,
        because the steps go to the wrapped backend directly instead of
        waiting for another pool thread.
        """
        threads: list[str] = []

        def recording(request: Request) -> Response:
            threads.append(threading.current_thread().name)
            return listing(request)

        with ThreadPoolBackend(StubBackend(recording), max_workers=1) as backend:
            ran = APIClient(backend, BASE_URL).run(all_items)
            self.assertEqual(ran.result(timeout=5), [10, 11, 20, 21, 30, 31])
        self.assertEqual(len(threads), 3)
        self.assertTrue(all(name.startswith("action0-client") for name in threads), threads)

    def test_every_step_goes_through_the_wrappers(self) -> None:
        """
        Test that what wraps the backend applies to each request of the
        code: a retry wrapper retries each step, a cache answers a
        repeated one.
        """
        stub = StubBackend(Response(503), listing, Response(503), listing, listing)
        retrying = RetryingSyncBackend(stub, RetryPolicy(attempts=2, backoff=0))
        self.assertEqual(APIClient(retrying, BASE_URL).run(all_items, limit=3), [10, 11, 20, 21])
        self.assertEqual(len(stub.requests), 4)

        stub = StubBackend(listing)
        client = APIClient(CachingSyncBackend(stub), BASE_URL)
        self.assertEqual(client.run(all_items), [10, 11, 20, 21, 30, 31])
        self.assertEqual(client.run(all_items), [10, 11, 20, 21, 30, 31])
        self.assertEqual(len(stub.requests), 3)

    def test_every_step_is_authenticated(self) -> None:
        """
        Test portable code over an auth backend: the token is obtained
        once and every request of the code carries it.
        """
        seen: list[str] = []

        def server(request: Request) -> Response:
            if request.url.path == "/token":
                seen.append("token request")
                return Response(200, body='{"access_token": "t0k3n", "expires_in": 3600}')
            seen.append(request.headers.get("Authorization", ""))
            return listing(request)

        auth = OAuth2ClientCredentials("https://auth.example.com/token", "id", "secret")
        client = APIClient(AuthSyncBackend(StubBackend(server), auth), BASE_URL)
        self.assertEqual(client.run(all_items), [10, 11, 20, 21, 30, 31])
        self.assertEqual(seen, ["token request"] + ["Bearer t0k3n"] * 3)

    async def test_every_step_goes_through_the_wrappers_async(self) -> None:
        """
        Test the same for an async wrapper.
        """

        async def no_sleep(seconds: float) -> None:
            return None

        stub = AsyncStubBackend(Response(503), listing, Response(503), listing, listing)
        retrying = RetryingAsyncBackend(stub, RetryPolicy(attempts=2, backoff=0), sleep=no_sleep)
        result = await APIClient(retrying, BASE_URL).run(all_items, limit=3)
        self.assertEqual(result, [10, 11, 20, 21])
        self.assertEqual(len(stub.requests), 4)

    def test_each_response_is_parsed_once(self) -> None:
        """
        Test that the steps carry the parse step to the wrappers like a
        plain send does: a retry on an unparseable body works, and no
        response is decoded twice.
        """

        class Counting(JsonOperation[Any]):
            path = "/thing"
            loads: ClassVar[list[int]] = []

            def load(self, response: Response) -> Any:
                self.loads.append(response.status)
                return super().load(response)

        async def fetch(api: Steps) -> Any:
            return await api.send(Counting())

        stub = StubBackend(Response(200, body="<html>"), Response(200, body='{"ok": true}'))
        policy = RetryPolicy(attempts=2, backoff=0, retry_parse_errors=(PayloadError,))
        client = APIClient(RetryingSyncBackend(stub, policy), BASE_URL)
        self.assertEqual(client.run(fetch), {"ok": True})
        self.assertEqual(Counting.loads, [200, 200])

    def test_prepare_applies_to_every_step(self) -> None:
        """
        Test that the client's ``prepare()`` — default headers and what
        a subclass adds — runs for each request of the code.
        """

        class Traced(APIClient[BackendT_co]):
            def prepare(self, request: Request) -> Request:
                request = super().prepare(request)
                request.headers["X-Trace"] = "on"
                return request

        stub = StubBackend(listing)
        client = Traced(stub, BASE_URL, headers={"X-Key": "k"})
        client.run(all_items)
        self.assertEqual(
            [(r.headers["X-Trace"], r.headers["X-Key"]) for r in stub.requests], [("on", "k")] * 3
        )

    def test_steps_know_their_client(self) -> None:
        """
        Test the ``client`` property of the steps.
        """

        async def base_url(api: Steps) -> str:
            return api.client.base_url.as_str()

        self.assertEqual(APIClient(StubBackend(), BASE_URL).run(base_url), BASE_URL)

    def test_errors_surface_and_can_be_handled_in_the_code(self) -> None:
        """
        Test an error of a step: it is raised at the ``await`` inside
        the code, where it can be handled like in any coroutine — and
        left alone, it comes out of ``run``.
        """

        async def tolerant(api: Steps) -> "list[int] | None":
            try:
                return (await api.send(ListItems())).items
            except APIError as error:
                assert error.response is not None
                return [error.response.status]

        async def strict(api: Steps) -> list[int]:
            return (await api.send(ListItems())).items

        client = APIClient(StubBackend(Response(404)), BASE_URL)
        self.assertEqual(client.run(tolerant), [404])
        with self.assertRaises(APIError):
            client.run(strict)

    async def test_errors_surface_on_the_other_models(self) -> None:
        """
        Test that an unhandled error arrives the way the model delivers
        errors: at the await, in the errback, on the Future.
        """

        async def strict(api: Steps) -> list[int]:
            return (await api.send(ListItems())).items

        with self.assertRaises(APIError):
            await APIClient(AsyncStubBackend(Response(404)), BASE_URL).run(strict)
        with self.assertRaises(APIError):
            deferred_result(APIClient(DeferredStubBackend(Response(404)), BASE_URL).run(strict))
        with ThreadPoolBackend(StubBackend(Response(404))) as backend:
            with self.assertRaises(APIError):
                APIClient(backend, BASE_URL).run(strict).result(timeout=5)

    def test_awaiting_something_else_is_refused_without_an_event_loop(self) -> None:
        """
        Test the one rule of portable code on a sync backend: awaiting
        what does not come from the steps raises — and the code is
        closed properly, its cleanup runs.
        """
        cleanup: list[str] = []

        async def foreign(api: Steps) -> None:
            try:
                await asyncio.sleep(0)
            finally:
                cleanup.append("closed")

        with self.assertRaisesRegex(RuntimeError, r"only api\.send\(\) and api\.sleep\(\)"):
            APIClient(StubBackend(), BASE_URL).run(foreign)
        self.assertEqual(cleanup, ["closed"])

        # asyncio's own functions refuse to work without a loop before
        # they even suspend; the error names the rule all the same
        async def sleeping(api: Steps) -> None:
            await asyncio.sleep(1)

        with self.assertRaisesRegex(RuntimeError, r"only api\.send\(\) and api\.sleep\(\)"):
            APIClient(StubBackend(), BASE_URL).run(sleeping)

        # an error of the code's own is not mistaken for that
        async def broken(api: Steps) -> None:
            raise RuntimeError("something else")

        with self.assertRaisesRegex(RuntimeError, "^something else$"):
            APIClient(StubBackend(), BASE_URL).run(broken)

    def test_backend_without_a_runner_is_told_what_it_lacks(self) -> None:
        """
        Test a backend that only implements the protocol: it sends, but
        cannot run portable code — and the error says what to add.
        """
        client = APIClient(BareBackend(), BASE_URL)
        self.assertEqual(client.send(ListItems()).items, [10, 11])
        with self.assertRaisesRegex(TypeError, "cannot run portable code: it has no runner"):
            client.run(all_items)
        with self.assertRaisesRegex(TypeError, "cannot run portable code"):
            client.iterate(each_item)

    def test_wrapper_gives_a_bare_backend_a_runner(self) -> None:
        """
        Test that wrapping such a backend in a wrapper base class is
        enough: the wrapper knows its execution model.
        """
        client = APIClient(SyncBackendWrapper(BareBackend()), BASE_URL)
        self.assertEqual(client.run(all_items), [10, 11, 20, 21, 30, 31])


class IterateTestCase(unittest.IsolatedAsyncioTestCase):
    """
    tests for :py:meth:`action0.client.api.APIClient.iterate`: items
    handed out as they are fetched
    """

    def test_sync_fetches_as_items_are_asked_for(self) -> None:
        """
        Test a sync backend: an ordinary iterator whose requests are
        made on demand, page by page.
        """
        stub = StubBackend(listing)
        items = APIClient(stub, BASE_URL).iterate(each_item)
        self.assertEqual(stub.requests, [])
        self.assertEqual([next(items), next(items)], [10, 11])
        self.assertEqual(len(stub.requests), 1)
        self.assertEqual(next(items), 20)
        self.assertEqual(len(stub.requests), 2)
        self.assertEqual(list(items), [21, 30, 31])
        self.assertEqual(len(stub.requests), 3)

    def test_sync_stopping_early_runs_the_cleanup(self) -> None:
        """
        Test giving up an iteration before its end: no further request
        is made, and the code's own cleanup runs when the iterator is
        closed.
        """
        cleanup: list[str] = []
        stub = StubBackend(listing)
        items = APIClient(stub, BASE_URL).iterate(each_item, cleanup)
        for item in items:
            if item == 11:
                break
        self.assertEqual(cleanup, [])
        # what dropping the iterator does as well; it is a generator
        cast("Any", items).close()
        self.assertEqual(cleanup, ["closed"])
        self.assertEqual(len(stub.requests), 1)

        cleanup.clear()
        self.assertEqual(
            list(APIClient(StubBackend(listing), BASE_URL).iterate(each_item, cleanup)),
            [10, 11, 20, 21, 30, 31],
        )
        self.assertEqual(cleanup, ["closed"])

    def test_sync_error_arrives_where_it_happens(self) -> None:
        """
        Test an error in the middle: the items before it are delivered,
        the error is raised by the ``next()`` that needed the failing
        request.
        """
        stub = StubBackend(listing, Response(500))
        items = APIClient(stub, BASE_URL).iterate(each_item)
        self.assertEqual([next(items), next(items)], [10, 11])
        with self.assertRaises(APIError):
            next(items)

    async def test_async(self) -> None:
        """
        Test an async backend: an async iterator, fetching on demand.
        """
        stub = AsyncStubBackend(listing)
        seen: list[int] = []
        async for item in APIClient(stub, BASE_URL).iterate(each_item):
            seen.append(item)
            if item == 20:
                self.assertEqual(len(stub.requests), 2)
        self.assertEqual(seen, [10, 11, 20, 21, 30, 31])

    def test_deferred(self) -> None:
        """
        Test a Twisted backend: an async iterator for a coroutine that
        Twisted runs.
        """
        client = APIClient(DeferredStubBackend(listing), BASE_URL)

        async def consume() -> list[int]:
            return [item async for item in client.iterate(each_item)]

        self.assertEqual(deferred_result(ensureDeferred(consume())), [10, 11, 20, 21, 30, 31])

    def test_thread_pool(self) -> None:
        """
        Test the thread-pool backend: a blocking iterator, like on a
        sync backend, over the wrapped backend.
        """
        stub = StubBackend(listing)
        with ThreadPoolBackend(stub) as backend:
            items = APIClient(backend, BASE_URL).iterate(each_item)
            self.assertEqual(next(items), 10)
            self.assertEqual(len(stub.requests), 1)
            self.assertEqual(list(items), [11, 20, 21, 30, 31])


class SleepTestCase(unittest.IsolatedAsyncioTestCase):
    """
    tests for :py:meth:`action0.client.flow.Steps.sleep`: waiting the
    way the execution model waits
    """

    def setUp(self) -> None:
        listing.looks = 0

    def test_sync_blocks(self) -> None:
        """
        Test a sync backend: the wait is ``time.sleep``.
        """
        with mock.patch("action0.client.flow.time.sleep") as sleep:
            state = APIClient(StubBackend(listing), BASE_URL).run(wait_for_job, 2.5)
        self.assertEqual(state, "done")
        self.assertEqual(sleep.call_args_list, [mock.call(2.5), mock.call(2.5)])

    async def test_async_uses_the_event_loop(self) -> None:
        """
        Test an async backend: the wait is ``asyncio.sleep``, so other
        tasks run meanwhile.
        """
        ticks = 0

        async def ticker() -> None:
            nonlocal ticks
            while True:
                await asyncio.sleep(0)
                ticks += 1

        other = asyncio.ensure_future(ticker())
        state = await APIClient(AsyncStubBackend(listing), BASE_URL).run(wait_for_job, 0.01)
        other.cancel()
        self.assertEqual(state, "done")
        self.assertGreater(ticks, 0)

    def test_deferred_waits_on_the_backends_reactor(self) -> None:
        """
        Test a Twisted backend that keeps a reactor: the wait is a timer
        on that reactor — also when the backend is wrapped.
        """
        for wrap in (lambda backend: backend, DeferredBackendWrapper):
            with self.subTest(wrap=wrap):
                listing.looks = 0
                clock = Clock()
                client: APIClient[Any] = APIClient(wrap(ReactorBackend(clock)), BASE_URL)
                ran: Any = client.run(wait_for_job, 5.0)
                self.assertFalse(ran.called)
                clock.advance(5)
                self.assertFalse(ran.called)
                clock.advance(5)
                self.assertEqual(deferred_result(ran), "done")

    def test_thread_pool_blocks_its_thread(self) -> None:
        """
        Test the thread-pool backend: the wait blocks the pool thread
        the code runs in.
        """
        with mock.patch("action0.client.flow.time.sleep") as sleep:
            with ThreadPoolBackend(StubBackend(listing)) as backend:
                state = APIClient(backend, BASE_URL).run(wait_for_job, 1.0).result(timeout=5)
        self.assertEqual(state, "done")
        self.assertEqual(sleep.call_count, 2)


class RunnerTestCase(unittest.TestCase):
    """
    tests for the ``runner`` property the backends offer portable code
    through
    """

    def test_each_execution_model_has_its_runner(self) -> None:
        """
        Test the runners of the base classes, the wrapper base classes
        and the thread-pool backend.
        """
        self.assertIsInstance(StubBackend().runner, SyncRunner)
        self.assertIsInstance(AsyncStubBackend().runner, AsyncRunner)
        self.assertIsInstance(DeferredStubBackend().runner, DeferredRunner)
        self.assertIsInstance(CachingSyncBackend(StubBackend()).runner, SyncRunner)
        self.assertIsInstance(RetryingAsyncBackend(AsyncStubBackend()).runner, AsyncRunner)
        self.assertIsInstance(CachingDeferredBackend(DeferredStubBackend()).runner, DeferredRunner)
        with ThreadPoolBackend(StubBackend()) as backend:
            self.assertIsInstance(backend.runner, FutureRunner)

    def test_deferred_runner_gets_the_reactor(self) -> None:
        """
        Test that the Twisted runner waits on the backend's reactor,
        handed through wrappers; without one it is left to the global
        reactor.
        """
        clock = Clock()
        self.assertIs(ReactorBackend(clock).runner.reactor, clock)
        self.assertIs(CachingDeferredBackend(ReactorBackend(clock)).runner.reactor, clock)
        self.assertIsNone(DeferredStubBackend().runner.reactor)

    def test_sync_runner_takes_a_sleep(self) -> None:
        """
        Test a runner made by hand, as a backend of one's own would:
        its steps are done on the spot, with the given way to wait.
        """
        waited: list[float] = []
        runner = SyncRunner(listing, sleep=waited.append)

        async def code() -> int:
            await runner.sleep(3)
            return (await runner.send(Request(f"{BASE_URL}/items?page=1"))).status

        self.assertEqual(runner.run(code()), 200)
        self.assertEqual(waited, [3])


class FollowTestCase(unittest.TestCase):
    """
    tests for :py:func:`action0.client.flow.follow`
    """

    def test_the_url_replaces_the_operations_own(self) -> None:
        """
        Test that the followed URL is requested as it is — the query
        the operation would build is not added to it.
        """
        request = follow(ListItems(page=4), f"{BASE_URL}/items?cursor=b3").as_request(BASE_URL)
        self.assertEqual(request.url.as_str(), f"{BASE_URL}/items?cursor=b3")

    def test_everything_else_is_the_operations(self) -> None:
        """
        Test that method, headers, body and request options of the
        operation are kept.
        """

        class Search(JsonOperation[Any]):
            method = "POST"
            path = "/search"
            accept = "application/json"
            request_options = RequestOptions(retry_safe=True)
            locale: str = header("Accept-Language")
            term: str = json_field()

        operation = Search(locale="de", term="x")
        request = follow(operation, f"{BASE_URL}/search?page=2").as_request(BASE_URL)
        self.assertEqual(request.method, "POST")
        self.assertEqual(request.body, '{"term": "x"}')
        self.assertEqual(request.headers["Accept-Language"], "de")
        self.assertEqual(request.headers["Accept"], "application/json")
        self.assertEqual(request.headers["Content-Type"], "application/json")
        self.assertTrue(RequestOptions.of(request).retry_safe)

    def test_relative_links_resolve_against_the_operations_url(self) -> None:
        """
        Test relative URLs: resolved against the URL the operation
        itself requests, the way a link on a page is.
        """
        operation = ListItems()
        for link, expected in (
            ("?cursor=c4", f"{BASE_URL}/items?cursor=c4"),
            ("items?cursor=c4", f"{BASE_URL}/items?cursor=c4"),
            ("/v1/items/more", f"{BASE_URL}/items/more"),
            ("//api.example.com/v1/items?x=1", f"{BASE_URL}/items?x=1"),
        ):
            with self.subTest(link=link):
                self.assertEqual(
                    follow(operation, link).as_request(BASE_URL).url.as_str(), expected
                )

    def test_a_url_object_is_taken_too(self) -> None:
        """
        Test a ``Url`` instead of a string.
        """
        request = follow(ListItems(), Url(f"{BASE_URL}/items?cursor=b3")).as_request(BASE_URL)
        self.assertEqual(request.url.as_str(), f"{BASE_URL}/items?cursor=b3")

    def test_another_origin_is_refused(self) -> None:
        """
        Test that a link to another scheme, host or port is not followed
        — the request would take this API's credentials there — unless
        that is asked for.
        """
        operation = ListItems()
        for link in (
            "https://cdn.example.net/items",
            "http://api.example.com/v1/items",
            "https://api.example.com:8443/v1/items",
            "//other.example.com/v1/items",
        ):
            with self.subTest(link=link):
                with self.assertRaisesRegex(ValueError, "is on another origin"):
                    follow(operation, link).as_request(BASE_URL)
                allowed = follow(operation, link, allow_other_origin=True).as_request(BASE_URL)
                self.assertEqual(allowed.url.hostname, Url(BASE_URL).join(link).hostname)

        # the default port, written out, is the same origin
        same = follow(operation, "https://api.example.com:443/v1/items?p=2")
        self.assertEqual(same.as_request(BASE_URL).url.hostname, "api.example.com")

    def test_the_response_is_checked_and_parsed_by_the_operation(self) -> None:
        """
        Test that the result of a followed operation is the operation's:
        its ``load_json``, its status check.
        """

        class Lenient(ListItems):
            def check(self, response: Response) -> None:
                if response.status != 404:
                    super().check(response)

            def load_json(self, data: Any) -> Page:
                return Page(data.get("items", []), data.get("next"))

        followed = follow(Lenient(), f"{BASE_URL}/items?page=9")
        client = APIClient(StubBackend(Response(404, body="{}")), BASE_URL)
        self.assertEqual(client.send(followed), Page([], None))

        strict = follow(ListItems(), f"{BASE_URL}/items?page=9")
        with self.assertRaises(APIError):
            APIClient(StubBackend(Response(404, body="{}")), BASE_URL).send(strict)

    def test_following_works_with_a_plain_send(self) -> None:
        """
        Test that ``follow`` is not tied to portable code: an ordinary
        loop around ``client.send`` uses it the same way.
        """
        stub = StubBackend(listing)
        client = APIClient(stub, BASE_URL)
        operation = ListItems()
        page = client.send(operation)
        items = list(page.items)
        while page.next_url is not None:
            page = client.send(follow(operation, page.next_url))
            items += page.items
        self.assertEqual(items, [10, 11, 20, 21, 30, 31])

    def test_a_followed_operation_can_be_followed(self) -> None:
        """
        Test following from an operation that was itself followed.
        """
        second = follow(ListItems(), f"{BASE_URL}/items?page=2")
        third = follow(second, "?page=3")
        self.assertEqual(third.as_request(BASE_URL).url.as_str(), f"{BASE_URL}/items?page=3")

    def test_field_names_of_operations_stay_free(self) -> None:
        """
        Test that the helper class behind ``follow`` reserves nothing:
        an operation may still have fields called like its attributes.
        """

        class Odd(JsonOperation[Any]):
            path = "/odd"
            operation: str = query()
            url: str = query()

        request = Odd(operation="a", url="b").as_request(BASE_URL)
        self.assertEqual(request.url.as_str(), f"{BASE_URL}/odd?operation=a&url=b")
