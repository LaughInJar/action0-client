# Follow-up requests

One operation is one request. A lot of what an API client does takes
several: all pages of a listing, a job that is started and then polled,
a download that comes in parts. This page is about writing such logic.

## A loop is enough — if you know your backend

`client.send()` returns what the backend delivers: the result itself on
a sync backend, an awaitable on an async one. Application code knows
which, and a plain loop does the job:

```python
def all_items(client: APIClient[SyncBackend]) -> list[Item]:
    items: list[Item] = []
    page = client.send(ListItems())
    while True:
        items += page.items
        if page.next_cursor is None:
            return items
        page = client.send(ListItems(cursor=page.next_cursor))
```

On asyncio the same loop is an `async def` with `await client.send(...)`.
Nothing more is needed for code that lives in one application.

## Following a link

Many APIs do not hand out a cursor to put into the next request, but
the whole URL of the next page. An operation builds its URL from a path
template and fields, so it cannot express "request *this* URL";
{py:func}`~action0.client.flow.follow` can:

```python
from action0.client import follow

operation = ListItems(page_size=50)
page = client.send(operation)
while page.next_url is not None:
    page = client.send(follow(operation, page.next_url))
```

`follow(operation, url)` is the same operation — method, headers, body,
request options, and the parsing of the response — sent to the given
URL instead of the one it would build. Its result type is the
operation's.

```python
from typing import Any

from action0.client import JsonOperation
from action0.client import follow
from action0.client import query


class ListItems(JsonOperation[Any]):
    path = "/items"
    accept = "application/json"
    page_size: int = query("pageSize", default=50)


first = ListItems()
first.as_request("https://api.example.com/v1").url.as_str()
# 'https://api.example.com/v1/items?pageSize=50'

following = follow(first, "https://api.example.com/v1/items?cursor=b3")
request = following.as_request("https://api.example.com/v1")
request.url.as_str()  # 'https://api.example.com/v1/items?cursor=b3'
request.headers["Accept"]  # 'application/json'
```

Two rules:

- **A relative link is resolved against the operation's own URL**, the
  way a link on a page is: `follow(first, "?cursor=c4")` requests
  `https://api.example.com/v1/items?cursor=c4`.
- **A link to another origin is refused.** The request carries the
  client's default headers and — through an [auth backend](auth.md) —
  its credentials, and those must not go wherever a response points. A
  different scheme, host or port raises a `ValueError`; pass
  `allow_other_origin=True` where it is meant (a download served from
  another host, say — and consider
  [`RequestOptions(auth=False)`](auth.md) for it).

## Written once, for every backend

A *library* of API clients does not know its backend. Its "fetch all
items" would have to exist as a function, as a coroutine function and
once more for Twisted. Instead it is written once, as a coroutine
function that takes a {py:class}`~action0.client.flow.Steps` object
first and awaits only what that offers — and the client runs it:

```python
from dataclasses import dataclass
from typing import Any

from action0.client import APIClient
from action0.client import JsonOperation
from action0.client import Steps
from action0.client import follow
from action0.client import query
from action0.client.testing import AsyncStubBackend
from action0.client.testing import StubBackend
from action0.req import Request
from action0.req import Response


@dataclass
class Page:
    items: list[int]
    next_url: str | None


class ListItems(JsonOperation[Page]):
    path = "/items"
    page: int = query(default=1)

    def load_json(self, data: Any) -> Page:
        return Page(data["items"], data["next"])


async def all_items(api: Steps, first_page: int = 1) -> list[int]:
    items: list[int] = []
    operation = ListItems(page=first_page)
    page = await api.send(operation)  # a Page, on every backend
    while True:
        items += page.items
        if page.next_url is None:
            return items
        page = await api.send(follow(operation, page.next_url))


def server(request: Request) -> Response:
    page = int(request.url.query["page"])
    following = f'"https://api.example.com/items?page={page + 1}"' if page < 3 else "null"
    return Response(200, body=f'{{"items": [{page}0, {page}1], "next": {following}}}')


client = APIClient(StubBackend(server), "https://api.example.com")
client.run(all_items)  # [10, 11, 20, 21, 30, 31]
client.run(all_items, first_page=3)  # [30, 31]
```

The same function on an async backend:

```python
import asyncio

client = APIClient(AsyncStubBackend(server), "https://api.example.com")
asyncio.run(client.run(all_items))  # [10, 11, 20, 21, 30, 31]
```

{py:meth}`~action0.client.api.APIClient.run` returns the result the way
the backend delivers results, and the type checker knows it:

| Backend | `client.run(all_items)` is |
| --- | --- |
| sync | `list[int]` |
| asyncio | `Awaitable[list[int]]` |
| Twisted | `Deferred[list[int]]` |
| thread pool | `Future[list[int]]` |

Inside the function nothing depends on the backend: `await api.send(op)`
is the operation's result type everywhere. Every step goes through the
client's `prepare()` and through all wrappers of the backend — each
request is retried, cached and authenticated like a single send.

### The one rule

Such a function may **only await what its `Steps` gives it**:
`api.send()` and `api.sleep()`.

On an asyncio backend the function is what it looks like, a coroutine
for the caller to await. On a sync backend there is no event loop:
every `api.send()` makes its request on the spot and returns an
awaitable that is already done, so the function runs to its end inside
`client.run()`. Awaiting anything else — `asyncio.sleep()`, a lock, a
queue — would need an event loop to continue, and raises:

```python
async def wrong(api: Steps) -> None:
    await asyncio.sleep(1)


APIClient(StubBackend(server), "https://api.example.com").run(wrong)
# RuntimeError: portable code awaited something that does not come from its
# Steps: on a backend without an event loop, only api.send() and api.sleep()
# can be awaited
```

Everything that is not awaiting is free: loops, conditions, `try` /
`except` around a step (its errors are raised at the `await`), calls to
ordinary functions. Requests are made one after the other; running
several at once is where the execution models differ too much to hide —
that stays in the application, around `client.send()`.

## Results as they arrive

A function that collects everything keeps everything in memory, and
makes every request even if the caller only wants the first few
results. The alternative is an async generator, run with
{py:meth}`~action0.client.api.APIClient.iterate`:

```python
from collections.abc import AsyncIterator


async def each_item(api: Steps) -> AsyncIterator[int]:
    operation = ListItems()
    page = await api.send(operation)
    while True:
        for item in page.items:
            yield item
        if page.next_url is None:
            return
        page = await api.send(follow(operation, page.next_url))


stub = StubBackend(server)
client = APIClient(stub, "https://api.example.com")
for item in client.iterate(each_item):
    if item == 20:
        break
len(stub.requests)  # 2 — the third page was never fetched
```

On a sync or thread-pool backend `iterate()` returns an ordinary
iterator, on an async or Twisted backend an async iterator for
`async for`. Either way the requests are made as the items are asked
for.

## Polling

For a job that takes a while, `api.sleep()` waits the way the backend
waits — blocking on a sync backend, on the event loop's timer on
asyncio and trio, on the reactor on Twisted:

```python
class JobState(JsonOperation[str]):
    path = "/jobs/{job_id}"
    job_id: str = path_param()

    def load_json(self, data: Any) -> str:
        return str(data["state"])


async def wait_for_job(
    api: Steps, job_id: str, *, interval: float = 5.0, attempts: int = 60
) -> str:
    for _ in range(attempts):
        state = await api.send(JobState(job_id=job_id))
        if state != "running":
            return state
        await api.sleep(interval)
    raise TimeoutError(f"job {job_id} is still running")


state = client.run(wait_for_job, "42", interval=2.0)
```

A status that is polled must not come out of a cache: behind a
[caching backend](caching.md), give the operation
`request_options = RequestOptions(cacheable=False)`.

## Parts and ranges

A download split into numbered parts, or fetched in byte ranges, is a
loop over an operation with the part as a field — as plain code where
the backend is known, as portable code where it is not:

```python
class GetFeedPart(Operation[Response]):
    path = "/feed"
    request_options = RequestOptions(body=BodyMode.SPOOL)
    part: int = query()
    parts: int = query("numberOfParts")

    def load(self, response: Response) -> Response:
        return response


async def download(api: Steps, parts: int, directory: Path) -> list[Path]:
    paths = []
    for part in range(1, parts + 1):
        response = await api.send(GetFeedPart(part=part, parts=parts))
        path = directory / f"feed-{part}.json"
        response.save_body(path)
        response.close()
        paths.append(path)
    return paths
```

(See [streaming](streaming.md) for the body modes and for resuming a
download with `Range` headers.)

## Backends of your own

Portable code runs on every backend built on the base classes
(`BaseSyncBackend`, `BaseAsyncBackend`, `BaseDeferredBackend`) and on
the wrapper base classes, which know their execution model. A backend
that only implements the protocol — `send` and `map` — sends as before,
and says what it lacks when asked to `run`:

```python
from action0.client import SyncRunner


class MyBackend:
    def send(self, request: Request) -> Response: ...
    def map(self, result, fn): ...

    @property
    def runner(self) -> SyncRunner:  # what makes client.run() work
        return SyncRunner(self.send)
```

The runners — {py:class}`~action0.client.flow.SyncRunner`,
{py:class}`~action0.client.flow.AsyncRunner`,
{py:class}`~action0.client.flow.DeferredRunner`,
{py:class}`~action0.client.flow.FutureRunner` — are one per execution
model; a backend returns the one of its model.
