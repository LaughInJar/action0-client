# Action0-Client

[![CI](https://github.com/LaughInJar/action0-client/actions/workflows/ci.yml/badge.svg)](https://github.com/LaughInJar/action0-client/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/action0-client)](https://pypi.org/project/action0-client/)

Backend-agnostic, fully typed HTTP API clients: describe your API once —
as typed operations — and run it synchronously, on asyncio, on Twisted —
or on an execution model of your own — just by plugging in a different
backend. The type checker follows along:
the same `send()` returns a value, an `Awaitable` or a `Deferred`,
depending on the backend. Built on
[action0-req](https://github.com/LaughInJar/action0-req)
(request/response representation) and
[action0-url](https://github.com/LaughInJar/action0-url) (URL
representation).

The same typed operation, driven by three of the backends:

```python
client = APIClient(RequestsBackend(), "https://api.example.com/v1")
item = client.send(GetItem(item_id=42))  # Item

client = APIClient(AsyncHttpxBackend(), "https://api.example.com/v1")
item = await client.send(GetItem(item_id=42))  # Awaitable[Item]

client = APIClient(TwistedBackend(), "https://api.example.com/v1")
deferred = client.send(GetItem(item_id=42))  # Deferred[Item]
```

(`GetItem` is an ordinary typed operation class, written once — see
[Usage](#usage) for its definition.)

Ten backends are included —
[requests](https://requests.readthedocs.io/),
[httpx](https://www.python-httpx.org/) and its fork
[httpx2](https://pypi.org/project/httpx2/) (sync and async each),
[aiohttp](https://docs.aiohttp.org/),
[urllib3](https://urllib3.readthedocs.io/) and
[Twisted](https://twisted.org/), each behind an optional extra, plus
stdlib-only `urllib` and thread-pool backends — and the list is open: a
backend is one small structural protocol, so [writing your
own](https://laughinjar.github.io/action0-client/usage/custom-backends.html)
takes two methods, and it drives the same clients and operations.

Two companion projects build on this one:
[action0-client-openapi](https://github.com/LaughInJar/action0-client-openapi)
generates the typed operations, models and client for a whole API from
its OpenAPI schema — readable, checked-in code that depends on
`action0-client` alone; and
[action0-github-api](https://github.com/LaughInJar/action0-github-api)
is a fully typed GitHub REST API client that showcases the patterns on a
real API: typed pagination, conditional requests via a hook, a tuned
retry policy and streaming release-asset downloads.

Requires Python 3.11 or newer.

Full documentation including the API reference:
<https://laughinjar.github.io/action0-client/>

**Status:** the core API is complete — the backend protocol with the
ten backend implementations and instrumentation hooks, the raw
`Client`, the typed `Operation`/`JsonOperation`/`APIClient` layer, and the
stub backends for testing. Changes per release are listed in the
[changelog](CHANGELOG.md), planned work in [TODO.md](TODO.md).

## Usage

### Raw requests, any execution model

A backend implements one structural protocol, `Backend[W]`, generic over
what its `send` wraps the response in (`W` is `Response`,
`Awaitable[Response]`, `Deferred[Response]`, `Future[Response]`, ...);
`Client` sends
[action0-req](https://github.com/LaughInJar/action0-req) `Request`s
through it, and the return type of `send()` follows the backend:

```python
from action0.client import Client
from action0.client.backends.requests import RequestsBackend
from action0.req import Request

with RequestsBackend() as backend:
    response = Client(backend).send(Request("https://example.com/"))  # Response
```

```python
from action0.client.backends.httpx import AsyncHttpxBackend

async with AsyncHttpxBackend() as backend:
    response = await Client(backend).send(Request("https://example.com/"))
```

```python
from action0.client.backends.twisted import TwistedBackend

deferred = Client(TwistedBackend()).send(Request("https://example.com/"))
deferred.addCallback(lambda response: print(response.status))  # Deferred[Response]
```

### Typed APIs: operations

Endpoints are dataclasses: HTTP method and path template are fixed on the
class, the variable parts are typed fields placed via specifiers
(`query`, `header`, `path_param`, `json_field`, `json_body`, `form_field`,
`multipart_field`, `body`), and
the generic parameter is the parsed result type:

```python
from dataclasses import dataclass
from typing import Any
from action0.client import APIClient, JsonOperation, path_param, query
from action0.req import Method


@dataclass
class Item:
    id: int
    name: str


class GetItem(JsonOperation[Item]):
    method = Method.GET
    path = "/items/{item_id}"

    item_id: int = path_param()
    expand: bool | None = query(default=None)  # None = not sent

    def load_json(self, data: Any) -> Item:
        return Item(id=data["id"], name=data["name"])
```

A path parameter fills exactly one path segment: a `/` in its value is
sent as `%2F`, and an empty value, `.` or `..` is refused, so a value from
an untrusted source cannot reach another endpoint.
`path_param(allow_slash=True)` is for placeholders that are meant to span
several segments, like a file path.

`APIClient` binds backend + base URL + default headers and runs the whole
pipeline — request building, send, status check, parsing — with the
result type following operation *and* backend (checked by mypy strict,
pyright and ty):

```python
client = APIClient(RequestsBackend(), "https://api.example.com/v1")
item = client.send(GetItem(item_id=42))  # Item

client = APIClient(AsyncHttpxBackend(), "https://api.example.com/v1")
item = await client.send(GetItem(item_id=42))  # Awaitable[Item]

client = APIClient(TwistedBackend(), "https://api.example.com/v1")
deferred = client.send(GetItem(item_id=42))  # Deferred[Item]
```

Transport problems surface uniformly as `TransportError`/`TimeoutError`,
API-level problems (unexpected status, malformed payload) as `APIError` —
regardless of the HTTP library underneath.

### Several requests, written once

Logic that takes more than one request — all pages of a listing, a job
that is polled — is a coroutine function over a `Steps` object, and the
client runs it on whatever its backend is:

```python
from action0.client import Steps, follow


async def all_items(api: Steps, shelf: str) -> list[Item]:
    items: list[Item] = []
    operation = ListItems(shelf=shelf)
    page = await api.send(operation)  # ItemPage, on every backend
    while True:
        items += page.items
        if page.next_url is None:
            return items
        page = await api.send(follow(operation, page.next_url))


items = sync_client.run(all_items, "a")  # list[Item]
items = await async_client.run(all_items, "a")  # the same function
```

`follow()` sends an operation to a URL a response handed out — the link
to the next page — and refuses to carry credentials to another origin.
`client.iterate()` hands out results as they are fetched. See the
[guide](https://laughinjar.github.io/action0-client/usage/followups.html).

### Large response bodies

Each request chooses how its response body is handed over: preloaded
bytes (the default), a stream that gives you status and headers before
the body, or a spool — the body is written to a temporary file while it
arrives (in memory up to a threshold) and offers a seekable file object
afterwards. Async backends never block the event loop on those writes.
All three modes work on every backend; on Twisted a streamed body is
read with `async for` in a coroutine.

```python
from action0.client import BodyMode, RequestOptions


class DownloadReport(Operation[IO[bytes]]):
    path = "/reports/{name}.json.gz"
    request_options = RequestOptions(body=BodyMode.SPOOL)

    name: str = path_param()

    def load(self, response: Response) -> IO[bytes]:
        return response.body_file()  # seekable; closing it removes the temp file


with client.send(DownloadReport(name="daily")) as file:
    rows = json.load(gzip.GzipFile(fileobj=file))
```

Streamed bodies are saved with `response.save_body(path, append=True)`,
which makes HTTP Range-resumable downloads a short loop — see the
[guide](https://laughinjar.github.io/action0-client/usage/streaming.html).

### Uploads

A request body can be produced while it is sent — a `FileBody`, a
`SpooledBody`, an iterable of chunks. A producer that knows its length
is sent with a `Content-Length` on every backend, one that does not is
sent chunked; a request that sets `Content-Length` or
`Transfer-Encoding` itself gets what it asks for.

```python
from action0.client import Operation, body, path_param
from action0.req import FileBody, Response
from action0.req.body import BodyProducer


class UploadExport(Operation[None]):
    method = "PUT"
    path = "/exports/{name}"

    name: str = path_param()
    content: BodyProducer = body()

    def load(self, response: Response) -> None:
        return None


client.send(UploadExport(name="daily.csv", content=FileBody("daily.csv")))
# PUT /v1/exports/daily.csv with Content-Length: the size of the file
```

See the
[guide](https://laughinjar.github.io/action0-client/usage/operations.html#uploads).

### Timeouts

A timeout has three parts that mean the same on every backend —
`connect`, `read` (the longest silence of the server) and `total` — and
is set where it belongs: on the backend as the default, on an operation
for all its requests, or on a single request. The more specific one
wins part by part:

```python
from action0.client import RequestOptions, Timeout

backend = AiohttpBackend(timeout=Timeout(connect=3, read=4.5))


class StartImport(JsonOperation[Job]):
    method = "POST"
    path = "/imports"
    request_options = RequestOptions(timeout=Timeout(read=30))  # connect stays 3
```

A streamed download is limited by `read` only, so one backend serves
quick calls, slow jobs and long downloads. See the
[guide](https://laughinjar.github.io/action0-client/usage/timeouts.html).

### Authentication

A fixed API key is a default header of the client. Everything else —
tokens that expire, signatures that must be made for every attempt — is
an auth backend, written once and used with any execution model:

```python
from action0.client import AuthAsyncBackend, OAuth2ClientCredentials
from action0.client import RetryingAsyncBackend, RetryPolicy
from action0.client.backends.aiohttp import AiohttpBackend

auth = OAuth2ClientCredentials(
    "https://auth.example.com/oauth2/token", "my-id", "my-secret", scopes=["items.read"]
)
backend = RetryingAsyncBackend(AuthAsyncBackend(AiohttpBackend(), auth), RetryPolicy())
client = APIClient(backend, "https://api.example.com/v1")
item = await client.send(GetItem(item_id=42))  # Item
```

The token is obtained on first use, shared by all concurrent requests
(one token request, however many are waiting), renewed before it
expires and replaced when the API rejects it. `JWTSigner` puts a freshly
signed JWT on every attempt, a `Signer` or `TokenAuth` of your own
covers other schemes — see the
[guide](https://laughinjar.github.io/action0-client/usage/auth.html);
[examples/sigv4.py](examples/sigv4.py) signs requests with AWS
Signature Version 4.

### Instrumentation and testing

Backends run `Hook`s (logging, metrics, tracing, request decoration)
around every send — the bundled `LoggingHook` logs redacted requests and
responses with timings. What a hook cannot do — await a rate limiter
before each request, send again, skip the send — is a few lines with the
wrapper base classes (`SyncBackendWrapper`, `AsyncBackendWrapper`,
`DeferredBackendWrapper`), which the bundled retry and caching backends
are built on.

`action0.client.testing` makes API clients testable without a server —
and without the tests knowing which backend the application uses. A
`MockRouter` (or the `action0_mock` pytest fixture) answers the requests
of every backend in the process, with a route API modelled on respx:

```python
from action0.client.testing import MockRouter

with MockRouter() as mock:
    route = mock.get("https://api.example.com/v1/items/{item_id}").respond(
        json={"id": 42, "name": "Thing"}
    )
    assert fetch_item(42) == Item(id=42, name="Thing")  # application code, any backend
assert route.calls.last.request.url.path == "/v1/items/42"
```

A request no route matches fails the test instead of reaching the
network. For tests that inject the backend there are recording stub
backends for all three execution models:

```python
from action0.client.testing import StubBackend
from action0.req import Response

backend = StubBackend(Response(200, body='{"id": 42, "name": "Thing"}'))
client = APIClient(backend, "https://api.example.com/v1")
assert client.send(GetItem(item_id=42)) == Item(id=42, name="Thing")
assert backend.requests[0].url.path == "/v1/items/42"
```

A complete example client (models, operations, auth, all three execution
models, runnable demo) lives in
[examples/petstore.py](examples/petstore.py);
[examples/pokeapi.py](examples/pokeapi.py) runs the same machinery —
plus pagination and a cached, retrying backend — against the real,
public [PokéAPI](https://pokeapi.co).

## Installation

Install from [PyPI](https://pypi.org/project/action0-client/). The HTTP
libraries are optional extras — pick what you need (`requests`, `httpx`,
`httpx2`, `aiohttp`, `urllib3`, `twisted`, `all`); the stdlib `urllib` and thread-pool backends
work without any extra:

```shell
uv add "action0-client[httpx]"
```

## Development

The project is managed with [uv](https://docs.astral.sh/uv/); `uv run`
creates and syncs the virtual environment automatically (the dev group
includes all backend libraries):

```shell
uv run pytest        # run the tests (incl. the docstring examples as doctests)
uv run ruff check    # lint
uv run ruff format   # format
uv run mypy          # type-check (also: uv run pyright, uv run ty check)

# what a send costs without the network: stage timings and call counts
uv run python benchmarks/send_pipeline.py

# build the docs (Sphinx; deployed to GitHub Pages on push to main)
uv run --group docs sphinx-build -W docs docs/_build/html
```

### Releasing

The version lives only in `src/action0/client/__init__.py`
(`__version__`). To release: bump it, merge to `main`, then tag the
release commit and push the tag — the release workflow re-runs all
checks, verifies the tag matches `__version__`, builds sdist + wheel and
publishes to PyPI via trusted publishing:

```shell
git tag v0.3.0
git push origin v0.3.0
```

## AI-assisted development

In the spirit of transparency: most of this project's code, tests and
documentation are written by [Claude Code](https://claude.com/claude-code),
Anthropic's coding agent — under human direction and review. The designs
are specified, discussed and iterated by a human, and every change is
reviewed before it lands in `main` or in a release. AI-authored commits
carry a `Co-Authored-By: Claude ...` trailer.

## About action0

This is just the namespace I like to use for my personal projects.
I quite like namespaces.
