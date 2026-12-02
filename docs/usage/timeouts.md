# Timeouts

How long a request may take is said in three parts, and they mean the
same on every backend:

| Part | Limits |
| --- | --- |
| `connect` | establishing the connection (TCP and, for HTTPS, the TLS handshake) |
| `read` | the longest *silence* of the server: before the response starts, and between any two pieces of it |
| `total` | the whole of `send()`, from its start until it returns |

```python
from action0.client import Timeout

Timeout(connect=3, read=4.5)  # a connection within 3 s, never silent for more than 4.5 s
Timeout(total=10)  # done within 10 s, whatever takes the time
```

`read` is not a limit on how long a response takes: a large download
that keeps arriving is never cut off by it, a server that stops talking
is. That makes it the right default for almost everything. `total` is
the limit for "I need an answer within this time or not at all".

## Where a timeout is set

On three levels, the more specific one winning **part by part**:

```python
from typing import Any

from action0.client import APIClient
from action0.client import JsonOperation
from action0.client import RequestOptions
from action0.client import Timeout
from action0.client.backends.aiohttp import AiohttpBackend
from action0.req import Request

# 1. the backend: what applies unless something else is said
backend = AiohttpBackend(timeout=Timeout(connect=3, read=4.5))
client = APIClient(backend, "https://api.example.com/v1")


# 2. an operation: for all its requests
class StartImport(JsonOperation[Any]):
    method = "POST"
    path = "/imports"
    request_options = RequestOptions(timeout=Timeout(read=30))


# 3. one request
request = Request("https://api.example.com/v1/status")
RequestOptions(timeout=Timeout(total=2)).apply(request)
```

An import request is sent with a connect timeout of 3 seconds (the
backend's) and a read timeout of 30 (its own). A part that is `None` is
*not decided here* and left to the next level; a part nobody decides is
not limited:

```python
default = Timeout(connect=3, read=4.5)
Timeout(read=30).over(default)  # Timeout(connect=3, read=30)
Timeout(total=10).over(default)  # Timeout(connect=3, read=4.5, total=10)
```

To *lift* a limit that a more general level sets, say so:

```python
import math

RequestOptions(timeout=Timeout(total=math.inf))  # no total for this request
```

One backend with a sensible default therefore serves quick calls, slow
jobs and long downloads alike — the differences live with the
operations that have them.

## The backend's `timeout` argument

| You pass | It means |
| --- | --- |
| a `Timeout` | exactly that |
| a number `n` | `Timeout(connect=n, read=n)` |
| `None` | no limit at all |
| nothing | 30 seconds for connect and read |

A number is deliberately *not* a total: "30 seconds" as a total would end
every download that takes longer, however well it is going.

If you hand the backend a client of the HTTP library — an
`httpx.Client`, an `aiohttp.ClientSession`, or a factory for them — and
no `timeout`, the client keeps its own timeout settings; a request's
timeout then replaces just the parts it sets. (A `requests.Session` and
a urllib opener have no timeout settings of their own, and for a
`urllib3.PoolManager` the backend's timeout takes the place of the
pool's: there, the 30-second default applies to passed-in clients as
well. A Twisted `Agent` keeps its connect timeout — see below.)

## Streamed bodies

A [streamed response body](streaming.md) is read after `send()` has
returned, at the pace of whoever reads it. So:

- `total` ends when `send()` returns — with the headers. It does not
  run while the body is read.
- `read` keeps watching: the server may not fall silent for longer
  while the body is read.

```python
class DownloadFeed(Operation[Response]):
    path = "/feed"
    request_options = RequestOptions(
        body=BodyMode.STREAM,
        timeout=Timeout(read=60),  # generous: the server builds the feed first
    )

    def load(self, response: Response) -> Response:
        return response
```

A preloaded or spooled body is read inside `send()`, and the total
covers it. For an overall limit on a download you read yourself, put
your own timer around the loop (`asyncio.timeout()`, say).

## Retries

A timeout applies to **one attempt**. A [retrying backend](retries.md)
gives each attempt the full time again; three attempts with a total of
10 seconds can take 30, plus the waits in between.

## What each backend does

Every backend keeps `connect`, `read` and `total` — but the HTTP
libraries differ in what they offer, and where one lacks a part the
backend supplies it:

| Backend | `connect` | `read` | `total` |
| --- | --- | --- | --- |
| aiohttp | library | library | library; for a streamed body the backend times the wait for the headers |
| httpx, httpx2 (async) | library | library | exact: a timer of the event loop ends the send |
| httpx, httpx2 (sync) | library | library | by the backend, see below |
| requests | library | library | by the backend, see below |
| urllib3 | library | library | by the backend, see below |
| urllib | by the backend | by the backend | by the backend, see below |
| Twisted | on the agent, not per request | by the backend | library |

**A total on the synchronous backends.** A blocking read cannot be
interrupted from outside, so the backend caps the connect and read
waits at the total and looks at the clock whenever it gets control
back: when the headers have arrived and after every piece of the body.
The request ends at most one read wait after the total — with a `read`
timeout of 5 seconds and a total of 60, after 65 seconds at the latest.
(urllib3 has a `total` of its own, but that is a budget for the single
waits, not a deadline: a slowly trickling response passes it.)

**urllib** knows a single timeout for connecting and reading. The
backend's own opener times the two separately; an opener you pass in
cannot, and gets the longer of the two for both.

**httpx** times two more waits: writing the request follows `read`, and
waiting for a free connection in the pool follows `connect`.

**aiohttp**: `connect` is the socket connect. Waiting for a free
connection in the pool is not limited by it (a `total` is).

**Twisted**: `read` and `total` work as everywhere, per request too.
The connection is the agent's business, which shows in two places:

- `connect` belongs to the agent. `TwistedBackend(timeout=Timeout(connect=3,
  read=4.5))` creates its agent with it; it cannot be changed per
  request. For an agent you pass in you set it there
  (`Agent(reactor, connectTimeout=3)`): a number as the backend's
  `timeout`, and the default, then limit the silence only, and a
  `Timeout` with a `connect` part is refused with a `ValueError`.
- Twisted does not tell the backend when a connection stands. For a
  request without a body, the wait for the response therefore begins
  with the send, and the connect timeout of the backend's own agent is
  added to it — a slow connection is never taken for a silent server,
  but a silent server is noticed up to `connect` seconds later than
  `read` says. (With a body the wait begins exactly when the body has
  been written.) When the agent follows redirects, that one wait spans
  all of them.

## Errors

Whichever part ran out, and whoever kept it, the send fails with the
library's {py:class}`~action0.client.errors.TimeoutError` — a
`TransportError` that is also the built-in `TimeoutError`, with the
request attached:

```python
from action0.client import TimeoutError

try:
    client.send(StartImport())
except TimeoutError as error:
    print(error.request.url)
```

For a streamed body, a read timeout is raised where the body is read.
