# Changelog

All notable changes to action0-client are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the version
numbers follow [Semantic Versioning](https://semver.org/).

## Unreleased

## 0.3.0 — 2026-12-03

### Added

- Timeouts per request and per operation: `Timeout(connect=, read=,
  total=)` and the `timeout` field of `RequestOptions`. The three parts
  mean the same on every backend — `connect` the connection, `read` the
  longest silence of the server, `total` the whole of `send()` — and
  are laid over the backend's timeout part by part, so an operation
  with `Timeout(read=30)` keeps the backend's connect timeout. One
  backend now serves calls with different timeouts.
  - Where an HTTP library lacks a part, the backend supplies it: a
    `total` on requests, httpx (sync), urllib3 and urllib (kept by
    capping the waits and checking the clock between the pieces of the
    body, so it can be overrun by one read wait) and on async httpx (a
    timer of the event loop, exact); separate connect and read timeouts
    on urllib.
  - On `TwistedBackend` the `read` timeout is kept by the backend, as
    Twisted has none: while the response headers are awaited and
    between the pieces of the body. `connect` belongs to the agent
    there — it is given to the agent the backend creates and cannot be
    changed per request.
- Streamed response bodies on `TwistedBackend`: a request asking for
  `BodyMode.STREAM` (or a backend made with the new `stream=True`) gets
  its response when the headers have arrived, with the body as an
  `AsyncIterableBody` to read with `async for` in a coroutine that
  Twisted runs. A consumer that is behind makes the connection wait
  instead of the body pile up in memory (`TwistedBackend.stream_buffer`,
  256 KiB), and `await response.aclose()` on a body that was not read
  to its end drops the connection. Such a request failed with a
  `ValueError` until now. The mock router and `DeferredStubBackend`
  hand a streamed body to Twisted code the same way now, as an
  `AsyncIterableBody` (it was an `IterableBody`).
- `multipart_field()`: operation fields sent as the parts of a
  `multipart/form-data` body — forms with files, uploads. A text value
  is serialized like a query parameter; `bytes` and body producers are
  sent as they are; a `Part` (from action0-req) carries a filename, a
  content type or headers of its own, and `Part.file(path)` streams a
  file from disk; a list sends one part per element. The request gets
  the `Content-Type` with the body's boundary. A request with such a
  body is retried only if every part can be read again.
- Authentication as backend wrappers: `AuthSyncBackend`,
  `AuthAsyncBackend` and `AuthDeferredBackend` authenticate every
  attempt of a request — inside a retrying backend, each retry is signed
  anew. What authenticates is written once, without I/O, and serves all
  execution models:
  - `Signer`: authentication computed from the request alone, such as a
    signature over its parts.
  - `TokenAuth`: a token that another request obtains. The wrapper sends
    the token request through the wrapped backend, makes concurrent
    senders share one token request (and its failure, if it fails),
    renews the token before it expires and drops it when a response
    rejects it. When a token is renewed (`renew_before`), which
    responses reject it (`rejected_statuses`, 401 by default) and
    whether the request is then sent again (`resend_rejected`, once by
    default) are settings, and each is a method to override.
  - `OAuth2ClientCredentials`: the OAuth 2.0 client credentials grant.
  - `JWTSigner` and `jwt_encode`: a freshly signed JSON Web Token per
    attempt. HS256, HS384 and HS512 are built in; a `sign=` function
    plugs in any other algorithm without a new dependency.
  - `TokenError` (an `APIError`) for a token endpoint that answers
    without a usable token.
- `RequestOptions(auth=False)` sends a request through an auth backend
  without authenticating it: for public endpoints and for URLs that
  carry their own authorization.
- `examples/sigv4.py`: AWS Signature Version 4 as a `Signer`, checked
  against published test vectors.
- `benchmarks/send_pipeline.py` measures what a send costs without the
  network: the stages on their own, the whole pipeline over a backend
  without I/O (sync and async), and the number of Python calls inside
  the `action0` packages. A test holds a limit on that number, so a
  change that makes sending more expensive does not go unnoticed.
- Logic over several requests, written once for every execution model:
  `APIClient.run()` runs a coroutine function that takes a `Steps`
  object and awaits only `api.send(operation)` and `api.sleep(seconds)`.
  The result comes back the way the backend delivers results — the
  value on a sync backend, an awaitable on asyncio, a Deferred on
  Twisted, a Future on the thread pool — and is typed accordingly;
  inside the function, `await api.send(op)` is the operation's result
  type everywhere. On a sync backend the function runs to its end
  inside the call, since every step is done on the spot.
- `APIClient.iterate()` does the same for an async generator function:
  an iterator on sync and thread-pool backends, an async iterator
  otherwise, fetching as the items are asked for.
- `follow(operation, url)`: the same operation sent to a URL that a
  response handed out, such as the link to the next page. A relative
  link is resolved against the operation's own URL; a link to another
  origin is refused unless `allow_other_origin=True`, so credentials do
  not follow a link elsewhere.
- Backends offer portable code through a `runner` property: the base
  classes, the wrapper base classes and `ThreadPoolBackend` have one;
  `SyncRunner`, `AsyncRunner`, `DeferredRunner` and `FutureRunner` are
  there for backends of your own.

### Changed

- A request body that is produced while it is sent and knows its length
  — a `FileBody`, a `SpooledBody`, any `BodyProducer` whose
  `content_length()` is a number — is sent with a `Content-Length` now.
  Every backend but `TwistedBackend` sent such a body with chunked
  transfer encoding, which a fair number of servers and proxies refuse
  for uploads. A producer that does not know its length is sent chunked
  as before, and a request with a `Transfer-Encoding` header of its own
  keeps getting what it asks for. The request object is not changed:
  the header is added where the request is handed to the HTTP library.
  - To look out for: a producer class of your own whose
    `content_length()` is not the number of bytes it gives. That went
    unnoticed while the body was chunked and is a malformed request
    now.
- A backend's `timeout=<number>` means the same everywhere now: that
  many seconds to connect, and no silence of the server longer than
  that (`Timeout(connect=n, read=n)`). On `AiohttpBackend` and
  `Urllib3Backend` it was a total until now — a request there is no
  longer ended after 30 seconds overall, only after 30 seconds of
  silence. `timeout=Timeout(total=30)` asks for the old limit.
  - The same on `TwistedBackend`, where the number (and the default of
    30 seconds) was a total as well. The agent the backend creates now
    gets a connect timeout of 30 seconds by default; it had none. With
    an agent that is passed in, the number limits the silence only:
    connecting is timed as that agent was told.
- A total no longer runs while a streamed body is read: it ends when
  `send()` returns with the headers, and the body is guarded by the
  `read` part. On `AiohttpBackend` the total used to span the reading
  and cut long downloads off.
- A total on `Urllib3Backend` is a deadline now. urllib3's own `total`,
  which the backend used before, is a budget for the single waits: a
  slowly trickling response passed it.
- A backend given a client of its library (`httpx.Client`,
  `aiohttp.ClientSession`, or a factory) and an explicit `timeout=` now
  applies that timeout to its requests; it used to be ignored. Without
  the argument the client keeps its own timeout settings, as before.
- `DEFAULT_TIMEOUT` in the backend modules is a `Timeout` (it was the
  number 30.0).
- On `RequestsBackend`, a read timeout while a body is being read is a
  `TimeoutError` now; it surfaced as a plain `TransportError`.
- action0-req 0.3.1 (was 0.3.0) and action0-url 0.2.2 (was 0.2.1) are
  required. action0-req 0.3.1 provides the `MultipartBody` behind
  `multipart_field()`, and the two releases make headers and URLs
  cheaper: what this library adds to a request, apart from the network
  and the JSON decoding, drops from about 32 to 21 µs (223 to 103
  Python calls for a GET with two query parameters).
- Building the request for an operation is about a fifth faster
  (`Operation.as_request`: 11.6 to 9.2 µs for a GET with two query
  parameters). The URL is copied once per request instead of twice, a
  path template is parsed and encoded once instead of on every send,
  and the `Params` for form fields is only made for operations that
  have some. The requests are the same as before.
- The documented stacking order of wrappers gains its innermost layer:
  cache → retry → throttle → auth → backend.
- The documentation no longer recommends `APIClient.prepare()` for
  signing: it runs once per send, before any retry.

### Fixed

- `RequestsBackend` sent a request no server could read when the request
  had a `Content-Length` header of its own and a body from an iterable:
  requests announced chunked transfer encoding next to the header and
  then sent the body unchunked. The body is sent with that length now.
- `RetryingDeferredBackend` and `AuthDeferredBackend` close a response
  they throw away also when its body is an asynchronous one; the auth
  wrapper failed with a `RuntimeError` there instead of sending again.
- On `TwistedBackend`, a timeout that ended while a response body was
  being read failed the send but left the download running to its end:
  the body transport Twisted hands out cannot abort, so the connection
  was never closed. It is closed now, for preloaded and spooled bodies.
- `AiohttpBackend` failed with aiohttp's `ValueError` ("chunked can not
  be set if "Transfer-Encoding: chunked" header is set") for a request
  with that header and a producer body. It is sent chunked now.
- `TwistedBackend` sent contradictory headers for a request with a body
  and a `Content-Length` or `Transfer-Encoding` header of its own:
  Twisted writes the framing header itself and sent the request's line
  in addition — `Content-Length` twice, or `Content-Length` next to
  `Transfer-Encoding: chunked` with a body that matched only one of
  them. The request's header decides how the body is sent now, as on
  the other backends, and is sent once.
- A send no longer leaves reference cycles behind. Until now every
  `APIClient.send` tied the request, the response, its body and the
  parsed result into a cycle (the parse step travelling on the request
  remembered the response, which points back to its request), so all of
  it was freed only by Python's cycle collector. Under load the
  collector then took a large share of the time — 18 to 44% of the wall
  time in a benchmark with 100 concurrent requests, in pauses of up to
  273 ms. Now everything a send allocates is freed by reference
  counting as soon as it is dropped; each response is still parsed
  exactly once, also through the retrying and caching backends.
- The same for the cycles on the paths around it: a transport error
  raised by a backend built on the base classes, an unparseable
  response rejected by a retry policy with `retry_parse_errors`, every
  send through `RetryingDeferredBackend` and through
  `ThreadPoolBackend`, a failing cache store, and a failure raised by
  `deferred_result`.

## 0.2.0 — 2026-11-29

### Added

- `MockRouter` in `action0.client.testing`: mocking that does not depend
  on the backend. Activated as a context manager — or through the
  `action0_mock` pytest fixture, which a bundled pytest plugin provides
  without making pytest a dependency — it answers the requests of every
  backend built on the base classes, for the whole process. Hooks, error
  translation and the retrying and caching backends still run.
  - Routes match on method, scheme, host, port, path (exact, prefix,
    regex or `{name}` template), a subset of query parameters and
    headers, and the body (`content`, `json`, `data`).
  - A route answers with a fixed response, a sequence, a sync or async
    callable, a raised `TimeoutError` / `TransportError`, or lets the
    request through.
  - `route.calls`, `call_count`, `assert_all_called()`,
    `assert_all_mocked()`; an unmatched request raises
    `UnmockedRequestError` and fails the test again when the router is
    left. `block_network=True` refuses every connection attempt.
  - Mocked responses are delivered in the body mode the request asks
    for. `ChunkedBody` / `respond(chunks=[...])` mocks a body arriving
    in pieces, or breaking off midway.
  - The API follows respx where it fits; the testing guide has a
    comparison table.
- The stub backends have a `router` with the same route API. Routes
  answer what they match, the scripted responses the rest.
- `Httpx2Backend` and `AsyncHttpx2Backend` in
  `action0.client.backends.httpx2`, behind the new `httpx2` extra (also
  part of `all`): the httpx backends for the httpx2 fork, with the same
  options and behaviour. They share one implementation with the httpx
  backends, are precisely typed for `httpx2.Client` /
  `httpx2.AsyncClient`, and work with and without
  `httpx2.alias_httpx()`. Note that httpx2 verifies TLS against the
  operating system's trust store rather than certifi.
- Async backends can be shared between event loops: created without a
  client, `AsyncHttpxBackend`, `AsyncHttpx2Backend` and `AiohttpBackend`
  keep one client per running loop, closed when the loop shuts down.
  `client_factory=` (httpx, httpx2) and `session_factory=` (aiohttp)
  configure those clients.
- `HttpxBackend.client`, `AsyncHttpxBackend.current_client()` and
  `AiohttpBackend.current_session()` (and the httpx2 counterparts).
- Response body handling is chosen per request with
  `RequestOptions(body=BodyMode.PRELOAD | STREAM | SPOOL)`, or once per
  operation via `Operation.request_options`. `SPOOL` writes the body
  into a `SpooledBody` while it arrives — in memory up to
  `spool_max_memory` bytes (default 1 MiB), in a temporary file (in
  `spool_dir`) beyond that — and releases the connection before `send`
  returns. Supported by the requests, httpx, aiohttp, urllib3 and urllib
  backends and through `ThreadPoolBackend`; the Twisted backend supports
  `PRELOAD` and `SPOOL`.
- Async backends never block the event loop while spooling: in-memory
  writes run inline, file writes in a worker thread (asyncio or trio);
  the Twisted backend uses the reactor's thread pool and pauses the
  transport during a write.
- Retries can cover parsing: with
  `RetryPolicy(retry_parse_errors=(PayloadError,))` a response that has
  an acceptable status but cannot be parsed (an HTML page on a 200, a
  truncated document) is thrown away and the request sent again — in
  every execution model, with one attempt counter for transport errors,
  statuses and parse failures.
- `PayloadError`, a subclass of `APIError`, raised by
  `JsonOperation.load` for an empty or malformed body.
  `RetryPolicy.should_retry_parse_error`.
- Caching is decided per request: `RequestOptions(cacheable=...)` makes
  a request cacheable although its method is not GET/HEAD (or keeps one
  out of the cache), `cache_ttl` sets its lifetime and `cache_key`
  replaces the computed key.
- `CachePolicy.max_body_size`: response bodies above this size are not
  stored. `CachePolicy.ttl_for(request)`.
- The caching guide shows adapters for a key-value cache with
  `get` / `set` / ttl, sync and async.
- `RequestOptions`: typed per-request options, stored in `request.meta`
  under the single key `action0-client`. Set them with
  `RequestOptions(...).apply(request)`, read them with
  `RequestOptions.of(request)`.
- `Operation.request_options`: a class attribute holding the options for
  every request of an operation.
- `RequestOptions.retry_safe`: a request or operation can declare itself
  safe to retry although its method is not idempotent (a `POST` search
  or translation endpoint), or unsafe although it is.
  `RetryPolicy.applies_to` honours it.
- `path_param(allow_slash=True)` (and `FieldSpec.allow_slash`): a path
  parameter whose value may span several path segments — a file path, a
  Git ref like `heads/main`. Each part between the slashes is encoded as
  one segment. See "Changed" for the new default.
- `reserved_field_names()`: the names an operation field cannot use, for
  tools that generate operation classes.
- `SyncBackendWrapper`, `AsyncBackendWrapper` and `DeferredBackendWrapper`:
  public base classes for backends that wrap another backend. They
  provide `inner`, a precisely typed `map` and `repr()`; a subclass
  overrides `send`. This is the way to run an awaited step before each
  request, such as a rate limiter, which a synchronous `Hook` cannot do.
- A guide page on backend wrappers, including the stacking order of
  cache, retry and throttle wrappers and what hooks on the inner backend
  see.

### Changed

- `action0.client.testing` is now a package; the import paths of the
  stub backends are unchanged. The stubs are rebuilt on a private
  `MockRouter`. Their constructor, `requests`, responders, hooks and the
  "last response repeats" rule behave as before, with two differences: a
  canned in-memory body is delivered in the body mode the request asks
  for, and a response returned by a responder callable without a
  `request` gets the current one attached.
- While a `MockRouter` is active it also answers the stub backends.
- `AsyncHttpxBackend` and `AiohttpBackend` without a passed-in client
  create their client per event loop on first use. Before,
  `AsyncHttpxBackend` created one client in its constructor, and both
  backends failed with "Event loop is closed" on a second
  `asyncio.run()`. `aclose()` now closes the client of the loop it is
  called in.
- A single client passed to an async backend is bound to the loop of
  its first use. A use from another loop raises a `RuntimeError` that
  names the fix instead of the HTTP library's internal error.
- A client of the other library of the httpx family
  (`httpx2.Client` given to `HttpxBackend`, or the reverse) is refused
  with a `TypeError`.
- `JsonOperation.load` raises `PayloadError` instead of a plain
  `APIError` for an empty or malformed body. `PayloadError` is an
  `APIError`, so existing handlers keep working.
- Stacked retrying backends no longer multiply their attempts: the
  outermost one retries, inner ones pass through. Two default policies
  used to mean up to 9 requests and now mean 3. If you relied on the
  product, raise `attempts` on the outer policy.
- A response that a retry throws away is closed before the wait, so a
  streamed body releases its connection instead of waiting for garbage
  collection.
- A caching backend does not store a response the operation cannot
  parse.
- `APIClient.send` puts the operation's parse step on the request
  (`request.meta["action0-client.parse"]`) for the retrying and caching
  backends. Each response is still parsed exactly once.
- The cache key of a request with a body now includes a digest of the
  body. Before, the body was ignored — harmless for the default GET/HEAD
  policy, but a policy that enabled POST would have answered different
  bodies from one entry. Keys of requests without a body are unchanged,
  so existing cache entries stay valid.
- A request whose body is a streaming producer is not cached unless it
  carries an explicit `cache_key`.
- Responses are handed to a `CacheStore` without their `request`
  reference. The request is not needed to serve a hit, and it carried
  credentials (an `Authorization` header, a password in the URL) and the
  request's `meta` into the store. A custom store that read
  `response.request` now finds `None`.
- A cache hit is delivered in the body mode the request asks for.
- An error while a streamed response body is read (a dropped
  connection, a read timeout) is now raised as `TransportError` /
  `TimeoutError` with the HTTP library's exception as `__cause__`.
  Before, the library's own exception came through, so code handling
  mid-body failures depended on the backend. Code that catches e.g.
  `httpx.ReadError` or `requests.exceptions.ChunkedEncodingError` while
  iterating a body has to catch `TransportError` instead.
- Streamed bodies are closed deterministically: `response.close()`, a
  `with` block or reading to the end releases the connection, also for a
  body that was never read. Garbage collection remains the fallback.
- The backends' `stream=True` argument is now the backend's default
  body mode; a request's own `body` option takes precedence.
- Requires action0-req 0.3.0 (was 0.1.1) and action0-url 0.2.1 (was
  0.1.0), each capped below its next minor release: a minor release of
  a 0.x package may change behaviour. action0-req 0.2.0 provides
  `SpooledBody` and `Response.close()`, which the body modes build on.
  Both releases change behaviour that reaches you through the `Request`,
  `Response` and `Url` objects of this library — a streamed body can be
  read once and says so, header names and values are validated, a `Url`
  without a scheme no longer gets `https`, `repr(request)` redacts
  secret query parameters, and more. See the changelogs of
  [action0-req](https://github.com/LaughInJar/action0-req/blob/main/CHANGELOG.md)
  and
  [action0-url](https://github.com/LaughInJar/action0-url/blob/main/CHANGELOG.md).
  `Operation.as_request()` without a base URL still gives the path with
  its leading `/`.
- A path parameter value now fills exactly one path segment. A `/` in it
  is sent as `%2F` instead of adding a segment, and an empty value, `.`
  and `..` are refused with a `ValueError` when the request is built.
  Before, `item_id="../admin"` or `item_id=""` addressed a different
  endpoint than the operation declares. A `;` is sent as `%3B` wherever
  the placeholder is (action0-url 0.2 left it raw in all but the last
  segment). Everything else is encoded as in 0.1.0. If a placeholder is
  meant to take a value with slashes, declare it with
  `path_param(allow_slash=True)`.
- `RetryPolicy.applies_to` is `False` for a request whose body can be
  read only once (an `IterableBody` / `AsyncIterableBody` over a
  generator, a `FileBody` over a file object that is not seekable),
  whatever its method or `retry_safe` says. Such a request used to be
  sent again with an empty body; with action0-req 0.3.0 the second
  attempt raised `RuntimeError` in place of the response or error of the
  first.
- The cache key is computed from the normalized URL: percent escapes in
  their canonical form, a space as `+` in the query, no default port, no
  dot segments. Equivalent spellings of a URL share one entry again
  (action0-url 0.2 renders a URL as written, which had split them). Keys
  of URLs that were written in that form — as every URL built by an
  operation is — are unchanged; the key of a URL without a path
  (`https://host`) now equals that of `https://host/`.
- `APIClient` refuses a base URL that has a host but no scheme
  (`//api.example.com/v2`) with a `ValueError`. action0-url 0.2 no
  longer assumes `https` for it.
- `UrllibBackend` sends a request with a body but without a
  `Content-Type` as `application/octet-stream`. urllib's own default
  labelled every such body `application/x-www-form-urlencoded`.
- `MockRouter` lookups in `params`, `headers` and `data` spell booleans
  and enums like an operation does (`True` matches `true`). The failure
  messages show the whole URL of a request, including query parameter
  values that `repr()` redacts.

### Fixed

- `UrllibBackend` with a streamed body silently returned a truncated
  body when the connection ended before the announced `Content-Length`.
  It now raises `TransportError`, like the other backends.
- A response header continued on the next line (an obsolete line fold),
  or containing a NUL, made `UrllibBackend`, `Urllib3Backend` and
  `RequestsBackend` fail with a bare `ValueError` since action0-req
  0.3.0 validates header values. Such a value is now unfolded into one
  line.
- `LoggingHook` logged the request's secrets in its error line: the
  message of an HTTP library's error often quotes the URL. The password
  and the secret query parameter values of the request are replaced by
  `***` there.
- `repr(APIClient)` showed the password and secret query parameters of
  the base URL.
- `Urllib3Backend` reported a refused connection (and a host that
  cannot be resolved) as `TimeoutError`. It is a plain `TransportError`.
- `TwistedBackend` failed on a response whose body is delimited by the
  end of the connection (no `Content-Length`, not chunked) in the
  default body mode, with a `TransportError` that a retry policy then
  retried. The body is returned, as in `SPOOL` mode and by the other
  backends.
- `TwistedBackend` did not translate `RequestTransmissionFailed` (the
  connection lost while the request is written), so it was neither a
  `TransportError` nor retried. A timeout wrapped in it or in
  `ResponseFailed`, and a `TCPTimedOutError`, are a `TimeoutError`.
- `JsonOperation.load` let a body that cannot be decoded as text
  (invalid bytes, an unknown `charset`) escape as `UnicodeDecodeError`
  or `LookupError`. It raises `PayloadError`.
- `RequestsBackend` ignored `REQUESTS_CA_BUNDLE` / `CURL_CA_BUNDLE`, so
  TLS verification failed where plain `requests` works. It also failed
  on a transport adapter whose raw response has no `version`.
- `UrllibBackend` did not translate a TLS error or an `OSError` such as
  "No route to host" raised while a response is read.
- Cancelling the Future that `ThreadPoolBackend.map` (and with it
  `APIClient.send`) returns logged an `InvalidStateError` when the send
  finished, and still ran the parse step. The result is now discarded
  quietly, and a send that has not started is cancelled as well.
- `RetryPolicy.delay_for` raised `OverflowError` for attempt numbers
  beyond about 1000 instead of returning `max_backoff`.
- `MockRouter`: a request body that can be read only once was consumed
  by the first route with a body lookup, so a second such route raised
  `RuntimeError` and a route that let the request through sent nothing.
  The body is read once and kept on the request.
- `MockRouter`: a route naming the default port of its scheme did not
  match a request without a port; `path=` together with `path__regex=`
  dropped the regex on a router with a `base_url`; a relative route URL
  with `://` in its query was not joined to the `base_url`.
- `MockRouter(block_network=True)`: `socket.connect_ex` on a local (unix
  domain) socket raised or returned `None` instead of an error number.
- `pass_through()` on a stub backend's own router recursed until
  `RecursionError`. It answers from the stub's script.
- `deferred_result` replaced the result of the Deferred with `None`, so
  a second call (or a callback added later) got `None`.

- The names an operation field cannot use are now derived from the
  operation base classes instead of being listed by hand. Besides
  `method`, `path`, `accept` and `default_location` this covers the new
  `request_options` and the methods `as_request`, `parse`, `check`,
  `load`, `load_json`, `serialize_value` and `serialize_json_value`. A
  field with one of the method names used to be accepted and then failed
  on every send with a `TypeError`; it is now refused when the class is
  defined, with a message showing the fix (`check_: bool =
  query(name="check")`). The set is closed: later per-operation settings
  become fields of `RequestOptions`.
- The `Retrying*Backend` and `Caching*Backend` classes are now
  subclasses of the wrapper base classes. Their constructors and
  behaviour are unchanged, except that `map` is delegated to the wrapped
  backend instead of being reimplemented. For the backends shipped with
  this library the result is the same.

## 0.1.0 — 2026-08-08

First release: the `Backend` protocol and the backends for requests,
httpx, aiohttp, urllib3, urllib, Twisted and thread pools; `Client`,
`Operation`, `JsonOperation` and `APIClient`; hooks; retry and caching
wrappers; and the stub backends for testing.
