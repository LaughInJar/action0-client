# TODO

Planned work that is not scheduled for a release yet. Entries move to the
[changelog](CHANGELOG.md) when they ship.

## Streamed response bodies on the Twisted backend

`TwistedBackend` reads every response body in full before the Deferred
returned by `send` fires — into memory, or into a spooled body. Unlike
the other backends it cannot hand out the response at headers arrival
and stream the body afterwards: a request asking for `BodyMode.STREAM`
fails with a `ValueError`.

What it takes:

- a body protocol (`IProtocol` passed to `response.deliverBody`) that
  feeds an `AsyncIterableBody`, so the body can be consumed with
  `async for` from coroutines run via `ensureDeferred`;
- backpressure: pause the transport while the consumer is behind, resume
  when it catches up;
- a timeout that covers the idle time between chunks, since the overall
  `addTimeout` on `send` ends when the headers have arrived;
- cleanup when the consumer abandons the body (abort the connection).

## A read timeout on the Twisted backend

`TwistedBackend` enforces a `total` timeout (`addTimeout` on the
Deferred) but not the `read` part of a
`Timeout` — the longest silence of the server. A `read` timeout is
therefore refused with a `ValueError`, for the backend and for a
request, and a plain number stays a total there (on every other backend
it is connect and read).

What is missing is an idle timer:

- from the moment the request is written until the response headers
  arrive, and
- in the body protocols, restarted by every `dataReceived` (the
  spooling protocol exists; the preloaded body goes through twisted's
  `readBody` today and would need a protocol of the backend's own).

When that exists, the Twisted exception can go: a number becomes
`Timeout(connect=n, read=n)` and the default `Timeout(connect=30,
read=30)` like everywhere else (a behaviour change to announce), and
`_refuse_read()` is removed. The streamed mode above needs the same
body protocol work, so the two belong together.
