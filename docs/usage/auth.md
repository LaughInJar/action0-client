# Authentication

How a request proves who sends it comes in three kinds, and each has its
place:

| Kind | Example | Where it goes |
| --- | --- | --- |
| a credential that never changes | an API key | default headers of the client |
| computed from the request | a signature, a timestamped JWT | a {py:class}`~action0.client.auth.Signer` in an auth backend |
| obtained by another request | an OAuth 2.0 access token | a {py:class}`~action0.client.auth.TokenAuth` in an auth backend |

## Credentials that never change

An API key or a fixed bearer token is a default header of the client —
nothing else is needed:

```python
from action0.client import APIClient
from action0.client.backends.httpx import HttpxBackend

client = APIClient(
    HttpxBackend(),
    "https://api.example.com/v1",
    headers={"Authorization": "Bearer my-api-key"},
)
```

## Why the rest is a backend

A signature covers the request as it is sent and is often valid for a
short time only; a token may have expired since the last attempt. Both
have to be right for **every attempt** — and a retry sends the same
request again, seconds or minutes later. Obtaining a token moreover
means sending a request of one's own. So authentication is a backend
wrapper like [retrying](retries.md) and [caching](caching.md), in the
three execution models:

```python
from action0.client import AuthSyncBackend  # around a sync backend
from action0.client import AuthAsyncBackend  # around an async backend
from action0.client import AuthDeferredBackend  # around a Twisted backend
```

What authenticates — the auth object you pass — is written once,
without any I/O, and serves all three. The wrapper around it does what
depends on the execution model: sending the token request, making
concurrent senders wait for it, renewing in time.

The auth backend goes **inside** the retrying backend and as close to
the real backend as possible:

```text
cache  →  retry  →  throttle  →  auth  →  backend (with its hooks)
```

Every attempt is then signed anew, nothing changes the request after it
was signed, and a cached answer needs no token at all. (The hooks of the
backend run after the wrapper: a hook that changes a signed part of the
request breaks the signature.)

## OAuth 2.0 client credentials

{py:class}`~action0.client.auth.OAuth2ClientCredentials` implements the
client credentials grant: the application gets a bearer token for its
client ID and secret, and sends it with every request.

```python
from action0.client import APIClient
from action0.client import AuthSyncBackend
from action0.client import JsonOperation
from action0.client import OAuth2ClientCredentials
from action0.client import RetryingSyncBackend
from action0.client import RetryPolicy
from action0.client.backends.httpx import HttpxBackend

auth = OAuth2ClientCredentials(
    "https://auth.example.com/oauth2/token",
    client_id="my-id",
    client_secret="my-secret",
    scopes=["items.read"],
)
backend = RetryingSyncBackend(AuthSyncBackend(HttpxBackend(), auth), RetryPolicy())
client = APIClient(backend, "https://api.example.com/v1")
```

The same `auth` on asyncio — only the classes around it change:

```python
from action0.client import AuthAsyncBackend
from action0.client import RetryingAsyncBackend
from action0.client.backends.aiohttp import AiohttpBackend

backend = RetryingAsyncBackend(AuthAsyncBackend(AiohttpBackend(), auth), RetryPolicy())
client = APIClient(backend, "https://api.example.com/v1")
```

What happens on a send:

1. **A token is obtained if there is none.** The token request goes
   through the wrapped backend — same connection pool, hooks and
   mocking as every other request.
2. **Concurrent senders share it.** However many requests need a token
   at the same moment, one token request is made; the others wait for
   it. If it fails, they all fail with its error — a token endpoint that
   is down is asked once, not once per waiting request.
3. **The request is signed** with the token, for every attempt.
4. **The token is renewed in time**: five minutes before it expires
   (`renew_before=300`), counted from when its request was sent — but
   never before half its lifetime is over.
5. **A rejected token is replaced.** If the API answers `401`, the
   token is dropped, a new one obtained and the request sent once more.

Seen from the outside, with the stub backend in the place of the token
endpoint and the API:

```python
from action0.client import AuthSyncBackend
from action0.client import Client
from action0.client import OAuth2ClientCredentials
from action0.client.testing import StubBackend
from action0.req import Request
from action0.req import Response


def server(request: Request) -> Response:
    if request.url.path == "/oauth2/token":
        return Response(200, body='{"access_token": "t0k3n", "expires_in": 3600}')
    return Response(200, body=request.headers["Authorization"])


auth = OAuth2ClientCredentials("https://auth.example.com/oauth2/token", "my-id", "my-secret")
stub = StubBackend(server)
client = Client(AuthSyncBackend(stub, auth))

client.send(Request("https://api.example.com/items")).body_str()  # 'Bearer t0k3n'
client.send(Request("https://api.example.com/items")).body_str()  # 'Bearer t0k3n'
len(stub.requests)  # 3 — one token request, two API requests
```

The constructor covers the usual variations:

| Argument | For |
| --- | --- |
| `scopes=[...]` | the scopes to ask for |
| `credentials_in_body=True` | endpoints that want `client_id` and `client_secret` as form fields instead of HTTP Basic auth |
| `extra_params={"audience": ...}` | further fields of the token request |
| `header=`, `scheme=` | APIs that take the token elsewhere than in `Authorization: Bearer ...` |

If the token cannot be obtained, the send fails with a
{py:class}`~action0.client.auth.TokenError` (the token endpoint answered,
but not with a token — it is an `APIError`, with the response attached)
or with the `TransportError` of the token request.

## Every rule is a default, a setting and a method

The decisions an auth backend makes about a token are those of the auth
object, and each can be changed at three levels:

| Decision | Default | Setting | Method to override |
| --- | --- | --- | --- |
| when a token is replaced | 300 s before expiry | `renew_before=` | `needs_renewal(token, age)` |
| which responses mean "token refused" | status 401 | `rejected_statuses=` | `rejects(response)` |
| whether such a request is sent again | yes, once | `resend_rejected=` | `should_resend(request, response)` |
| how a token response is read | OAuth 2.0 JSON | — | `load_token(response)` |
| where the token goes | `Authorization: Bearer` | `header=`, `scheme=` | `sign(request, token)` |

An API that answers `403` for an expired token:

```python
auth = OAuth2ClientCredentials(
    "https://auth.example.com/oauth2/token",
    "my-id",
    "my-secret",
    rejected_statuses=[401, 403],
)
```

One that uses `403` for forbidden resources as well, and tells the two
apart in the body:

```python
from action0.req import Response


class MyAuth(OAuth2ClientCredentials):
    def rejects(self, response: Response) -> bool:
        return response.status == 401 or b"token_expired" in (response.body_bytes() or b"")
```

To leave the second send to the retry policy instead — its backoff, its
attempt counter — switch the auth's own off and list the status there:

```python
auth = OAuth2ClientCredentials(..., resend_rejected=False)
policy = RetryPolicy(retry_statuses=frozenset({401, 503}))
backend = RetryingSyncBackend(AuthSyncBackend(HttpxBackend(), auth), policy)
```

A request whose body can be read only once (a generator) is never sent
a second time; its rejection is handed on as it is.

## Other token schemes

For anything that is not the client credentials grant, subclass
{py:class}`~action0.client.auth.TokenAuth` — or
`OAuth2ClientCredentials`, if only a detail differs. Three methods
describe a scheme; none of them does I/O:

```python
import json

from action0.client import Token
from action0.client import TokenAuth
from action0.client import TokenError
from action0.req import Request
from action0.req import Response


class SessionAuth(TokenAuth):
    """Logs in with a username and password, sends the session ID as a header."""

    renew_before = 60.0

    def __init__(self, username: str, password: str) -> None:
        self._username = username
        self._password = password

    def token_request(self) -> Request:
        return Request(
            "https://api.example.com/v1/login",
            "POST",
            headers={"Content-Type": "application/json"},
            body=json.dumps({"user": self._username, "password": self._password}),
        )

    def load_token(self, response: Response) -> Token:
        if response.status != 200:
            raise TokenError("login refused", request=response.request, response=response)
        session = json.loads(response.body_bytes() or b"{}")
        return Token(session["session_id"], session.get("valid_for"))

    def sign(self, request: Request, token: Token) -> None:
        request.headers["X-Session"] = token.value
```

The default `load_token` reads an OAuth 2.0 token response; a scheme
with another answer brings its own, as here, and raises
{py:class}`~action0.client.auth.TokenError` for an answer it cannot use.

## Signing requests

A {py:class}`~action0.client.auth.Signer` authenticates from the request
alone. Its one method is called for every attempt, right before the
request goes to the backend:

```python
import hashlib
import hmac

from action0.client import AuthSyncBackend
from action0.client import Signer
from action0.client.backends.httpx import HttpxBackend
from action0.req import Request


class BodySignature(Signer):
    """Signs the method, the URL and the body with a shared secret."""

    def __init__(self, secret: bytes) -> None:
        self._secret = secret

    def sign(self, request: Request) -> None:
        text = b"\n".join(
            [request.method.encode(), request.url.as_str().encode(), request.body_bytes() or b""]
        )
        request.headers["X-Signature"] = hmac.new(self._secret, text, hashlib.sha256).hexdigest()


backend = AuthSyncBackend(HttpxBackend(), BodySignature(b"shared-secret"))
```

Two rules make a signer correct:

- **Sign what the request renders.** `request.method`,
  `request.url.as_str()`, `request.url.query.as_str()` and
  `request.body_bytes()` are what goes on the wire. Where a scheme
  prescribes a spelling of its own — a sorted query, a space as `%20` —
  assign that spelling to the request (`request.url.query = "a=1&b=2"`
  is sent exactly as written), so the signed and the sent form cannot
  differ.
- **Replace, never add.** A retry signs the same request object again:
  `request.headers[name] = value` replaces what the last attempt wrote,
  `headers.add()` would pile up lines.

[examples/sigv4.py](https://github.com/LaughInJar/action0-client/blob/main/examples/sigv4.py)
is a complete signer of that kind — AWS Signature Version 4, checked
against the published test vectors.

## JSON Web Tokens

{py:class}`~action0.client.auth.JWTSigner` puts a freshly signed JWT on
every attempt, for APIs that take a token the client makes itself:

```python
from action0.client import JWTSigner

signer = JWTSigner("shared-secret", claims={"iss": "my-app"}, lifetime=60)
backend = AuthSyncBackend(HttpxBackend(), signer)
```

With a `lifetime`, each token gets an `iat` of now and an `exp` that
many seconds later — current for every attempt. Claims that depend on
the request go into `claims_for`:

```python
import hashlib
from typing import Any

from action0.req import Request


class BodyBound(JWTSigner):
    def claims_for(self, request: Request) -> dict[str, Any]:
        claims = super().claims_for(request)
        claims["body_sha256"] = hashlib.sha256(request.body_bytes() or b"").hexdigest()
        return claims
```

The HMAC algorithms (`HS256`, `HS384`, `HS512`) are built in. For any
other, pass `sign=` — a function that signs the bytes it is given —
and the package still depends on no cryptography library:

```python
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding

signer = JWTSigner(
    algorithm="RS256",
    sign=lambda data: private_key.sign(data, padding.PKCS1v15(), hashes.SHA256()),
    headers={"kid": "my-key-id"},
    claims={"iss": "my-app"},
    lifetime=300,
)
```

{py:func}`~action0.client.auth.jwt_encode` is the function underneath,
for a JWT that is needed elsewhere — as the assertion in the token
request of a `TokenAuth`, for instance:

```python
from action0.client import jwt_encode

jwt_encode({"sub": "1234567890", "name": "John Doe", "iat": 1516239022}, "your-256-bit-secret")
# 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkpvaG4gRG9lIiwiaWF0IjoxNTE2MjM5MDIyfQ.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c'
```

## Requests that must not be authenticated

A public endpoint of an otherwise authenticated API, or a download link
that carries its own authorization (a pre-signed URL refuses a request
with an `Authorization` header on top), opts out per request:

```python
from typing import Any

from action0.client import JsonOperation
from action0.client import RequestOptions


class GetStatus(JsonOperation[Any]):
    path = "/status"
    request_options = RequestOptions(auth=False)
```

No token is obtained for such a request and nothing is signed. For a
single request, `RequestOptions(auth=False).apply(request)` does the
same.

## Combining

Auth backends stack. A token *and* a signature are two wrappers:

```python
backend = AuthSyncBackend(AuthSyncBackend(HttpxBackend(), signer), auth)
```

The outer one runs first, so here the token is on the request when the
signer signs it.

## Testing

The token request is an ordinary request, so the
[mock router](testing.md) answers it like any other:

```python
from typing import Any

from action0.client import APIClient
from action0.client import AuthSyncBackend
from action0.client import JsonOperation
from action0.client import OAuth2ClientCredentials
from action0.client.backends.httpx import HttpxBackend
from action0.client.testing import MockRouter


class ListItems(JsonOperation[Any]):
    path = "/items"


auth = OAuth2ClientCredentials("https://auth.example.com/oauth2/token", "my-id", "my-secret")
client = APIClient(AuthSyncBackend(HttpxBackend(), auth), "https://api.example.com/v1")

with MockRouter() as mock:
    mock.post("https://auth.example.com/oauth2/token").respond(
        json={"access_token": "test-token", "expires_in": 3600}
    )
    items = mock.get("https://api.example.com/v1/items").respond(json=[])

    client.send(ListItems())  # []

    items.calls.last.request.headers["Authorization"]  # 'Bearer test-token'
```

## Other event loops

The asyncio wrapper holds the senders that wait for a token at an
{py:class}`asyncio.Lock` (one per event loop; the token itself is shared
by all loops). Under trio, pass the lock to use:

```python
import trio

backend = AuthAsyncBackend(AsyncHttpxBackend(), auth, lock_factory=trio.Lock)
```
