"""
Authentication: signing requests, and obtaining the token to sign them
with.

Credentials that never change are default headers of the
:py:class:`~action0.client.api.APIClient`. Everything else has to happen
*per attempt* — a signature covers the request as it is sent and is
often only valid for a short time, a token may have expired since the
last attempt — and may need a request of its own: the token comes from
a token endpoint. Both rule out
:py:meth:`APIClient.prepare <action0.client.api.APIClient.prepare>`,
which runs once per send and before any retry, and the second rules out
a :py:class:`~action0.client.hooks.Hook`, which cannot send anything.

So authentication is a backend wrapper, like retrying and caching, and
it is split in two:

- **what** authenticates a request is described once, without any I/O
  and without regard to the execution model: a :py:class:`Signer`
  (authentication computed from the request alone — a signature, a
  timestamped JWT) or a :py:class:`TokenAuth` (a token that another
  request obtains: which request, how to read its answer, where the
  token goes, which responses mean it is refused);
- **how** that is carried out — sending the token request, making every
  concurrent sender wait for the one that is in flight, renewing in
  time — is the business of the wrapper for the backend's execution
  model: :py:class:`AuthSyncBackend`, :py:class:`AuthAsyncBackend`,
  :py:class:`AuthDeferredBackend`.

The same auth object therefore serves a sync and an async client alike.

Example — the OAuth 2.0 client credentials grant, with the test double
standing in for the token endpoint and the API::

    >>> from action0.client import Client
    >>> from action0.client.testing import StubBackend
    >>> from action0.req import Request, Response
    >>>
    >>> def server(request: Request) -> Response:
    ...     if request.url.path == "/oauth2/token":
    ...         return Response(200, body='{"access_token": "t0k3n", "expires_in": 3600}')
    ...     return Response(200, body=request.headers["Authorization"])
    >>>
    >>> auth = OAuth2ClientCredentials(
    ...     "https://auth.example.com/oauth2/token", "my-id", "my-secret"
    ... )
    >>> stub = StubBackend(server)
    >>> client = Client(AuthSyncBackend(stub, auth))
    >>> client.send(Request("https://api.example.com/items")).body_str()
    'Bearer t0k3n'
    >>> client.send(Request("https://api.example.com/items")).body_str()
    'Bearer t0k3n'
    >>> len(stub.requests)  # one token request, two API requests
    3

Where the wrapper goes: inside the retrying wrapper, so that every
attempt is signed anew, and as close to the backend as possible, so that
nothing changes the request after it was signed — cache → retry →
throttle → auth → backend. (Hooks of the backend run after the wrapper:
a hook that changes a signed part of the request breaks the signature.)
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import threading
import time
from abc import ABC
from abc import abstractmethod
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from dataclasses import field
from typing import TYPE_CHECKING
from typing import Any
from typing import Awaitable
from typing import Callable
from typing import Iterable
from typing import Mapping
from typing import TypeAlias
from typing import cast

from action0.req import Header
from action0.req import Method
from action0.req import Request
from action0.req import Response
from action0.url import Params

from .backend import Backend
from .backends._loops import PerLoop
from .errors import APIError
from .options import RequestOptions
from .retry import _can_be_sent_again
from .retry import _discard_deferred
from .wrapper import AsyncBackendWrapper
from .wrapper import DeferredBackendWrapper
from .wrapper import SyncBackendWrapper

if TYPE_CHECKING:
    # twisted is an optional dependency: only the type checker sees these
    from twisted.internet.defer import Deferred
    from twisted.python.failure import Failure


class TokenError(APIError):
    """
    The token request was answered, but not with a usable token: an
    error status, or a body without one. Raised by
    :py:meth:`TokenAuth.load_token` — to the sender of the API request
    that needed the token, and to every sender waiting with it. The
    token request and its response are attached.

    (A token request that got no answer at all fails like any other
    request, with a :py:class:`~action0.client.errors.TransportError`.)
    """


@dataclass(frozen=True)
class Token:
    """
    A credential obtained by a request, with what is known about how
    long it lasts.
    """

    value: str = field(repr=False)
    """The token itself. Never part of the ``repr()``."""

    expires_in: "float | None" = None
    """The seconds the token is valid for, counted from when its request
    was *sent* (the cautious end of "issued at some point during that
    request"); ``None`` if the issuer did not say — such a token is used
    until a response rejects it."""

    extra: Mapping[str, Any] = field(default_factory=dict, repr=False)
    """Whatever else came with the token (a token type, the granted
    scope, ...), for a :py:meth:`TokenAuth.sign` that needs it. Not part
    of the ``repr()`` either: it may hold further secrets."""


class Signer(ABC):
    """
    Authentication that is computed from the request alone: a signature
    over its parts, a token made on the spot.

    :py:meth:`sign` is called for **every attempt** — a retry sends the
    same :py:class:`~action0.req.request.Request` object again, and what
    a signature says about time must be true when the request leaves.
    It therefore has to *replace* what it wrote the last time
    (``request.headers[name] = value`` does; ``headers.add()`` would
    pile up lines).

    Sign what the request renders — ``request.method``,
    ``request.url.as_str()``, ``request.url.query.as_str()``,
    ``request.body_bytes()`` — and the signature covers exactly the
    spelling that goes on the wire.

    Example::

        >>> import hashlib
        >>> import hmac
        >>> from action0.req import Request
        >>>
        >>> class Fingerprint(Signer):
        ...     '''Signs the method and the URL with a shared secret.'''
        ...
        ...     def sign(self, request: Request) -> None:
        ...         text = f"{request.method} {request.url.as_str()}".encode()
        ...         digest = hmac.new(b"secret", text, hashlib.sha256).hexdigest()
        ...         request.headers["X-Signature"] = digest[:16]
        >>>
        >>> request = Request("https://api.example.com/items?page=2")
        >>> Fingerprint().sign(request)
        >>> request.headers["X-Signature"]
        'b4fe91bd466169d6'
    """

    @abstractmethod
    def sign(self, request: Request) -> None:
        """
        Authenticate the request, in place. Called for every attempt,
        right before the request is handed to the backend.

        :param request: the request about to be sent
        """


class TokenAuth(ABC):
    """
    Authentication with a token that another request obtains — described
    without I/O: which request (:py:meth:`token_request`), how to read
    its answer (:py:meth:`load_token`), where the token goes
    (:py:meth:`sign`), and the rules around it. The auth wrappers do the
    sending, the sharing between concurrent senders and the renewing.

    Every rule has a default, is a setting, and is a method to override:

    ====================================  =====================  ========================
    Decision                              Setting                Method
    ====================================  =====================  ========================
    when a token is replaced              ``renew_before``       :py:meth:`needs_renewal`
    which responses mean it is refused    ``rejected_statuses``  :py:meth:`rejects`
    whether such a request is sent again  ``resend_rejected``    :py:meth:`should_resend`
    ====================================  =====================  ========================

    :py:class:`OAuth2ClientCredentials` is the shipped implementation;
    subclass it, or this class, for anything else.
    """

    renew_before: float = 300.0
    """How many seconds before its expiry a token is replaced. A request
    can spend a while in a queue, in a retry backoff and on the wire
    before the server looks at its token."""

    rejected_statuses: frozenset[int] = frozenset({401})
    """The response statuses that mean "this token is not accepted"."""

    resend_rejected: bool = True
    """Whether a request whose token was rejected is sent again, once,
    with a new token."""

    @abstractmethod
    def token_request(self) -> Request:
        """
        The request that obtains a token. It is sent through the backend
        the auth wrapper wraps — the same connection pool, hooks and
        mocking as every other request, but never through a cache or a
        retry further out.

        :return: a new request (it is sent as it is, and not signed)
        """

    def load_token(self, response: Response) -> Token:
        """
        Read the token out of the answer to the token request. The
        default reads the JSON object of an OAuth 2.0 token response
        (:rfc:`6749#section-5.1`): ``access_token``, an optional
        ``expires_in``, everything else goes into
        :py:attr:`Token.extra`.

        :param response: the answer to :py:meth:`token_request`
        :return: the token
        :raises TokenError: if the status is not a success or the body
                            does not hold a token
        """
        if not 200 <= response.status < 300:
            raise TokenError(
                f"the token request was answered with status {response.status}",
                request=response.request,
                response=response,
            )
        try:
            data = json.loads(response.body_bytes() or b"")
            value = data["access_token"]
            lifetime = data.get("expires_in")
            expires_in = None if lifetime is None else float(lifetime)
        except (ValueError, TypeError, KeyError, AttributeError) as error:
            raise TokenError(
                "the token response is not a JSON object with an access_token"
                " (and, if any, a numeric expires_in)",
                request=response.request,
                response=response,
            ) from error
        if not isinstance(value, str) or not value:
            raise TokenError(
                "the access_token of the token response is not a non-empty string",
                request=response.request,
                response=response,
            )
        extra = {
            name: item for name, item in data.items() if name not in ("access_token", "expires_in")
        }
        return Token(value, expires_in, extra)

    @abstractmethod
    def sign(self, request: Request, token: Token) -> None:
        """
        Put the token on the request, in place. Called for every attempt
        (see :py:class:`Signer` for what that asks of an implementation).

        :param request: the request about to be sent
        :param token: the token to authenticate it with
        """

    def needs_renewal(self, token: Token, age: float) -> bool:
        """
        Whether a token is to be replaced before it is used again. By
        default: once it is within :py:attr:`renew_before` seconds of
        its expiry — but never before half its lifetime has passed, so
        that a short-lived token is not replaced for every single
        request. A token without a lifetime is kept until it is
        rejected.

        :param token: the token in hand
        :param age: the seconds since its request was sent
        :return: whether to obtain a new one first
        """
        if token.expires_in is None:
            return False
        margin = min(self.renew_before, token.expires_in / 2)
        return age >= token.expires_in - margin

    def rejects(self, response: Response) -> bool:
        """
        Whether a response says that the token it was requested with is
        not accepted (any more). By default: its status is one of
        :py:attr:`rejected_statuses`. The token is dropped then, so the
        next request obtains a new one.

        Override to look closer — at a ``WWW-Authenticate`` header or an
        error code in the body, say, for an API that answers 403 both
        for an expired token and for a forbidden resource.

        :param response: the response to an authenticated request
        :return: whether the token was refused
        """
        return response.status in self.rejected_statuses

    def should_resend(self, request: Request, response: Response) -> bool:
        """
        Whether a request whose token was rejected is sent again with a
        new token. Asked at most once per send (a second rejection is
        final), and not at all for a request whose body can be read
        only once. By default: :py:attr:`resend_rejected`.

        Returning ``False`` hands the rejecting response on as it is —
        to a retrying backend further out, whose policy may list the
        status, or to the caller.

        :param request: the request that was sent
        :param response: the response that rejected its token
        :return: whether to obtain a new token and send again
        """
        return self.resend_rejected


Auth: TypeAlias = "Signer | TokenAuth"
"""What an auth wrapper takes: a :py:class:`Signer` or a
:py:class:`TokenAuth`."""


class OAuth2ClientCredentials(TokenAuth):
    """
    The OAuth 2.0 client credentials grant (:rfc:`6749#section-4.4`):
    the application itself is the resource owner and gets a bearer token
    for its client ID and secret.

    Example — the token request it sends::

        >>> auth = OAuth2ClientCredentials(
        ...     "https://auth.example.com/oauth2/token",
        ...     "my-id",
        ...     "my-secret",
        ...     scopes=["read", "write"],
        ... )
        >>> request = auth.token_request()
        >>> request.method, request.url.as_str()
        ('POST', 'https://auth.example.com/oauth2/token')
        >>> request.body
        'grant_type=client_credentials&scope=read+write'
        >>> request.headers["Authorization"]
        'Basic bXktaWQ6bXktc2VjcmV0'
        >>> auth  # the secret stays out of the repr
        OAuth2ClientCredentials('https://auth.example.com/oauth2/token', client_id='my-id')

    For an API that deviates, subclass and override the one method that
    differs — :py:meth:`sign` for another header format,
    :py:meth:`token_request` for another way of presenting the
    credentials, :py:meth:`~TokenAuth.load_token` for another response.
    """

    def __init__(
        self,
        token_url: str,
        client_id: str,
        client_secret: str,
        *,
        scopes: Iterable[str] = (),
        credentials_in_body: bool = False,
        extra_params: "Mapping[str, str] | None" = None,
        header: str = Header.AUTHORIZATION,
        scheme: str = "Bearer",
        renew_before: float = 300.0,
        rejected_statuses: Iterable[int] = (401,),
        resend_rejected: bool = True,
    ) -> None:
        """
        :param token_url: the token endpoint
        :param client_id: the client ID
        :param client_secret: the client secret
        :param scopes: the scopes to ask for (sent space-separated; none
                       sends no ``scope`` parameter)
        :param credentials_in_body: send ``client_id`` and
                                    ``client_secret`` as form fields
                                    instead of an HTTP Basic
                                    ``Authorization`` header (which is
                                    what the RFC prefers and most
                                    servers expect)
        :param extra_params: further form fields for the token request,
                             e.g. ``{"audience": "..."}``
        :param header: the header of the API requests the token goes into
        :param scheme: what precedes the token in that header; empty for
                       the bare token
        :param renew_before: see :py:attr:`TokenAuth.renew_before`
        :param rejected_statuses: see :py:attr:`TokenAuth.rejected_statuses`
        :param resend_rejected: see :py:attr:`TokenAuth.resend_rejected`
        """
        self.token_url = token_url
        self.client_id = client_id
        self._client_secret = client_secret
        self.scopes = tuple(scopes)
        self.credentials_in_body = credentials_in_body
        self.extra_params = dict(extra_params or {})
        self.header = header
        self.scheme = scheme
        self.renew_before = renew_before
        self.rejected_statuses = frozenset(rejected_statuses)
        self.resend_rejected = resend_rejected

    def token_request(self) -> Request:
        """
        :return: the ``POST`` to the token endpoint, a form with
                 ``grant_type=client_credentials``
        """
        form = Params({"grant_type": "client_credentials"})
        if self.scopes:
            form.add("scope", " ".join(self.scopes))
        for name, value in self.extra_params.items():
            form.add(name, value)
        request = Request(
            self.token_url,
            Method.POST,
            headers=[
                (Header.CONTENT_TYPE, "application/x-www-form-urlencoded"),
                (Header.ACCEPT, "application/json"),
            ],
        )
        if self.credentials_in_body:
            form.add("client_id", self.client_id)
            form.add("client_secret", self._client_secret)
        else:
            # ID and secret as they are: what servers expect in practice,
            # although the RFC has them form-encoded first — the two only
            # differ for credentials with characters outside the
            # unreserved ones
            pair = f"{self.client_id}:{self._client_secret}".encode()
            request.headers[Header.AUTHORIZATION] = "Basic " + base64.b64encode(pair).decode(
                "ascii"
            )
        request.body = form.as_str()
        return request

    def sign(self, request: Request, token: Token) -> None:
        """
        Set the token as the value of :py:attr:`header`, behind the
        scheme.

        :param request: the request about to be sent
        :param token: the token to authenticate it with
        """
        request.headers[self.header] = (
            f"{self.scheme} {token.value}" if self.scheme else token.value
        )

    def __repr__(self) -> str:
        """
        :return: the class with the token endpoint and the client ID —
                 never the secret
        """
        return f"{type(self).__name__}({self.token_url!r}, client_id={self.client_id!r})"


_HMAC_DIGESTS = {"HS256": hashlib.sha256, "HS384": hashlib.sha384, "HS512": hashlib.sha512}
"""The JWT algorithms the standard library can sign."""


def _base64url(data: bytes) -> str:
    """
    :param data: the bytes to encode
    :return: their URL-safe Base64 text without padding, as a JWT has it
    """
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def jwt_encode(
    claims: Mapping[str, Any],
    key: "str | bytes | None" = None,
    *,
    algorithm: str = "HS256",
    headers: "Mapping[str, Any] | None" = None,
    sign: "Callable[[bytes], bytes] | None" = None,
) -> str:
    """
    A signed JSON Web Token (:rfc:`7519`) in its compact form.

    The HMAC algorithms (``HS256``, ``HS384``, ``HS512``) are built in.
    For any other — ``RS256``, ``ES256``, ``EdDSA`` — pass ``sign``, a
    function that signs the bytes it is given with your key and the
    library of your choice; this package depends on none.

    Example::

        >>> jwt_encode({"sub": "1234567890", "name": "John Doe", "iat": 1516239022},
        ...            "your-256-bit-secret")  # doctest: +NORMALIZE_WHITESPACE
        'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkpvaG4gRG9lIiwiaWF0IjoxNTE2MjM5MDIyfQ.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c'

    :param claims: the payload; written in the given order
    :param key: the shared secret of an HMAC algorithm (a ``str`` is
                encoded as UTF-8); unused with ``sign``
    :param algorithm: the ``alg`` header
    :param headers: further header fields (``kid``, ...); may also
                    replace ``typ``
    :param sign: computes the signature over the signing input, in
                 place of the built-in HMAC
    :return: ``header.payload.signature``
    :raises ValueError: if neither ``sign`` nor a built-in algorithm
                        with a key is given
    """
    header = {"alg": algorithm, "typ": "JWT", **(headers or {})}
    signing_input = (
        _base64url(json.dumps(header, separators=(",", ":")).encode())
        + "."
        + _base64url(json.dumps(claims, separators=(",", ":")).encode())
    ).encode("ascii")
    if sign is not None:
        signature = sign(signing_input)
    elif algorithm not in _HMAC_DIGESTS:
        raise ValueError(
            f"no built-in signature for the algorithm {algorithm!r} (built in:"
            f" {', '.join(_HMAC_DIGESTS)}); pass sign=, a function that signs the bytes"
            " it is given"
        )
    elif key is None:
        raise ValueError(f"the algorithm {algorithm!r} needs a key")
    else:
        secret = key.encode() if isinstance(key, str) else key
        signature = hmac.new(secret, signing_input, _HMAC_DIGESTS[algorithm]).digest()
    return f"{signing_input.decode('ascii')}.{_base64url(signature)}"


class JWTSigner(Signer):
    """
    Authenticates every attempt with a freshly signed JSON Web Token —
    for APIs that take a JWT the client makes itself, as opposed to a
    token an endpoint issues (that is a :py:class:`TokenAuth`, whose
    :py:meth:`~TokenAuth.token_request` may well present a
    :py:func:`jwt_encode`\\ d assertion).

    Example — fixed claims plus a short lifetime, so that ``iat`` and
    ``exp`` are current for every attempt::

        >>> from action0.req import Request
        >>>
        >>> signer = JWTSigner("secret", claims={"iss": "my-app"}, lifetime=60,
        ...                    clock=lambda: 1_700_000_000)
        >>> signer.claims_for(Request("https://api.example.com/"))
        {'iss': 'my-app', 'iat': 1700000000, 'exp': 1700000060}
        >>> request = Request("https://api.example.com/")
        >>> signer.sign(request)
        >>> request.headers["Authorization"].startswith("Bearer eyJhbGciOiJIUzI1NiIs")
        True

    For claims that depend on the request — a hash of its body, a
    fingerprint of method, host and query — override
    :py:meth:`claims_for`.
    """

    def __init__(
        self,
        key: "str | bytes | None" = None,
        *,
        claims: "Mapping[str, Any] | None" = None,
        lifetime: "float | None" = None,
        algorithm: str = "HS256",
        headers: "Mapping[str, Any] | None" = None,
        sign: "Callable[[bytes], bytes] | None" = None,
        header: str = Header.AUTHORIZATION,
        scheme: str = "Bearer",
        clock: Callable[[], float] = time.time,
    ) -> None:
        """
        :param key: the shared secret of an HMAC algorithm; unused with
                    ``sign``
        :param claims: the claims every token carries
        :param lifetime: if given, every token gets an ``iat`` of now
                         and an ``exp`` this many seconds later (unless
                         ``claims`` sets them)
        :param algorithm: the JWT algorithm, see :py:func:`jwt_encode`
        :param headers: further JWT header fields (``kid``, ...)
        :param sign: the signature function for an algorithm that is
                     not built in, see :py:func:`jwt_encode`
        :param header: the request header the token goes into
        :param scheme: what precedes the token in that header; empty for
                       the bare token
        :param clock: the wall clock for ``iat``/``exp`` (injectable for
                      tests)
        """
        self._key = key
        self.claims = dict(claims or {})
        self.lifetime = lifetime
        self.algorithm = algorithm
        self.jwt_headers = dict(headers or {})
        self._sign = sign
        self.header = header
        self.scheme = scheme
        self._clock = clock

    def claims_for(self, request: Request) -> "dict[str, Any]":
        """
        The claims of the token for one attempt. The default: the fixed
        claims, plus ``iat`` and ``exp`` if a lifetime is set.

        :param request: the request about to be sent
        :return: the claims, in the order they are written
        """
        claims = dict(self.claims)
        if self.lifetime is not None:
            now = int(self._clock())
            claims.setdefault("iat", now)
            claims.setdefault("exp", now + int(self.lifetime))
        return claims

    def sign(self, request: Request) -> None:
        """
        Set a newly signed token as the value of the header, behind the
        scheme.

        :param request: the request about to be sent
        """
        token = jwt_encode(
            self.claims_for(request),
            self._key,
            algorithm=self.algorithm,
            headers=self.jwt_headers,
            sign=self._sign,
        )
        request.headers[self.header] = f"{self.scheme} {token}" if self.scheme else token


class _Held:
    """A token together with the moment its request was sent."""

    __slots__ = ("token", "since")

    def __init__(self, token: Token, since: float) -> None:
        """
        :param token: the token
        :param since: the clock reading when its request was sent
        """
        self.token = token
        self.since = since


class _Tokens:
    """
    The token of one auth wrapper and the rules for it — the part that
    is the same in every execution model. The token is shared by every
    sender of the wrapper, whatever thread or event loop it is on:
    reading and replacing it is one attribute access each.
    """

    def __init__(self, auth: TokenAuth, clock: Callable[[], float]) -> None:
        """
        :param auth: what describes the token
        :param clock: a monotonic clock
        """
        self.auth = auth
        self.clock = clock
        self.held: "_Held | None" = None
        # how many token requests have ended, and how the last one failed
        # (None: it did not) — see share_failure()
        self.rounds = 0
        self.error: "Exception | None" = None

    def usable(self) -> "_Held | None":
        """
        :return: the token in hand, unless there is none or it is due
                 for renewal
        """
        held = self.held
        if held is None or self.auth.needs_renewal(held.token, self.clock() - held.since):
            return None
        return held

    def keep(self, response: Response, started: float) -> _Held:
        """
        Take the token out of the answer to a token request and make it
        the one in hand.

        :param response: the answer to the token request
        :param started: the clock reading when that request was sent
        :return: the new token
        :raises TokenError: if the answer holds none
        """
        try:
            held = _Held(self.auth.load_token(response), started)
        except Exception as error:
            self.failed(error)
            raise
        self.held = held
        self.rounds += 1
        self.error = None
        return held

    def failed(self, error: Exception) -> None:
        """
        Note that a token request ended without a token.

        :param error: what it failed with
        """
        self.rounds += 1
        self.error = error

    def share_failure(self, rounds: int) -> None:
        """
        For a sender that has been waiting for the token request of
        another sender: if that request failed, its failure is this
        sender's too, and is raised here. Without this, every sender
        queued up behind a token endpoint that is down would try it
        again, one after the other — a hundred waiting requests would
        each wait for their own timeout, the last one a hundred
        timeouts long.

        (Raised from here, not handed back to be raised by the caller:
        an error kept in a local variable of the frame that raises it
        is a reference cycle, see ``_parse.py`` for what those cost.)

        :param rounds: :py:attr:`rounds` as it was when the sender began
                       to wait
        :raises Exception: the error of the token request that ended
                           meanwhile, if it failed
        """
        if self.rounds != rounds and self.error is not None:
            raise self.error

    def drop(self, held: _Held) -> None:
        """
        Forget a token that was rejected — if it is still the one in
        hand. Another sender may have replaced it since the rejected
        request went out, and dropping the new token for the fault of
        the old one would cost a token request for nothing.

        :param held: the token the rejected request was sent with
        """
        if self.held is held:
            self.held = None

    def final(self, request: Request, response: Response, held: _Held, resent: bool) -> bool:
        """
        Look at the response to an authenticated request: is it the one
        to hand on? A response that rejects the token costs the token;
        whether the request is then sent again is the auth's call, once.

        :param request: the request that was sent
        :param response: its response
        :param held: the token it was sent with
        :param resent: whether this was already the second send
        :return: ``True`` to hand the response on, ``False`` to obtain a
                 new token and send the request again
        """
        auth = self.auth
        if not auth.rejects(response):
            return True
        self.drop(held)
        if resent or not auth.should_resend(request, response):
            return True
        # a body that was read by the first send is not there for a second
        return not _can_be_sent_again(request.body)


def _wanted(request: Request) -> bool:
    """
    :param request: a request arriving at an auth wrapper
    :return: whether it is to be authenticated — unless it says
             ``RequestOptions(auth=False)``
    """
    return RequestOptions.of(request).auth is not False


class AuthSyncBackend(SyncBackendWrapper):
    """
    The auth wrapper around a synchronous backend — itself a
    ``Backend[Response]``, so it plugs into the clients like the backend
    it wraps. Safe to share between threads: a token is obtained by one
    thread while the others that need it wait.

    See the module documentation for an example and for where the
    wrapper goes in a stack of wrappers.
    """

    def __init__(
        self,
        inner: Backend[Response],
        auth: Auth,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """
        :param inner: the backend that actually sends — the API requests
                      and the token requests
        :param auth: a :py:class:`Signer` or a :py:class:`TokenAuth`
        :param clock: the monotonic clock token lifetimes are measured
                      with (injectable for tests)
        """
        super().__init__(inner)
        self._auth = auth
        self._tokens = _Tokens(auth, clock) if isinstance(auth, TokenAuth) else None
        self._lock = threading.Lock()

    @property
    def auth(self) -> Auth:
        """What authenticates the requests."""
        return self._auth

    def _token(self, tokens: _Tokens) -> _Held:
        """
        The token to send with, obtained first if there is none or it is
        due for renewal.

        :param tokens: the wrapper's token state
        :return: a usable token
        """
        held = tokens.usable()
        if held is None:
            # One token request at a time: the threads that need a token
            # wait here for the one that is fetching it, and then find it
            # in place instead of each asking the token endpoint — which
            # is slow, and usually strictly rate limited.
            rounds = tokens.rounds
            with self._lock:
                held = tokens.usable()
                if held is None:
                    tokens.share_failure(rounds)
                    started = tokens.clock()
                    try:
                        response = self._inner.send(tokens.auth.token_request())
                    except Exception as error:
                        tokens.failed(error)
                        raise
                    held = tokens.keep(response, started)
        return held

    def send(self, request: Request) -> Response:
        """
        Authenticate the request and send it. With a
        :py:class:`TokenAuth`: obtain the token first if needed, and if
        the response rejects the token, drop it and — once, if the auth
        says so — send again with a new one.

        :param request: the request to send; signed in place
        :return: the response
        :raises TokenError: if a token was needed and the token endpoint
                            did not provide one
        """
        tokens = self._tokens
        if not _wanted(request):
            return self._inner.send(request)
        if tokens is None:
            cast("Signer", self._auth).sign(request)
            return self._inner.send(request)
        resent = False
        while True:
            held = self._token(tokens)
            tokens.auth.sign(request, held.token)
            response = self._inner.send(request)
            if tokens.final(request, response, held, resent):
                return response
            # thrown away: release its connection before sending again
            response.close()
            resent = True


async def _nothing_to_close(lock: object) -> None:
    """A lock holds nothing that would have to be closed with its loop."""


class AuthAsyncBackend(AsyncBackendWrapper):
    """
    The auth wrapper around an async backend — itself a
    ``Backend[Awaitable[Response]]``, so it plugs into the clients like
    the backend it wraps. However many senders need a token at once, one
    token request is in flight; the others wait for it.

    The waiting uses an :py:class:`asyncio.Lock` (one per event loop —
    the token itself is shared by all of them). Under trio, pass
    ``lock_factory=trio.Lock``.
    """

    def __init__(
        self,
        inner: Backend[Awaitable[Response]],
        auth: Auth,
        *,
        lock_factory: "Callable[[], AbstractAsyncContextManager[Any]] | None" = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """
        :param inner: the backend that actually sends — the API requests
                      and the token requests
        :param auth: a :py:class:`Signer` or a :py:class:`TokenAuth`
        :param lock_factory: creates the lock the senders needing a
                             token queue up at; ``None`` uses
                             :py:class:`asyncio.Lock` (pass
                             ``trio.Lock`` on trio)
        :param clock: the monotonic clock token lifetimes are measured
                      with (injectable for tests)
        """
        super().__init__(inner)
        self._auth = auth
        self._tokens = _Tokens(auth, clock) if isinstance(auth, TokenAuth) else None
        if lock_factory is None:
            import asyncio

            lock_factory = asyncio.Lock
        # an asyncio lock belongs to the event loop it is first used in,
        # and a backend may be shared between loops: one lock per loop
        self._locks: PerLoop[AbstractAsyncContextManager[Any]] = PerLoop(
            lock_factory, _nothing_to_close
        )

    @property
    def auth(self) -> Auth:
        """What authenticates the requests."""
        return self._auth

    async def _token(self, tokens: _Tokens) -> _Held:
        """
        The token to send with, obtained first if there is none or it is
        due for renewal.

        :param tokens: the wrapper's token state
        :return: a usable token
        """
        held = tokens.usable()
        if held is None:
            # One token request at a time: the senders that need a token
            # wait here for the one that is fetching it, and then find it
            # in place instead of each asking the token endpoint — which
            # is slow, and usually strictly rate limited. If the fetching
            # sender is cancelled, the lock passes on and the next one
            # fetches.
            rounds = tokens.rounds
            async with await self._locks.get():
                held = tokens.usable()
                if held is None:
                    tokens.share_failure(rounds)
                    started = tokens.clock()
                    try:
                        response = await self._inner.send(tokens.auth.token_request())
                    except Exception as error:
                        # not a cancellation (a BaseException): that ends
                        # this sender only, the next in line fetches
                        tokens.failed(error)
                        raise
                    held = tokens.keep(response, started)
        return held

    async def send(self, request: Request) -> Response:
        """
        Authenticate the request and send it. With a
        :py:class:`TokenAuth`: obtain the token first if needed, and if
        the response rejects the token, drop it and — once, if the auth
        says so — send again with a new one.

        :param request: the request to send; signed in place
        :return: (an awaitable of) the response
        :raises TokenError: if a token was needed and the token endpoint
                            did not provide one
        """
        tokens = self._tokens
        if not _wanted(request):
            return await self._inner.send(request)
        if tokens is None:
            cast("Signer", self._auth).sign(request)
            return await self._inner.send(request)
        resent = False
        while True:
            held = await self._token(tokens)
            tokens.auth.sign(request, held.token)
            response = await self._inner.send(request)
            if tokens.final(request, response, held, resent):
                return response
            # thrown away: release its connection before sending again
            await response.aclose()
            resent = True


class AuthDeferredBackend(DeferredBackendWrapper):
    """
    The auth wrapper around a Twisted backend — itself a
    ``Backend[Deferred[Response]]``, so it plugs into the clients like
    the backend it wraps. However many senders need a token at once, one
    token request is in flight; the others are called back with its
    token.
    """

    def __init__(
        self,
        inner: "Backend[Deferred[Response]]",
        auth: Auth,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """
        :param inner: the backend that actually sends — the API requests
                      and the token requests
        :param auth: a :py:class:`Signer` or a :py:class:`TokenAuth`
        :param clock: the monotonic clock token lifetimes are measured
                      with (injectable for tests)
        """
        super().__init__(inner)
        self._auth = auth
        self._tokens = _Tokens(auth, clock) if isinstance(auth, TokenAuth) else None
        # the senders waiting for the token request that is in flight;
        # None while there is none
        self._waiting: "list[Deferred[_Held]] | None" = None

    @property
    def auth(self) -> Auth:
        """What authenticates the requests."""
        return self._auth

    def _token(self, tokens: _Tokens) -> "Deferred[_Held]":
        """
        The token to send with, obtained first if there is none or it is
        due for renewal.

        :param tokens: the wrapper's token state
        :return: a Deferred firing with a usable token
        """
        from twisted.internet.defer import Deferred
        from twisted.internet.defer import succeed

        held = tokens.usable()
        if held is not None:
            return succeed(held)
        mine: "Deferred[_Held]" = Deferred()
        if self._waiting is not None:
            # One token request at a time: a token request is in flight,
            # and this sender is called back with its token instead of
            # asking the token endpoint as well — which is slow, and
            # usually strictly rate limited.
            self._waiting.append(mine)
            return mine
        waiting = self._waiting = [mine]
        started = tokens.clock()

        def arrived(response: Response) -> None:
            new = tokens.keep(response, started)
            self._waiting = None
            for waiter in waiting:
                waiter.callback(new)

        def failed(failure: "Failure") -> None:
            # also a response without a token, which keep() refused:
            # nobody waiting gets one
            self._waiting = None
            for waiter in waiting:
                waiter.errback(failure)

        try:
            self._inner.send(tokens.auth.token_request()).addCallback(arrived).addErrback(failed)
        except BaseException:
            # the wrapped send raised instead of returning a Deferred
            self._waiting = None
            raise
        return mine

    def send(self, request: Request) -> "Deferred[Response]":
        """
        Authenticate the request and send it. With a
        :py:class:`TokenAuth`: obtain the token first if needed, and if
        the response rejects the token, drop it and — once, if the auth
        says so — send again with a new one.

        :param request: the request to send; signed in place
        :return: a Deferred firing with the response, or failing — with
                 a :py:class:`TokenError` if a token was needed and the
                 token endpoint did not provide one
        """
        from twisted.internet.defer import maybeDeferred

        tokens = self._tokens
        if not _wanted(request):
            return self._inner.send(request)
        if tokens is None:
            signer = cast("Signer", self._auth)

            def signed() -> "Deferred[Response]":
                signer.sign(request)
                return self._inner.send(request)

            # an error while signing arrives through the Deferred, like
            # every other failure of a send
            return maybeDeferred(signed)
        return self._attempt(request, tokens, resent=False)

    def _attempt(self, request: Request, tokens: _Tokens, resent: bool) -> "Deferred[Response]":
        """
        One send of the request with a usable token, and — through its
        callback — the second one after a rejected token.

        (A method, not a function nested in :py:meth:`send` that calls
        itself: such a function refers to itself through its closure, a
        reference cycle left behind by every send for the cycle
        collector to find — see ``_parse.py`` for what that costs.)

        :param request: the request to send
        :param tokens: the wrapper's token state
        :param resent: whether this is the second send
        :return: a Deferred firing with the response to hand on
        """
        from twisted.internet.defer import maybeDeferred

        def with_token(held: _Held) -> "Deferred[Response]":
            tokens.auth.sign(request, held.token)

            def answered(response: Response) -> "Response | Deferred[Response]":
                if tokens.final(request, response, held, resent):
                    return response
                # thrown away: release its connection before sending again
                _discard_deferred(response)
                return self._attempt(request, tokens, resent=True)

            return cast("Deferred[Response]", self._inner.send(request).addCallback(answered))

        # maybeDeferred: an error raised while starting the token request
        # arrives through the Deferred, like every other failure of a send
        return maybeDeferred(self._token, tokens).addCallback(with_token)
