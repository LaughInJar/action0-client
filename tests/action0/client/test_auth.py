import asyncio
import base64
import contextlib
import hashlib
import hmac
import json
import threading
import unittest
from collections.abc import Iterator
from typing import TYPE_CHECKING
from typing import Any

from twisted.internet.defer import Deferred

from action0.client import APIClient
from action0.client import APIError
from action0.client import AuthAsyncBackend
from action0.client import AuthDeferredBackend
from action0.client import AuthSyncBackend
from action0.client import BaseAsyncBackend
from action0.client import BaseDeferredBackend
from action0.client import BaseSyncBackend
from action0.client import Client
from action0.client import JsonOperation
from action0.client import JWTSigner
from action0.client import OAuth2ClientCredentials
from action0.client import RequestOptions
from action0.client import RetryPolicy
from action0.client import Signer
from action0.client import Token
from action0.client import TokenAuth
from action0.client import TokenError
from action0.client import TransportError
from action0.client import jwt_encode
from action0.client import query
from action0.client.auth import _Held
from action0.client.auth import _Tokens
from action0.client.retry import RetryingAsyncBackend
from action0.client.retry import RetryingDeferredBackend
from action0.client.retry import RetryingSyncBackend
from action0.client.testing import deferred_result
from action0.req import IterableBody
from action0.req import Request
from action0.req import Response

if TYPE_CHECKING:
    from twisted.python.failure import Failure

BASE_URL = "https://api.example.com/v1"
TOKEN_URL = "https://auth.example.com/oauth2/token"


class Ping(JsonOperation[Any]):
    """The example operation used in these tests."""

    path = "/ping"
    q: "str | None" = query(default=None)


class Server:
    """
    A token endpoint and an API in one: issues ``token-1``, ``token-2``,
    ... and answers API requests that carry a token it issued and has
    not revoked. Counts what it is asked.
    """

    def __init__(self, lifetime: "int | None" = 3600) -> None:
        """
        :param lifetime: the ``expires_in`` of the tokens; ``None``
                         leaves it out
        """
        self.lifetime = lifetime
        self.token_requests = 0
        self.api_requests = 0
        self.issued = 0
        self.revoked: set[str] = set()
        self.revoke_all = False
        self.authorizations: list[str] = []
        self.token_error: "Response | Exception | None" = None
        self.api_status = 200

    def __call__(self, request: Request) -> Response:
        """
        :param request: a token request or an API request
        :return: the answer
        """
        if request.url.as_str() == TOKEN_URL:
            self.token_requests += 1
            if isinstance(self.token_error, Exception):
                raise self.token_error
            if self.token_error is not None:
                return self.token_error.copy(request=request)
            self.issued += 1
            expiry = "" if self.lifetime is None else f', "expires_in": {self.lifetime}'
            return Response(
                200,
                body=f'{{"access_token": "token-{self.issued}"{expiry}}}',
                request=request,
            )
        self.api_requests += 1
        authorization = request.headers.get("Authorization", "")
        self.authorizations.append(authorization)
        token = authorization.removeprefix("Bearer ")
        if self.revoke_all or not token.startswith("token-") or token in self.revoked:
            return Response(401, body='{"error": "invalid_token"}', request=request)
        return Response(self.api_status, body='{"pong": true}', request=request)

    def revoke_current(self) -> None:
        """Make the API refuse the token issued last."""
        self.revoked.add(f"token-{self.issued}")


class SyncBackend(BaseSyncBackend):
    """A sync backend answering from a :py:class:`Server`."""

    def __init__(self, server: Any) -> None:
        super().__init__()
        self.server = server

    def _send(self, request: Request) -> Response:
        response: Response = self.server(request)
        return response


class AsyncBackend(BaseAsyncBackend):
    """An async backend answering from a :py:class:`Server`, after a real suspension."""

    def __init__(self, server: Any) -> None:
        super().__init__()
        self.server = server

    async def _send(self, request: Request) -> Response:
        await asyncio.sleep(0)  # lets the other senders run, like real I/O does
        response: Response = self.server(request)
        return response


class DeferredBackend(BaseDeferredBackend):
    """
    A Twisted backend whose requests stay pending until :py:meth:`flush`
    answers them from a :py:class:`Server` — so that several sends can
    be under way at once.
    """

    def __init__(self, server: Any) -> None:
        super().__init__()
        self.server = server
        self.pending: "list[tuple[Deferred[Response], Request]]" = []

    def _send(self, request: Request) -> "Deferred[Response]":
        deferred: "Deferred[Response]" = Deferred()
        self.pending.append((deferred, request))
        return deferred

    def flush(self) -> None:
        """Answer every pending request, also those sent while answering."""
        while self.pending:
            deferred, request = self.pending.pop(0)
            try:
                response = self.server(request)
            except Exception as error:
                deferred.errback(error)
            else:
                deferred.callback(response)


def status_of(error: APIError) -> int:
    """
    :param error: an API error
    :return: the status of the response attached to it
    """
    assert error.response is not None
    return error.response.status


def credentials(**settings: Any) -> OAuth2ClientCredentials:
    """
    :param settings: further constructor arguments
    :return: the auth used throughout these tests
    """
    return OAuth2ClientCredentials(TOKEN_URL, "my-id", "my-secret", **settings)


class CountingSigner(Signer):
    """Numbers its signatures."""

    def __init__(self) -> None:
        self.signed = 0

    def sign(self, request: Request) -> None:
        self.signed += 1
        request.headers["X-Signature"] = f"signature-{self.signed}"


def one_way_body() -> Iterator[bytes]:
    """A generator: a request body that can be read only once."""
    yield b"data"


class TokenTestCase(unittest.TestCase):
    """
    tests for :py:class:`action0.client.auth.Token`
    """

    def test_secrets_stay_out_of_the_repr(self) -> None:
        """
        Test that neither the token nor what came with it is shown.
        """
        token = Token("s3cr3t", 3600, {"refresh_token": "an0ther"})
        self.assertEqual(repr(token), "Token(expires_in=3600)")
        self.assertEqual(token.value, "s3cr3t")
        self.assertEqual(token.extra, {"refresh_token": "an0ther"})

    def test_defaults(self) -> None:
        """
        Test a token nothing else is known about.
        """
        token = Token("t")
        self.assertIsNone(token.expires_in)
        self.assertEqual(token.extra, {})


class OAuth2ClientCredentialsTestCase(unittest.TestCase):
    """
    tests for :py:class:`action0.client.auth.OAuth2ClientCredentials`
    """

    def test_token_request(self) -> None:
        """
        Test the token request: a form POST with the grant type, the
        credentials as HTTP Basic auth.
        """
        request = credentials().token_request()
        self.assertEqual(request.method, "POST")
        self.assertEqual(request.url.as_str(), TOKEN_URL)
        self.assertEqual(request.body, "grant_type=client_credentials")
        self.assertEqual(request.headers["Content-Type"], "application/x-www-form-urlencoded")
        self.assertEqual(request.headers["Accept"], "application/json")
        basic = base64.b64encode(b"my-id:my-secret").decode()
        self.assertEqual(request.headers["Authorization"], f"Basic {basic}")

    def test_every_token_request_is_a_new_one(self) -> None:
        """
        Test that changing one token request does not show in the next.
        """
        auth = credentials()
        first = auth.token_request()
        first.headers["X-Changed"] = "1"
        self.assertIsNot(auth.token_request(), first)
        self.assertNotIn("X-Changed", auth.token_request().headers)

    def test_scopes_and_extra_parameters(self) -> None:
        """
        Test the optional form fields: the scopes, space-separated in
        one field, and whatever else the endpoint wants.
        """
        auth = credentials(
            scopes=["read", "https://api.example.com/scope"],
            extra_params={"audience": "https://api.example.com/"},
        )
        self.assertEqual(
            auth.token_request().body,
            "grant_type=client_credentials"
            "&scope=read+https%3A%2F%2Fapi.example.com%2Fscope"
            "&audience=https%3A%2F%2Fapi.example.com%2F",
        )

    def test_credentials_in_the_body(self) -> None:
        """
        Test the other way of presenting the credentials: as form
        fields, without an Authorization header.
        """
        request = credentials(credentials_in_body=True).token_request()
        self.assertEqual(
            request.body,
            "grant_type=client_credentials&client_id=my-id&client_secret=my-secret",
        )
        self.assertNotIn("Authorization", request.headers)

    def test_sign_sets_the_token(self) -> None:
        """
        Test where the token goes: by default into the Authorization
        header as a bearer token; header and scheme can be chosen.
        """
        request = Request("https://api.example.com/")
        credentials().sign(request, Token("abc"))
        self.assertEqual(request.headers["Authorization"], "Bearer abc")

        request = Request("https://api.example.com/")
        credentials(header="X-Api-Token", scheme="").sign(request, Token("abc"))
        self.assertEqual(request.headers.as_lines(), [("X-Api-Token", "abc")])

    def test_sign_replaces_what_it_wrote_before(self) -> None:
        """
        Test signing the same request again, as for a second attempt:
        one header line, with the newer token.
        """
        auth = credentials()
        request = Request("https://api.example.com/", headers={"Authorization": "Bearer old"})
        auth.sign(request, Token("first"))
        auth.sign(request, Token("second"))
        self.assertEqual(request.headers.get_all("Authorization"), ["Bearer second"])

    def test_settings(self) -> None:
        """
        Test that the rules of the base class are constructor arguments.
        """
        auth = credentials(renew_before=60, rejected_statuses=[401, 403], resend_rejected=False)
        self.assertEqual(auth.renew_before, 60)
        self.assertEqual(auth.rejected_statuses, frozenset({401, 403}))
        self.assertFalse(auth.resend_rejected)

        default = credentials()
        self.assertEqual(default.renew_before, 300)
        self.assertEqual(default.rejected_statuses, frozenset({401}))
        self.assertTrue(default.resend_rejected)

    def test_the_secret_stays_out_of_the_repr(self) -> None:
        """
        Test the repr: the endpoint and the client ID, nothing else.
        """
        self.assertEqual(
            repr(credentials()),
            f"OAuth2ClientCredentials({TOKEN_URL!r}, client_id='my-id')",
        )


class LoadTokenTestCase(unittest.TestCase):
    """
    tests for :py:meth:`action0.client.auth.TokenAuth.load_token`
    """

    def load(self, body: str, status: int = 200) -> Token:
        """
        :param body: the body of the token response
        :param status: its status
        :return: the token read from it
        """
        request = Request(TOKEN_URL, "POST")
        return credentials().load_token(Response(status, body=body, request=request))

    def test_token_response(self) -> None:
        """
        Test an OAuth 2.0 token response: the token, its lifetime, and
        the rest of the object as extra.
        """
        token = self.load(
            '{"access_token": "abc", "expires_in": 7200, "token_type": "Bearer", "scope": "read"}'
        )
        self.assertEqual(token.value, "abc")
        self.assertEqual(token.expires_in, 7200.0)
        self.assertEqual(token.extra, {"token_type": "Bearer", "scope": "read"})

    def test_lifetime_is_optional_and_may_be_text(self) -> None:
        """
        Test a response without ``expires_in`` and one that sends the
        number as a string.
        """
        self.assertIsNone(self.load('{"access_token": "abc"}').expires_in)
        self.assertEqual(self.load('{"access_token": "abc", "expires_in": "90"}').expires_in, 90.0)

    def test_unusable_answers_raise_token_errors(self) -> None:
        """
        Test that an error status and every body without a usable token
        raise a TokenError — an APIError — with the token request and
        its response attached.
        """
        answers = (
            ('{"error": "invalid_client"}', 401),
            ("upstream timed out", 503),
            ("<html>", 200),
            ("", 200),
            ('["access_token"]', 200),
            ('"access_token"', 200),
            ('{"token": "abc"}', 200),
            ('{"access_token": ""}', 200),
            ('{"access_token": 5}', 200),
            ('{"access_token": "abc", "expires_in": "soon"}', 200),
        )
        for body, status in answers:
            with self.subTest(body=body, status=status):
                with self.assertRaises(TokenError) as raised:
                    self.load(body, status)
                self.assertIsInstance(raised.exception, APIError)
                self.assertEqual(status_of(raised.exception), status)
                request = raised.exception.request
                assert request is not None
                self.assertEqual(request.url.as_str(), TOKEN_URL)


class TokenRulesTestCase(unittest.TestCase):
    """
    tests for the rules of :py:class:`action0.client.auth.TokenAuth` and
    the token state the wrappers share
    """

    def test_renewal_margin(self) -> None:
        """
        Test that a token is due once it is within ``renew_before`` of
        its expiry.
        """
        auth = credentials(renew_before=300)
        token = Token("t", 3600)
        self.assertFalse(auth.needs_renewal(token, 0))
        self.assertFalse(auth.needs_renewal(token, 3299.9))
        self.assertTrue(auth.needs_renewal(token, 3300))
        self.assertTrue(auth.needs_renewal(token, 4000))

    def test_short_lived_token_is_used_for_half_its_life(self) -> None:
        """
        Test a token that lives shorter than the margin: it is not
        replaced for every request, but once half its lifetime is over.
        """
        auth = credentials(renew_before=300)
        token = Token("t", 60)
        self.assertFalse(auth.needs_renewal(token, 29))
        self.assertTrue(auth.needs_renewal(token, 30))

    def test_token_without_a_lifetime_is_kept(self) -> None:
        """
        Test that a token of unknown lifetime is never due.
        """
        self.assertFalse(credentials().needs_renewal(Token("t"), 10**9))

    def test_rejection_rules(self) -> None:
        """
        Test the defaults — 401 rejects, and the request is sent again —
        and their settings.
        """
        request = Request(BASE_URL)
        auth = credentials()
        self.assertTrue(auth.rejects(Response(401)))
        self.assertFalse(auth.rejects(Response(403)))
        self.assertFalse(auth.rejects(Response(200)))
        self.assertTrue(auth.should_resend(request, Response(401)))

        strict = credentials(rejected_statuses=[401, 403], resend_rejected=False)
        self.assertTrue(strict.rejects(Response(403)))
        self.assertFalse(strict.should_resend(request, Response(401)))

    def test_only_the_rejected_token_is_dropped(self) -> None:
        """
        Test that a rejection costs the token the request was sent with
        — not a newer one another sender has obtained since.
        """
        tokens = _Tokens(credentials(), clock=lambda: 0.0)
        request = Request(TOKEN_URL, "POST")
        old = tokens.keep(Response(200, body='{"access_token": "old"}', request=request), 0.0)
        new = tokens.keep(Response(200, body='{"access_token": "new"}', request=request), 0.0)
        tokens.drop(old)
        self.assertIs(tokens.held, new)
        tokens.drop(new)
        self.assertIsNone(tokens.held)

    def test_token_age_counts_from_the_start_of_its_request(self) -> None:
        """
        Test that the lifetime is measured from when the token request
        was sent.
        """
        now = [100.0]
        tokens = _Tokens(credentials(renew_before=10), clock=lambda: now[0])
        request = Request(TOKEN_URL, "POST")
        answer = Response(200, body='{"access_token": "t", "expires_in": 100}', request=request)
        held = tokens.keep(answer, started=40.0)
        self.assertIsInstance(held, _Held)
        now[0] = 129.0
        self.assertIs(tokens.usable(), held)
        now[0] = 130.0  # 90 seconds after the request was sent
        self.assertIsNone(tokens.usable())


class JWTTestCase(unittest.TestCase):
    """
    tests for :py:func:`action0.client.auth.jwt_encode`
    """

    @staticmethod
    def decoded(part: str) -> Any:
        """
        :param part: the header or the payload of a token
        :return: the JSON it holds
        """
        return json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))

    def test_known_hs256_token(self) -> None:
        """
        Test against the widely published HS256 example token.
        """
        token = jwt_encode(
            {"sub": "1234567890", "name": "John Doe", "iat": 1516239022}, "your-256-bit-secret"
        )
        self.assertEqual(
            token,
            "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9"
            ".eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkpvaG4gRG9lIiwiaWF0IjoxNTE2MjM5MDIyfQ"
            ".SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c",
        )

    def test_hmac_algorithms(self) -> None:
        """
        Test the three built-in algorithms: the header names the
        algorithm, the signature is the HMAC of the signing input with
        the matching digest — for a key given as text or as bytes.
        """
        digests = {"HS256": hashlib.sha256, "HS384": hashlib.sha384, "HS512": hashlib.sha512}
        for algorithm, digest in digests.items():
            with self.subTest(algorithm=algorithm):
                token = jwt_encode({"a": 1}, "kéy", algorithm=algorithm)
                header, payload, signature = token.split(".")
                self.assertEqual(self.decoded(header), {"alg": algorithm, "typ": "JWT"})
                self.assertEqual(self.decoded(payload), {"a": 1})
                expected = hmac.new("kéy".encode(), f"{header}.{payload}".encode(), digest)
                self.assertEqual(
                    base64.urlsafe_b64decode(signature + "=" * (-len(signature) % 4)),
                    expected.digest(),
                )
                self.assertEqual(jwt_encode({"a": 1}, "kéy".encode(), algorithm=algorithm), token)

    def test_header_fields(self) -> None:
        """
        Test further header fields, and replacing ``typ``.
        """
        token = jwt_encode({}, "k", headers={"kid": "key-1", "typ": "at+jwt"})
        self.assertEqual(
            self.decoded(token.split(".")[0]),
            {"alg": "HS256", "typ": "at+jwt", "kid": "key-1"},
        )

    def test_claims_keep_their_order_and_no_padding(self) -> None:
        """
        Test the compact form: the claims in the given order, no
        whitespace in the JSON, no ``=`` padding anywhere.
        """
        token = jwt_encode({"z": 1, "a": "ü"}, "k")
        payload = token.split(".")[1]
        raw = base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))
        self.assertEqual(raw, b'{"z":1,"a":"\\u00fc"}')
        self.assertNotIn("=", token)

    def test_signature_function_for_other_algorithms(self) -> None:
        """
        Test plugging in a signature: the function gets the signing
        input, its result becomes the third part, and no key is needed.
        """
        seen: list[bytes] = []

        def sign(signing_input: bytes) -> bytes:
            seen.append(signing_input)
            return b"signed"

        token = jwt_encode({"a": 1}, algorithm="RS256", sign=sign)
        header, payload, signature = token.split(".")
        self.assertEqual(self.decoded(header)["alg"], "RS256")
        self.assertEqual(seen, [f"{header}.{payload}".encode()])
        self.assertEqual(signature, "c2lnbmVk")

    def test_what_cannot_be_signed_is_refused(self) -> None:
        """
        Test an algorithm that is not built in without a signature
        function, and a built-in one without a key.
        """
        with self.assertRaisesRegex(ValueError, "no built-in signature for the algorithm 'RS256'"):
            jwt_encode({}, "k", algorithm="RS256")
        with self.assertRaisesRegex(ValueError, "no built-in signature for the algorithm 'none'"):
            jwt_encode({}, algorithm="none")
        with self.assertRaisesRegex(ValueError, "needs a key"):
            jwt_encode({})


class JWTSignerTestCase(unittest.TestCase):
    """
    tests for :py:class:`action0.client.auth.JWTSigner`
    """

    @staticmethod
    def claims_of(request: Request, header: str = "Authorization") -> Any:
        """
        :param request: a signed request
        :param header: the header the token is in
        :return: the claims of its token
        """
        payload = request.headers[header].split(" ")[-1].split(".")[1]
        return json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))

    def test_fixed_claims_and_lifetime(self) -> None:
        """
        Test that the fixed claims are joined by ``iat`` and ``exp``
        when a lifetime is set — and not otherwise.
        """
        request = Request("https://api.example.com/")
        JWTSigner("k", claims={"iss": "me"}, lifetime=60, clock=lambda: 1000.9).sign(request)
        self.assertEqual(self.claims_of(request), {"iss": "me", "iat": 1000, "exp": 1060})
        self.assertTrue(request.headers["Authorization"].startswith("Bearer "))

        request = Request("https://api.example.com/")
        JWTSigner("k", claims={"iss": "me"}).sign(request)
        self.assertEqual(self.claims_of(request), {"iss": "me"})

    def test_given_time_claims_win(self) -> None:
        """
        Test that ``iat`` and ``exp`` set in the claims are kept.
        """
        signer = JWTSigner("k", claims={"exp": 5}, lifetime=60, clock=lambda: 1000.0)
        self.assertEqual(signer.claims_for(Request(BASE_URL)), {"exp": 5, "iat": 1000})

    def test_every_attempt_gets_a_new_token(self) -> None:
        """
        Test signing the same request twice, later the second time: one
        header line, with a token of the later time.
        """
        now = [1000.0]
        signer = JWTSigner("k", lifetime=60, clock=lambda: now[0])
        request = Request("https://api.example.com/")
        signer.sign(request)
        first = request.headers["Authorization"]
        now[0] = 1030.0
        signer.sign(request)
        self.assertEqual(len(request.headers.get_all("Authorization")), 1)
        self.assertNotEqual(request.headers["Authorization"], first)
        self.assertEqual(self.claims_of(request), {"iat": 1030, "exp": 1090})

    def test_claims_that_depend_on_the_request(self) -> None:
        """
        Test the override point: claims computed from what the request
        renders.
        """

        class Fingerprinted(JWTSigner):
            def claims_for(self, request: Request) -> dict[str, Any]:
                claims = super().claims_for(request)
                text = "|".join(
                    [request.method, request.url.hostname or "", request.url.query.as_str()]
                )
                claims["fingerprint"] = hashlib.sha256(text.encode()).hexdigest()[:8]
                return claims

        request = Request("https://api.example.com/items?q=a b", "POST")
        Fingerprinted("k", claims={"id": "me"}).sign(request)
        expected = hashlib.sha256(b"POST|api.example.com|q=a%20b").hexdigest()[:8]
        self.assertEqual(self.claims_of(request), {"id": "me", "fingerprint": expected})

    def test_header_scheme_algorithm_and_signature_function(self) -> None:
        """
        Test the remaining settings: another header without a scheme,
        another algorithm, JWT header fields, a plugged-in signature.
        """
        request = Request("https://api.example.com/")
        signer = JWTSigner(
            algorithm="ES256",
            headers={"kid": "key-1"},
            sign=lambda signing_input: b"sig",
            header="X-Token",
            scheme="",
        )
        signer.sign(request)
        header, _payload, signature = request.headers["X-Token"].split(".")
        decoded = json.loads(base64.urlsafe_b64decode(header + "=" * (-len(header) % 4)))
        self.assertEqual(decoded, {"alg": "ES256", "typ": "JWT", "kid": "key-1"})
        self.assertEqual(signature, "c2ln")
        self.assertNotIn("Authorization", request.headers)


class AuthSyncBackendTestCase(unittest.TestCase):
    """
    tests for :py:class:`action0.client.auth.AuthSyncBackend`
    """

    def setUp(self) -> None:
        self.server = Server()
        self.now = [0.0]

    def client(self, auth: "Signer | TokenAuth | None" = None, **settings: Any) -> APIClient[Any]:
        """
        :param auth: the auth; default: the client credentials
        :param settings: constructor arguments for the default auth
        :return: a client over the auth wrapper and the server
        """
        backend = AuthSyncBackend(
            SyncBackend(self.server), auth or credentials(**settings), clock=lambda: self.now[0]
        )
        return APIClient(backend, BASE_URL)

    def test_token_is_obtained_once_and_reused(self) -> None:
        """
        Test the basic flow: the first send asks the token endpoint,
        later ones use the token in hand.
        """
        client = self.client()
        self.assertEqual(client.send(Ping()), {"pong": True})
        self.assertEqual(client.send(Ping()), {"pong": True})
        self.assertEqual(self.server.token_requests, 1)
        self.assertEqual(self.server.authorizations, ["Bearer token-1", "Bearer token-1"])

    def test_wrapper_exposes_its_parts(self) -> None:
        """
        Test the auth and inner properties and the repr.
        """
        auth = credentials()
        inner = SyncBackend(self.server)
        backend = AuthSyncBackend(inner, auth)
        self.assertIs(backend.auth, auth)
        self.assertIs(backend.inner, inner)
        self.assertIn("AuthSyncBackend(", repr(backend))
        self.assertNotIn("my-secret", repr(backend))

    def test_threads_share_one_token_request(self) -> None:
        """
        Test that threads needing a token at the same time wait for one
        token request instead of each making their own.
        """
        client = self.client()
        errors: list[BaseException] = []

        def send() -> None:
            try:
                client.send(Ping())
            except BaseException as error:  # noqa: BLE001 — reported below
                errors.append(error)

        threads = [threading.Thread(target=send) for _ in range(20)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertEqual(errors, [])
        self.assertEqual(self.server.token_requests, 1)
        self.assertEqual(self.server.api_requests, 20)

    def test_token_is_renewed_before_it_expires(self) -> None:
        """
        Test the renewal: a token within the margin of its expiry is
        replaced before the next request goes out.
        """
        client = self.client()
        client.send(Ping())
        self.now[0] = 3299.0
        client.send(Ping())
        self.assertEqual(self.server.token_requests, 1)
        self.now[0] = 3300.0  # five minutes before the hour is over
        client.send(Ping())
        self.assertEqual(self.server.token_requests, 2)
        self.assertEqual(self.server.authorizations[-1], "Bearer token-2")

    def test_rejected_token_is_replaced_and_the_request_sent_again(self) -> None:
        """
        Test the default reaction to a 401: the token is dropped, a new
        one obtained and the request sent once more — the caller gets
        the result.
        """
        client = self.client()
        client.send(Ping())
        self.server.revoke_current()
        self.assertEqual(client.send(Ping()), {"pong": True})
        self.assertEqual(self.server.authorizations[-2:], ["Bearer token-1", "Bearer token-2"])
        self.assertEqual(self.server.token_requests, 2)

    def test_second_rejection_is_final(self) -> None:
        """
        Test an API that refuses every token: one more attempt with a
        new token, then the 401 goes to the caller — and that token is
        dropped as well.
        """
        self.server.revoke_all = True
        client = self.client()
        with self.assertRaises(APIError) as raised:
            client.send(Ping())
        self.assertEqual(status_of(raised.exception), 401)
        self.assertEqual(self.server.api_requests, 2)
        self.assertEqual(self.server.token_requests, 2)

        self.server.revoke_all = False
        self.assertEqual(client.send(Ping()), {"pong": True})
        self.assertEqual(self.server.token_requests, 3)

    def test_without_resending_the_rejection_is_handed_on(self) -> None:
        """
        Test ``resend_rejected=False``: the token is dropped, the 401
        goes to the caller, the next send obtains a new token.
        """
        client = self.client(resend_rejected=False)
        client.send(Ping())
        self.server.revoke_current()
        with self.assertRaises(APIError) as raised:
            client.send(Ping())
        self.assertEqual(status_of(raised.exception), 401)
        self.assertEqual(self.server.token_requests, 1)

        self.assertEqual(client.send(Ping()), {"pong": True})
        self.assertEqual(self.server.token_requests, 2)

    def test_the_retry_policy_can_be_the_one_to_send_again(self) -> None:
        """
        Test leaving the second send to a retrying backend further out,
        whose policy lists the status: its next attempt comes through
        the auth wrapper again and gets the new token.
        """
        policy = RetryPolicy(attempts=2, backoff=0, retry_statuses=frozenset({401}))
        inner = AuthSyncBackend(SyncBackend(self.server), credentials(resend_rejected=False))
        client = APIClient(RetryingSyncBackend(inner, policy), BASE_URL)
        client.send(Ping())
        self.server.revoke_current()
        self.assertEqual(client.send(Ping()), {"pong": True})
        self.assertEqual(self.server.authorizations[-2:], ["Bearer token-1", "Bearer token-2"])

    def test_which_responses_reject_is_configurable_and_overridable(self) -> None:
        """
        Test that a 403 is an ordinary response by default, a rejection
        when listed — and that the rule can look at the response itself.
        """
        self.server.api_status = 403
        client = self.client()
        with self.assertRaises(APIError):
            client.send(Ping())
        self.assertEqual((self.server.token_requests, self.server.api_requests), (1, 1))

        client = self.client(rejected_statuses=[401, 403])
        with self.assertRaises(APIError):
            client.send(Ping())
        # a new token and a second attempt, on top of the first
        self.assertEqual((self.server.token_requests, self.server.api_requests), (3, 3))

        class OnErrorCode(OAuth2ClientCredentials):
            def rejects(self, response: Response) -> bool:
                return b"invalid_token" in (response.body_bytes() or b"")

        self.server = Server()
        client = self.client(OnErrorCode(TOKEN_URL, "my-id", "my-secret"))
        client.send(Ping())
        self.server.revoke_current()
        self.assertEqual(client.send(Ping()), {"pong": True})
        self.assertEqual(self.server.token_requests, 2)

    def test_resending_is_overridable_per_request(self) -> None:
        """
        Test the override point for the second send: here only GETs are
        sent again.
        """

        class OnlyReads(OAuth2ClientCredentials):
            def should_resend(self, request: Request, response: Response) -> bool:
                return request.method == "GET"

        backend = AuthSyncBackend(
            SyncBackend(self.server), OnlyReads(TOKEN_URL, "my-id", "my-secret")
        )
        client = Client(backend)
        client.send(Request(f"{BASE_URL}/ping"))
        self.server.revoke_current()
        self.assertEqual(client.send(Request(f"{BASE_URL}/ping", "POST")).status, 401)
        self.server.revoke_current()
        self.assertEqual(client.send(Request(f"{BASE_URL}/ping")).status, 200)

    def test_a_body_that_can_be_read_once_is_not_sent_again(self) -> None:
        """
        Test that a request streaming its body from a generator is not
        sent a second time — the body is gone — whatever the auth says.
        """
        backend = AuthSyncBackend(SyncBackend(self.server), credentials())
        client = Client(backend)
        client.send(Request(f"{BASE_URL}/ping"))
        self.server.revoke_current()
        request = Request(f"{BASE_URL}/upload", "POST", body=IterableBody(one_way_body()))
        self.assertEqual(client.send(request).status, 401)
        self.assertEqual(self.server.api_requests, 2)
        # the token was dropped all the same
        self.assertEqual(client.send(Request(f"{BASE_URL}/ping")).status, 200)
        self.assertEqual(self.server.token_requests, 2)

    def test_opting_out_per_request(self) -> None:
        """
        Test ``RequestOptions(auth=False)``: the request is sent as it
        is — no token request, no Authorization header.
        """
        backend = AuthSyncBackend(SyncBackend(self.server), credentials())
        request = RequestOptions(auth=False).apply(Request(f"{BASE_URL}/public"))
        self.assertEqual(Client(backend).send(request).status, 401)  # this server wants a token
        self.assertEqual(self.server.token_requests, 0)
        self.assertEqual(self.server.authorizations, [""])

        # True and None authenticate
        request = RequestOptions(auth=True).apply(Request(f"{BASE_URL}/ping"))
        self.assertEqual(Client(backend).send(request).status, 200)

    def test_failing_token_request(self) -> None:
        """
        Test a token endpoint that does not deliver: the sender gets the
        TokenError (or the transport error), no API request is made, and
        the next send tries the endpoint again.
        """
        client = self.client()
        self.server.token_error = Response(503, body="try later")
        with self.assertRaises(TokenError) as raised:
            client.send(Ping())
        self.assertEqual(status_of(raised.exception), 503)

        self.server.token_error = TransportError("connection refused")
        with self.assertRaises(TransportError):
            client.send(Ping())
        self.assertEqual(self.server.api_requests, 0)

        self.server.token_error = None
        self.assertEqual(client.send(Ping()), {"pong": True})
        self.assertEqual(self.server.token_requests, 3)

    def test_threads_waiting_for_a_failed_token_request_share_its_failure(self) -> None:
        """
        Test a token endpoint that is down while several threads need a
        token: the threads that waited for the failing request get its
        error instead of each trying the endpoint again.
        """
        backend = AuthSyncBackend(SyncBackend(self.gated_server), credentials())
        client = APIClient(backend, BASE_URL)
        self.server.token_error = Response(503)
        waiting = threading.Semaphore(0)

        class Watched:
            """The wrapper's lock, telling when a thread starts to wait for it."""

            def __init__(self) -> None:
                self.lock = threading.Lock()

            def __enter__(self) -> None:
                waiting.release()
                self.lock.acquire()

            def __exit__(self, *exc_info: object) -> None:
                self.lock.release()

        backend._lock = Watched()  # type: ignore[assignment]  # ty: ignore[invalid-assignment]
        outcomes: list[str] = []

        def send() -> None:
            try:
                client.send(Ping())
            except TokenError:
                outcomes.append("token error")
            except BaseException as error:  # noqa: BLE001 — reported below
                outcomes.append(repr(error))

        threads = [threading.Thread(target=send) for _ in range(5)]
        for thread in threads:
            thread.start()
        for _ in threads:
            # every thread has arrived at the lock (one holds it and sits
            # in the token request, see gated_server)
            self.assertTrue(waiting.acquire(timeout=10))
        self.gate.set()
        for thread in threads:
            thread.join(timeout=10)
        self.assertEqual(outcomes, ["token error"] * 5)
        self.assertEqual(self.server.token_requests, 1)

    gate: threading.Event

    def gated_server(self, request: Request) -> Response:
        """
        The server, with token requests held back until the gate opens.

        :param request: a token request or an API request
        :return: the server's answer
        """
        if not hasattr(self, "gate"):
            self.gate = threading.Event()
        if request.url.as_str() == TOKEN_URL:
            self.assertTrue(self.gate.wait(timeout=10))
        return self.server(request)

    def test_signer_signs_every_attempt(self) -> None:
        """
        Test a Signer inside a retrying backend: each attempt is signed
        anew, and one signature is on the request that goes out.
        """
        signer = CountingSigner()
        seen: list[list[str]] = []
        statuses = [503, 503, 200]

        def flaky(request: Request) -> Response:
            seen.append(request.headers.get_all("X-Signature"))
            return Response(statuses.pop(0), body="{}", request=request)

        policy = RetryPolicy(attempts=3, backoff=0)
        backend = RetryingSyncBackend(AuthSyncBackend(SyncBackend(flaky), signer), policy)
        self.assertEqual(APIClient(backend, BASE_URL).send(Ping()), {})
        self.assertEqual(seen, [["signature-1"], ["signature-2"], ["signature-3"]])

    def test_signer_can_be_opted_out_of(self) -> None:
        """
        Test that the per-request opt-out applies to a Signer as well.
        """
        signer = CountingSigner()
        backend = AuthSyncBackend(SyncBackend(self.server), signer)
        request = RequestOptions(auth=False).apply(Request(f"{BASE_URL}/public"))
        Client(backend).send(request)
        self.assertEqual(signer.signed, 0)
        self.assertNotIn("X-Signature", request.headers)

    def test_token_and_signature_stack(self) -> None:
        """
        Test two auth wrappers on top of each other: the request carries
        the token of the one and the signature of the other.
        """
        signer = CountingSigner()
        seen: list[Request] = []

        def recording(request: Request) -> Response:
            seen.append(request)
            return self.server(request)

        backend = AuthSyncBackend(AuthSyncBackend(SyncBackend(recording), signer), credentials())
        self.assertEqual(APIClient(backend, BASE_URL).send(Ping()), {"pong": True})
        api_request = seen[-1]
        self.assertEqual(api_request.headers["Authorization"], "Bearer token-1")
        self.assertTrue(api_request.headers["X-Signature"].startswith("signature-"))

    def test_token_without_a_lifetime_lasts_until_rejected(self) -> None:
        """
        Test an issuer that does not say how long its tokens live: the
        token is used until a response rejects it.
        """
        self.server = Server(lifetime=None)
        client = self.client()
        client.send(Ping())
        self.now[0] = 10.0**9
        client.send(Ping())
        self.assertEqual(self.server.token_requests, 1)
        self.server.revoke_current()
        client.send(Ping())
        self.assertEqual(self.server.token_requests, 2)


class AuthAsyncBackendTestCase(unittest.IsolatedAsyncioTestCase):
    """
    tests for :py:class:`action0.client.auth.AuthAsyncBackend`
    """

    def setUp(self) -> None:
        self.server = Server()
        self.now = [0.0]

    def client(self, auth: "Signer | TokenAuth | None" = None, **settings: Any) -> APIClient[Any]:
        """
        :param auth: the auth; default: the client credentials
        :param settings: constructor arguments for the default auth
        :return: a client over the auth wrapper and the server
        """
        backend = AuthAsyncBackend(
            AsyncBackend(self.server), auth or credentials(**settings), clock=lambda: self.now[0]
        )
        return APIClient(backend, BASE_URL)

    async def test_concurrent_senders_share_one_token_request(self) -> None:
        """
        Test that however many senders need a token at once, one token
        request is made and all of them are answered.
        """
        client = self.client()
        results = await asyncio.gather(*(client.send(Ping()) for _ in range(50)))
        self.assertEqual(results, [{"pong": True}] * 50)
        self.assertEqual(self.server.token_requests, 1)
        self.assertEqual(self.server.api_requests, 50)

        await client.send(Ping())
        self.assertEqual(self.server.token_requests, 1)

    async def test_wrapper_exposes_its_parts(self) -> None:
        """
        Test the auth and inner properties.
        """
        auth = credentials()
        inner = AsyncBackend(self.server)
        backend = AuthAsyncBackend(inner, auth)
        self.assertIs(backend.auth, auth)
        self.assertIs(backend.inner, inner)

    async def test_token_is_renewed_before_it_expires(self) -> None:
        """
        Test the renewal — by one token request, also when several
        senders find the token due at the same time.
        """
        client = self.client()
        await client.send(Ping())
        self.now[0] = 3300.0
        await asyncio.gather(*(client.send(Ping()) for _ in range(10)))
        self.assertEqual(self.server.token_requests, 2)
        self.assertEqual(self.server.authorizations[-10:], ["Bearer token-2"] * 10)

    async def test_rejected_token_is_replaced_and_the_request_sent_again(self) -> None:
        """
        Test the default reaction to a 401, and that several senders
        whose token was rejected together obtain one new token between
        them.
        """
        client = self.client()
        await client.send(Ping())
        self.server.revoke_current()
        results = await asyncio.gather(*(client.send(Ping()) for _ in range(10)))
        self.assertEqual(results, [{"pong": True}] * 10)
        self.assertEqual(self.server.token_requests, 2)
        # ten refused, ten sent again
        self.assertEqual(self.server.api_requests, 21)

    async def test_second_rejection_is_final(self) -> None:
        """
        Test an API that refuses every token: one more attempt, then
        the 401 goes to the caller.
        """
        self.server.revoke_all = True
        with self.assertRaises(APIError) as raised:
            await self.client().send(Ping())
        self.assertEqual(status_of(raised.exception), 401)
        self.assertEqual(self.server.api_requests, 2)

    async def test_without_resending_the_rejection_is_handed_on(self) -> None:
        """
        Test ``resend_rejected=False``, alone and with a retrying
        backend whose policy lists the status.
        """
        client = self.client(resend_rejected=False)
        await client.send(Ping())
        self.server.revoke_current()
        with self.assertRaises(APIError):
            await client.send(Ping())
        self.assertEqual(await client.send(Ping()), {"pong": True})

        async def no_sleep(seconds: float) -> None:
            return None

        policy = RetryPolicy(attempts=2, backoff=0, retry_statuses=frozenset({401}))
        inner = AuthAsyncBackend(AsyncBackend(self.server), credentials(resend_rejected=False))
        retrying = APIClient(RetryingAsyncBackend(inner, policy, sleep=no_sleep), BASE_URL)
        await retrying.send(Ping())
        self.server.revoke_current()
        self.assertEqual(await retrying.send(Ping()), {"pong": True})

    async def test_a_body_that_can_be_read_once_is_not_sent_again(self) -> None:
        """
        Test that a request with a single-use body is not sent again.
        """
        backend = AuthAsyncBackend(AsyncBackend(self.server), credentials())
        client = Client(backend)
        await client.send(Request(f"{BASE_URL}/ping"))
        self.server.revoke_current()
        request = Request(f"{BASE_URL}/upload", "POST", body=IterableBody(one_way_body()))
        self.assertEqual((await client.send(request)).status, 401)
        self.assertEqual(self.server.api_requests, 2)

    async def test_opting_out_per_request(self) -> None:
        """
        Test ``RequestOptions(auth=False)``: no token request, no header.
        """
        backend = AuthAsyncBackend(AsyncBackend(self.server), credentials())
        request = RequestOptions(auth=False).apply(Request(f"{BASE_URL}/public"))
        await Client(backend).send(request)
        self.assertEqual(self.server.token_requests, 0)
        self.assertEqual(self.server.authorizations, [""])

    async def test_senders_waiting_for_a_failed_token_request_share_its_failure(self) -> None:
        """
        Test a token endpoint that is down while many senders need a
        token: one token request is made, every sender gets its error —
        and the next send tries again.
        """
        client = self.client()
        self.server.token_error = Response(503, body="try later")
        outcomes = await asyncio.gather(
            *(client.send(Ping()) for _ in range(20)), return_exceptions=True
        )
        self.assertEqual({type(outcome) for outcome in outcomes}, {TokenError})
        self.assertEqual(self.server.token_requests, 1)
        self.assertEqual(self.server.api_requests, 0)

        self.server.token_error = TransportError("connection refused")
        outcomes = await asyncio.gather(
            *(client.send(Ping()) for _ in range(20)), return_exceptions=True
        )
        self.assertEqual({type(outcome) for outcome in outcomes}, {TransportError})
        self.assertEqual(self.server.token_requests, 2)

        self.server.token_error = None
        self.assertEqual(await client.send(Ping()), {"pong": True})
        self.assertEqual(self.server.token_requests, 3)

    async def test_cancelling_the_fetching_sender_lets_the_next_one_fetch(self) -> None:
        """
        Test a sender that is cancelled while it obtains the token (a
        timeout around its send): the senders waiting behind it are not
        cancelled with it — the next one makes the token request.
        """
        client = self.client()
        first = asyncio.ensure_future(client.send(Ping()))
        second = asyncio.ensure_future(client.send(Ping()))
        await asyncio.sleep(0)  # the first one is inside the token request now
        first.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await first
        self.assertEqual(await second, {"pong": True})
        self.assertTrue(first.cancelled())
        self.assertEqual(self.server.issued, 1)

    async def test_signer_signs_every_attempt(self) -> None:
        """
        Test a Signer inside a retrying backend: each attempt is signed
        anew.
        """
        signer = CountingSigner()
        seen: list[list[str]] = []
        statuses = [503, 200]

        def flaky(request: Request) -> Response:
            seen.append(request.headers.get_all("X-Signature"))
            return Response(statuses.pop(0), body="{}", request=request)

        async def no_sleep(seconds: float) -> None:
            return None

        backend = RetryingAsyncBackend(
            AuthAsyncBackend(AsyncBackend(flaky), signer),
            RetryPolicy(attempts=2, backoff=0),
            sleep=no_sleep,
        )
        self.assertEqual(await APIClient(backend, BASE_URL).send(Ping()), {})
        self.assertEqual(seen, [["signature-1"], ["signature-2"]])

    def test_one_wrapper_serves_several_event_loops(self) -> None:
        """
        Test a wrapper shared by event loops that run one after the
        other: the token obtained in the first loop is used in the
        second, and the lock of the first loop is not touched there.
        """
        client = self.client()

        async def burst() -> None:
            await asyncio.gather(*(client.send(Ping()) for _ in range(5)))

        asyncio.run(burst())
        asyncio.run(burst())
        self.assertEqual(self.server.token_requests, 1)

        self.server.revoke_current()
        asyncio.run(burst())  # needs the lock in a third loop
        self.assertEqual(self.server.token_requests, 2)

    async def test_lock_factory(self) -> None:
        """
        Test that the lock comes from the given factory — the way a
        lock of another async framework is plugged in.
        """
        made: list[asyncio.Lock] = []

        def factory() -> asyncio.Lock:
            made.append(asyncio.Lock())
            return made[-1]

        backend = AuthAsyncBackend(AsyncBackend(self.server), credentials(), lock_factory=factory)
        client = APIClient(backend, BASE_URL)
        await asyncio.gather(*(client.send(Ping()) for _ in range(5)))
        self.assertEqual(len(made), 1)
        self.assertEqual(self.server.token_requests, 1)


class AuthDeferredBackendTestCase(unittest.TestCase):
    """
    tests for :py:class:`action0.client.auth.AuthDeferredBackend`
    """

    def setUp(self) -> None:
        self.server = Server()
        self.now = [0.0]
        self.backend = DeferredBackend(self.server)

    def client(self, auth: "Signer | TokenAuth | None" = None, **settings: Any) -> APIClient[Any]:
        """
        :param auth: the auth; default: the client credentials
        :param settings: constructor arguments for the default auth
        :return: a client over the auth wrapper and the server
        """
        wrapper = AuthDeferredBackend(
            self.backend, auth or credentials(**settings), clock=lambda: self.now[0]
        )
        return APIClient(wrapper, BASE_URL)

    def send(self, client: APIClient[Any], count: int = 1) -> list[Any]:
        """
        Send a number of pings at once and let the server answer.

        :param client: the client to send with
        :param count: how many sends are under way together
        :return: the Deferreds of the sends, all fired
        """
        sent = [client.send(Ping()) for _ in range(count)]
        self.backend.flush()
        return sent

    def test_a_rejected_streamed_response_is_closed_before_the_resend(self) -> None:
        """
        Test a response that rejects the token and has a streamed body
        as the Twisted backend hands it out — an async one, which a
        plain ``close()`` refuses: it is closed with its ``aclose``, and
        the request is sent again with a new token.
        """
        from collections.abc import AsyncIterator

        from action0.client.testing import DeferredStubBackend
        from action0.req import AsyncIterableBody

        closed: list[bool] = []

        async def chunks() -> AsyncIterator[bytes]:
            yield b"unauthorized"

        async def release() -> None:
            closed.append(True)

        inner = DeferredStubBackend(
            Response(200, body='{"access_token": "first"}'),
            Response(401, body=AsyncIterableBody(chunks(), aclose=release)),
            Response(200, body='{"access_token": "second"}'),
            Response(204),
        )
        wrapper = AuthDeferredBackend(inner, credentials())
        response = deferred_result(Client(wrapper).send(Request(f"{BASE_URL}/ping")))
        self.assertEqual(response.status, 204)
        self.assertEqual(closed, [True])
        assert response.request is not None
        self.assertEqual(response.request.headers["Authorization"], "Bearer second")

    def test_concurrent_senders_share_one_token_request(self) -> None:
        """
        Test that senders needing a token at once are all called back
        with the token of one request.
        """
        client = self.client()
        sent = self.send(client, 20)
        self.assertEqual([deferred_result(d) for d in sent], [{"pong": True}] * 20)
        self.assertEqual(self.server.token_requests, 1)
        self.assertEqual(self.server.api_requests, 20)

        self.assertEqual(deferred_result(self.send(client)[0]), {"pong": True})
        self.assertEqual(self.server.token_requests, 1)

    def test_wrapper_exposes_its_parts(self) -> None:
        """
        Test the auth and inner properties.
        """
        auth = credentials()
        wrapper = AuthDeferredBackend(self.backend, auth)
        self.assertIs(wrapper.auth, auth)
        self.assertIs(wrapper.inner, self.backend)

    def test_token_is_renewed_before_it_expires(self) -> None:
        """
        Test the renewal, by one token request for several senders.
        """
        client = self.client()
        self.send(client)
        self.now[0] = 3300.0
        self.send(client, 5)
        self.assertEqual(self.server.token_requests, 2)
        self.assertEqual(self.server.authorizations[-5:], ["Bearer token-2"] * 5)

    def test_rejected_token_is_replaced_and_the_request_sent_again(self) -> None:
        """
        Test the default reaction to a 401.
        """
        client = self.client()
        self.send(client)
        self.server.revoke_current()
        self.assertEqual(deferred_result(self.send(client)[0]), {"pong": True})
        self.assertEqual(self.server.authorizations[-2:], ["Bearer token-1", "Bearer token-2"])

    def test_second_rejection_is_final(self) -> None:
        """
        Test an API that refuses every token.
        """
        self.server.revoke_all = True
        with self.assertRaises(APIError) as raised:
            deferred_result(self.send(self.client())[0])
        self.assertEqual(status_of(raised.exception), 401)
        self.assertEqual(self.server.api_requests, 2)

    def test_without_resending_the_rejection_is_handed_on(self) -> None:
        """
        Test ``resend_rejected=False``, alone and with a retrying
        backend whose policy lists the status.
        """
        client = self.client(resend_rejected=False)
        self.send(client)
        self.server.revoke_current()
        with self.assertRaises(APIError):
            deferred_result(self.send(client)[0])
        self.assertEqual(deferred_result(self.send(client)[0]), {"pong": True})

        from twisted.internet.task import Clock

        clock = Clock()
        policy = RetryPolicy(attempts=2, backoff=0, retry_statuses=frozenset({401}))
        inner = AuthDeferredBackend(self.backend, credentials(resend_rejected=False))
        retrying = APIClient(RetryingDeferredBackend(inner, policy, reactor=clock), BASE_URL)
        self.send(retrying)
        self.server.revoke_current()
        sent = retrying.send(Ping())
        self.backend.flush()
        clock.advance(0)  # the retry wrapper's wait
        self.backend.flush()
        self.assertEqual(deferred_result(sent), {"pong": True})

    def test_a_body_that_can_be_read_once_is_not_sent_again(self) -> None:
        """
        Test that a request with a single-use body is not sent again.
        """
        client = Client(AuthDeferredBackend(self.backend, credentials()))
        client.send(Request(f"{BASE_URL}/ping"))
        self.backend.flush()
        self.server.revoke_current()
        request = Request(f"{BASE_URL}/upload", "POST", body=IterableBody(one_way_body()))
        sent = client.send(request)
        self.backend.flush()
        self.assertEqual(deferred_result(sent).status, 401)
        self.assertEqual(self.server.api_requests, 2)

    def test_opting_out_per_request(self) -> None:
        """
        Test ``RequestOptions(auth=False)``: no token request, no header.
        """
        client = Client(AuthDeferredBackend(self.backend, credentials()))
        client.send(RequestOptions(auth=False).apply(Request(f"{BASE_URL}/public")))
        self.backend.flush()
        self.assertEqual(self.server.token_requests, 0)
        self.assertEqual(self.server.authorizations, [""])

    def test_senders_waiting_for_a_failed_token_request_share_its_failure(self) -> None:
        """
        Test a token endpoint that is down: one token request, its error
        for every waiting sender — and the next send tries again.
        """
        client = self.client()
        self.server.token_error = Response(503, body="try later")
        for sent in self.send(client, 10):
            with self.assertRaises(TokenError):
                deferred_result(sent)
        self.assertEqual(self.server.token_requests, 1)
        self.assertEqual(self.server.api_requests, 0)

        self.server.token_error = TransportError("connection refused")
        for sent in self.send(client, 10):
            with self.assertRaises(TransportError):
                deferred_result(sent)
        self.assertEqual(self.server.token_requests, 2)

        self.server.token_error = None
        self.assertEqual(deferred_result(self.send(client)[0]), {"pong": True})

    def test_errors_while_signing_arrive_through_the_deferred(self) -> None:
        """
        Test that a signer (or a token auth) that raises does not make
        ``send`` raise: the error fails the Deferred, like every other
        failure of a send.
        """

        class Broken(Signer):
            def sign(self, request: Request) -> None:
                raise RuntimeError("no key")

        failures: "list[Failure]" = []
        sent = Client(AuthDeferredBackend(self.backend, Broken())).send(Request(BASE_URL))
        sent.addErrback(failures.append)
        self.assertEqual([type(failure.value) for failure in failures], [RuntimeError])

        class BrokenToken(OAuth2ClientCredentials):
            def token_request(self) -> Request:
                raise RuntimeError("no endpoint")

        failures.clear()
        wrapper = AuthDeferredBackend(self.backend, BrokenToken(TOKEN_URL, "i", "s"))
        Client(wrapper).send(Request(BASE_URL)).addErrback(failures.append)
        self.assertEqual([type(failure.value) for failure in failures], [RuntimeError])
        # and the wrapper is not stuck waiting for a token request that never started
        self.assertIsNone(wrapper._waiting)

    def test_signer_signs_every_attempt(self) -> None:
        """
        Test a Signer inside a retrying backend: each attempt is signed
        anew.
        """
        from twisted.internet.task import Clock

        signer = CountingSigner()
        seen: list[list[str]] = []
        statuses = [503, 200]

        def flaky(request: Request) -> Response:
            seen.append(request.headers.get_all("X-Signature"))
            return Response(statuses.pop(0), body="{}", request=request)

        backend = DeferredBackend(flaky)
        clock = Clock()
        retrying = RetryingDeferredBackend(
            AuthDeferredBackend(backend, signer), RetryPolicy(attempts=2, backoff=0), reactor=clock
        )
        sent = APIClient(retrying, BASE_URL).send(Ping())
        backend.flush()
        clock.advance(0)
        backend.flush()
        self.assertEqual(deferred_result(sent), {})
        self.assertEqual(seen, [["signature-1"], ["signature-2"]])
