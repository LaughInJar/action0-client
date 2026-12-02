"""
AWS Signature Version 4 as a :py:class:`~action0.client.auth.Signer` —
an example of request signing with action0-client, runnable without
network::

    uv run python examples/sigv4.py

Signature Version 4 authenticates requests to AWS and to the services
that speak its protocols (S3-compatible object stores, for one): a
keyed hash over the method, the path, the query, some headers and the
body, valid for a few minutes around the timestamp it carries. It is
one vendor's scheme, which is why it lives here as an example and not
in the library; the mechanism it plugs into —
:py:class:`~action0.client.auth.Signer`, called by an auth backend for
every attempt — is the library's.

What the example shows about signing in general:

- **Sign what the request renders.** Method, path and body are read
  from the request as it will be sent.
- **Where the scheme prescribes a spelling, make the request spell it
  that way.** The canonical query has its parameters sorted and a space
  as ``%20``, while a URL usually writes a space as ``+``. The signer
  assigns the canonical string back as the query of the request — a
  query given as a string is sent exactly as written — so what is
  signed and what goes on the wire cannot differ.
- **Replace, never add.** A retry signs the same request again, a few
  seconds later; ``headers[name] = value`` replaces the previous
  timestamp and signature.

``main()`` checks the signer against published test vectors of the AWS
Signature Version 4 test suite, then sends a signed request through a
stub backend.
"""

import datetime
import hashlib
import hmac
from collections.abc import Callable
from urllib.parse import quote

from action0.client import AuthSyncBackend
from action0.client import Client
from action0.client import Signer
from action0.client.testing import StubBackend
from action0.req import Request
from action0.req import Response


def _utc_now() -> datetime.datetime:
    """
    :return: the current time in UTC
    """
    return datetime.datetime.now(datetime.timezone.utc)


def _encoded(text: str) -> str:
    """
    Percent-encode the way the canonical request wants it: everything
    but the unreserved characters, a space as ``%20``.

    :param text: a decoded parameter name or value
    :return: its canonical spelling
    """
    return quote(text, safe="-_.~")


class SigV4(Signer):
    """
    Signs requests with AWS Signature Version 4, in the ``Authorization``
    header.

    The signed headers are ``host``, ``x-amz-date`` and — if the request
    has them — ``content-type`` and every other ``x-amz-*`` header. The
    body must be in memory (``bytes`` or ``str``): its hash is part of
    the signature.
    """

    def __init__(
        self,
        access_key: str,
        secret_key: str,
        region: str,
        service: str,
        *,
        clock: Callable[[], datetime.datetime] = _utc_now,
    ) -> None:
        """
        :param access_key: the access key ID
        :param secret_key: the secret access key
        :param region: the region the request goes to, e.g. ``"us-east-1"``
        :param service: the service's signing name, e.g. ``"s3"``
        :param clock: the current time in UTC (injectable for tests)
        """
        self.access_key = access_key
        self._secret_key = secret_key
        self.region = region
        self.service = service
        self._clock = clock

    def sign(self, request: Request) -> None:
        """
        Set ``X-Amz-Date`` and ``Authorization``, and spell the query of
        the request the canonical way.

        :param request: the request about to be sent
        :raises TypeError: if the body is a stream
        """
        body = request.body
        if body is not None and not isinstance(body, (bytes, str)):
            raise TypeError("a streamed body cannot be hashed for the signature")
        payload = body.encode() if isinstance(body, str) else (body or b"")

        now = self._clock()
        timestamp = now.strftime("%Y%m%dT%H%M%SZ")
        date = now.strftime("%Y%m%d")
        # set, not added: a retry signs the same request again
        request.headers["X-Amz-Date"] = timestamp

        # the canonical query: sorted by name, then value, strictly
        # percent-encoded — and from now on the query of the request
        pairs = sorted(
            (_encoded(name), _encoded(value))
            for name, values in request.url.query.as_dict().items()
            for value in values
        )
        canonical_query = "&".join(f"{name}={value}" for name, value in pairs)
        request.url.query = canonical_query

        signed = {"host": request.url.raw_authority}
        for name in request.headers:
            lower = name.lower()
            if lower == "content-type" or lower.startswith("x-amz-"):
                signed[lower] = ",".join(
                    " ".join(value.split()) for value in request.headers.get_all(name)
                )
        signed_names = ";".join(sorted(signed))

        canonical_request = "\n".join(
            [
                request.method,
                request.url.raw_path or "/",
                canonical_query,
                "".join(f"{name}:{signed[name]}\n" for name in sorted(signed)),
                signed_names,
                hashlib.sha256(payload).hexdigest(),
            ]
        )
        scope = f"{date}/{self.region}/{self.service}/aws4_request"
        string_to_sign = "\n".join(
            [
                "AWS4-HMAC-SHA256",
                timestamp,
                scope,
                hashlib.sha256(canonical_request.encode()).hexdigest(),
            ]
        )
        key = f"AWS4{self._secret_key}".encode()
        for part in (date, self.region, self.service, "aws4_request"):
            key = hmac.new(key, part.encode(), hashlib.sha256).digest()
        signature = hmac.new(key, string_to_sign.encode(), hashlib.sha256).hexdigest()

        request.headers["Authorization"] = (
            f"AWS4-HMAC-SHA256 Credential={self.access_key}/{scope}, "
            f"SignedHeaders={signed_names}, Signature={signature}"
        )


# From the AWS Signature Version 4 test suite: the credentials, the time,
# and for three of its requests the signature they must get.
TEST_ACCESS_KEY = "AKIDEXAMPLE"
TEST_SECRET_KEY = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"
TEST_TIME = datetime.datetime(2015, 8, 30, 12, 36, 0, tzinfo=datetime.timezone.utc)
TEST_VECTORS = [
    (
        "get-vanilla",
        Request("https://example.amazonaws.com/"),
        "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31",
    ),
    (
        "get-vanilla-query-order-key-case",
        Request("https://example.amazonaws.com/?Param2=value2&Param1=value1"),
        "b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500",
    ),
    (
        "post-x-www-form-urlencoded",
        Request(
            "https://example.amazonaws.com/",
            "POST",
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            body="Param1=value1",
        ),
        "ff11897932ad3f4e8b18135d722051e5ac45fc38421b1da7b9d196a0fe09473a",
    ),
]


def main() -> None:
    """Check the signer against the test vectors, then send a signed request."""
    signer = SigV4(
        TEST_ACCESS_KEY, TEST_SECRET_KEY, "us-east-1", "service", clock=lambda: TEST_TIME
    )
    for name, request, expected in TEST_VECTORS:
        signer.sign(request)
        signature = request.headers["Authorization"].rsplit("Signature=", 1)[1]
        assert signature == expected, f"{name}: {signature}"
        print(f"{name}: signature matches")

    # the query is sent the way it was signed: sorted, a space as %20
    request = Request("https://example.amazonaws.com/search?q=two words&limit=5")
    signer.sign(request)
    assert request.url.as_str() == "https://example.amazonaws.com/search?limit=5&q=two%20words"
    signer.sign(request)  # a second attempt
    assert len(request.headers.get_all("Authorization")) == 1
    print("query as sent:", request.url.query.as_str())

    # plugged in: the auth backend signs every request on its way out
    stub = StubBackend(Response(200, body="signed and delivered"))
    client = Client(AuthSyncBackend(stub, signer))
    response = client.send(Request("https://example.amazonaws.com/items?page=2"))
    sent = stub.requests[0]
    assert sent.headers["X-Amz-Date"] == "20150830T123600Z"
    assert sent.headers["Authorization"].startswith("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/")
    print("sent with:", sent.headers["Authorization"].split(", ")[1])
    print("answer:", response.body_str())


if __name__ == "__main__":
    main()
