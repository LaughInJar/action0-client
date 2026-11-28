"""
Keeping the secrets of a URL out of texts that are shown or logged: the
password and the values of the secret query parameters
(``Request.secret_params`` — ``api_key``, ``token``, …).

``repr()`` of a request redacts them already. This module covers the two
places that reach around it: a text somebody else wrote about the request
(the message of an HTTP library's exception, which often repeats the URL)
and a URL that is not part of a request (a client's base URL).
"""

from urllib.parse import quote
from urllib.parse import unquote
from urllib.parse import unquote_plus

from action0.req import Request
from action0.url import Url

_MASK = "***"


def redacted_url(url: Url) -> str:
    """
    A URL the way ``repr()`` of a request shows it: the password and the
    values of the secret query parameters replaced by ``***``.

    Example::

        >>> redacted_url(Url("https://user:pw@api.example.com/v2?api_key=s3cr3t&page=2"))
        'https://user:***@api.example.com/v2?api_key=***&page=2'

    :param url: the URL to show
    :return: the redacted URL string
    """
    # "Request(GET <url>)": the redaction rules live in Request.__repr__,
    # so they are borrowed from there instead of being copied
    shown = repr(Request(url))
    inner = shown[shown.find("(") + 1 : -1]
    return inner.partition(" ")[2]


def _spellings(value: str) -> set[str]:
    """
    :param value: a value as it is written in a URL
    :return: the ways the value may be written in a text about the URL:
             as it is, decoded, and percent-encoded from scratch
    """
    decoded = {unquote(value), unquote_plus(value)}
    encoded = {quote(plain, safe="") for plain in decoded}
    return {value} | decoded | encoded


def _secret_pairs(request: Request, pairs: str) -> set[str]:
    """
    :param request: the request whose ``secret_params`` apply
    :param pairs: ``name=value`` pairs joined by "&", as written in a URL
    :return: the values of the secret parameters among them
    """
    values: set[str] = set()
    for pair in pairs.split("&"):
        name, equals, value = pair.partition("=")
        if equals and unquote_plus(name).casefold() in request.secret_params:
            values.add(value)
    return values


def secret_values(request: Request) -> list[str]:
    """
    Every secret of the request's URL, in every spelling a text about
    the request may use: the password, and the values of the
    ``secret_params`` in the query and in a fragment written like one.

    :param request: the request
    :return: the secrets, longest first (so that replacing them one by
             one never leaves the rest of a longer one behind)
    """
    url = request.url
    written = _secret_pairs(request, url.query.as_str())
    # like repr(): "#access_token=..." and "#/route?token=..."
    route, _, fragment_query = url.raw_fragment.partition("?")
    written |= _secret_pairs(request, route) | _secret_pairs(request, fragment_query)
    if url.password is not None:
        # as it is written in the URL, and as it is meant
        userinfo = url.raw_authority.rpartition("@")[0]
        written |= {userinfo.partition(":")[2], quote(url.password, safe="")}
    spellings = {spelling for value in written for spelling in _spellings(value)}
    return sorted(spellings - {""}, key=len, reverse=True)


def scrubbed(text: str, request: Request) -> str:
    """
    A text about a request without the secrets of the request's URL:
    each occurrence of one is replaced by ``***``.

    This is thorough rather than precise — a secret that is a short,
    common string (``?key=1``) is replaced wherever that string occurs
    in the text.

    Example::

        >>> request = Request("https://example.com/items?api_key=s3cr3t&page=2")
        >>> scrubbed("Max retries exceeded with url: /items?api_key=s3cr3t&page=2", request)
        'Max retries exceeded with url: /items?api_key=***&page=2'

    :param text: the text, e.g. the message of an HTTP library's error
    :param request: the request the text is about
    :return: the text with the secrets replaced
    """
    for secret in secret_values(request):
        text = text.replace(secret, _MASK)
    return text
