"""
What the backends share for response headers: the cleanup of header
values that an HTTP library hands over as the server wrote them.
"""

import re
from typing import Iterable

# an obsolete line fold (RFC 9112, section 5.2): a line break followed by
# the whitespace that marks the next line as a continuation
_OBS_FOLD_RE = re.compile(r"\r?\n[ \t]+")
# what must not be part of a field value at all (RFC 9110, section 5.5)
_FORBIDDEN_RE = re.compile(r"[\r\n\x00]")


def clean_value(value: str) -> str:
    """
    A response header value in the form ``Headers`` accepts: it refuses
    carriage returns, line feeds and NUL characters, which http.client
    and urllib3 pass on when a server sends them.

    A folded value (a header continued on the next line) is unfolded
    into one line, and every other such character is replaced by a
    space — what RFC 9112 (section 5.2) and RFC 9110 (section 5.5) tell
    a recipient to do instead of failing the whole response.

    Example::

        >>> clean_value("first\\r\\n second")
        'first second'
        >>> clean_value("plain")
        'plain'

    :param value: the value as the HTTP library delivered it
    :return: the value on one line, without NUL characters
    """
    if "\n" not in value and "\r" not in value and "\x00" not in value:
        # the common case: nothing to do
        return value
    return _FORBIDDEN_RE.sub(" ", _OBS_FOLD_RE.sub(" ", value))


def clean_headers(lines: Iterable[tuple[str, str]]) -> list[tuple[str, str]]:
    """
    The response header lines of an HTTP library, each value cleaned by
    :py:func:`clean_value`.

    :param lines: the header lines as name/value tuples
    :return: the same lines, safe to build ``Headers`` from
    """
    return [(name, clean_value(value)) for name, value in lines]
