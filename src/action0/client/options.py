"""
Per-request options: choices made for one request (or for all requests
of one operation) rather than for a whole backend or policy.

They travel with the request in its ``meta`` dict — never on the wire —
as one typed, immutable :py:class:`RequestOptions` object under one
namespaced key. Backends and wrappers read them with
:py:meth:`RequestOptions.of`; application code sets them with
:py:meth:`RequestOptions.apply`, or declaratively on an operation class
via :py:attr:`Operation.request_options
<action0.client.operation.Operation.request_options>`.

Example::

    >>> from action0.req import Request
    >>>
    >>> request = Request("https://api.example.com/translate", "POST", body="hello")
    >>> RequestOptions.of(request).retry_safe is None  # nothing set: the policy decides
    True
    >>> RequestOptions(retry_safe=True).apply(request)
    Request(POST https://api.example.com/translate)
    >>> RequestOptions.of(request)
    RequestOptions(retry_safe=True)
"""

import dataclasses
import os
from dataclasses import dataclass
from enum import Enum

from action0.req import Request

_META_KEY = "action0-client"
"""The ``request.meta`` key the options of a request are stored under."""


class BodyMode(Enum):
    """
    How a backend hands over the body of a response — chosen per request
    with :py:attr:`RequestOptions.body`.
    """

    PRELOAD = "preload"
    """Read the whole body into memory before ``send`` returns; the
    response body is ``bytes``. The connection is released by then. The
    default of every backend."""

    STREAM = "stream"
    """Return from ``send`` as soon as the status and the headers are
    there; the response body is a single-use producer
    (:py:class:`~action0.req.body.IterableBody`, or
    :py:class:`~action0.req.body.AsyncIterableBody` on async backends)
    reading from the open connection on demand. The connection is held
    until the body has been consumed or the response is closed."""

    SPOOL = "spool"
    """Write the body into a :py:class:`~action0.req.body.SpooledBody`
    while it arrives — in memory up to a threshold, in a temporary file
    beyond it — and release the connection before ``send`` returns. The
    body is re-readable and offers a seekable file object; closing the
    response removes the temporary file."""


@dataclass(frozen=True, kw_only=True)
class Timeout:
    """
    How long a request may take, in seconds — in three parts that mean
    the same on every backend:

    - :py:attr:`connect`: establishing the connection;
    - :py:attr:`read`: the longest *silence* of the server — before the
      response starts, and between any two pieces of it;
    - :py:attr:`total`: the whole of ``send()``, from its start until it
      returns.

    A part that is ``None`` is **not decided here**: the next level
    decides it. The levels, from specific to general: the request
    (:py:attr:`RequestOptions.timeout`, which an operation class sets
    for all its requests), then the backend (its ``timeout`` argument).
    A part nobody decides is not limited. To lift a limit that a more
    general level sets, say so with ``math.inf``.

    Example — the backend's default, with one part changed for a
    request::

        >>> default = Timeout(connect=3, read=4.5)
        >>> Timeout(read=30).over(default)
        Timeout(connect=3, read=30)

    A streamed response body (:py:attr:`BodyMode.STREAM`) is read after
    ``send()`` has returned, at the pace of whoever reads it: it is
    limited by :py:attr:`read` — the server may not fall silent for
    longer — but not by :py:attr:`total`, which ended when ``send()``
    returned with the headers.

    A timeout applies to one attempt: a retrying backend gives each
    attempt the full time again.
    """

    connect: "float | None" = None
    """The seconds until the connection stands (TCP and, for HTTPS, the
    TLS handshake)."""

    read: "float | None" = None
    """The longest time to wait for the server to send something: for
    the start of the response after the request went out, and for every
    further piece of the body — also of a streamed body, which is read
    after ``send()`` returned. A response that keeps arriving, however
    slowly, is not cut off by this."""

    total: "float | None" = None
    """The seconds ``send()`` may take from start to return: connecting,
    sending, and receiving the response — with its whole body, unless
    the body is streamed (then ``send()`` returns when the headers are
    there)."""

    def __post_init__(self) -> None:
        """
        :raises ValueError: if a part is not a positive number
        :raises TypeError: if a part is not a number at all
        """
        for field in dataclasses.fields(self):
            value = getattr(self, field.name)
            if value is None:
                continue
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise TypeError(
                    f"the {field.name} timeout must be a number of seconds or None,"
                    f" got {type(value).__name__}"
                )
            if not value > 0:  # also refuses NaN
                raise ValueError(
                    f"the {field.name} timeout must be greater than 0, got {value!r}"
                    " (use math.inf for no limit, None to leave it undecided)"
                )

    def over(self, default: "Timeout") -> "Timeout":
        """
        These parts, completed by another timeout's where this one
        decides nothing — how a more specific level is laid over a more
        general one.

        :param default: the timeout of the more general level
        :return: the combined timeout
        """
        return Timeout(
            connect=self.connect if self.connect is not None else default.connect,
            read=self.read if self.read is not None else default.read,
            total=self.total if self.total is not None else default.total,
        )

    def __repr__(self) -> str:
        """
        :return: the parts that are decided, e.g.
                 ``Timeout(connect=3, read=4.5)``
        """
        decided = ", ".join(
            f"{field.name}={getattr(self, field.name)!r}"
            for field in dataclasses.fields(self)
            if getattr(self, field.name) is not None
        )
        return f"{self.__class__.__name__}({decided})"


@dataclass(frozen=True, kw_only=True)
class RequestOptions:
    """
    The options of one request. Every field defaults to ``None``, meaning
    "not decided here": the backend's or the policy's own setting
    applies.

    Instances are immutable, so one can be shared by any number of
    requests — an operation class holds a single instance for all the
    requests it creates.
    """

    body: "BodyMode | None" = None
    """How the response body is handed over, see :py:class:`BodyMode`.
    ``None`` uses the backend's default: preloaded bytes, or a stream for
    a backend constructed with ``stream=True``."""

    spool_max_memory: "int | None" = None
    """For :py:attr:`BodyMode.SPOOL`: how many bytes of the body are kept
    in memory before it is moved to a temporary file. ``0`` writes to the
    file from the first byte on; ``None`` means 1 MiB."""

    spool_dir: "str | os.PathLike[str] | None" = None
    """For :py:attr:`BodyMode.SPOOL`: the directory for the temporary
    file; ``None`` uses the system's (see :py:func:`tempfile.gettempdir`)."""

    retry_safe: "bool | None" = None
    """Whether this request may be sent again by a retrying backend.
    ``True`` allows retries although the method is not in the policy's
    :py:attr:`~action0.client.retry.RetryPolicy.methods` — for a ``POST``
    that only reads, like a search or translation endpoint. ``False``
    forbids them for a request whose method would be retried. ``None``
    leaves the decision to the policy's method gate. (A request whose
    body can be read only once — a generator, say — is never sent
    again, whatever is declared here.)"""

    cacheable: "bool | None" = None
    """Whether a caching backend may answer this request from its cache
    and store the response. ``True`` makes a request cacheable although
    its method is not in the policy's
    :py:attr:`~action0.client.caching.CachePolicy.methods` — for a
    ``POST`` that only reads; its body then becomes part of the cache
    key. ``False`` keeps a request out of the cache. ``None`` leaves the
    decision to the policy's method gate."""

    cache_key: "str | None" = None
    """The cache key for this request, used as given instead of the one
    the policy computes from method, URL, vary headers and body. For
    requests the computed key does not fit — because something volatile
    is part of the URL or body, or because the body is a stream that
    cannot be hashed. Whoever sets it is responsible for it telling
    apart everything that changes the response."""

    cache_ttl: "float | None" = None
    """How many seconds the response to this request may be served from
    the cache; ``None`` uses the policy's
    :py:attr:`~action0.client.caching.CachePolicy.ttl`."""

    auth: "bool | None" = None
    """Whether an auth backend authenticates this request. ``False``
    sends it as it is — no token is obtained and nothing is signed: for
    a public endpoint of an otherwise authenticated API, and for a URL
    that carries its own authorization (a pre-signed download link
    refuses a request with an ``Authorization`` header on top). ``None``
    and ``True`` authenticate it."""

    timeout: "Timeout | None" = None
    """How long this request may take, see :py:class:`Timeout`. Laid
    over the backend's timeout part by part: ``Timeout(read=1800)``
    changes how long the server may be silent and leaves the connect
    timeout as the backend has it. ``None`` uses the backend's timeout
    as it is."""

    def __post_init__(self) -> None:
        """
        :raises ValueError: if ``spool_max_memory`` is negative
        """
        if self.spool_max_memory is not None and self.spool_max_memory < 0:
            raise ValueError(f"spool_max_memory must not be negative, got {self.spool_max_memory}")

    def apply(self, request: Request) -> Request:
        """
        Set these options on a request. Options already on the request
        are merged field by field: what is set here (not ``None``) wins,
        everything else is kept — so options applied later refine those
        applied earlier. (A :py:attr:`timeout` is merged part by part in
        the same way.)

        Example::

            >>> request = Request("https://api.example.com/search", "POST")
            >>> _ = RequestOptions(retry_safe=True).apply(request)
            >>> _ = RequestOptions().apply(request)  # sets nothing, changes nothing
            >>> RequestOptions.of(request).retry_safe
            True

        :param request: the request to set the options on; modified in
                        place
        :return: the same request, for chaining
        """
        current = request.meta.get(_META_KEY)
        if isinstance(current, RequestOptions):
            decided = {
                field.name: value
                for field in dataclasses.fields(self)
                if (value := getattr(self, field.name)) is not None
            }
            if self.timeout is not None and current.timeout is not None:
                # a timeout is itself made of parts that may be undecided:
                # the parts set here win, the others are kept
                decided["timeout"] = self.timeout.over(current.timeout)
            request.meta[_META_KEY] = dataclasses.replace(current, **decided)
        else:
            request.meta[_META_KEY] = self
        return request

    @staticmethod
    def of(request: Request) -> "RequestOptions":
        """
        The options of a request.

        :param request: the request to look at
        :return: the options set on it; an all-``None`` instance if there
                 are none
        """
        options = request.meta.get(_META_KEY)
        return options if isinstance(options, RequestOptions) else _NO_OPTIONS

    def __repr__(self) -> str:
        """
        :return: the options that are set, e.g.
                 ``RequestOptions(retry_safe=True)`` — undecided fields
                 are left out
        """
        decided = ", ".join(
            f"{field.name}={getattr(self, field.name)!r}"
            for field in dataclasses.fields(self)
            if getattr(self, field.name) is not None
        )
        return f"{self.__class__.__name__}({decided})"


_NO_OPTIONS = RequestOptions()
"""What :py:meth:`RequestOptions.of` answers for a request without options —
one shared instance, so the lookup allocates nothing."""
