"""
The link between :py:class:`~action0.client.api.APIClient` and the
backend wrappers: the operation's ``parse`` travels with the request, so
that a wrapper can find out whether a response is usable — and retry, or
not cache it — instead of only ever seeing status codes.

Parsing must still happen exactly once per response. :py:class:`ParseOnce`
remembers the outcome for the response it has just seen, so the wrapper
asking early and the client's final ``map`` step share one run.

The memo must not outlive that final step. The request holds the
:py:class:`ParseOnce` in its ``meta``, and the remembered response points
back to its request: a reference cycle. Python frees a cycle only when
its cycle collector runs, and with one cycle per request the collector
becomes a cost of its own — measured with 100 concurrent requests it
took 18 to 44% of the wall time, in pauses of up to 273 ms. So the final
step empties the memo, and a wrapper that asked and then does not hand
the response on calls :py:func:`forget_parse`; everything is then freed
by reference counting, at once and for free.
"""

from typing import Any
from typing import Callable

from action0.req import Request
from action0.req import Response

PARSE_KEY = "action0-client.parse"
"""The ``request.meta`` key under which
:py:meth:`APIClient.send <action0.client.api.APIClient.send>` puts the
:py:class:`ParseOnce` of the operation being sent."""


class ParseOnce:
    """
    An operation's ``parse``, run at most once per response: asking
    again for the same response object returns (or raises) what the first
    run produced.

    Only the latest response is remembered — a retry brings a new one,
    and the old outcome is of no further use. And it is remembered only
    until the result is taken: :py:meth:`failure` is the question a
    wrapper asks along the way, calling the object is the final step of
    the send, which empties the memo again (see :py:meth:`forget` for
    why that matters).
    """

    def __init__(self, parse: Callable[[Response], Any]) -> None:
        """
        :param parse: the function turning a response into the result,
                      raising if it cannot
        """
        self._parse = parse
        self._response: "Response | None" = None
        self._result: Any = None
        self._error: "Exception | None" = None

    def failure(self, response: Response) -> "Exception | None":
        """
        Parse the response (unless that already happened) and report how
        it went, without raising.

        :param response: the response to parse
        :return: the exception parsing raised, ``None`` if it succeeded
        """
        if response is not self._response:
            self._response = response
            self._result = None
            self._error = None
            try:
                self._result = self._parse(response)
            except Exception as error:
                self._error = error
        return self._error

    def forget(self) -> None:
        """
        Let go of the remembered response and its outcome.

        A filled memo closes a reference cycle: the request holds this
        object in its ``meta``, and the response remembered here points
        back to its request (a remembered error does the same through
        its traceback). The response, its body and the parsed result
        would then be freed only by Python's cycle collector — and with
        one such cycle per request the collector's runs took about a
        quarter of the CPU time spent per request when this was
        measured. Emptying the memo as soon as it is no longer needed
        leaves all of it to reference counting.
        """
        self._response = None
        self._result = None
        self._error = None

    def __call__(self, response: Response) -> Any:
        """
        The parsed result of the response — the FINAL step of a send:
        what is remembered for the response is handed over and forgotten
        (see :py:meth:`forget`). Asking again afterwards parses again.

        :param response: the response to parse
        :return: what the operation's ``parse`` returned
        :raises Exception: what the operation's ``parse`` raised
        """
        if response is not self._response:
            # No wrapper has asked about this response: parse it right
            # here and remember nothing. (What is still remembered
            # belongs to a response that was thrown away — dropped as
            # well, so that it cannot keep a reference cycle alive.)
            self.forget()
            return self._parse(response)
        result, error = self._result, self._error
        # nothing asks about this response again: empty the memo, or the
        # cycle request -> memo -> response -> request would leave every
        # send to the cycle collector (see forget())
        self.forget()
        if error is None:
            return result
        try:
            raise error
        finally:
            # Raising adds this frame to the error's traceback, and the
            # frame holds the error in this variable: another reference
            # cycle, which would again cost collector time for every
            # failed send. Deleting the variable breaks it.
            del error


def parse_failure(request: Request, response: Response) -> "Exception | None":
    """
    Whether the response is unusable for the operation that sent the
    request — for wrappers, which only have the request and the response
    in hand.

    :param request: the request that was sent
    :param response: the response that arrived
    :return: the exception the operation's ``parse`` raised for this
             response; ``None`` if it parsed, and also if the request
             was not sent by an :py:class:`~action0.client.api.APIClient`
             (then there is nothing to parse with)
    """
    parse = request.meta.get(PARSE_KEY)
    if not isinstance(parse, ParseOnce):
        return None
    return parse.failure(response)


def forget_parse(request: Request) -> None:
    """
    Empty the parse memo of a request (see :py:meth:`ParseOnce.forget`)
    — for a wrapper that asked :py:func:`parse_failure` and then does not
    hand that response on: it throws the response away, or fails. The
    client's final step, which normally empties the memo, never sees
    such a response, and the filled memo would leave the request, the
    response and the parsed result to the cycle collector.

    :param request: the request that was sent
    """
    parse = request.meta.get(PARSE_KEY)
    if isinstance(parse, ParseOnce):
        parse.forget()
