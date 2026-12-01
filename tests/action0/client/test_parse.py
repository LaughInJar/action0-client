import unittest
import weakref

from action0.client._parse import PARSE_KEY
from action0.client._parse import ParseOnce
from action0.client._parse import forget_parse
from action0.client._parse import parse_failure
from action0.req import Request
from action0.req import Response


class ParseOnceTestCase(unittest.TestCase):
    """
    tests for :py:class:`action0.client._parse.ParseOnce`
    """

    def setUp(self) -> None:
        self.calls: list[Response] = []

    def _parse(self, response: Response) -> str:
        self.calls.append(response)
        if response.status != 200:
            raise ValueError(f"cannot parse a {response.status}")
        return f"parsed {response.body_str()}"

    def test_asking_and_taking_share_one_parse(self) -> None:
        """
        Test the life of a memo: wrappers ask about a response as often
        as they like, the final step takes the result — one parse.
        """
        parse = ParseOnce(self._parse)
        response = Response(200, body="a")
        self.assertIsNone(parse.failure(response))
        self.assertIsNone(parse.failure(response))
        self.assertEqual(parse(response), "parsed a")
        self.assertEqual(len(self.calls), 1)

    def test_taking_the_result_empties_the_memo(self) -> None:
        """
        Test that the final step leaves nothing behind: the response is
        freed as soon as the caller drops it (no cycle collector
        involved — the memo no longer refers to it), and asking again
        would parse again.
        """
        parse = ParseOnce(self._parse)
        response = Response(200, body="a")
        parse.failure(response)
        self.assertEqual(parse(response), "parsed a")

        self.assertEqual(parse(response), "parsed a")
        self.assertEqual(len(self.calls), 2)

        gone = weakref.ref(response)
        self.calls.clear()
        del response
        self.assertIsNone(gone())

    def test_unasked_response_is_parsed_without_being_remembered(self) -> None:
        """
        Test the path without wrappers: nobody asked, so the final step
        parses on the spot and the memo stays empty.
        """
        parse = ParseOnce(self._parse)
        response = Response(200, body="a")
        self.assertEqual(parse(response), "parsed a")
        self.assertEqual(len(self.calls), 1)

        gone = weakref.ref(response)
        self.calls.clear()
        del response
        self.assertIsNone(gone())

    def test_failure_is_remembered_and_raised_once(self) -> None:
        """
        Test that a failed parse is reported without raising, and raised
        — the very same exception — when the result is taken; after
        that the memo is empty again.
        """
        parse = ParseOnce(self._parse)
        response = Response(500)
        error = parse.failure(response)
        self.assertIsInstance(error, ValueError)
        with self.assertRaises(ValueError) as raised:
            parse(response)
        self.assertIs(raised.exception, error)
        self.assertEqual(len(self.calls), 1)

        with self.assertRaises(ValueError) as again:
            parse(response)
        self.assertIsNot(again.exception, error)
        self.assertEqual(len(self.calls), 2)

    def test_new_response_is_parsed_anew(self) -> None:
        """
        Test that only the latest response is remembered: another one —
        even an equal one — is parsed again.
        """
        parse = ParseOnce(self._parse)
        self.assertIsNotNone(parse.failure(Response(500)))
        self.assertEqual(parse(Response(200, body="b")), "parsed b")
        self.assertEqual(parse(Response(200, body="b")), "parsed b")
        self.assertEqual(len(self.calls), 3)

    def test_taking_another_response_drops_what_was_remembered(self) -> None:
        """
        Test that the final step does not leave an older outcome in the
        memo: the response a wrapper asked about and then threw away is
        freed once the result of its successor is taken.
        """
        parse = ParseOnce(self._parse)
        rejected = Response(500)
        self.assertIsNotNone(parse.failure(rejected))
        self.assertEqual(parse(Response(200, body="b")), "parsed b")

        gone = weakref.ref(rejected)
        self.calls.clear()
        del rejected
        self.assertIsNone(gone())

    def test_forget_empties_the_memo(self) -> None:
        """
        Test forgetting by hand: the remembered response is let go, and
        asking about it again parses again.
        """
        parse = ParseOnce(self._parse)
        response = Response(200, body="a")
        parse.failure(response)
        parse.forget()
        self.assertIsNone(parse.failure(response))
        self.assertEqual(len(self.calls), 2)

    def test_forget_parse_empties_the_memo_of_a_request(self) -> None:
        """
        Test the wrapper-side way of forgetting — and that it leaves a
        request alone that carries no memo.
        """
        request = Request("https://api.example.com/")
        forget_parse(request)
        self.assertEqual(request.meta, {})

        request.meta[PARSE_KEY] = ParseOnce(self._parse)
        response = Response(500, request=request)
        self.assertIsNotNone(parse_failure(request, response))
        forget_parse(request)
        self.assertIsNotNone(parse_failure(request, response))
        self.assertEqual(len(self.calls), 2)

    def test_parse_failure_needs_the_hook_on_the_request(self) -> None:
        """
        Test the wrapper-side lookup: a request not sent by an APIClient
        has nothing to parse with, so nothing is reported.
        """
        request = Request("https://api.example.com/")
        self.assertIsNone(parse_failure(request, Response(500)))

        request.meta[PARSE_KEY] = ParseOnce(self._parse)
        self.assertIsInstance(parse_failure(request, Response(500)), ValueError)
        self.assertIsNone(parse_failure(request, Response(200)))
