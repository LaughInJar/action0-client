import dataclasses
import math
import unittest
from typing import Any
from typing import cast

from action0.client import BodyMode
from action0.client import RequestOptions
from action0.client import Timeout
from action0.req import Request

URL = "https://api.example.com/translate"


class RequestOptionsTestCase(unittest.TestCase):
    """
    tests for :py:class:`action0.client.options.RequestOptions`
    """

    def test_request_without_options(self) -> None:
        """
        Test that a plain request has all-undecided options — one shared
        instance, and nothing is written to the request by looking.
        """
        request = Request(URL)
        options = RequestOptions.of(request)
        self.assertIsNone(options.retry_safe)
        self.assertEqual(options, RequestOptions())
        self.assertIs(RequestOptions.of(Request(URL)), options)
        self.assertEqual(request.meta, {})

    def test_apply_stores_under_one_namespaced_meta_key(self) -> None:
        """
        Test that apply() puts the options into the request's meta dict
        under the library's key and returns the request.
        """
        request = Request(URL, "POST")
        options = RequestOptions(retry_safe=True)
        self.assertIs(options.apply(request), request)
        self.assertEqual(request.meta, {"action0-client": options})
        self.assertIs(RequestOptions.of(request), options)

    def test_apply_merges_field_by_field(self) -> None:
        """
        Test that later options refine earlier ones: a decided field
        wins, an undecided one keeps what was there.
        """
        request = Request(URL, "POST")
        RequestOptions(retry_safe=True).apply(request)

        RequestOptions().apply(request)
        self.assertIs(RequestOptions.of(request).retry_safe, True)

        RequestOptions(retry_safe=False).apply(request)
        self.assertIs(RequestOptions.of(request).retry_safe, False)

    def test_options_never_reach_the_wire(self) -> None:
        """
        Test that options are metadata: absent from the rendered request
        and irrelevant for equality.
        """
        request = RequestOptions(retry_safe=True).apply(Request(URL, "POST", body="hello"))
        self.assertNotIn("retry", request.as_str(include_body=True).lower())
        self.assertEqual(request, Request(URL, "POST", body="hello"))

    def test_options_survive_a_request_copy(self) -> None:
        """
        Test that a copied request keeps the options, and that changing
        the copy's options leaves the original's alone.
        """
        request = RequestOptions(retry_safe=True).apply(Request(URL, "POST"))
        copy = request.copy(method="PUT")
        self.assertIs(RequestOptions.of(copy).retry_safe, True)

        RequestOptions(retry_safe=False).apply(copy)
        self.assertIs(RequestOptions.of(request).retry_safe, True)

    def test_immutable_and_keyword_only(self) -> None:
        """
        Test that options cannot be changed after creation (they are
        shared between requests) and take keyword arguments only (so
        fields can be added without breaking callers).
        """
        options = RequestOptions(retry_safe=True)
        with self.assertRaises(dataclasses.FrozenInstanceError):
            options.retry_safe = False  # type: ignore[misc]  # ty: ignore[invalid-assignment]
        # Any: the call is wrong on purpose, and each checker words its
        # complaint differently
        untyped: Any = RequestOptions
        with self.assertRaises(TypeError):
            untyped(True)

    def test_repr_shows_what_is_decided(self) -> None:
        """
        Test that the repr leaves out undecided fields.
        """
        self.assertEqual(repr(RequestOptions()), "RequestOptions()")
        self.assertEqual(
            repr(RequestOptions(retry_safe=False)), "RequestOptions(retry_safe=False)"
        )

    def test_foreign_value_under_the_key_is_ignored(self) -> None:
        """
        Test that something else stored under the meta key reads as "no
        options" and is replaced by apply().
        """
        request = Request(URL, meta={"action0-client": "not options"})
        self.assertEqual(RequestOptions.of(request), RequestOptions())
        RequestOptions(retry_safe=True).apply(request)
        self.assertIs(RequestOptions.of(request).retry_safe, True)

    def test_body_options_merge_independently(self) -> None:
        """
        Test that the body mode and its spool settings can come from
        different places: each decided field survives the merge.
        """
        request = Request(URL)
        RequestOptions(body=BodyMode.SPOOL, spool_max_memory=0).apply(request)
        RequestOptions(spool_dir="/var/tmp", retry_safe=True).apply(request)
        RequestOptions(body=BodyMode.STREAM).apply(request)

        options = RequestOptions.of(request)
        self.assertIs(options.body, BodyMode.STREAM)
        self.assertEqual(options.spool_max_memory, 0)
        self.assertEqual(options.spool_dir, "/var/tmp")
        self.assertIs(options.retry_safe, True)
        self.assertEqual(
            repr(options),
            "RequestOptions(body=<BodyMode.STREAM: 'stream'>, spool_max_memory=0,"
            " spool_dir='/var/tmp', retry_safe=True)",
        )

    def test_auth_option(self) -> None:
        """
        Test the opt-out of authentication: undecided by default, and
        merged like every other field.
        """
        request = Request("https://api.example.com/public")
        self.assertIsNone(RequestOptions.of(request).auth)
        RequestOptions(auth=False).apply(request)
        RequestOptions(retry_safe=True).apply(request)
        self.assertEqual(
            repr(RequestOptions.of(request)), "RequestOptions(retry_safe=True, auth=False)"
        )

    def test_negative_spool_memory_is_refused(self) -> None:
        """
        Test that a nonsensical threshold fails where it is written, not
        on the first response.
        """
        with self.assertRaises(ValueError):
            RequestOptions(spool_max_memory=-1)


class TimeoutTestCase(unittest.TestCase):
    """
    tests for :py:class:`action0.client.options.Timeout` and for how
    request options carry one
    """

    def test_nothing_is_decided_by_default(self) -> None:
        """
        Test the empty timeout and the repr, which shows what is
        decided.
        """
        timeout = Timeout()
        self.assertEqual((timeout.connect, timeout.read, timeout.total), (None, None, None))
        self.assertEqual(repr(timeout), "Timeout()")
        self.assertEqual(repr(Timeout(connect=3, read=4.5)), "Timeout(connect=3, read=4.5)")
        self.assertEqual(repr(Timeout(total=math.inf)), "Timeout(total=inf)")

    def test_parts_are_keyword_only_and_frozen(self) -> None:
        """
        Test that the parts have to be named (three bare numbers would
        be a riddle) and cannot be changed afterwards.
        """
        with self.assertRaises(TypeError):
            Timeout(3, 4.5)  # type: ignore[call-arg]  # ty: ignore[too-many-positional-arguments]
        timeout = Timeout(read=1)
        with self.assertRaises(dataclasses.FrozenInstanceError):
            timeout.read = 2  # type: ignore[misc]  # ty: ignore[invalid-assignment]
        self.assertEqual(Timeout(read=1), Timeout(read=1.0))
        self.assertEqual(len({Timeout(read=1), Timeout(read=1)}), 1)

    def test_parts_must_be_positive_numbers(self) -> None:
        """
        Test what a part may be: a positive number, also infinity —
        nothing else.
        """
        for bad in (0, -1, -0.5, math.nan):
            with self.subTest(value=bad):
                with self.assertRaisesRegex(ValueError, "must be greater than 0"):
                    Timeout(read=bad)
        for bad_type in ("3", True, [1]):
            with self.subTest(value=bad_type):
                with self.assertRaisesRegex(TypeError, "must be a number of seconds"):
                    Timeout(connect=cast("Any", bad_type))
        self.assertEqual(Timeout(connect=1, read=0.001, total=math.inf).total, math.inf)

    def test_over_completes_part_by_part(self) -> None:
        """
        Test laying a more specific timeout over a more general one:
        decided parts win, undecided ones are filled in — and infinity
        is a decision.
        """
        default = Timeout(connect=3, read=4.5)
        self.assertEqual(Timeout(read=30).over(default), Timeout(connect=3, read=30))
        self.assertEqual(Timeout().over(default), default)
        self.assertEqual(Timeout(total=10).over(default), Timeout(connect=3, read=4.5, total=10))
        self.assertEqual(
            Timeout(read=math.inf).over(Timeout(read=5, total=9)),
            Timeout(read=math.inf, total=9),
        )
        # neither side is changed
        self.assertEqual(default, Timeout(connect=3, read=4.5))

    def test_options_carry_a_timeout(self) -> None:
        """
        Test the request option: undecided by default, shown in the
        repr.
        """
        request = Request(URL)
        self.assertIsNone(RequestOptions.of(request).timeout)
        RequestOptions(timeout=Timeout(read=30)).apply(request)
        self.assertEqual(RequestOptions.of(request).timeout, Timeout(read=30))
        self.assertEqual(
            repr(RequestOptions.of(request)), "RequestOptions(timeout=Timeout(read=30))"
        )

    def test_applying_merges_timeouts_part_by_part(self) -> None:
        """
        Test options applied one after the other — an operation's, then
        the caller's: the later timeout replaces the parts it sets and
        keeps the others, like the options themselves merge field by
        field.
        """
        request = Request(URL)
        RequestOptions(timeout=Timeout(read=30), retry_safe=True).apply(request)
        RequestOptions(timeout=Timeout(connect=1)).apply(request)
        options = RequestOptions.of(request)
        self.assertEqual(options.timeout, Timeout(connect=1, read=30))
        self.assertTrue(options.retry_safe)

        RequestOptions(timeout=Timeout(read=5, total=60)).apply(request)
        self.assertEqual(RequestOptions.of(request).timeout, Timeout(connect=1, read=5, total=60))
        # options without a timeout leave it alone
        RequestOptions(cacheable=False).apply(request)
        self.assertEqual(RequestOptions.of(request).timeout, Timeout(connect=1, read=5, total=60))
