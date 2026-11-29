import unittest

from action0.client._redact import redacted_url
from action0.client._redact import scrubbed
from action0.client._redact import secret_values
from action0.req import Request
from action0.url import Url


class RedactedUrlTestCase(unittest.TestCase):
    """
    tests for :py:func:`action0.client._redact.redacted_url`
    """

    def test_password_and_secret_params_are_masked(self) -> None:
        """
        Test that the URL is shown like in the repr() of a request.
        """
        url = Url("https://user:hunter2@api.example.com/v2?api_key=SECRET&page=2")
        self.assertEqual(
            redacted_url(url), "https://user:***@api.example.com/v2?api_key=***&page=2"
        )

    def test_urls_without_secrets_are_shown_as_they_are(self) -> None:
        """
        Test plain, relative and empty URLs.
        """
        for written in ("https://api.example.com/v1", "/v2", "api/v1", ""):
            with self.subTest(url=written):
                self.assertEqual(redacted_url(Url(written)), written)


class ScrubbedTestCase(unittest.TestCase):
    """
    tests for :py:func:`action0.client._redact.scrubbed`
    """

    def test_every_spelling_of_a_secret_is_replaced(self) -> None:
        """
        Test that a secret is found as it is written in the URL, decoded
        and encoded from scratch — in the query, the fragment and the
        password.
        """
        request = Request("https://u:p%40ss@h/x?api_key=a%20b&q=1#access_token=FR4G")

        text = scrubbed(
            "https://u:p%40ss@h/x?api_key=a%20b&q=1 | a b | a+b | p@ss | FR4G", request
        )

        self.assertEqual(text, "https://u:***@h/x?api_key=***&q=1 | *** | a+b | *** | ***")

    def test_a_longer_secret_is_replaced_before_its_part(self) -> None:
        """
        Test that one secret being the beginning of another leaves
        nothing of the longer one behind.
        """
        request = Request("https://h/x?key=abc&token=abcdef")
        self.assertEqual(secret_values(request), ["abcdef", "abc"])
        self.assertEqual(scrubbed("abcdef abc", request), "*** ***")

    def test_a_request_without_secrets_changes_nothing(self) -> None:
        """
        Test that ordinary parameters (and empty secret values) are left
        alone.
        """
        request = Request("https://h/x?page=2&token=")
        self.assertEqual(secret_values(request), [])
        self.assertEqual(scrubbed("page=2 failed", request), "page=2 failed")

    def test_the_request_s_own_secret_params_apply(self) -> None:
        """
        Test that a request that names more secret parameters gets them
        scrubbed as well.
        """
        request = Request("https://h/x?session=S3SS")
        request.secret_params = frozenset({"session"})
        self.assertEqual(scrubbed("session=S3SS", request), "session=***")
