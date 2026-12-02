import contextlib
import io
import runpy
import unittest
from pathlib import Path

EXAMPLES = Path(__file__).parents[3] / "examples"


class SigV4ExampleTestCase(unittest.TestCase):
    """
    tests for ``examples/sigv4.py`` — the guide points to it as a
    complete signer, so it has to stay one
    """

    def test_signer_matches_the_published_test_vectors(self) -> None:
        """
        Test the example's own checks: its signatures for requests of
        the AWS Signature Version 4 test suite, the canonical query on
        the wire and the use through an auth backend. (The example
        asserts them itself; here it is run.)
        """
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            runpy.run_path(str(EXAMPLES / "sigv4.py"), run_name="__main__")
        lines = output.getvalue().splitlines()
        self.assertEqual(
            lines[:3],
            [
                "get-vanilla: signature matches",
                "get-vanilla-query-order-key-case: signature matches",
                "post-x-www-form-urlencoded: signature matches",
            ],
        )
        self.assertIn("query as sent: limit=5&q=two%20words", lines)
        self.assertEqual(lines[-1], "answer: signed and delivered")
