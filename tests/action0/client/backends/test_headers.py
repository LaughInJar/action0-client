import unittest

from action0.client.backends._headers import clean_headers
from action0.client.backends._headers import clean_value
from action0.req import Headers


class CleanValueTestCase(unittest.TestCase):
    """
    tests for the cleanup of response header values
    """

    def test_plain_values_are_untouched(self) -> None:
        """
        Test that an ordinary value is returned as it is.
        """
        self.assertEqual(clean_value("text/html; charset=utf-8"), "text/html; charset=utf-8")
        self.assertEqual(clean_value(""), "")

    def test_folded_values_are_unfolded(self) -> None:
        """
        Test that every line fold becomes one space, whatever the line
        break and however much whitespace continues the line.
        """
        self.assertEqual(clean_value("first\r\n second"), "first second")
        self.assertEqual(clean_value("first\n\t  second\r\n third"), "first second third")

    def test_stray_control_characters_become_spaces(self) -> None:
        """
        Test that a line break without a continuation and a NUL are
        replaced, so that nothing ``Headers`` refuses is left.
        """
        self.assertEqual(clean_value("a\rb\nc\x00d"), "a b c d")

    def test_cleaned_lines_are_accepted_by_headers(self) -> None:
        """
        Test the lines as a whole: names and order are kept, and
        ``Headers`` takes the result.
        """
        lines = clean_headers([("X-A", "1"), ("X-Folded", "a\r\n b"), ("X-A", "2\x00")])
        self.assertEqual(lines, [("X-A", "1"), ("X-Folded", "a b"), ("X-A", "2 ")])
        headers = Headers(lines)
        self.assertEqual(headers.get_all("X-A"), ["1", "2 "])
