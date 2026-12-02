"""
The Twisted backend against a real server, on a real reactor: what the
tests with fakes (``test_twisted.py``) cannot show — that the read
timeout, the pause for a slow consumer and the dropping of a connection
reach the socket.

A reactor cannot be started twice in one process, so the scenarios run
in a process of their own (``twisted_live.py``), all at the same time,
once for the whole class; each test looks at one outcome. The timings
are those of the timeout suite: a wait that must succeed is several
times shorter than its limit, one that must fail several times longer.
"""

import json
import subprocess
import sys
import unittest
from pathlib import Path
from typing import Any
from typing import ClassVar

SCRIPT = Path(__file__).with_name("twisted_live.py")

BODY = "abcdefghij"
"""What the script's server answers with on its slow paths."""

READ = 0.3
"""The read timeout the script uses."""

SILENCE = 1.0
"""How long its server says nothing where it is silent."""

BIG = 8 * 1024 * 1024
"""The size of the body of the backpressure scenario."""

BUFFER = 65536
"""The ``stream_buffer`` of that scenario — also the most one read of
the transport delivers."""


class TwistedLiveTestCase(unittest.TestCase):
    """
    :py:class:`~action0.client.backends.twisted.TwistedBackend` on real
    connections
    """

    outcomes: ClassVar[dict[str, Any]]

    @classmethod
    def setUpClass(cls) -> None:
        finished = subprocess.run(
            [sys.executable, str(SCRIPT)], capture_output=True, text=True, timeout=60
        )
        if finished.returncode != 0 or not finished.stdout.strip():
            raise AssertionError(f"the scenarios did not run:\n{finished.stderr}")
        cls.outcomes = json.loads(finished.stdout.strip().splitlines()[-1])

    def assert_timed_out(self, name: str) -> None:
        """
        Check that a scenario ended with a timeout — at the read
        timeout, not when the server's silence was over.

        :param name: the scenario
        """
        outcome = self.outcomes[name]
        self.assertEqual(outcome.get("error"), "TimeoutError", outcome)
        self.assertGreaterEqual(outcome["elapsed"], READ * 0.9)
        self.assertLess(outcome["elapsed"], SILENCE)

    def test_bodies_arrive_in_every_mode(self) -> None:
        """
        Test the plain case first: a response read with a read timeout
        in force, preloaded, spooled and streamed.
        """
        for mode in ("preload", "spool", "stream"):
            with self.subTest(mode=mode):
                self.assertEqual(self.outcomes[f"plain_{mode}"].get("value"), BODY)

    def test_read_ends_the_wait_for_the_headers(self) -> None:
        """
        Test a server that takes too long to start answering.
        """
        self.assert_timed_out("late_headers")

    def test_read_is_counted_from_the_end_of_an_upload(self) -> None:
        """
        Test the same for a request with a body: the wait begins when
        the body has been written — which the real write loop reports.
        """
        self.assert_timed_out("late_after_upload")

    def test_read_ends_a_silence_in_the_body(self) -> None:
        """
        Test a server that falls silent in the middle of the body, in
        every body mode.
        """
        for mode in ("preload", "spool", "stream"):
            with self.subTest(mode=mode):
                self.assert_timed_out(f"stall_{mode}")

    def test_read_lets_a_slow_but_steady_body_through(self) -> None:
        """
        Test that the read timeout is about silence, not duration: a
        body that takes longer than the timeout in total, but never
        pauses for that long, arrives.
        """
        for mode in ("preload", "spool", "stream"):
            with self.subTest(mode=mode):
                outcome = self.outcomes[f"trickle_{mode}"]
                self.assertEqual(outcome.get("value"), BODY, outcome)
                self.assertGreater(outcome["elapsed"], READ)

    def test_a_slow_consumer_holds_the_server_back(self) -> None:
        """
        Test a streamed body of 8 MiB read by a consumer that falls far
        behind: all of it arrives, and never more than the buffer (plus
        the one read that fills it) waits in memory.
        """
        outcome = self.outcomes["backpressure"]["value"]
        self.assertEqual(outcome["total"], BIG)
        self.assertLessEqual(outcome["peak"], 2 * BUFFER)

    def test_closing_a_stream_drops_the_connection(self) -> None:
        """
        Test a streamed body that is closed after its first chunk: the
        server finds the client gone instead of sending on.
        """
        self.assertIs(self.outcomes["abandoned"].get("value"), True)

    def test_a_total_drops_the_connection_too(self) -> None:
        """
        Test a total that ends while a body is read into memory or into
        a spool: the send fails with a timeout — and the download does
        not go on behind its back.
        """
        for mode in ("preload", "spool"):
            with self.subTest(mode=mode):
                outcome = self.outcomes[f"total_{mode}"]["value"]
                self.assertEqual(outcome, {"error": "TimeoutError", "gone": True})
