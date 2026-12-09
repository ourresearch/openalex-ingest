"""Offline tests for award_monthly: python -m unittest -v test_award_monthly."""
from pathlib import Path
import subprocess
import sys
import unittest

import award_monthly as m


class Result:
    def __init__(self, code):
        self.returncode = code


class AwardMonthlyTests(unittest.TestCase):
    def test_every_fetcher_runs_in_order_with_the_flag(self):
        calls = []
        m.main(["--scheduled"], run=lambda cmd: calls.append(cmd) or Result(0))
        self.assertEqual(calls, [[sys.executable, "-m", f, "--scheduled"] for f in m.FETCHERS])

    def test_one_failure_does_not_stop_the_others_and_is_named(self):
        calls = []

        def run(cmd):
            calls.append(cmd[2])
            return Result(1 if cmd[2] == "gates_awards" else 0)
        with self.assertRaisesRegex(SystemExit, r"failed \['gates_awards'\]; the others ran"):
            m.main(["--scheduled"], run=run)
        self.assertEqual(calls, list(m.FETCHERS))

    def test_each_fetcher_is_an_award_module_that_takes_scheduled(self):
        for name in m.FETCHERS:
            source = Path(name + ".py").read_text()
            self.assertIn("run(", source, name)                     # award_fetch.run: --scheduled runs on UTC day 1 only
            self.assertIn('if __name__ == "__main__":', source, name)

    def test_scheduled_on_a_day_other_than_1_uploads_nothing(self):
        # the real modules, as the trigger runs them: on any day but the 1st each prints "not due" and exits 0
        from datetime import datetime, timezone
        if datetime.now(timezone.utc).day == 1:
            self.skipTest("day 1: --scheduled would fetch")
        for name in m.FETCHERS:
            out = subprocess.run([sys.executable, "-m", name, "--scheduled"], capture_output=True, text=True, timeout=120)
            self.assertEqual(out.returncode, 0, out.stderr[-500:])
            self.assertIn("not due", out.stdout)


if __name__ == "__main__":
    unittest.main()
