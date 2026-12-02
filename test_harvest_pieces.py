"""Offline checks for walking a long window in pieces (oxjob #2380/#2627: LA Referencia's walk never finished and never
moved its checkpoint): python -m unittest -v test_harvest_pieces. No network, S3 or database."""
from datetime import date, datetime
import os
from types import SimpleNamespace
import unittest
from unittest.mock import patch

os.environ.setdefault("SOURCES_DATABASE_URL", "postgresql://test:test@127.0.0.1:1/test")

import repositories as R
from test_harvest_checkpoint import FakeDb, FakeFeed, rec

SECONDS = "%Y-%m-%dT%H:%M:%SZ"
# LA Referencia's order (2 Dec 2026): 24 Nov and 15 Oct interleaved record by record.
POOL = [("a", "2026-11-24T09:13:05Z"), ("b", "2026-10-15T22:31:40Z"), ("c", "2026-11-24T19:20:46Z"),
        ("d", "2026-11-24T09:02:21Z"), ("e", "2026-10-15T21:05:00Z"), ("f", "2026-11-24T10:40:37Z")]


class FakeServer:
    """Answers each ListRecords with the pool's records inside [from, until], in pool order."""

    def __init__(self, pool, fail_from=None, extra=None):
        self.pool, self.fail_from, self.extra = pool, fail_from, extra or {}
        self.calls = []

    def request(self, harvester, sickle, **kw):
        frm, until = kw.get("from"), kw.get("until")
        self.calls.append((frm, until, harvester.state.most_recent_date_harvested))
        if frm == self.fail_from:
            raise R.requests.exceptions.ConnectionError("connection reset")
        recs = [rec(i, d) for i, d in self.pool if frm <= d[:len(frm)] and d[:len(until)] <= until]
        recs += [rec(i, d) for i, d in self.extra.get(frm, [])]
        if not recs:
            raise R.NoRecordsMatch("noRecordsMatch")
        return FakeFeed(recs)


def harvest(server, checkpoint, first, last, in_pieces=False, date_format=SECONDS, switch_after=R.PIECE_AFTER_SECONDS):
    state = SimpleNamespace(id="test-endpoint", pmh_url="https://example.org/oai", pmh_set=None,
                            metadata_prefix="oai_dc", most_recent_date_harvested=checkpoint,
                            fetch_via_zyte=False, error=None, harvest_in_pieces=in_pieces)
    saved = []

    def save_batch(self, s3_client, s3_bucket, batch_number, records, date_key, folder=None):
        saved.extend((date_key, r.header.identifier) for r in records)
        return date_key

    error = None
    with patch.object(R.EndpointHarvester, "detect_date_format", lambda self: date_format), \
            patch.object(R, "_get_my_sickle", lambda *a, **k: SimpleNamespace(deadline=None)), \
            patch.object(R.EndpointHarvester, "_make_oai_request", lambda self, sickle, **kw: server.request(self, sickle, **kw)), \
            patch.object(R.EndpointHarvester, "save_batch", save_batch), \
            patch.object(R, "PIECE_AFTER_SECONDS", switch_after):
        try:
            R.EndpointHarvester(state, FakeDb()).harvest("bucket", first=first, last=last)
        except Exception as e:  # noqa: BLE001 - the test inspects it
            error = e
    return state, saved, error


CHECKPOINT = datetime(2026, 10, 6)
LAST = date(2026, 11, 25)


class RunStart(unittest.TestCase):
    def test_a_day_before_the_checkpoint_unless_in_pieces(self):
        self.assertIsNone(R.run_start(None))
        self.assertEqual(R.run_start(datetime(2026, 11, 24, 13)), date(2026, 11, 23))
        self.assertEqual(R.run_start(datetime(2026, 11, 24, 13), in_pieces=True), datetime(2026, 11, 24, 13))


class LongWalk(unittest.TestCase):
    def test_a_walk_that_finishes_in_time_is_unchanged(self):
        server = FakeServer(POOL)
        state, saved, err = harvest(server, CHECKPOINT, R.run_start(CHECKPOINT), LAST)
        self.assertIsNone(err)
        self.assertEqual(len(server.calls), 1)
        self.assertFalse(state.harvest_in_pieces)
        self.assertEqual(state.most_recent_date_harvested, datetime(2026, 11, 25))  # out of order: the window's end

    def test_a_long_walk_is_walked_again_hour_by_hour(self):
        server = FakeServer(POOL)
        state, saved, err = harvest(server, CHECKPOINT, R.run_start(CHECKPOINT), LAST, switch_after=-1)
        self.assertIsNone(err)
        whole, pieces = server.calls[0], server.calls[1:]
        self.assertEqual(whole[:2], ("2026-10-05T00:00:00Z", "2026-11-25T00:00:00Z"))
        self.assertEqual(pieces[0][:2], ("2026-10-05T00:00:00Z", "2026-10-05T00:59:59Z"))
        self.assertEqual(pieces[-1][:2], ("2026-11-25T23:00:00Z", "2026-11-25T23:59:59Z"))
        self.assertEqual(len(pieces), 52 * 24)
        self.assertEqual({i for _, i in saved}, {i for i, _ in POOL})
        self.assertTrue(all(cp >= CHECKPOINT for _, _, cp in pieces))  # never moved back to the window's start
        self.assertFalse(state.harvest_in_pieces)
        self.assertEqual(state.most_recent_date_harvested, datetime(2026, 11, 26))

    def test_a_cut_walk_resumes_exactly_where_it_stopped(self):
        server = FakeServer(POOL, fail_from="2026-11-24T10:00:00Z")
        state, saved, err = harvest(server, CHECKPOINT, R.run_start(CHECKPOINT), LAST, switch_after=-1)
        self.assertIsInstance(err, R.requests.exceptions.ConnectionError)
        self.assertTrue(state.harvest_in_pieces)
        self.assertEqual(state.most_recent_date_harvested, datetime(2026, 11, 24, 10))

        server = FakeServer(POOL)
        start = R.run_start(state.most_recent_date_harvested, state.harvest_in_pieces)
        state, saved, err = harvest(server, state.most_recent_date_harvested, start, LAST, in_pieces=True)
        self.assertIsNone(err)
        self.assertEqual(server.calls[0][:2], ("2026-11-24T10:00:00Z", "2026-11-24T10:59:59Z"))  # no whole-window walk
        self.assertEqual({i for _, i in saved}, {"f", "c"})
        self.assertFalse(state.harvest_in_pieces)

    def test_a_record_outside_its_piece_does_not_move_the_checkpoint(self):
        # PMC mixes in records outside the window (#2111); a piece must not checkpoint on them
        server = FakeServer(POOL, fail_from="2026-11-24T10:00:00Z",
                            extra={"2026-11-24T09:00:00Z": [("z", "2026-11-30T08:00:00Z"), ("y", "2026-11-24T09:30:00Z")]})
        state, saved, err = harvest(server, datetime(2026, 11, 24, 9), datetime(2026, 11, 24, 9), LAST, in_pieces=True)
        self.assertIsNotNone(err)
        self.assertEqual(state.most_recent_date_harvested, datetime(2026, 11, 24, 10))
        self.assertIn(("2026-11-30", "z"), saved)

    def test_a_feed_dated_by_day_is_walked_day_by_day(self):
        pool = [("a", "2026-11-24"), ("b", "2026-11-23"), ("c", "2026-11-25")]
        server = FakeServer(pool)
        state, saved, err = harvest(server, datetime(2026, 11, 23), datetime(2026, 11, 23), LAST, in_pieces=True,
                                    date_format="%Y-%m-%d")
        self.assertIsNone(err)
        self.assertEqual([c[:2] for c in server.calls],
                         [("2026-11-23", "2026-11-23"), ("2026-11-24", "2026-11-24"), ("2026-11-25", "2026-11-25")])
        self.assertEqual(state.most_recent_date_harvested, datetime(2026, 11, 26))
        self.assertFalse(state.harvest_in_pieces)

    def test_an_undated_record_in_a_piece_is_filed_under_the_piece_day(self):
        server = FakeServer([], extra={"2026-11-24T09:00:00Z": [("u", None)]})
        state, saved, err = harvest(server, datetime(2026, 11, 24, 9), datetime(2026, 11, 24, 9), LAST, in_pieces=True)
        self.assertIsNone(err)
        self.assertIn(("2026-11-24", "u"), saved)

    def test_a_piece_never_walks_undated(self):
        class Refuses(FakeServer):
            def request(self, harvester, sickle, **kw):
                self.calls.append(kw)
                raise R.requests.exceptions.HTTPError("500 Server Error", response=SimpleNamespace(status_code=500))
        server = Refuses([])
        with patch.object(R.EndpointHarvester, "_answers_without_dates", lambda self, sickle, params: True):
            state, saved, err = harvest(server, datetime(2026, 11, 24, 9), datetime(2026, 11, 24, 9), LAST,
                                        in_pieces=True)
        self.assertIsInstance(err, R.requests.exceptions.HTTPError)
        self.assertEqual(len(server.calls), 1)
        self.assertTrue(state.harvest_in_pieces)
        self.assertEqual(state.most_recent_date_harvested, datetime(2026, 11, 24, 9))

    def test_a_first_harvest_is_never_switched(self):
        server = FakeServer(POOL)

        def request(harvester, sickle, **kw):
            server.calls.append(kw)
            return FakeFeed([rec(i, d) for i, d in POOL])
        server.request = request
        state, saved, err = harvest(server, None, None, LAST, switch_after=-1)
        self.assertIsNone(err)
        self.assertEqual(len(server.calls), 1)
        self.assertFalse(state.harvest_in_pieces)


if __name__ == "__main__":
    unittest.main()
