"""Offline checks for hosts with a Crawl-delay and for TU Delft's lost-token answer (oxjob #2380):
python -m unittest -v test_paced_hosts. No network, S3 or database."""
from datetime import date, datetime
import os
import unittest
from unittest.mock import patch

os.environ.setdefault("SOURCES_DATABASE_URL", "postgresql://test:test@127.0.0.1:1/test")

import repositories as R
from test_harvest_pieces import FakeServer, SECONDS

URL = "https://oai.tudelft.nl/"
PAGE = 20


class FakeDelft:
    """oai.tudelft.nl's ListRecords: newest first, 20 a page, a token after every page (the last too), and one answer (HTTP 404,
    an empty list) for an empty window, the end of a list and a token it doesn't know. lose_after: tokens lost once, by page."""

    def __init__(self, records, lose_pages=()):
        self.records = sorted(records, key=lambda r: r[1], reverse=True)
        self.lose_pages, self.tokens, self.calls = set(lose_pages), {}, []

    def get(self, method, url, **kw):
        q = dict(p.split("=", 1) for p in url.split("?", 1)[1].split("&"))
        self.calls.append(q)
        if "resumptionToken" in q:
            rows = self.tokens.pop(q["resumptionToken"], [])
        else:
            rows = [r for r in self.records if q.get("from", "") <= r[1] <= q.get("until", "9")]
        page, rest = rows[:PAGE], rows[PAGE:]
        body = "".join(f"<record><header><identifier>{i}</identifier><datestamp>{d}</datestamp></header><metadata><dc><title>T</title></dc></metadata></record>"
                       for i, d in page)
        if page:
            token = f"t{len(self.calls)}"
            if len(self.calls) not in self.lose_pages:
                self.tokens[token] = rest
            body += f"<resumptionToken>{token}</resumptionToken>"
        r = R.requests.Response()
        r.status_code, r.url = (200 if page else 404), url
        r._content = (f'<?xml version="1.0"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><request verb="ListRecords"/>'
                      f"<ListRecords>{body}</ListRecords></OAI-PMH>").encode()
        return r


def walk(server, **args):
    with patch.object(R, "_tls_tolerant_request", server.get), patch.object(R, "host_rate_limiter", R.HostRateLimiter()), \
            patch.dict(R.PACED_HOSTS, clear=True), patch.object(R, "sleep", lambda s: None):
        R.host_rate_limiter._slow = {}
        sickle = R._get_my_sickle(URL)
        sickle.max_retries = 1
        return [r.header.identifier for r in sickle.ListRecords(metadataPrefix="oai_dc", **args)]


def records(n, same_second=False):
    return [(f"id{i:04d}", f"2026-01-01T{i // 3600 * (not same_second):02d}:{i // 60 % 60 * (not same_second):02d}:"
                           f"{i % 60 * (not same_second):02d}Z") for i in range(n)]


class LostTokens(unittest.TestCase):
    def check(self, n, lose_pages=(), **kw):
        recs = records(n, **kw)
        server = FakeDelft(recs, lose_pages)
        got = walk(server)
        self.assertEqual(set(got), {i for i, _ in recs})
        return server, got

    def test_every_list_length_is_read_whole(self):
        for n in (1, 19, 20, 21, 40, 41, 100):
            with self.subTest(n=n):
                self.check(n)

    def test_a_short_last_page_costs_no_extra_request(self):
        self.assertEqual(len(self.check(41)[0].calls), 4)  # 3 pages and the empty one

    def test_a_lost_token_resumes_from_the_last_record(self):
        server, got = self.check(100, lose_pages=(2,))
        self.assertIn("until", server.calls[3])

    def test_two_lost_tokens(self):
        self.check(200, lose_pages=(2, 6))

    def test_many_records_of_one_second(self):
        self.check(100, lose_pages=(2,), same_second=True)

    def test_an_empty_window_gives_nothing(self):
        self.assertEqual(walk(FakeDelft(records(5)), **{"from": "2030-01-01T00:00:00Z"}), [])

    def test_other_hosts_still_fail_on_404(self):
        with self.assertRaises(R.requests.exceptions.HTTPError), patch.object(R, "EMPTY_404_HOSTS", set()):
            walk(FakeDelft([]))


class Pacing(unittest.TestCase):
    def test_interval_holds_after_a_403_and_one_harvest_at_a_time(self):
        limiter = R.HostRateLimiter()
        self.assertEqual(limiter._slow["oai.tudelft.nl"], 20.0)
        self.assertEqual(limiter.mark_slow(URL), 20.0)
        sem = limiter.get_semaphore(URL)
        self.assertTrue(sem.acquire(blocking=False))
        self.assertFalse(sem.acquire(blocking=False))
        self.assertEqual(limiter.mark_slow("https://example.org/oai"), R.SLOW_HOST_INTERVAL)
        self.assertEqual(limiter.mark_slow("https://example.org/oai"), 2 * R.SLOW_HOST_INTERVAL)

    def test_pieces_go_by_day(self):
        from types import SimpleNamespace
        from test_harvest_checkpoint import FakeDb
        server = FakeServer([("a", "2026-11-21T05:00:00Z"), ("b", "2026-11-20T23:59:59Z")])
        state = SimpleNamespace(id="t", pmh_url=URL, pmh_set="thesis", metadata_prefix="oai_dc", harvest_in_pieces=True,
                                most_recent_date_harvested=datetime(2026, 11, 20), fetch_via_zyte=False, error=None)
        saved = []
        with patch.object(R.EndpointHarvester, "detect_date_format", lambda self: SECONDS), \
                patch.object(R, "_get_my_sickle", lambda *a, **k: SimpleNamespace(deadline=None)), \
                patch.object(R.EndpointHarvester, "_make_oai_request", lambda self, s, **kw: server.request(self, s, **kw)), \
                patch.object(R.EndpointHarvester, "save_batch",
                             lambda self, c, b, n, recs, key, folder=None: saved.extend(r.header.identifier for r in recs)):
            R.EndpointHarvester(state, FakeDb()).harvest("bucket", first=datetime(2026, 11, 20), last=date(2026, 11, 22))
        self.assertEqual([c[:2] for c in server.calls],
                         [(f"2026-11-{d}T00:00:00Z", f"2026-11-{d}T23:59:59Z") for d in (20, 21, 22)])
        self.assertEqual(sorted(saved), ["a", "b"])
        self.assertFalse(state.harvest_in_pieces)


if __name__ == "__main__":
    unittest.main()
