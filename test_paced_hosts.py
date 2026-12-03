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

    def test_repeated_loss_inside_one_datestamp_raises(self):
        for lose in ((2, 5), (1, 3)):
            with self.subTest(lose=lose), self.assertRaises(R.requests.exceptions.ConnectionError):
                walk(FakeDelft(records(100, same_second=True), lose))

    def test_an_ignored_until_raises(self):
        server = FakeDelft(records(100), lose_pages=(2,))
        get = server.get
        server.get = lambda m, url, **kw: get(m, url.replace("&until=", "&ignored="), **kw)
        with self.assertRaises(R.requests.exceptions.ConnectionError):
            walk(server)

    def test_a_changed_page_size_raises(self):
        with patch.dict(R.EMPTY_404_HOSTS, {"oai.tudelft.nl": 50}), self.assertRaises(R.requests.exceptions.ConnectionError):
            walk(FakeDelft(records(100)))

    def test_self_closing_empty_list(self):
        self.assertTrue(R.EMPTY_OAI_LIST_RE.search(b'<OAI-PMH xmlns="x"><request/><ListRecords/></OAI-PMH>'))

    def test_two_lost_tokens(self):
        self.check(200, lose_pages=(2, 6))

    def test_many_records_of_one_second(self):
        self.check(95, lose_pages=(2,), same_second=True)

    def test_an_exact_multiple_of_a_page_in_one_second_raises(self):
        with self.assertRaises(R.requests.exceptions.ConnectionError):  # the named shortcut: the end can't be told from a lost token
            walk(FakeDelft(records(100, same_second=True)))

    def test_an_empty_window_gives_nothing(self):
        self.assertEqual(walk(FakeDelft(records(5)), **{"from": "2030-01-01T00:00:00Z"}), [])

    def test_other_hosts_still_fail_on_404(self):
        with self.assertRaises(R.requests.exceptions.HTTPError), patch.object(R, "EMPTY_404_HOSTS", {}):
            walk(FakeDelft([]))


class LostList(unittest.TestCase):
    """A list that answers noRecordsMatch on a token before giving its completeListSize (Theseus, 3 Dec 2026)."""

    @staticmethod
    def _walk(host, size, pages):
        class Server:
            calls = 0

            def get(self, method, url, **kw):
                Server.calls += 1
                n = Server.calls
                if n <= pages:
                    body = (f"<ListRecords><record><header><identifier>id{n}</identifier><datestamp>2026-11-0{n}T00:00:00Z"
                            f"</datestamp></header><metadata><dc><title>T</title></dc></metadata></record>"
                            f'<resumptionToken completeListSize="{size}" cursor="{n - 1}">t{n}</resumptionToken></ListRecords>')
                else:
                    body = '<error code="noRecordsMatch">No matches for the query</error>'
                r = R.requests.Response()
                r.status_code, r.url = 200, url
                r._content = (f'<?xml version="1.0"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">'
                              f'<request verb="ListRecords"/>{body}</OAI-PMH>').encode()
                return r
        with patch.object(R, "_tls_tolerant_request", Server().get), patch.object(R, "host_rate_limiter", R.HostRateLimiter()), \
                patch.object(R, "sleep", lambda s: None):
            R.host_rate_limiter._slow = {}
            sickle = R._get_my_sickle(f"https://{host}/server/oai/request")
            sickle.max_retries = 1
            return [r.header.identifier for r in sickle.ListRecords(metadataPrefix="oai_dc")]

    def test_paced_host_raises(self):
        with self.assertRaises(ConnectionError):
            self._walk("www.theseus.fi", 5, 2)

    def test_other_host_warns_and_keeps_the_old_reading(self):
        with self.assertLogs("harvester.lost_list", "WARNING"), self.assertRaises(R.NoRecordsMatch):
            self._walk("repo.example.org", 5, 2)

    def test_a_list_that_gave_everything_ends_as_before(self):
        with self.assertRaises(R.NoRecordsMatch):
            self._walk("www.theseus.fi", 2, 2)


class Pacing(unittest.TestCase):
    def test_interval_holds_after_a_403_and_one_harvest_at_a_time(self):
        limiter = R.HostRateLimiter()
        self.assertEqual(limiter._slow["oai.tudelft.nl"], 20.0)
        self.assertEqual([limiter.mark_slow(URL), limiter.mark_slow(URL)], [40.0, 40.0])
        sem = limiter.get_semaphore(URL)
        self.assertTrue(sem.acquire(blocking=False))
        self.assertFalse(sem.acquire(blocking=False))
        self.assertEqual(limiter.mark_slow("https://example.org/oai"), R.SLOW_HOST_INTERVAL)
        self.assertEqual(limiter.mark_slow("https://example.org/oai"), 2 * R.SLOW_HOST_INTERVAL)

    def test_theseus_is_paced_too(self):
        self.assertEqual(R.HostRateLimiter()._slow["www.theseus.fi"], 5.0)

    @staticmethod
    def _walk_pieces(url, first, last):
        from types import SimpleNamespace
        from test_harvest_checkpoint import FakeDb
        server = FakeServer([("a", "2026-11-21T05:00:00Z"), ("b", "2026-11-20T23:59:59Z")])
        state = SimpleNamespace(id="t", pmh_url=url, pmh_set="thesis", metadata_prefix="oai_dc", harvest_in_pieces=True,
                                most_recent_date_harvested=first, fetch_via_zyte=False, error=None)
        saved = []
        with patch.object(R.EndpointHarvester, "detect_date_format", lambda self: SECONDS), \
                patch.object(R, "_get_my_sickle", lambda *a, **k: SimpleNamespace(deadline=None)), \
                patch.object(R.EndpointHarvester, "_make_oai_request", lambda self, s, **kw: server.request(self, s, **kw)), \
                patch.object(R.EndpointHarvester, "save_batch",
                             lambda self, c, b, n, recs, key, folder=None: saved.extend(r.header.identifier for r in recs)):
            R.EndpointHarvester(state, FakeDb()).harvest("bucket", first=first, last=last)
        return [c[:2] for c in server.calls], sorted(saved), state.harvest_in_pieces

    def test_pieces_go_by_30_days(self):
        self.assertEqual(self._walk_pieces(URL, datetime(2026, 9, 1), date(2026, 11, 22)),
                         ([("2026-09-01T00:00:00Z", "2026-09-30T23:59:59Z"), ("2026-10-01T00:00:00Z", "2026-10-30T23:59:59Z"),
                           ("2026-10-31T00:00:00Z", "2026-11-22T23:59:59Z")], ["a", "b"], False))

    def test_theseus_pieces_go_by_day(self):
        self.assertEqual(self._walk_pieces("https://www.theseus.fi/server/oai/request", datetime(2026, 11, 20), date(2026, 11, 21)),
                         ([("2026-11-20T00:00:00Z", "2026-11-20T23:59:59Z"), ("2026-11-21T00:00:00Z", "2026-11-21T23:59:59Z")],
                          ["a", "b"], False))


if __name__ == "__main__":
    unittest.main()
