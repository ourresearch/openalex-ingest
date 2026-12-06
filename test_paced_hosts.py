"""Offline checks for hosts with a Crawl-delay and for TU Delft's lost-token answer (oxjob #2380):
python -m unittest -v test_paced_hosts. No network, S3 or database."""
from datetime import date, datetime
import hashlib
import os
import unittest
from unittest.mock import patch

os.environ.setdefault("SOURCES_DATABASE_URL", "postgresql://test:test@127.0.0.1:1/test")

import repositories as R
from test_harvest_pieces import FakeServer, SECONDS

URL = "https://oai.tudelft.nl/"
PAGE = 20


class FakeDelft:
    """oai.tudelft.nl's ListRecords: newest first (or in no order: scrambled), 20 a page, a token after every page (the last
    too), and one answer (HTTP 404, an empty list) for an empty window, the end of a list and a token it doesn't know.
    lose_pages: the tokens given with these calls (1-based) are lost. empty_after: every call after it gets an empty list."""

    def __init__(self, records, lose_pages=(), scrambled=False, empty_after=None):
        key = (lambda r: hashlib.md5(r[0].encode()).hexdigest()) if scrambled else (lambda r: r[1])
        self.records = sorted(records, key=key, reverse=True)
        self.lose_pages, self.tokens, self.calls, self.empty_after = set(lose_pages), {}, [], empty_after

    def get(self, method, url, **kw):
        q = dict(p.split("=", 1) for p in url.split("?", 1)[1].split("&"))
        self.calls.append(q)
        if self.empty_after is not None and len(self.calls) > self.empty_after:
            rows = []
        elif "resumptionToken" in q:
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


def walk(server, url=URL, **args):
    with patch.object(R, "_tls_tolerant_request", server.get), patch.object(R, "host_rate_limiter", R.HostRateLimiter()), \
            patch.object(R, "sleep", lambda s: None):
        sickle = R._get_my_sickle(url)
        sickle.max_retries = 1
        return [r.header.identifier for r in sickle.ListRecords(metadataPrefix="oai_dc", **args)]


def records(n, same_second=False):
    return [(f"id{i:04d}", f"2026-01-01T{i // 3600 * (not same_second):02d}:{i // 60 % 60 * (not same_second):02d}:"
                           f"{i % 60 * (not same_second):02d}Z") for i in range(n)]


class LostTokens(unittest.TestCase):
    def check(self, n, lose_pages=(), **kw):
        recs = records(n, **{k: v for k, v in kw.items() if k == "same_second"})
        server = FakeDelft(recs, lose_pages, **{k: v for k, v in kw.items() if k != "same_second"})
        got = walk(server)
        self.assertEqual(set(got), {i for i, _ in recs})
        self.assertTrue(all(c.get("until", "9") == "9" for c in server.calls if "resumptionToken" not in c))  # never re-dated
        return server, got

    def test_every_list_length_is_read_whole(self):
        for n in (1, 19, 20, 21, 40, 41, 100, 140):
            for scrambled in (False, True):
                with self.subTest(n=n, scrambled=scrambled):
                    self.check(n, scrambled=scrambled)

    def test_a_short_last_page_costs_no_extra_request(self):
        self.assertEqual(len(self.check(41)[0].calls), 4)  # 3 pages and the empty one

    def test_an_exact_multiple_of_a_page_is_walked_twice(self):
        server, got = self.check(40)
        self.assertEqual((len(server.calls), len(got)), (6, 40))  # 2 pages and the empty one, twice; nothing given twice

    def test_a_lost_token_is_made_good_by_the_second_walk(self):
        for scrambled in (False, True):
            with self.subTest(scrambled=scrambled):
                server, got = self.check(95, lose_pages=(2,), scrambled=scrambled)
                self.assertEqual(len(got), 95)

    def test_a_lost_token_in_an_exact_multiple_takes_a_third_walk(self):
        server, got = self.check(100, lose_pages=(2,))
        self.assertEqual((len(server.calls), len(got)), (3 + 6 + 6, 100))

    def test_walks_that_never_agree_raise(self):
        with self.assertRaises(R.requests.exceptions.ConnectionError):
            walk(FakeDelft(records(100), lose_pages=(2, 6, 11)))

    def test_a_list_that_comes_back_empty_raises(self):
        with self.assertRaises(R.requests.exceptions.ConnectionError):
            walk(FakeDelft(records(40), empty_after=3))

    def test_a_changed_page_size_raises(self):
        with patch.dict(R.EMPTY_404_HOSTS, {"oai.tudelft.nl": 50}), self.assertRaises(R.requests.exceptions.ConnectionError):
            walk(FakeDelft(records(100)))

    def test_self_closing_empty_list(self):
        self.assertTrue(R.EMPTY_OAI_LIST_RE.search(b'<OAI-PMH xmlns="x"><request/><ListRecords/></OAI-PMH>'))

    def test_two_lost_tokens(self):
        self.check(210, lose_pages=(2, 6))

    def test_many_records_of_one_second(self):
        self.check(95, lose_pages=(2,), same_second=True)

    def test_an_exact_multiple_of_a_page_in_one_second(self):  # failed every run before 6 Dec 2026 (thesis, chemical)
        self.check(100, same_second=True)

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
        return walk(Server(), f"https://{host}/server/oai/request")

    def test_paced_host_raises(self):
        with self.assertRaises(R.requests.exceptions.ConnectionError):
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
    def _walk_pieces(url, first, last, in_pieces=True, sizes=None):
        """sizes: the whole-list sizes a WHOLE_LIST_FLOOR host answers, one per check (a size check on any other host fails)."""
        from types import SimpleNamespace
        from test_harvest_checkpoint import FakeDb
        server = FakeServer([("a", "2026-11-21T05:00:00Z"), ("b", "2026-11-20T23:59:59Z")])
        state = SimpleNamespace(id="t", pmh_url=url, pmh_set="thesis", metadata_prefix="oai_dc", harvest_in_pieces=in_pieces,
                                most_recent_date_harvested=first, fetch_via_zyte=False, error=None)
        sizes = iter(sizes if sizes is not None else [400_000] * 10)
        saved = []
        with patch.object(R.EndpointHarvester, "detect_date_format", lambda self: SECONDS), \
                patch.object(R, "_get_my_sickle", lambda *a, **k: SimpleNamespace(deadline=None)), \
                patch.object(R.EndpointHarvester, "_make_oai_request", lambda self, s, **kw: server.request(self, s, **kw)), \
                patch.object(R.EndpointHarvester, "_whole_list_size", lambda self: (server.calls.append(("size",)), next(sizes))[1]), \
                patch.object(R.EndpointHarvester, "save_batch",
                             lambda self, c, b, n, recs, key, folder=None: saved.extend(r.header.identifier for r in recs)):
            R.EndpointHarvester(state, FakeDb()).harvest("bucket", first=first, last=last)
        return [c[:2] for c in server.calls], sorted(saved), state.harvest_in_pieces

    def test_pieces_go_by_30_days(self):
        self.assertEqual(self._walk_pieces(URL, datetime(2026, 9, 1), date(2026, 11, 22)),
                         ([("2026-09-01T00:00:00Z", "2026-09-30T23:59:59Z"), ("2026-10-01T00:00:00Z", "2026-10-30T23:59:59Z"),
                           ("2026-10-31T00:00:00Z", "2026-11-22T23:59:59Z")], ["a", "b"], False))

    def test_theseus_pieces_go_by_day(self):
        self.assertEqual(self._walk_pieces(THESEUS, datetime(2026, 11, 20), date(2026, 11, 21)),
                         ([("size",), ("2026-11-20T00:00:00Z", "2026-11-20T23:59:59Z"), ("size",),
                           ("2026-11-21T00:00:00Z", "2026-11-21T23:59:59Z"), ("size",)], ["a", "b"], False))


THESEUS = "https://www.theseus.fi/server/oai/request"
DAY1, DAY2 = ("2026-11-20T00:00:00Z", "2026-11-20T23:59:59Z"), ("2026-11-21T00:00:00Z", "2026-11-21T23:59:59Z")


class IndexRebuild(unittest.TestCase):
    """Theseus rebuilds its OAI index in place (3 and 4 Dec 2026, oxjob #2380): meanwhile every window is short but whole in
    itself, so only the whole list's size shows it."""

    def _walk(self, sizes, in_pieces=True, advertised=None, first=datetime(2026, 11, 20)):
        """advertised: piece 'from' -> the completeListSize its list's first page gives."""
        from types import SimpleNamespace
        import xml.etree.ElementTree as ET
        from test_harvest_checkpoint import FakeDb
        server = FakeServer([("a", "2026-11-21T05:00:00Z"), ("b", "2026-11-20T23:59:59Z")])
        listed = server.request

        def request(harvester, sickle, **kw):
            feed = listed(harvester, sickle, **kw)
            if kw.get("from") in (advertised or {}):
                xml = ET.fromstring(f'<r xmlns="o"><resumptionToken completeListSize="{advertised[kw["from"]]}"/></r>')
                feed._items = SimpleNamespace(oai_response=SimpleNamespace(xml=xml), sickle=SimpleNamespace(oai_namespace="{o}"))
            return feed

        server.request = request
        state = SimpleNamespace(id="t", pmh_url=THESEUS, pmh_set=None, metadata_prefix="oai_dc", harvest_in_pieces=in_pieces,
                                most_recent_date_harvested=datetime(2026, 11, 20), fetch_via_zyte=False, error=None)
        sizes, error = iter(sizes), None
        with patch.object(R.EndpointHarvester, "detect_date_format", lambda self: SECONDS), \
                patch.object(R, "_get_my_sickle", lambda *a, **k: SimpleNamespace(deadline=None)), \
                patch.object(R.EndpointHarvester, "_make_oai_request", lambda self, s, **kw: server.request(self, s, **kw)), \
                patch.object(R.EndpointHarvester, "_whole_list_size", lambda self: (server.calls.append(("size",)), next(sizes))[1]), \
                patch.object(R.EndpointHarvester, "save_batch", lambda self, c, b, n, recs, key, folder=None: key):
            try:
                R.EndpointHarvester(state, FakeDb()).harvest("bucket", first=first, last=date(2026, 11, 21))
            except (R.ListRebuilding, ValueError) as e:
                error = e
        return [c[:2] for c in server.calls], state.most_recent_date_harvested, state.harvest_in_pieces, error

    def test_a_daily_run_goes_by_day_too(self):
        calls, checkpoint, in_pieces, error = self._walk([358_356] * 3, in_pieces=False)
        self.assertEqual(calls, [("size",), DAY1, ("size",), DAY2, ("size",)])
        self.assertEqual((checkpoint, in_pieces, error), (datetime(2026, 11, 22), False, None))

    def test_a_rebuild_before_the_walk_reads_nothing(self):
        calls, checkpoint, in_pieces, error = self._walk([30_021], in_pieces=False)
        self.assertEqual(calls, [("size",)])
        self.assertEqual((checkpoint, in_pieces), (datetime(2026, 11, 20), False))
        self.assertIn("lists 30021 records (floor 357000", str(error))
        self.assertEqual(R.classify_error(error), "connection_error")

    def test_a_piece_read_during_a_rebuild_is_not_the_checkpoint(self):
        calls, checkpoint, in_pieces, error = self._walk([358_356, 358_356, 28_000])
        self.assertEqual(calls, [("size",), DAY1, ("size",), DAY2, ("size",)])
        self.assertEqual((checkpoint, in_pieces), (datetime(2026, 11, 21), True))  # day 1 kept, day 2 read again next run
        self.assertIsNotNone(error)

    def test_an_answer_with_no_size_fails_closed(self):
        self.assertIsNotNone(self._walk([None])[3])

    def test_a_rebuild_still_filling_above_the_floor_stops_the_walk(self):
        calls, checkpoint, in_pieces, error = self._walk([357_500, 358_356])
        self.assertEqual(calls, [("size",), DAY1, ("size",)])
        self.assertEqual(checkpoint, datetime(2026, 11, 20))
        self.assertIn("last read 357500", str(error))

    def test_a_piece_that_read_less_than_its_list_advertised_stops_the_walk(self):
        calls, checkpoint, in_pieces, error = self._walk([358_356] * 3, advertised={DAY1[0]: 1, DAY2[0]: 30})
        self.assertEqual(calls, [("size",), DAY1, ("size",), DAY2])  # day 1: 1 of 1; day 2: 1 of 30
        self.assertEqual(checkpoint, datetime(2026, 11, 21))
        self.assertIn("read 1 of the 30 records", str(error))

    def test_a_few_records_restamped_while_read_are_not_a_rebuild(self):
        self.assertIsNone(self._walk([358_356] * 3, advertised={DAY2[0]: 21})[3])

    def test_never_one_undated_first_harvest(self):
        calls, checkpoint, in_pieces, error = self._walk([], first=None)
        self.assertEqual(calls, [])
        self.assertIsInstance(error, ValueError)

    def test_a_stopped_run_reads_the_day_before_its_checkpoint_again(self):
        self.assertEqual(R.run_start(datetime(2026, 11, 24, 13), in_pieces=True, pmh_url=THESEUS), date(2026, 11, 23))
        self.assertEqual(R.run_start(datetime(2026, 11, 24, 13), in_pieces=True, pmh_url=URL), datetime(2026, 11, 24, 13))

    def test_the_size_is_the_whole_lists(self):
        from types import SimpleNamespace
        from test_harvest_checkpoint import FakeDb
        requests_made = []

        def get(method, url, **kw):
            requests_made.append(url)
            r = R.requests.Response()
            r.status_code, r.url = 200, url
            r._content = (b'<?xml version="1.0"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><ListIdentifiers><header>'
                          b'<identifier>oai:theseus.fi:10024/1</identifier><datestamp>2026-08-28</datestamp></header>'
                          b'<resumptionToken completeListSize="358356" cursor="0">x</resumptionToken></ListIdentifiers></OAI-PMH>')
            return r

        state = SimpleNamespace(id="t", pmh_url=THESEUS, pmh_set="thesis", metadata_prefix="oai_dc", fetch_via_zyte=False)
        with patch.object(R, "_tls_tolerant_request", get), patch.object(R, "host_rate_limiter", R.HostRateLimiter()), \
                patch.object(R, "sleep", lambda s: None), \
                patch.object(R.EndpointHarvester, "detect_date_format", lambda self: SECONDS):
            size = R.EndpointHarvester(state, FakeDb())._whole_list_size()
        self.assertEqual(size, 358_356)
        self.assertEqual(requests_made, [THESEUS + "?verb=ListIdentifiers&metadataPrefix=oai_dc"])  # no set, no dates

    def test_other_hosts_never_ask(self):
        self.assertEqual(Pacing._walk_pieces(URL, datetime(2026, 9, 1), date(2026, 9, 30), sizes=[])[0],
                         [("2026-09-01T00:00:00Z", "2026-09-30T23:59:59Z")])


if __name__ == "__main__":
    unittest.main()
