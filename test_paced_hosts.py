"""Offline checks for hosts with a Crawl-delay and for TU Delft's lost-token answer (oxjob #2380):
python -m unittest -v test_paced_hosts. No network, S3 or database."""
from datetime import date, datetime, timedelta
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
    too), and one answer (HTTP 404, an empty list) for an empty window, the end of a list and a token it doesn't know. from/until
    pick records by the UTC day of their datestamp, from's day up to but not including until's (7 Dec 2026); by_day=False: a
    server that reads them to the second, both ends included, the iterator's other path.
    lose_pages: the tokens given with these calls (1-based) are lost. empty_after: every call after it gets an empty list."""

    def __init__(self, records, lose_pages=(), scrambled=False, empty_after=None, by_day=True):
        key = (lambda r: hashlib.md5(r[0].encode()).hexdigest()) if scrambled else (lambda r: r[1])
        self.records = sorted(records, key=key, reverse=True)
        self.lose_pages, self.tokens, self.calls, self.empty_after = set(lose_pages), {}, [], empty_after
        self.by_day = by_day

    def selects(self, q, stamp):
        if self.by_day:
            return q.get("from", "")[:10] <= stamp[:10] and ("until" not in q or stamp[:10] < q["until"][:10])
        return q.get("from", "") <= stamp <= q.get("until", "9")

    def get(self, method, url, **kw):
        q = dict(p.split("=", 1) for p in url.split("?", 1)[1].split("&"))
        self.calls.append(q)
        if self.empty_after is not None and len(self.calls) > self.empty_after:
            rows = []
        elif "resumptionToken" in q:
            rows = self.tokens.pop(q["resumptionToken"], [])
        else:
            rows = [r for r in self.records if self.selects(q, r[1])]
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


DAY = {"from": "2026-01-01T00:00:00Z", "until": "2026-01-01T23:59:59Z"}


def walk(server, url=URL, **args):
    with patch.object(R, "_tls_tolerant_request", server.get), patch.object(R, "host_rate_limiter", R.HostRateLimiter()), \
            patch.object(R, "sleep", lambda s: None):
        sickle = R._get_my_sickle(url)
        sickle.max_retries = 1
        return [r.header.identifier for r in sickle.ListRecords(metadataPrefix="oai_dc", **args)]


class LostTokens(unittest.TestCase):
    """TU Delft as it answers: windows go by whole days, so its records here lie a day apart (at scattered times of day) and
    "one unit" is one day. LostTokensBySecond runs every check again on a server that reads windows to the second."""
    by_day = True
    window = {"from": "2026-01-01T00:00:00Z", "until": "2027-12-31T23:59:59Z"}
    past = {"from": "2026-01-01T00:00:00Z", "until": "2026-06-30T23:59:59Z"}  # holds 40 records and ends before any re-stamp

    def setUp(self):
        if not self.by_day:
            p = patch.object(R, "DAY_WINDOW_HOSTS", set())
            p.start()
            self.addCleanup(p.stop)

    def stamp(self, i, same_unit=False):
        if self.by_day:
            t = datetime(2026, 1, 1) + timedelta(days=0 if same_unit else i, seconds=i * 7919 % 86400)
            return t.strftime("%Y-%m-%dT%H:%M:%SZ")
        i *= not same_unit
        return f"2026-01-01T{i // 3600:02d}:{i // 60 % 60:02d}:{i % 60:02d}Z"

    def records(self, n, same_unit=False):
        return [(f"id{i:04d}", self.stamp(i, same_unit)) for i in range(n)]

    def server(self, recs, **kw):
        return FakeDelft(recs, by_day=self.by_day, **kw)

    def check(self, n, lose_pages=(), same_unit=False, **kw):
        recs = self.records(n, same_unit)
        server = self.server(recs, lose_pages=lose_pages, **kw)
        got = walk(server, **self.window)
        self.assertEqual(sorted(got), sorted({i for i, _ in recs}))  # each record once
        return server, got

    def test_every_list_length_is_read_whole(self):
        for n in (1, 19, 20, 21, 40, 41, 100, 140):
            for scrambled in (False, True):
                with self.subTest(n=n, scrambled=scrambled):
                    self.check(n, scrambled=scrambled)

    def test_a_short_last_page_costs_no_extra_request(self):
        self.assertEqual(len(self.check(41)[0].calls), 4)  # 3 pages and the empty one

    def test_an_exact_multiple_of_a_page_is_walked_again_in_two_parts(self):
        server, got = self.check(40)
        self.assertEqual(len(server.calls), 3 + 3 + 2)  # 2 pages and the empty one; then parts of 21 and 19 (not 20 + 20)

    def test_a_lost_token_is_made_good(self):
        for n, lose in ((95, (2,)), (100, (2,)), (100, (2, 5)), (400, (3, 9, 14))):
            for scrambled in (False, True):
                with self.subTest(n=n, lose=lose, scrambled=scrambled):
                    self.check(n, lose_pages=lose, scrambled=scrambled)

    def test_the_same_token_lost_twice_in_one_unit_is_made_good(self):  # the outside review's counterexample
        self.check(100, lose_pages=(2, 5), same_unit=True)

    def test_the_same_token_lost_twice_in_a_one_unit_window_is_made_good(self):  # second outside review, 7 Dec 2026
        recs = self.records(100, same_unit=True)
        window = DAY if self.by_day else {"from": "2026-01-01T00:00:00Z", "until": "2026-01-01T00:00:00Z"}
        self.assertEqual(sorted(walk(self.server(recs, lose_pages=(2, 5)), **window)), sorted(i for i, _ in recs))

    def test_one_unit_whose_walks_never_agree_raises(self):
        class Deeper(FakeDelft):  # every fresh walk loses its token one page later than the walk before
            walks = 0

            def get(self, method, url, **kw):
                if "resumptionToken" not in url:
                    Deeper.walks += 1
                    self.lose_pages.add(len(self.calls) + 1 + Deeper.walks % 4)
                return super().get(method, url, **kw)
        with self.assertRaises(R.requests.exceptions.ConnectionError):
            walk(Deeper(self.records(100, same_unit=True), by_day=self.by_day), **self.window)

    def test_records_of_a_walk_that_proved_nothing_are_kept(self):  # second review: 40 -> 20 -> 20 must not drop the 40
        self.check(100, lose_pages=(2, 5, 8, 11, 15, 18), same_unit=True)

    def test_a_list_that_comes_back_empty_raises(self):
        with self.assertRaises(R.requests.exceptions.ConnectionError):
            walk(self.server(self.records(40, same_unit=True), empty_after=3), **self.window)

    def test_dates_ignored_raise(self):
        server = self.server(self.records(40))
        get = server.get
        server.get = lambda m, url, **kw: get(m, url.replace("&until=", "&ignored=").replace("&from=", "&ignored2="), **kw)
        with self.assertRaises(R.requests.exceptions.ConnectionError):
            walk(server, **self.window)

    def restamped(self, which, new, lose_pages=(1,), n=40, recs=None):
        """Records `which` are listed by their old stamps but served stamped `new` (a timedelta from now) once the parts walk
        begins, as TU Delft did on 8 Dec 2026."""
        recs = recs or self.records(n)
        server = self.server(recs, lose_pages=lose_pages)
        stamp = (datetime.now(R.timezone.utc) + new).strftime("%Y-%m-%dT%H:%M:%SZ")
        get = server.get
        def served(m, url, **kw):
            r = get(m, url, **kw)
            for i in which * (len(server.calls) > 2):
                r._content = r._content.replace(f"<datestamp>{recs[i][1]}</datestamp>".encode(), f"<datestamp>{stamp}</datestamp>".encode())
            return r
        server.get = served
        return recs, server

    def test_a_record_stamped_while_the_list_is_read_is_given(self):  # 8 Dec 2026: a 2024 window gave one stamped 6 s before
        recs, server = self.restamped([5], timedelta(seconds=-6))
        got = walk(server, **self.past)
        self.assertEqual(sorted(set(got)), sorted(i for i, _ in recs))
        self.assertEqual(got.count("id0005"), 1)  # not read by the first walk: given once, its new version

    def test_a_record_read_before_and_restamped_is_given_again(self):
        recs, server = self.restamped([30], timedelta(seconds=-6))  # on the first page, so given with its old stamp first
        got = walk(server, **self.past)
        self.assertEqual(sorted(set(got)), sorted(i for i, _ in recs))
        self.assertEqual(got.count("id0030"), 2)

    def test_a_restamped_record_alone_in_a_part_proves_it_whole(self):  # second outside review, 8 Dec 2026
        # x (unit 50) is read by the first walk with 19 newer records (units 150-168), then re-stamped; lost tokens split the
        # window until x is alone in [40, 78]: that walk reads it, keeps no key, and must still count as whole
        recs = [(f"b{i:02d}", self.stamp(i)) for i in range(25)] + [("x", self.stamp(50))] + \
               [(f"a{i}", self.stamp(i)) for i in range(150, 169)]
        recs, server = self.restamped([25], timedelta(seconds=-6), lose_pages=(1, 3, 5), recs=recs)
        got = walk(server, **self.past)
        self.assertEqual(sorted(set(got)), sorted(i for i, _ in recs))
        self.assertEqual(got.count("x"), 2)

    def test_any_one_record_restamped_under_lost_tokens_is_read_whole(self):
        for lose_pages in ((1,), (1, 3), (1, 3, 5), (2, 4), (6, 8)):
            for i in range(40):
                with self.subTest(lose_pages=lose_pages, i=i):
                    recs, server = self.restamped([i], timedelta(seconds=-6), lose_pages)
                    got = walk(server, **self.past)
                    self.assertEqual(sorted(set(got)), sorted(r for r, _ in recs))
                    self.assertIn(got.count(recs[i][0]), (1, 2))

    def test_dates_ignored_still_raise_around_a_restamp(self):
        for which, new in (([5], timedelta(hours=-2)),         # stamped before the list began
                           ([5], timedelta(minutes=5)),        # stamped in the future
                           (list(range(6)), timedelta(seconds=-6))):  # more than RESTAMP_MAX in one walk
            with self.subTest(which=which, new=new), self.assertRaises(R.requests.exceptions.ConnectionError):
                walk(self.restamped(which, new)[1], **self.past)

    def test_a_date_only_stamp_counts_by_its_day(self):
        it = R.LostTokenItemIterator.__new__(R.LostTokenItemIterator)
        it._begun = datetime.now(R.timezone.utc).replace(tzinfo=None)
        today = it._begun.date()
        self.assertTrue(it._changed_while_read(today.isoformat()))
        self.assertFalse(it._changed_while_read((today - timedelta(days=2)).isoformat()))
        self.assertFalse(it._changed_while_read((today + timedelta(days=2)).isoformat()))

    def test_no_dates_to_split_raises(self):
        with self.assertRaises(R.requests.exceptions.ConnectionError):
            walk(self.server(self.records(40)))

    def test_a_newer_version_found_by_a_part_is_given_too(self):
        server = self.server(self.records(40))
        get = server.get
        def later(m, url, **kw):  # after the first walk, id0005 is stamped again inside the window
            if len(server.calls) == 3:
                server.records = sorted([r for r in server.records if r[0] != "id0005"] + [("id0005", self.stamp(45))],
                                        key=lambda r: r[1], reverse=True)
            return get(m, url, **kw)
        server.get = later
        got = walk(server, **self.window)
        self.assertEqual(got.count("id0005"), 2)

    def test_a_changed_page_size_raises(self):
        with patch.dict(R.EMPTY_404_HOSTS, {"oai.tudelft.nl": 50}), self.assertRaises(R.requests.exceptions.ConnectionError):
            walk(self.server(self.records(100)))

    def test_self_closing_empty_list(self):
        self.assertTrue(R.EMPTY_OAI_LIST_RE.search(b'<OAI-PMH xmlns="x"><request/><ListRecords/></OAI-PMH>'))

    def test_two_lost_tokens(self):
        self.check(210, lose_pages=(2, 6))

    def test_many_records_of_one_unit(self):
        self.check(95, lose_pages=(2,), same_unit=True)

    def test_an_exact_multiple_of_a_page_in_one_unit(self):  # failed every run before 6 Dec 2026 (thesis, chemical)
        self.check(100, same_unit=True)

    def test_an_empty_window_gives_nothing(self):
        self.assertEqual(walk(self.server(self.records(5)), **{"from": "2030-01-01T00:00:00Z"}), [])

    def test_other_hosts_still_fail_on_404(self):
        with self.assertRaises(R.requests.exceptions.HTTPError), patch.object(R, "EMPTY_404_HOSTS", {}):
            walk(self.server([]))


class LostTokensBySecond(LostTokens):
    by_day = False
    window = past = DAY


class DayWindows(unittest.TestCase):
    """TU Delft reads from/until as whole UTC days, until's day left out (7 Dec 2026, oxjob #2380)."""

    def test_a_window_is_sent_as_whole_days(self):
        self.assertEqual(R.day_window({"verb": "ListRecords", "from": "2020-08-07T16:56:10Z", "until": "2020-08-17T23:59:59Z"}),
                         {"verb": "ListRecords", "from": "2020-08-07T00:00:00Z", "until": "2020-08-18T00:00:00Z"})
        self.assertEqual(R.day_window({"from": "2020-12-31", "until": "2020-12-31"}), {"from": "2020-12-31", "until": "2021-01-01"})
        self.assertEqual(R.day_window({"until": "0002-02-28T00:00:00Z"}), {"until": "0002-03-01T00:00:00Z"})
        self.assertEqual(R.day_window({"verb": "ListRecords", "resumptionToken": "t1"}), {"verb": "ListRecords", "resumptionToken": "t1"})

    def test_a_piece_keeps_its_last_day(self):  # every 30-day piece lost its last day before 7 Dec 2026
        recs = [("aug07", "2020-08-07T07:58:37Z"), ("aug17", "2020-08-17T23:02:26Z"), ("aug18", "2020-08-18T07:34:50Z")]
        server = FakeDelft(recs)
        self.assertEqual(sorted(walk(server, **{"from": "2020-08-07T16:56:10Z", "until": "2020-08-17T23:59:59Z"})),
                         ["aug07", "aug17"])
        self.assertEqual((server.calls[0]["from"], server.calls[0]["until"]), ("2020-08-07T00:00:00Z", "2020-08-18T00:00:00Z"))

    def test_a_record_on_the_midnight_sent_as_until_is_taken(self):  # a server reading until=<next midnight> as '<='
        class Inclusive(FakeDelft):
            def selects(self, q, stamp):
                return super().selects(q, stamp) or ("until" in q and stamp[:19] == q["until"][:19])
        recs = [(f"r{i}", f"2020-08-07T{i // 4:02d}:{i % 4 * 15:02d}:00Z") for i in range(39)] + [("mid", "2020-08-08T00:00:00Z")]
        got = walk(Inclusive(recs), **{"from": "2020-08-07T00:00:00Z", "until": "2020-08-07T23:59:59Z"})
        self.assertEqual(sorted(got), sorted(i for i, _ in recs))  # 40, a whole page twice: the day is walked again

    def test_parts_are_split_only_at_midnight(self):  # 7 Dec 2026: a part from 16:56:10 got that day's 07:58 record and raised
        days = [datetime(2020, 8, 7), datetime(2020, 8, 8), datetime(2020, 8, 10)]
        recs = [(f"r{d.day}-{i}", (d + timedelta(seconds=1000 * i + 7)).strftime("%Y-%m-%dT%H:%M:%SZ")) for d in days for i in range(40)]
        server = FakeDelft(recs, scrambled=True)
        got = walk(server, **{"from": "2020-07-19T00:00:00Z", "until": "2020-08-17T23:59:59Z"})
        self.assertEqual(sorted(got), sorted(i for i, _ in recs))
        self.assertTrue(all(c.get("from", "T00:00:00Z").endswith("T00:00:00Z") for c in server.calls))
        self.assertEqual(len(server.calls), 71)  # first walk 7; halving to each full day, proved by two fresh walks that agree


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

    def test_olympias_is_paced_and_walked_by_30_days(self):  # oxjob #2939, 9 Dec 2026
        self.assertEqual(R.HostRateLimiter()._slow["olympias.lib.uoi.gr"], 2.0)
        calls, saved, in_pieces = self._walk_pieces("https://olympias.lib.uoi.gr/oai/request", datetime(2026, 9, 1),
                                                    date(2026, 11, 22))
        self.assertEqual(calls[0], ("2026-09-01T00:00:00Z", "2026-09-30T23:59:59Z"))
        self.assertEqual((len(calls), saved, in_pieces), (3, ["a", "b"], False))

    def test_cvut_and_odesa_are_walked_by_30_days(self):  # oxjob #1013, 14 Dec 2026; Odesa's OAI URL has a port
        for url in ("http://dspace.cvut.cz/server/oai/request", "http://dspace.onu.edu.ua:8080/server/oai/request"):
            calls, saved, in_pieces = self._walk_pieces(url, datetime(2026, 9, 1), date(2026, 11, 22))
            self.assertEqual(calls[0], ("2026-09-01T00:00:00Z", "2026-09-30T23:59:59Z"))
            self.assertEqual((len(calls), saved, in_pieces), (3, ["a", "b"], False))

    def test_warsaw_is_walked_by_3_days(self):  # oxjob #1013, 16 Dec 2026; 30 -> 3 days 19 Dec 2026
        calls, saved, in_pieces = self._walk_pieces("https://repozytorium.uw.edu.pl/server/oai/request", datetime(2026, 9, 1),
                                                    date(2026, 11, 22))
        self.assertEqual(calls[:2], [("2026-09-01T00:00:00Z", "2026-09-03T23:59:59Z"),
                                     ("2026-09-04T00:00:00Z", "2026-09-06T23:59:59Z")])
        self.assertEqual(calls[-1], ("2026-11-21T00:00:00Z", "2026-11-22T23:59:59Z"))
        self.assertEqual((len(calls), saved, in_pieces), (28, ["a", "b"], False))

    def test_warsaw_gets_a_longer_timeout(self):  # oxjob #1013
        self.assertEqual(R.MySickle("https://repozytorium.uw.edu.pl/server/oai/request").request_args["timeout"], (120, 300))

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
