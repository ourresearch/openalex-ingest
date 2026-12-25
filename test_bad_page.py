"""Offline checks for a list page that answers HTTP 500 because of one record: DSpace (oxjob #2207: HKU Scholars Hub stopped at
3,200 records every day) and OJS (oxjob #4026: La Tunisie Médicale stopped at 3,100). python -m unittest -v test_bad_page.
No network, S3 or database."""
import hashlib
import os
import re
import unittest
from unittest.mock import patch

os.environ.setdefault("SOURCES_DATABASE_URL", "postgresql://test:test@127.0.0.1:1/test")

import repositories as R

PAGE = 100
HEAD = ('<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">'
        '<responseDate>2026-12-21T00:00:00Z</responseDate><request>x</request>')


class FakeDSpace:
    """DSpace's OAI server with `n` records. A list page holding a record of `bad` answers 500, as does GetRecord of it.
    ids_fail: offsets where ListIdentifiers answers ids_status. down: requests (1-based) that answer 500. ids_token: what
    ListIdentifiers gives for its next token (offset -> token), when not the right one."""

    def __init__(self, n, bad=(), ids_fail=(), ids_status=500, down=(), ids_token=None,
                 token="oai_dc/2026-01-04T00:00:00Z/2026-12-21T00:00:00Z//{}"):
        self.n, self.bad, self.ids_fail, self.down, self.token = n, set(bad), set(ids_fail), down, token
        self.ids_status, self.ids_token = ids_status, ids_token
        self.calls = []

    def get(self, method, url, **kw):
        q = dict(p.split("=", 1) for p in url.split("?", 1)[1].split("&"))
        self.calls.append(q)
        status, body = self.answer(q)
        if len(self.calls) in self.down:
            status, body = 500, ""
        r = R.requests.Response()
        r.status_code, r._content, r.url, r.encoding = status, (HEAD + body + "</OAI-PMH>").encode(), url, "utf-8"
        return r

    def answer(self, q):
        def header(i):
            return f"<header><identifier>oai:x:{i}</identifier><datestamp>2026-02-01T00:00:00Z</datestamp></header>"

        def record(i):
            return f"<record>{header(i)}<metadata><dc><title>t{i}</title></dc></metadata></record>"

        if q["verb"] == "GetRecord":
            i = int(q["identifier"].rsplit(":", 1)[1])
            assert q["metadataPrefix"] == "oai_dc"
            return (500, "") if i in self.bad else (200, f"<GetRecord>{record(i)}</GetRecord>")
        offset = int(q["resumptionToken"].rsplit("/", 1)[1]) if "resumptionToken" in q else 0
        rows = range(offset, min(offset + PAGE, self.n))
        if not rows:
            return 200, '<error code="noRecordsMatch">none</error>'
        ids = q["verb"] == "ListIdentifiers"
        if (offset in self.ids_fail) if ids else self.bad & set(rows):
            return (self.ids_status if ids else 500), ""
        more = self.token.format(offset + PAGE) if offset + PAGE < self.n else ""
        if ids and self.ids_token:
            more = self.ids_token(offset)
        token = f'<resumptionToken completeListSize="{self.n}" cursor="{offset}">{more}</resumptionToken>'
        return 200, f'<{q["verb"]}>{"".join(map(header if ids else record, rows))}{token}</{q["verb"]}>'


class FakeOjs(FakeDSpace):
    """OJS: a token is the MD5 name of a position the server keeps, good for either list verb; ListIdentifiers gives id_page
    a page, ListRecords 100. change: (query, status, body) -> (status, body), to answer something else."""

    def __init__(self, n, bad=(), id_page=250, down=(), change=None):
        super().__init__(n, bad, down=down)
        self.id_page, self.change, self.kept = id_page, change, {}

    def answer(self, q):
        if q["verb"] == "GetRecord":
            answer = super().answer(q)
        elif "resumptionToken" not in q and (q.get("set"), q.get("metadataPrefix")) != ("s", "oai_dc"):
            answer = 200, '<error code="badArgument">another list</error>'
        else:
            answer = self.page(q["verb"], self.kept[q["resumptionToken"]] if "resumptionToken" in q else 0)
        return self.change(q, *answer) if self.change else answer

    def page(self, verb, offset):
        ids = verb == "ListIdentifiers"
        rows = range(offset, min(offset + (self.id_page if ids else PAGE), self.n))
        if not ids and self.bad & set(rows):
            return 500, ""
        body, after, token = "", rows[-1] + 1, ""
        for i in rows:
            header = f"<header><identifier>oai:x:{i}</identifier><datestamp>2026-02-01T00:00:00Z</datestamp></header>"
            body += header if ids else f"<record>{header}<metadata><dc><title>t{i}</title></dc></metadata></record>"
        if after < self.n:
            name = hashlib.md5(f"{verb}{after}".encode()).hexdigest()
            self.kept[name] = after
            token = f'<resumptionToken completeListSize="{self.n}" cursor="{offset}">{name}</resumptionToken>'
        elif offset:
            token = f'<resumptionToken completeListSize="{self.n}" cursor="{offset}"/>'
        return 200, f"<{verb}>{body}{token}</{verb}>"


def walk(server, **args):
    got, error = [], None
    with patch.object(R, "_tls_tolerant_request", server.get), patch.object(R, "sleep", lambda s: None), \
            patch.object(R.host_rate_limiter, "pace", lambda url: None):
        try:
            for r in R._get_my_sickle("https://dspace.example.org/oai/request").ListRecords(metadataPrefix="oai_dc", **args):
                got.append(int(r.header.identifier.rsplit(":", 1)[1]))
        except Exception as e:  # noqa: BLE001 - the test inspects it
            error = e
    return got, error


class BadPage(unittest.TestCase):
    def test_a_list_with_no_bad_record_is_read_as_before(self):
        server = FakeDSpace(450)
        self.assertEqual(walk(server), (list(range(450)), None))
        self.assertEqual({q["verb"] for q in server.calls}, {"ListRecords"})
        self.assertEqual(len(server.calls), 5)

    def test_only_the_bad_record_is_left_out(self):
        got, error = walk(FakeDSpace(450, bad=[250]))
        self.assertIsNone(error)
        self.assertEqual(got, [i for i in range(450) if i != 250])

    def test_pages_in_a_row_and_the_last_page(self):
        bad = [150, 151, 299, 420]
        got, error = walk(FakeDSpace(450, bad=bad))
        self.assertIsNone(error)
        self.assertEqual(got, [i for i in range(450) if i not in bad])

    def assertFails(self, server, records, kind=R.requests.exceptions.HTTPError):
        got, error = walk(server)
        self.assertIsInstance(error, kind)
        self.assertEqual(len(got), records)

    def test_identifiers_fail_too_so_the_walk_fails(self):
        for status in (500, 404):
            self.assertFails(FakeDSpace(450, bad=[250], ids_fail=[200], ids_status=status), 200)

    def test_an_outage_that_passes_loses_nothing(self):
        # calls 3-5 the page's tries, 6-8 its identifiers'; every later page would answer
        self.assertFails(FakeDSpace(450, down=range(3, 9)), 200)

    def test_a_server_that_goes_down_fails_the_walk_even_on_the_last_page(self):
        # calls 1-2 are good pages, 3-5 the bad page's tries, 6 its identifiers, 7 on its records; 450: more pages follow
        for n in (300, 450):
            for first in (3, 6, 7, 8, 60):
                self.assertFails(FakeDSpace(n, bad=[250], down=range(first, 10_000)), 200)
            self.assertFails(FakeDSpace(n, bad=[250], down=range(8, 40)), 200)  # down for a while, then well again

    def test_a_blip_is_retried_and_loses_nothing(self):
        got, error = walk(FakeDSpace(300, bad=[250], down=[20, 21]))
        self.assertEqual((got, error), ([i for i in range(300) if i != 250], None))

    def test_more_than_a_few_bad_records_on_a_page_fail_the_walk(self):
        self.assertEqual(len(walk(FakeDSpace(450, bad=range(250, 253)))[0]), 447)
        self.assertFails(FakeDSpace(450, bad=range(250, 254)), 200)

    def test_a_record_lost_on_page_after_page_fails_the_walk(self):
        n = 2000
        self.assertEqual(len(walk(FakeDSpace(n, bad=range(150, 1150, 100)))[0]), n - R.MAX_LOST_ON_A_WALK)
        self.assertFails(FakeDSpace(n, bad=range(150, 1250, 100)), 1100 - R.MAX_LOST_ON_A_WALK)

    def test_an_identifier_list_that_does_not_go_on_from_here_fails_the_walk(self):
        good = "oai_dc/2026-01-04T00:00:00Z/2026-12-21T00:00:00Z//{}"
        for wrong in ("", good.format(200), good.format(100), good.format(400), "oai_dc////300"):
            self.assertFails(FakeDSpace(450, bad=[250], ids_token=lambda offset: wrong), 200)

    def test_a_replayed_page_or_the_wrong_record_fails_the_walk(self):
        class Confused(FakeDSpace):
            def answer(self, q):
                if q["verb"] == "ListIdentifiers" and self.replay:  # an earlier full page, with no next token
                    return 200, super().answer({**q, "resumptionToken": "x/0"})[1].replace(self.token.format(100), "")
                if q["verb"] == "GetRecord" and not self.replay:
                    return super().answer({**q, "identifier": "oai:x:1"})
                return super().answer(q)
        for replay, n in ((True, 250), (True, 300), (False, 450)):  # 300: a replayed page would just fill the list's end
            server = Confused(n, bad=[220])
            server.replay = replay
            self.assertFails(server, 200, *([] if replay else [R.requests.exceptions.ConnectionError]))

    def test_too_many_bad_pages_fail_the_walk(self):
        class NoLists(FakeDSpace):  # every record answers alone, no list page after the first does
            def answer(self, q):
                return (500, "") if q["verb"] == "ListRecords" and "resumptionToken" in q else super().answer(q)
        self.assertFails(NoLists((R.MAX_BAD_PAGES + 2) * PAGE), (R.MAX_BAD_PAGES + 1) * PAGE)

    def test_an_opaque_token_fails_as_before(self):
        class Ojs(FakeDSpace):
            def answer(self, q):
                return super().answer({**q, **({"resumptionToken": q["resumptionToken"].replace("ab12-", "x/")}
                                               if "resumptionToken" in q else {})})
        server = Ojs(450, bad=[250], token="ab12-{}")
        got, error = walk(server)
        self.assertEqual(len(got), 200)
        self.assertIsInstance(error, R.requests.exceptions.HTTPError)
        self.assertEqual({q["verb"] for q in server.calls}, {"ListRecords"})


class BadOjsPage(unittest.TestCase):
    def assertReads(self, server, lost):
        got, error = walk(server, set="s")
        self.assertIsNone(error)
        self.assertEqual(got, [i for i in range(server.n) if i not in lost])  # each once, in order

    def assertFails(self, server, records, error=R.requests.exceptions.HTTPError):
        got, e = walk(server, set="s")
        self.assertIsInstance(e, error)
        self.assertEqual(got, list(range(records)))

    def test_a_list_with_no_bad_record_is_read_as_before(self):
        server = FakeOjs(450)
        self.assertReads(server, [])
        self.assertEqual([q["verb"] for q in server.calls], ["ListRecords"] * 5)

    def test_only_the_bad_records_are_left_out_and_pages_go_on(self):
        server = FakeOjs(1000, bad=[299, 298])
        self.assertReads(server, [298, 299])
        # 200 to 499 one by one, up to the next identifier page's token, then by pages again
        asked = {int(q["identifier"].rsplit(":", 1)[1]) for q in server.calls if q["verb"] == "GetRecord"}
        self.assertEqual(asked, set(range(200, 500)))
        self.assertEqual([q["verb"] for q in server.calls[-5:]], ["ListRecords"] * 5)

    def test_wherever_the_bad_record_is(self):
        for n in (201, 449, 450, 500, 501, 750, 1000):  # the list ends in, at and just past a page of either kind
            for bad in ([100], [n - 1], [249, 250], [n // 2, n - 1], [150, 260, 499]):
                bad = [b for b in bad if 100 <= b < n]
                with self.subTest(n=n, bad=bad):
                    self.assertReads(FakeOjs(n, bad=bad), bad)
                    self.assertReads(FakeOjs(n, bad=bad, change=lambda q, status, body: (  # a list's end may have no token
                        status, re.sub(r"<resumptionToken[^>]*/>", "", body))), bad)
            self.assertReads(FakeOjs(n, bad=[120], id_page=5000), [120])  # every identifier on one page, with no token

    def test_a_bad_first_page_fails_as_before(self):
        self.assertFails(FakeOjs(450, bad=[50]), 0)

    def test_the_identifier_list_must_be_this_list(self):
        def swap(old, new):
            return lambda q, status, body: (status, body.replace(old, new) if q["verb"] == "ListIdentifiers" else body)
        extra = "<header><identifier>oai:x:450</identifier></header></ListIdentifiers>"
        for old, new, id_page in (('completeListSize="450"', 'completeListSize="451"', 250), ('cursor="0"', 'cursor="7"', 250),
                                  ("oai:x:199<", "oai:x:9999<", 250), ("oai:x:199<", "oai:x:9999<", 5000),
                                  ("oai:x:120<", "oai:x:9999<", 150), ("oai:x:160<", "oai:x:9999<", 150),
                                  ("</header>", "</header><header/>", 250), ("</header>", "</header><header/>", 5000),
                                  ("</ListIdentifiers>", extra, 250), ("</ListIdentifiers>", extra, 5000)):
            with self.subTest(new=new, id_page=id_page):  # 5000: one page with no token, only its length says it's too long
                self.assertFails(FakeOjs(450, bad=[250], id_page=id_page, change=swap(old, new)), 200)
        self.assertFails(FakeOjs(450, bad=[250], change=lambda q, status, body: (
            (500, "") if q["verb"] == "ListIdentifiers" else (status, body))), 200)

    def test_a_list_that_does_not_go_on_where_the_identifiers_ended_fails_the_walk(self):
        def after_ids(other):
            def change(q, status, body):
                joined = q["verb"] == "ListRecords" and server.kept.get(q.get("resumptionToken")) == 250
                return (200, other(body)) if joined else (status, body)
            return change
        shifted = lambda body: server.page("ListRecords", 249)[1].replace('cursor="249"', 'cursor="250"')  # noqa: E731
        for other in (shifted, lambda body: server.page("ListIdentifiers", 250)[1], lambda body: server.page("ListRecords", 0)[1],
                      lambda body: '<error code="noRecordsMatch">none</error>',
                      lambda body: server.page("ListRecords", 250)[1].replace("</ListRecords>", "".join(
                          f"<record><header><identifier>oai:x:{i}</identifier></header></record>" for i in range(350, 1001))
                          + "</ListRecords>"),  # one record more than the list's size
                      lambda body: body[:body.index("<resumptionToken")] + "</ListRecords>"):  # ends there, 650 short
            server = FakeOjs(1000, bad=[220])
            server.change = after_ids(other)
            got, error = walk(server, set="s")
            self.assertIsInstance(error, R.requests.exceptions.ConnectionError)
            self.assertEqual(got, [i for i in range(250) if i != 220])
        server = FakeOjs(1000, bad=[220])
        server.change = after_ids(lambda body: '<error code="badResumptionToken">no</error>')
        self.assertIsInstance(walk(server, set="s")[1], R.oaiexceptions.BadResumptionToken)

    def test_an_outage_loses_nothing(self):
        # calls 1-2 are good pages, 3-5 the bad page's tries, 6 its identifiers, then its records, the bad one again, a good one
        whole = FakeOjs(450, bad=[250], id_page=500)
        self.assertReads(whole, [250])
        for first in [3, *range(6, len(whole.calls) + 1)]:  # down for good, from any call on
            self.assertFails(FakeOjs(450, bad=[250], id_page=500, down=range(first, 10_000)), 200)
        got, error = walk(FakeOjs(450, bad=[250], id_page=500, down=range(20, 27)), set="s")  # down for two records: asked again
        self.assertEqual((got, error), ([i for i in range(450) if i != 250], None))

    def test_an_outage_on_a_short_last_page_loses_nothing(self):
        for server, args in ((FakeOjs, {"set": "s"}), (FakeDSpace, {})):  # calls 1-2 are good pages, 3-5 tries, 6 identifiers
            for n in (201, 203):
                got, error = walk(server(n, bad=[200], down=range(7, 10_000)), **args)
                self.assertEqual(got, list(range(200)))
                self.assertIsInstance(error, R.requests.exceptions.HTTPError)
                got, error = walk(server(n, bad=[200]), **args)
                self.assertEqual((got, error), ([i for i in range(n) if i != 200], None))

    def test_a_record_the_server_disowns_is_left_out_and_a_wrong_one_fails_the_walk(self):
        def answer(other):
            return lambda q, status, body: (200, other) if q.get("identifier") == "oai:x:210" else (status, body)
        self.assertReads(FakeOjs(450, bad=[250], change=answer('<error code="idDoesNotExist">no</error>')), [210, 250])
        for other in ("", "<GetRecord><record><header><identifier>oai:x:1</identifier></header></record></GetRecord>"):
            self.assertFails(FakeOjs(450, bad=[250], change=answer(other)), 200, R.requests.exceptions.ConnectionError)

    def test_too_many_records_to_ask_for_singly_fails_the_walk(self):
        self.assertFails(FakeOjs(R.MAX_ONE_BY_ONE + 201, bad=[250], id_page=5000), 200)

    def test_more_than_a_few_bad_records_fail_the_walk(self):
        most = R.MAX_LOST_ON_A_WALK
        self.assertReads(FakeOjs(1000, bad=range(310, 310 + most)), range(310, 310 + most))
        self.assertFails(FakeOjs(1000, bad=range(310, 311 + most)), 300)
        bad = range(150, 4000, 300)
        self.assertReads(FakeOjs(bad[most], bad=bad[:most]), bad[:most])
        got, error = walk(FakeOjs(4000, bad=bad), set="s")  # one more fails the walk
        self.assertIsInstance(error, R.requests.exceptions.HTTPError)
        self.assertEqual(got, [i for i in range(bad[most] // 100 * 100) if i not in bad])


if __name__ == "__main__":
    unittest.main()
