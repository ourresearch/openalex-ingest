"""Offline checks for a DSpace list page that answers HTTP 500 because of one record (oxjob #2207: HKU Scholars Hub stopped at
3,200 records every day): python -m unittest -v test_bad_page. No network, S3 or database."""
import os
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


def walk(server):
    got, error = [], None
    with patch.object(R, "_tls_tolerant_request", server.get), patch.object(R, "sleep", lambda s: None), \
            patch.object(R.host_rate_limiter, "pace", lambda url: None):
        try:
            for r in R._get_my_sickle("https://dspace.example.org/oai/request").ListRecords(metadataPrefix="oai_dc"):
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

    def assertFails(self, server, records):
        got, error = walk(server)
        self.assertIsInstance(error, R.requests.exceptions.HTTPError)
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
            self.assertFails(server, 200)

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


if __name__ == "__main__":
    unittest.main()
