"""Offline checks for backfill_window.py (oxjob #2627/#2380): python -m unittest -v test_backfill_window.
No network, S3 or database."""
import json
import os
from types import SimpleNamespace
import unittest
from unittest import mock

from lxml import etree

os.environ.setdefault("SOURCES_DATABASE_URL", "postgresql://test:test@127.0.0.1:1/test")

import backfill_window as B

DAY = [(f"oai:x:{i}", f"2026-11-24T{9 + i % 3:02d}:00:0{i % 10}Z") for i in range(7)]


def page_xml(records, token=None, size=None, error=None):
    body = f'<error code="{error}">x</error>' if error else "<ListRecords>" + "".join(
        f"<record><header><identifier>{i}</identifier><datestamp>{d}</datestamp></header>"
        f'<metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" '
        f'xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>{i}</dc:title></oai_dc:dc></metadata></record>'
        for i, d in records) + (f'<resumptionToken completeListSize="{size}">{token or ""}</resumptionToken>'
                                if token is not None else "") + "</ListRecords>"
    return etree.fromstring(f'<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">{body}</OAI-PMH>'.encode())


class FakeServer:
    """LA Referencia's shape: a stateless token 'w/<offset>', two records a page; can lose the list at an offset."""

    def __init__(self, records, page=2, lose_at=None):
        self.records, self.page, self.lose_at, self.calls = records, page, lose_at, []

    def harvest(self, **params):
        self.calls.append(params)
        if "resumptionToken" in params:
            offset = int(params["resumptionToken"].split("/")[1])
            if offset == self.lose_at:
                return SimpleNamespace(xml=page_xml([], error="noRecordsMatch"))
        else:
            offset = 0
            if not self.records:
                return SimpleNamespace(xml=page_xml([], error="noRecordsMatch"))
        nxt = offset + self.page
        token = f"w/{nxt}" if nxt < len(self.records) else ""
        return SimpleNamespace(xml=page_xml(self.records[offset:nxt], token=token, size=len(self.records)))


class FakeS3:
    class exceptions:
        class NoSuchKey(Exception):
            pass

    def __init__(self):
        self.objects = {}

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise self.exceptions.NoSuchKey(Key)
        return {"Body": SimpleNamespace(read=lambda: self.objects[Key])}

    def put_object(self, Bucket, Key, Body, ContentType=None):
        self.objects[Key] = Body


folders = []


def harvester(batch_size=3):
    saved = []

    def save_batch(s3, bucket, n, records, day, folder=None):
        saved.extend((day, r.header.identifier) for r in records)
        folders.append(folder)

    return SimpleNamespace(batch_size=batch_size, save_batch=save_batch,
                           state=SimpleNamespace(metadata_prefix="oai_dc", pmh_set=None)), saved


KEY = B.state_key("lr", "2026-11-24T00:00:00Z", "2026-11-25T00:00:00Z")
FRM, UNTIL = "2026-11-24T00:00:00Z", "2026-11-25T00:00:00Z"


class Walk(unittest.TestCase):
    def test_a_record_with_no_header_is_skipped_and_logged(self):
        """DiVA's Uppsala feed lists one (oxjob #2428); sickle's Record raises on it."""
        h, saved = harvester()
        server = FakeServer(DAY)
        listed = server.harvest

        def harvest(**params):
            answer = listed(**params)
            if params.get("resumptionToken") == "w/2":
                record = answer.xml.find(f".//{B.OAI}record")
                record.remove(record.find(f"{B.OAI}header"))
            return answer

        server.harvest = harvest
        with self.assertLogs("backfill", "WARNING") as logged:
            state = B.walk(h, server, FakeS3(), KEY, FRM, UNTIL)
        self.assertTrue(state["done"])
        self.assertEqual(sorted(i for _, i in saved), sorted(i for i, _ in DAY if i != "oai:x:2"))
        self.assertIn("no header, skipped: oai:x:2", logged.output[0])

    def test_set_is_asked_for_and_has_its_own_state_file(self):
        h, _ = harvester()
        h.state.pmh_set = "all-uu"
        server = FakeServer(DAY)
        key = B.state_key("uu", FRM, UNTIL, "all-uu")
        self.assertNotEqual(key, B.state_key("uu", FRM, UNTIL))
        s3 = FakeS3()
        B.walk(h, server, s3, key, FRM, UNTIL, folder="backfill-quarantine/uu")
        self.assertEqual(server.calls[0]["set"], "all-uu")
        self.assertIn(key, s3.objects)

    def test_set_without_a_quarantine_folder_is_refused(self):
        base = ["backfill_window.py", "--endpoint-id", "uu", "--from", FRM, "--until", UNTIL, "--set", "all-uu"]
        for extra in ([], ["--folder", "repositories/uu"]):
            with mock.patch("sys.argv", base + extra), mock.patch("sys.stderr"), self.assertRaises(SystemExit) as stop:
                B.main()
            self.assertEqual(stop.exception.code, 2)

    def test_walks_the_whole_window_once(self):
        h, saved = harvester()
        s3, server = FakeS3(), FakeServer(DAY)
        state = B.walk(h, server, s3, KEY, FRM, UNTIL)
        self.assertTrue(state["done"])
        self.assertEqual(sorted(i for _, i in saved), sorted(i for i, _ in DAY))
        self.assertEqual({d for d, _ in saved}, {"2026-11-24"})
        self.assertEqual(json.loads(s3.objects[KEY]), {"token": None, "saved": 7, "done": True, "list_size": 7})
        self.assertEqual(server.calls[0], {"verb": "ListRecords", "metadataPrefix": "oai_dc", "from": FRM, "until": UNTIL})

    def test_a_stopped_run_resumes_at_its_saved_token(self):
        h, saved = harvester()
        s3, server = FakeS3(), FakeServer(DAY)
        first = B.walk(h, server, s3, KEY, FRM, UNTIL, stop_at=1)  # past: stops at its first saved batch
        self.assertFalse(first["done"])
        self.assertEqual(first["token"], "w/4")  # pages 0-1 (4 records) saved, then the token for page 2
        server.calls.clear()
        second = B.walk(h, server, s3, KEY, FRM, UNTIL)
        self.assertTrue(second["done"])
        self.assertEqual(server.calls[0], {"verb": "ListRecords", "resumptionToken": "w/4"})
        self.assertEqual(sorted(i for _, i in saved), sorted(i for i, _ in DAY))  # each record once

    def test_a_lost_list_raises_and_keeps_the_last_saved_token(self):
        h, saved = harvester()
        s3 = FakeS3()
        with self.assertRaises(B.LostList):
            B.walk(h, FakeServer(DAY, lose_at=6), s3, KEY, FRM, UNTIL)
        state = json.loads(s3.objects[KEY])
        self.assertEqual((state["token"], state["saved"], state["done"]), ("w/4", 4, False))
        B.walk(h, FakeServer(DAY), s3, KEY, FRM, UNTIL)  # the server answers again: carry on
        self.assertEqual(sorted(i for _, i in saved), sorted(i for i, _ in DAY))

    def test_an_empty_window_is_done(self):
        h, saved = harvester()
        s3 = FakeS3()
        self.assertTrue(B.walk(h, FakeServer([]), s3, KEY, FRM, UNTIL)["done"])
        self.assertEqual(saved, [])
        self.assertTrue(json.loads(s3.objects[KEY])["done"])

    def test_a_done_window_asks_nothing(self):
        h, _ = harvester()
        s3, server = FakeS3(), FakeServer(DAY)
        s3.objects[KEY] = json.dumps({"token": None, "saved": 7, "done": True})
        B.walk(h, server, s3, KEY, FRM, UNTIL)
        self.assertEqual(server.calls, [])

    def test_dry_run_saves_nothing(self):
        h, saved = harvester()
        s3 = FakeS3()
        self.assertEqual(B.walk(h, FakeServer(DAY), s3, KEY, FRM, UNTIL, dry_run=True)["saved"], 7)
        self.assertEqual((saved, s3.objects), ([], {}))



CL = [(f"https://cyberleninka.ru/article/n/slug-{i}", f"2015-02-0{1 + i % 3}T06:00:00Z") for i in range(9)]


class SkipHeld(unittest.TestCase):
    """oxjob #2727: --skip-held saves only records whose slug OpenAlex lacks."""

    def test_held_records_are_skipped_and_counted(self):
        h, saved = harvester(batch_size=100)
        s3 = FakeS3()
        held = {B.held_hash(f"slug-{i}") for i in (0, 2, 3, 7)}
        state = B.walk(h, FakeServer(CL), s3, KEY, FRM, UNTIL, held=held)
        self.assertTrue(state["done"])
        self.assertEqual(sorted(i for _, i in saved), sorted(CL[i][0] for i in (1, 4, 5, 6, 8)))
        self.assertEqual((state["saved"], state["skipped"]), (5, 4))
        self.assertEqual({d for d, _ in saved}, {"2015-02-01", "2015-02-02", "2015-02-03"})

    def test_a_pdf_suffix_and_a_record_with_no_slug(self):
        h, saved = harvester(batch_size=100)
        recs = [("https://cyberleninka.ru/article/n/held-one.pdf", "2015-02-01T00:00:00Z"),
                ("oai:elsewhere:42", "2015-02-01T00:00:00Z")]
        state = B.walk(h, FakeServer(recs), FakeS3(), KEY, FRM, UNTIL, held={B.held_hash("held-one")})
        self.assertEqual([i for _, i in saved], ["oai:elsewhere:42"])  # no key: saved
        self.assertEqual(state["skipped"], 1)

    def test_token_is_saved_every_few_pages_even_when_nothing_is_kept(self):
        h, saved = harvester(batch_size=100)
        s3 = FakeS3()
        held = {B.held_hash(f"slug-{i}") for i in range(9)}
        with self.assertRaises(B.LostList):  # lost at offset 6: the save after pages 1-2 holds
            B.walk(h, FakeServer(CL, lose_at=6), s3, KEY, FRM, UNTIL, held=held, save_every_pages=2)
        state = json.loads(s3.objects[KEY])
        self.assertEqual((state["token"], state["saved"], state["skipped"]), ("w/4", 0, 4))
        first = B.walk(h, FakeServer(CL), s3, KEY, FRM, UNTIL, held=held, save_every_pages=2, stop_at=1)
        self.assertFalse(first["done"])  # stopped after one page; that page's progress is kept
        self.assertEqual((first["token"], first["saved"], first["skipped"]), ("w/6", 0, 6))
        second = B.walk(h, FakeServer(CL), s3, KEY, FRM, UNTIL, held=held, save_every_pages=2)
        self.assertTrue(second["done"])
        self.assertEqual((second["saved"], second["skipped"], saved), (0, 9, []))

    def test_without_held_nothing_changes(self):
        h, saved = harvester()
        s3 = FakeS3()
        state = B.walk(h, FakeServer(DAY), s3, KEY, FRM, UNTIL, save_every_pages=1)
        self.assertNotIn("skipped", state)
        self.assertEqual(len(saved), 7)

    def test_min_interval_spaces_requests(self):
        h, _ = harvester()
        waits = []
        real = B.sleep
        B.sleep = waits.append
        try:
            B.walk(h, FakeServer(DAY), FakeS3(), KEY, FRM, UNTIL, min_interval=1.0)
        finally:
            B.sleep = real
        self.assertEqual(len(waits), 4)  # one before each of the 4 pages
        self.assertTrue(all(0 <= w <= 1.0 for w in waits))

    def test_folder_reaches_save_batch(self):
        h, saved = harvester(batch_size=100)
        folders.clear()
        B.walk(h, FakeServer(CL), FakeS3(), KEY, FRM, UNTIL, held=B.Held([]), folder="backfill-quarantine/x")
        self.assertEqual(len(saved), 9)
        self.assertEqual(set(folders), {"backfill-quarantine/x"})

    def test_load_held_reads_gzip_hex(self):
        import gzip as G
        s3 = FakeS3()
        s3.objects["k"] = G.compress(f"{B.held_hash('a'):016x}\n{B.held_hash('b'):016x}\n".encode())
        held = B.load_held(s3, "k")
        self.assertEqual((len(held), B.held_hash("a") in held, B.held_hash("b") in held, B.held_hash("c") in held),
                         (2, True, True, False))

if __name__ == "__main__":
    unittest.main()
