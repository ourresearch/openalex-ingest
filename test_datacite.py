"""Offline checks for datacite.py's hourly checkpoint and re-check (oxjob #2284): python -m unittest -v test_datacite.
No network or S3."""
import datetime
import gzip
import json
import unittest
from unittest.mock import patch

import requests

import datacite as D

UTC = datetime.timezone.utc


class FakeS3:
    class exceptions:
        class NoSuchKey(Exception):
            pass

    def __init__(self, objects=None):
        self.objects = dict(objects or {})

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise self.exceptions.NoSuchKey()
        body = self.objects[Key]

        class Body:
            def read(self_inner):
                return body
        return {"Body": Body()}

    def put_object(self, Bucket, Key, Body, ContentType):
        self.objects[Key] = Body if isinstance(Body, bytes) else Body.encode()

    def delete_object(self, Bucket, Key):
        self.objects.pop(Key, None)

    def get_paginator(self, _):
        objects = self.objects

        class Pages:
            def paginate(self_inner, Bucket, Prefix):
                return [{"Contents": [{"Key": k} for k in sorted(objects) if k.startswith(Prefix)]}]
        return Pages()


def work(doi, updated):
    return {"id": doi, "attributes": {"updated": updated}}


class FakeDataCite:
    """Serves hour pulls (one page per hour), counts, day listings and 100-DOI fetches from a dict of records."""

    def __init__(self, records, short_hours=(), fail_hours=(), extra_count=None):
        self.records = records               # doi -> updated ISO string
        self.short_hours = set(short_hours)  # hours whose first pull drops one record
        self.fail_hours = set(fail_hours)    # hours whose pull always raises
        self.extra_count = extra_count or {}
        self.pulls = {}

    def in_window(self, query):
        start, end = query[len("updated:["):-1].split(" TO ")
        return sorted(d for d, u in self.records.items() if start <= u <= end)

    def __call__(self, url, params=None):
        params = params or {}
        if "query" in params and params["query"].startswith("doi:("):
            dois = [d.strip('"') for d in params["query"][5:-1].split(" OR ")]
            return {"data": [work(d, self.records[d]) for d in dois if d in self.records]}
        if "query" in params:   # count
            q = params["query"]
            return {"meta": {"total": len(self.in_window(q)) + self.extra_count.get(q, 0)}}
        query = url.split("query=")[1].split("&")[0]
        hour = query[len("updated:["):len("updated:[") + 13]
        if hour in self.fail_hours:
            raise requests.exceptions.ConnectionError("boom")
        dois = self.in_window(query)
        n = self.pulls[hour] = self.pulls.get(hour, 0) + 1
        if hour in self.short_hours and n == 1:
            dois = dois[1:]
        return {"meta": {"total": len(dois)}, "data": [work(d, self.records[d]) for d in dois], "links": {}}


def s3_ids(fake_s3, prefix="datacite/works/"):
    ids = []
    for key, body in fake_s3.objects.items():
        if key.startswith(prefix):
            ids.extend(w["id"] for w in json.loads(gzip.decompress(body)))
    return ids


class DataCiteHarvestTest(unittest.TestCase):
    def setUp(self):
        self.s3 = FakeS3()
        patches = [patch.object(D, "s3", self.s3), patch.object(D.time, "sleep", lambda s: None)]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def run_hours(self, api, start, end, checkpoint=True):
        with patch.object(D, "get_json", api):
            return D.pull_hours(start, end, checkpoint)

    def test_short_hour_is_pulled_again(self):
        api = FakeDataCite({"10.1/a": "2026-11-15T10:05:00Z", "10.1/b": "2026-11-15T10:50:00Z"},
                           short_hours={"2026-11-15T10"})
        self.run_hours(api, datetime.datetime(2026, 11, 15, 10, tzinfo=UTC), datetime.datetime(2026, 11, 15, 11, tzinfo=UTC))
        self.assertEqual(api.pulls["2026-11-15T10"], 2)
        self.assertEqual(set(s3_ids(self.s3)), {"10.1/a", "10.1/b"})

    def short_page_api(self, records, short_pulls):
        """Serves the hour in pages of 1000. DataCite's fault: a page asked for the nth time (n in short_pulls[offset])
        drops 172 records from its middle and, being under the page size, comes without a next link."""
        asked = []

        def api(url, params=None):
            if params:   # count
                return {"meta": {"total": len(records)}}
            offset = int(url.split("page[cursor]=")[1].split("&")[0]) - 1
            asked.append(offset)
            page = records[offset:offset + 1000]
            if asked.count(offset) in short_pulls.get(offset, ()):
                page = page[:300] + page[472:]
            links = {"next": f"x?page[cursor]={offset + 1001}&q"} if len(page) == 1000 else {}
            return {"meta": {"total": len(records)}, "links": links,
                    "data": [work(d, "2026-12-24T20:11:10Z") for d in page]}
        return api, asked

    def test_short_page_is_asked_for_again_and_the_hour_goes_on(self):
        records = [f"10.1/A{i:04d}" for i in range(3500)]
        api, asked = self.short_page_api(records, {1000: (1, 2), 2000: (1,)})
        self.run_hours(api, datetime.datetime(2026, 12, 24, 20, tzinfo=UTC), datetime.datetime(2026, 12, 24, 21, tzinfo=UTC))
        self.assertEqual(asked, [0, 1000, 1000, 1000, 2000, 2000, 3000])   # never back to page 1
        self.assertEqual(sorted(s3_ids(self.s3)), records)   # each record written once
        self.assertEqual(json.loads(self.s3.objects[D.CHECKPOINT_KEY])["next_hour"], "2026-12-24T21")

    def test_partial_answers_to_one_page_are_not_added_up(self):
        """B leaves the hour between two short answers, A B E then A C E: together four ids, as many as DataCite now
        counts (A C D E), but D is missing. Only a whole answer may end the hour."""
        answers = [("ABE", 5), ("ACE", 4), ("ACDE", 4)]

        def api(url, params=None):
            if params:   # count
                return {"meta": {"total": 4}}
            page, total = answers.pop(0)
            return {"meta": {"total": total}, "links": {}, "data": [work(d, "2026-12-24T20:11:10Z") for d in page]}
        self.run_hours(api, datetime.datetime(2026, 12, 24, 20, tzinfo=UTC), datetime.datetime(2026, 12, 24, 21, tzinfo=UTC))
        self.assertEqual(answers, [])
        self.assertEqual(sorted(s3_ids(self.s3)), ["A", "C", "D", "E"])

    def test_one_low_count_does_not_end_the_hour(self):
        records = [f"10.1/{i:04d}" for i in range(2500)]
        page_api, asked = self.short_page_api(records, {1000: (1,)})
        api = lambda url, params=None: {"meta": {"total": 1500}} if params else page_api(url)
        self.run_hours(api, datetime.datetime(2026, 12, 24, 20, tzinfo=UTC), datetime.datetime(2026, 12, 24, 21, tzinfo=UTC))
        self.assertEqual(sorted(s3_ids(self.s3)), records)

    def test_page_that_stays_short_restarts_the_hour_then_fails(self):
        records = [f"10.1/{i:04d}" for i in range(2500)]
        api, asked = self.short_page_api(records, {1000: range(1, 100)})
        with self.assertRaisesRegex(RuntimeError, "got 1828 of 2500"):
            self.run_hours(api, datetime.datetime(2026, 12, 24, 20, tzinfo=UTC), datetime.datetime(2026, 12, 24, 21, tzinfo=UTC))
        self.assertEqual(asked, ([0] + [1000] * D.PAGE_ATTEMPTS) * D.HOUR_ATTEMPTS)
        self.assertNotIn(D.CHECKPOINT_KEY, self.s3.objects)

    def test_checkpoint_stops_at_the_hour_that_failed(self):
        api = FakeDataCite({"10.1/a": "2026-11-15T10:05:00Z", "10.1/b": "2026-11-15T11:05:00Z"},
                           fail_hours={"2026-11-15T11"})
        with self.assertRaises(RuntimeError):
            self.run_hours(api, datetime.datetime(2026, 11, 15, 10, tzinfo=UTC), datetime.datetime(2026, 11, 15, 13, tzinfo=UTC))
        self.assertEqual(json.loads(self.s3.objects[D.CHECKPOINT_KEY])["next_hour"], "2026-11-15T11")
        self.assertNotIn(D.LOCK_KEY, self.s3.objects)

    def test_live_lock_stops_a_second_run(self):
        self.s3.put_object(None, D.LOCK_KEY, json.dumps({"run": "other", "at": D.utcnow().isoformat()}), None)
        api = FakeDataCite({"10.1/a": "2026-11-15T10:05:00Z"})
        ran = self.run_hours(api, datetime.datetime(2026, 11, 15, 10, tzinfo=UTC), datetime.datetime(2026, 11, 15, 11, tzinfo=UTC))
        self.assertFalse(ran)
        self.assertEqual(s3_ids(self.s3), [])

    def test_backfill_leaves_the_checkpoint_alone(self):
        api = FakeDataCite({"10.1/a": "2025-08-20T10:05:00Z"})
        self.run_hours(api, datetime.datetime(2025, 8, 20, tzinfo=UTC), datetime.datetime(2025, 8, 21, tzinfo=UTC), False)
        self.assertEqual(s3_ids(self.s3), ["10.1/a"])
        self.assertNotIn(D.CHECKPOINT_KEY, self.s3.objects)

    def test_recheck_fetches_only_what_the_day_folder_lacks(self):
        records = {f"10.1/{i}": "2026-10-05T02:31:00Z" for i in range(250)}
        with patch.object(D, "get_json", FakeDataCite(records)):
            D.write_batch(datetime.datetime(2026, 10, 5, tzinfo=UTC), "batch_02_1",
                          [work(f"10.1/{i}", records[f"10.1/{i}"]) for i in range(100)])
            with patch.object(D, "listed_ids", lambda day: sorted(records)):
                fetched = D.recheck_day(datetime.datetime(2026, 10, 5, tzinfo=UTC))
                again = D.recheck_day(datetime.datetime(2026, 10, 5, tzinfo=UTC))
        self.assertEqual((fetched, again), (150, 0))
        self.assertEqual(sorted(s3_ids(self.s3)), sorted(records))

    def test_listing_that_stops_short_resumes_from_its_last_page(self):
        records = [f"10.1/{i:04d}" for i in range(2500)]
        cut = {"done": False}

        def api(url, params=None):
            if params:   # count
                return {"meta": {"total": len(records)}}
            offset = int(url.split("page[cursor]=")[1].split("&")[0]) - 1
            page = records[offset:offset + 1000]
            if offset == 1000 and not cut["done"]:   # DataCite ends the listing mid-way once
                cut["done"] = True
                return {"data": [{"id": d} for d in page[:400]], "links": {}}
            links = {"next": f"x?page[cursor]={offset + 1001}&q"} if offset + 1000 < len(records) else {}
            return {"data": [{"id": d} for d in page], "links": links}

        with patch.object(D, "get_json", api):
            ids = D.listed_ids(datetime.datetime(2025, 12, 17, tzinfo=UTC))
        self.assertTrue(cut["done"])
        self.assertEqual(ids, {d.lower() for d in records})

    def test_listing_with_many_short_pages_finishes(self):
        records = [f"10.1/a{i:04d}" for i in range(5500)]
        api, asked = self.short_page_api(records, {0: (1,), 1000: (1, 2), 3000: (1,), 4000: (1, 2)})
        with patch.object(D, "get_json", api):
            ids = D.listed_ids(datetime.datetime(2026, 11, 26, tzinfo=UTC))
        self.assertEqual(asked, [0, 0, 1000, 1000, 1000, 2000, 3000, 3000, 4000, 4000, 4000, 5000])
        self.assertEqual(ids, set(records))

    def test_listing_page_that_stays_short_fails(self):
        records = [f"10.1/{i:04d}" for i in range(2500)]
        api, asked = self.short_page_api(records, {1000: range(1, 100)})
        waits = []
        with patch.object(D, "get_json", api), patch.object(D.time, "sleep", waits.append):
            with self.assertRaisesRegex(RuntimeError, "DataCite listing of 2026-11-26 came back short: 1828 of 2500"):
                D.listed_ids(datetime.datetime(2026, 11, 26, tzinfo=UTC))
        self.assertEqual(asked, ([0] + [1000] * D.PAGE_ATTEMPTS) * D.LISTING_WALKS)
        self.assertEqual(waits, [10 * n for n in range(1, D.PAGE_ATTEMPTS)] * D.LISTING_WALKS)

    def test_one_low_count_does_not_end_the_listing(self):
        records = [f"10.1/{i:04d}" for i in range(2500)]
        page_api, asked = self.short_page_api(records, {1000: (1,)})
        api = lambda url, params=None: {"meta": {"total": 1500}} if params else page_api(url)
        with patch.object(D, "get_json", api), patch.object(D.time, "sleep", lambda s: None):
            ids = D.listed_ids(datetime.datetime(2026, 12, 24, tzinfo=UTC))
        self.assertEqual(ids, set(records))

    def test_listing_walks_the_day_again_when_full_pages_lacked_records(self):
        """DataCite's fault on 19 Dec: pages of the first walk look full (1000 records and a next link) yet hold
        records out of order or miss some, so the walk reaches the end short; the second walk fills the set."""
        records = [f"10.1/{i:04d}" for i in range(2500)]
        walks = []

        def api(url, params=None):
            if params:   # count
                return {"meta": {"total": len(records)}}
            offset = int(url.split("page[cursor]=")[1].split("&")[0]) - 1
            if offset == 0:
                walks.append(0)
            page = records[offset:offset + 1000]
            if len(walks) == 1 and offset == 1000:
                page = page[:950] + records[:50]   # 50 missing, padded with records already seen
            links = {"next": f"x?page[cursor]={offset + 1001}&q"} if len(page) == 1000 else {}
            return {"meta": {"total": len(records)}, "links": links,
                    "data": [work(d, "2026-11-26T20:11:10Z") for d in page]}

        with patch.object(D, "get_json", api), patch.object(D.time, "sleep", lambda s: None):
            ids = D.listed_ids(datetime.datetime(2026, 11, 26, tzinfo=UTC))
        self.assertEqual(len(walks), 2)
        self.assertEqual(ids, set(records))

    def test_one_failed_recheck_day_does_not_stop_the_others(self):
        done = []

        def recheck(day):
            if day.day == 2:
                raise RuntimeError("short listing")
            done.append(day.day)

        with patch.object(D, "recheck_day", recheck), patch.object(D.sentry_sdk, "capture_exception", lambda e: None):
            with self.assertRaisesRegex(RuntimeError, "2026-11-02"):
                D.recheck_days(D.days("2026-11-01", "2026-11-03"))
        self.assertEqual(done, [1, 3])


if __name__ == "__main__":
    unittest.main()
