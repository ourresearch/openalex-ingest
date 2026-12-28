"""Offline regression tests: python -m unittest -v test_award_fetchers."""
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import pandas as pd
import pyarrow.parquet as pq

import award_fetch
from award_schemas import NSF_SCHEMA, WELLCOME_SCHEMA
import nsf_awards
import wellcome_awards


class FetchTests(unittest.TestCase):
    def test_destination_and_schedule(self):
        now = datetime(2026, 10, 5, tzinfo=timezone.utc)
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(award_fetch.destination('nsf', now),
                             ('openalex-ingest', 'awards/nsf/2026-10-05.parquet'))
        with patch.dict(os.environ, {'NSF_AWARDS_S3_PREFIX': 's3://openalex-ingest/awards/dev-gr1009/nsf/'}):
            with self.assertRaises(ValueError):
                award_fetch.destination('nsf', now)
        self.assertTrue(award_fetch.is_due('nsf', now))
        self.assertFalse(award_fetch.is_due('wellcome', now))
        first = datetime(2026, 11, 1, tzinfo=timezone.utc)
        self.assertTrue(award_fetch.is_due('wellcome', first))
        self.assertFalse(award_fetch.is_due('nsf', first))

    def test_discovery_fails_without_unique_current_link(self):
        link = 'https://cms.wellcome.org/files/Wellcome-grants-awarded-current.xlsx'
        self.assertEqual(wellcome_awards.discover_xlsx(f'<a href="{link}">grants</a>',
                                                     wellcome_awards.WELLCOME_PAGE), link)
        for page in ['<a href="old.xlsx">old</a>',
                     f'<a href="{link}"></a><a href="{link.replace("current", "other")}"></a>',
                     '<a href="https://example.org/Wellcome-grants-awarded-current.xlsx"></a>']:
            with self.assertRaises(ValueError):
                wellcome_awards.discover_xlsx(page, wellcome_awards.WELLCOME_PAGE)

    def test_nsf_archive_stream_and_failed_parse(self):
        class Response:
            def raise_for_status(self): pass
            def json(self):
                return {'files': [{'fileName': '2026.zip', 'size': 10, 'downloadUrl': 'https://example.org'}]}
        class Session:
            def __enter__(self): return self
            def __exit__(self, *args): pass
            def get(self, *args, **kwargs): return Response()
        award = {'awd_id': '1234567', 'awd_amount': 42.0,
                 'perf_inst': {'perf_inst_name': 'University'},
                 'inst': {'inst_name': 'Awardee University', 'inst_country_name': 'United States'},
                 'pi': [{'pi_full_name': 'A'}, {'pi_full_name': 'B'}]}
        def download(session, url, path, **kwargs):
            with zipfile.ZipFile(path, 'w') as z:
                z.writestr('award.json', json.dumps(award))
        with tempfile.TemporaryDirectory() as tmp, patch.object(nsf_awards, 'http_session', Session), \
                patch.object(nsf_awards, 'download', download):
            out = nsf_awards.build(Path(tmp))
            table = pq.read_table(out)
            self.assertEqual(table.schema, NSF_SCHEMA)
            self.assertEqual(table['pi_count'].to_pylist(), [2])
            self.assertEqual(table['inst_name'].to_pylist(), ['University'])
            self.assertEqual(table['awardee_name'].to_pylist(), ['Awardee University'])
            self.assertEqual(table['awardee_country_name'].to_pylist(), ['United States'])
            self.assertFalse((Path(tmp) / 'download.zip').exists())
            self.assertEqual(table['awd_amount'].to_pylist(), [42.0])
            award['awd_id'] = None
            with self.assertRaises(ValueError):
                nsf_awards.build(Path(tmp))

    def test_nsf_historical_amounts_and_refused_urls(self):
        import requests
        listings, asked = [], []
        class Session:
            def __enter__(self): return self
            def __exit__(self, *args): pass
        def list_archives(session):
            listings.append(1)
            return {n: {'fileName': n, 'size': 9, 'downloadUrl': f'{n}?{len(listings)}'} for n in ('1978.zip', 'Historical.zip')}
        def download(session, url, path, **kwargs):
            asked.append(url)
            if refuse and url.endswith('?1'):
                raise requests.HTTPError(response=type('R', (), {'status_code': refuse})())
            with zipfile.ZipFile(path, 'w') as z:
                for n, amd_amt in (('a', 3000), ('b', 0)):       # Historical.zip names the amount amd_amt; 0 stays empty
                    z.writestr(f'{n}.json', json.dumps({'awd_id': url[:4] + n, 'amd_amt': amd_amt}))
        with tempfile.TemporaryDirectory() as tmp, patch.object(nsf_awards, 'http_session', Session), \
                patch.object(nsf_awards, 'list_archives', list_archives), patch.object(nsf_awards, 'download', download), \
                patch.object(nsf_awards.time, 'sleep') as sleep:
            refuse = 403
            table = pq.read_table(nsf_awards.build(Path(tmp)))
            self.assertEqual(dict(zip(table['awd_id'].to_pylist(), table['awd_amount'].to_pylist())),
                             {'1978a': None, '1978b': None, 'Hista': 3000.0, 'Histb': None})
            self.assertEqual(asked, ['1978.zip?1', '1978.zip?2', 'Historical.zip?2'])     # the new list serves the rest too
            sleep.assert_called_once_with(60)
            refuse = 500                                          # anything else still fails at once
            listings.clear()
            with self.assertRaises(requests.HTTPError):
                nsf_awards.build(Path(tmp))
            sleep.assert_called_once()

    def test_wellcome_citable_ids_and_deduplication(self):
        # Use the complete legacy source contract plus the columns transformed by the port.
        columns = [n for n in WELLCOME_SCHEMA.names if n not in {'grant_ref', 'ingested_at', 'additional_locations_json'}]
        frame = pd.DataFrame([{c: None for c in columns} for _ in range(21)])
        frame['internal_id'] = [f'{100000+i}/Z/24/Z' for i in range(20)] + ['100000/Z/24/Z']
        frame['identifier_360g'] = frame['internal_id'].str.replace('/', '_', regex=False).radd('360G-Wellcome-')
        frame.loc[1, 'internal_id'] = None
        frame['amount'] = '1,234.50'
        frame['start_date'] = '2024-01-02'
        more = pd.DataFrame([['100000/Z/24/Z', 'Yes', ' Institute, Harare', 'Harare', 'Zimbabwe'],
                             ['100000/Z/24/Z', 'No', 'Unpaid Site', None, 'Kenya']], columns=list(wellcome_awards.LOCATION_COLUMNS))
        sheets = {'Main Grant List': frame, '# Additional Location Data': more}
        with tempfile.TemporaryDirectory() as tmp, patch.object(pd, 'read_excel', side_effect=lambda *a, **k: dict(sheets)):
            out = wellcome_awards.process_xlsx(Path(tmp) / 'source.xlsx', Path(tmp))
            table = pq.read_table(out)
            self.assertTrue(table.schema.equals(WELLCOME_SCHEMA, check_metadata=False))
            self.assertEqual(table.num_rows, 20)
            self.assertEqual(table['grant_ref'][1].as_py(), '100001/Z/24/Z')
            self.assertEqual(table['amount'][0].as_py(), 1234.5)
            # the second sheet's rows ride on their grant, unfunded ones too; a grant without any has an empty list (#4091)
            found = [json.loads(v) for v in table['additional_locations_json'].to_pylist()]
            self.assertEqual(found[0], [
                {'funded': 'Yes', 'name': 'Institute, Harare', 'city': 'Harare', 'country': 'Zimbabwe'},
                {'funded': 'No', 'name': 'Unpaid Site', 'city': None, 'country': 'Kenya'}])
            self.assertEqual(found[1:], [[]] * 19)
            for broken in (None, more.rename(columns={'Recipient Org:Country': 'Country'}), more.replace('No', 'Maybe'),
                           more.replace('100000/Z/24/Z', '999999/Z/24/Z')):       # gone, renamed, a new value, an unknown grant
                sheets['# Additional Location Data'] = broken
                if broken is None:
                    del sheets['# Additional Location Data']
                with self.assertRaises(ValueError):
                    wellcome_awards.process_xlsx(Path(tmp) / 'source.xlsx', Path(tmp))

    def test_shrink_guard_and_failed_baseline_reads(self):
        import pyarrow as pa
        from unittest.mock import MagicMock
        s3 = MagicMock()
        s3.get_paginator.return_value.paginate.return_value = [{"Contents": [
            {"Key": "awards/dev-gr1009/nsf/2026-10-08.parquet", "LastModified": 1}]}]
        buf = io.BytesIO()
        pq.write_table(pa.table({"award": ["a", "b"]}), buf)
        data = buf.getvalue()
        length = int.from_bytes(data[-8:-4], "little")
        s3.get_object.side_effect = [{"Body": io.BytesIO(data[-8:])},
                                    {"Body": io.BytesIO(data[-length-8:])}]
        self.assertEqual(award_fetch.previous_rows(s3, 'openalex-ingest', 'awards/dev-gr1009/nsf/'), 2)
        s3.get_object.side_effect = OSError('S3 unavailable')
        with self.assertRaises(OSError):
            award_fetch.previous_rows(s3, 'openalex-ingest', 'awards/dev-gr1009/nsf/')

    def test_shrinking_output_cannot_upload(self):
        import pyarrow as pa
        def build(path):
            out = path / "out.parquet"
            pq.write_table(pa.Table.from_pylist([{"awd_id": "1"}], schema=NSF_SCHEMA), out)
            return out
        with patch('sys.argv', ['nsf_awards']), patch.object(award_fetch.boto3, 'client') as client, \
                patch.object(award_fetch, 'previous_rows', return_value=2):
            with self.assertRaisesRegex(ValueError, 'shrank'):
                award_fetch.run('nsf', build, NSF_SCHEMA)
            client.return_value.upload_file.assert_not_called()

    def test_builder_failure_never_uploads_and_cleans_temp(self):
        directory = []
        def fail(path):
            directory.append(path)
            (path / 'partial.zip').write_bytes(b'partial')
            raise ValueError('failed vendor input')
        with patch('sys.argv', ['nsf_awards']), patch.object(award_fetch.boto3, 'client') as client:
            with self.assertRaises(ValueError):
                award_fetch.run('nsf', fail, NSF_SCHEMA)
            client.assert_not_called()
        self.assertFalse(directory[0].exists())

    def test_sentry_never_sends_frame_locals(self):
        # Frame locals can hold secrets such as KAKEN's appid; Sentry must not capture them.
        import sentry_setup
        with patch.dict(os.environ, {'SENTRY_DSN': 'https://k@example.invalid/1'}), \
                patch.object(sentry_setup, '_initialized', False), \
                patch.object(sentry_setup.sentry_sdk, 'init') as init:
            sentry_setup.init_sentry()
        self.assertIs(init.call_args.kwargs['include_local_variables'], False)
        self.assertIs(init.call_args.kwargs['send_default_pii'], False)

    def test_sentry_event_carries_no_query_secret(self):
        # Real SDK, real HTTP request to a local server: neither frame locals nor the
        # httplib breadcrumb may carry the query-string secret. before_send drops the event.
        import http.server
        import threading
        import requests
        import sentry_sdk
        import sentry_setup

        class Quiet(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'ok')

            def log_message(self, *args):
                pass

        server = http.server.HTTPServer(('127.0.0.1', 0), Quiet)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        events = []
        secret = 'appid-' + os.urandom(8).hex()  # Runtime value, as KAKEN_APPID is; never in source context.
        real_init = sentry_sdk.init

        def init(**kwargs):
            return real_init(**kwargs, before_send=lambda event, hint: events.append(event))

        try:
            with patch.dict(os.environ, {'SENTRY_DSN': 'https://k@example.invalid/1'}), \
                    patch.object(sentry_setup, '_initialized', False), \
                    patch.object(sentry_setup.sentry_sdk, 'init', side_effect=init):
                sentry_setup.init_sentry()

                def fetch():
                    appid = secret
                    url = f'http://127.0.0.1:{server.server_port}/opensearch?appid={appid}&st=1'
                    requests.get(url, timeout=5)
                    raise RuntimeError('KAKEN download failed') from None

                try:
                    fetch()
                except RuntimeError as error:
                    sentry_sdk.capture_exception(error)
        finally:
            sentry_sdk.get_client().close()
            server.shutdown()
        self.assertEqual(len(events), 1)
        crumbs = events[0]['breadcrumbs']['values']
        self.assertTrue(any('/opensearch' in json.dumps(c) for c in crumbs))
        self.assertNotIn(secret, json.dumps(events[0], default=str))


if __name__ == '__main__':
    unittest.main()
