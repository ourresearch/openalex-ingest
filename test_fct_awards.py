"""Offline checks for the FCT SciPROJ fetcher: python -m unittest -v test_fct_awards."""
import io
import json
import logging
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import pyarrow.parquet as pq

from award_schemas import FCT_SCHEMA
import fct_awards as fct

C = 'https://www.openaire.eu/cerif-profile/1.1/'
CIENCIA = 'https://www.wikidata.org/wiki/Q122584897'
KEY = 'https://www.wikidata.org/wiki/Q122538528'


def person(pid, name, orcid=None, ciencia=None):
    # The private dump's shape: e-mail, birth date and gender sit next to the name; the fetcher must never copy them.
    return (f'<Person id="{pid}"><CountryCode>Portugal</CountryCode>'
            + (f'<Identifier type="{CIENCIA}">{ciencia}</Identifier>' if ciencia else '')
            + (f'<ORCID>https://orcid.org/{orcid}</ORCID>' if orcid else '')
            + f'<Identifier type="{KEY}">J{pid}</Identifier><PersonName>{name}</PersonName><Birthdate>1980-01-02</Birthdate>'
            f'<Gender>F</Gender><ElectronicAddress>secret{pid}@example.pt</ElectronicAddress></Person>')


def record(pid, ref, title='Título', funder='<Acronym>FCT</Acronym><Name>Fundação para a Ciência e a Tecnologia</Name>'
           '<RORID>https://ror.org/00snfqn58</RORID>', program='PTDC', pi=None, members=(), amount='1000', streams=(),
           subjects='', comment='<!--<Subject scheme="https://w3id.org/cerif/model#ResultPublication_Classification" xml:lang="pt">'
           'Matemática</Subject>-->', extension=''):
    team = ''
    if pi:
        team += f'<PrincipalInvestigator>{person(*pi)}</PrincipalInvestigator><Contact>{person(*pi)}</Contact>'
    team += ''.join(f'<Member>{person(*m)}</Member>' for m in members)
    ident = f'<Identifier type="https://w3id.org/cerif/vocab/IdentifierTypes#ProjectReference">{ref}</Identifier>' if ref else ''
    return (f'<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><ListRecords><record>'
            f'<metadata><Project xmlns="{C}" id="{pid}"><Title xml:lang="pt">{title}</Title>'
            f'<Identifier type="https://w3id.org/cerif/vocab/IdentifierTypes#FundingProgram">{program}</Identifier>{ident}'
            f'<StartDate>2021-01-01</StartDate><EndDate>2023-12-31</EndDate>'
            f'<Consortium><Coordinator><OrgUnit id="1"><Name xml:lang="pt">Universidade de Lisboa</Name>'
            f'<RORID>https://ror.org/01c27hj86</RORID><Country>PT</Country></OrgUnit></Coordinator></Consortium>'
            f'<Team>{team}</Team><Funded><By><OrgUnit id="2">{funder}</OrgUnit></By><As><Funding id="{pid}">'
            f'<Amount currency="EUR">{amount}</Amount></Funding></As></Funded>'
            + ''.join(f'<Funded><By><OrgUnit id="9"><Name>UE</Name></OrgUnit></By><As><Funding id="{pid}B">'
                      f'<Amount currency="{cur}">{v}</Amount></Funding></As></Funded>' for cur, v in streams)
            + f'{comment}{subjects}</Project></metadata>{extension}</record></ListRecords></OAI-PMH>').encode()


CLS = 'https://w3id.org/cerif/model#ResultPublication_Classification'


def subject(text, lang='pt', scheme=CLS, label=None):
    return (f'<Subject' + (f' label="{label}"' if label else '') + f' scheme="{scheme}"'
            + (f' xml:lang="{lang}"' if lang else '') + f'>{text}</Subject>')


def legacy(text, lang='pt', scheme=CLS):
    return f'<!--{subject(text, lang, scheme)}-->'   # FCT's legacy code beside the element ("Fis"); most dropped on 2026-11-18


# what FCT added outside <Project> on 2026-11-18: UN SDG tags and OpenAlex topic links, never research areas
EXTENSION = ('<metadata-extension><Subjects>'
             + subject('https://metadata.un.org/sdg/14', 'en', 'https://metadata.un.org/sdg', 'Life Below Water')
             + subject('https://metadata.un.org/sdg/14', 'pt', 'https://metadata.un.org/sdg', 'Proteger a Vida Marinha')
             + subject('https://openalex.org/14', None, 'https://openalex.org/topics', 'Proteger a Vida Marinha')
             + '</Subjects></metadata-extension>')


def description(**kw):
    return fct.parse_cerif(record('P', 'PTDC/X/1/2024', pi=('1', 'Ana Lima'), **kw))['description']


RECORDS = {
    'p1.xml': record('P1', 'PTDC/MAT/1/2020', pi=('10', 'Doutora Ana Maria Silva', '0000-0002-1825-0097', 'AAAA-BBBB-CCCC'),
                     members=[('11', 'Rui Costa', '0000-0001-5109-3700', 'DDDD-EEEE-FFFF'), ('10', 'Doutora Ana Maria Silva'),
                              ('12', 'Joana Pires')]),
    'p2.xml': record('P2', 'UIDB/00001/2020', pi=('20', 'Carlos Melo'), members=[('21', 'Luis Dias'), ('22', 'Ines Rocha')]),
    'p3.xml': record('P3', '123456', funder='<Acronym>EC</Acronym><Name>European Commission</Name>', program='FP7',
                     pi=('30', 'Pedro Gomes', '0000-0003-1415-9269')),
    'p4.xml': record('P4', None, pi=('40', 'Sem Referencia')),
    'p5.xml': record('P5', '2023.16009.ICDT', pi=('50', 'Marta Pinto', '0000-0002-9079-593X'), amount='37499.76',
                     streams=[('EUR', '212498.64')]),   # FCT's 15% + FEDER's 85% = the project total
}
# SciPROJ's real answer (11-05, tokens replaced): XML with an unbound dataset: prefix, whatever the Accept header asks for.
LISTING = (b'<?xml version="1.0" encoding="UTF-8"?>\n<dataset:public-dataset datestamp="2026-11-09T22:38:38Z" total ="3">\n'
           b'<dump-file name="getDumpXML20261109_PRV.zip">https://api.ptcris.pt/services/getFileDump/c+Tok1</dump-file>\n'
           b'<dump-file name="getDumpXML20261109_PUB.zip">https://api.ptcris.pt/services/getFileDump/b_Tok2</dump-file>\n'
           b'<dump-file name="getDumpXML20261102_PUB.zip">https://api.ptcris.pt/services/getFileDump/a-Tok3</dump-file>\n'
           b'</dataset:public-dataset>')
# The form SciPROJ's Swagger documents, with a byte-order mark.
LISTING_JSON = '\ufeff' + json.dumps({'publicDataset': {'total': 1, 'dumpFiles': [
    {'name': 'getDumpXML20261109_PUB.zip', 'url': 'https://api.ptcris.pt/services/getFileDump/b_Tok2'}]}})


class Response:
    def __init__(self, status, body):
        self.status_code = status
        self.content = body.encode('utf-8') if isinstance(body, str) else body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)


class Session:
    def __init__(self, listings):
        self.listings, self.headers, self.auth, self.calls = listings, {}, None, []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def get(self, url, params=None, headers=None, timeout=None):
        self.calls.append((url, params))
        return self.listings.get(params['year'], Response(404, None))


def zip_bytes(records):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, 'w') as z:
        for name, data in records.items():
            z.writestr(name, data)
    return buf.getvalue()


class FctTest(unittest.TestCase):
    def setUp(self):
        self.env = patch.dict(os.environ, {'SCIPROJ_API_USERNAME': 'u', 'SCIPROJ_API_PASSWORD': 'p'})
        self.env.start()
        self.addCleanup(self.env.stop)

    def run_build(self, listings, records=RECORDS, min_rows=1):
        session = Session(listings)
        downloads = []

        def download(s, url, path, **kw):
            downloads.append(url)
            path.write_bytes(zip_bytes(records))
        with tempfile.TemporaryDirectory() as tmp, patch.object(fct, 'http_session', lambda: session), \
                patch.object(fct, 'download', download), patch.object(fct, 'MIN_ROWS', min_rows):
            out = fct.build(Path(tmp))
            table = pq.read_table(out)
            self.assertFalse((Path(tmp) / 'sciproj.zip').exists())
            return table, session, downloads

    def test_newest_private_dump_and_rows(self):
        year = str(fct.datetime.now(fct.timezone.utc).year)
        table, session, downloads = self.run_build({year: Response(200, LISTING)})
        self.assertEqual(downloads, ['https://api.ptcris.pt/services/getFileDump/b_Tok2'])   # newest; _PUB wins a same-day tie
        self.assertEqual(session.auth, ('u', 'p'))
        self.assertEqual(session.headers['User-Agent'], 'Mozilla/5.0 (compatible; OpenAlex-ingest/1.0; +https://openalex.org)')
        self.assertTrue(table.schema.equals(FCT_SCHEMA))
        rows = {r['funder_award_id']: r for r in table.to_pylist()}
        self.assertEqual(sorted(rows), ['123456', '2023.16009.ICDT', 'PTDC/MAT/1/2020', 'UIDB/00001/2020'])   # no-reference record dropped
        p1 = rows['PTDC/MAT/1/2020']
        self.assertEqual((p1['pi_given'], p1['pi_family'], p1['pi_orcid'], p1['pi_ciencia_id']),
                         ('Doutora Ana Maria', 'Silva', '0000-0002-1825-0097', 'AAAA-BBBB-CCCC'))   # titles leave in walden
        team = json.loads(p1['team_json'])
        self.assertEqual([(m['name'], m['family'], m['orcid'], m['ciencia_id']) for m in team],
                         [('Rui Costa', 'Costa', '0000-0001-5109-3700', 'DDDD-EEEE-FFFF'), ('Joana Pires', 'Pires', None, None)])
        self.assertEqual(p1['source_dump'], 'getDumpXML20261109_PUB.zip')
        self.assertEqual(rows['123456']['funder_key'], 'ec')
        # the amount is the project total across funding streams (FCT + FEDER), as fct.pt published it
        self.assertEqual((rows['2023.16009.ICDT']['amount'], rows['2023.16009.ICDT']['currency']), ('249998.40', 'EUR'))
        self.assertEqual(rows['PTDC/MAT/1/2020']['amount'], '1000.00')
        text = json.dumps(table.to_pylist(), ensure_ascii=False)
        for private in ('@example.pt', '1980-01-02', 'Birthdate', 'Gender', 'J10'):
            self.assertNotIn(private, text)

    def test_previous_year_in_january_and_refusals(self):
        now = fct.datetime.now(fct.timezone.utc)
        table, session, _ = self.run_build({str(now.year - 1): Response(200, LISTING)})
        self.assertEqual([p['year'] for _, p in session.calls], [str(now.year), str(now.year - 1)])
        _, _, downloads = self.run_build({str(now.year): Response(200, LISTING_JSON)})
        self.assertEqual(downloads, ['https://api.ptcris.pt/services/getFileDump/b_Tok2'])
        with self.assertRaisesRegex(RuntimeError, 'no weekly dump'):
            self.run_build({str(now.year): Response(200, b'<dataset:public-dataset total ="0"></dataset:public-dataset>')})
        with self.assertRaisesRegex(ValueError, 'neither'):
            self.run_build({str(now.year): Response(200, b'<html>blocked</html>')})
        off_host = LISTING.replace(b'https://api.ptcris.pt', b'https://evil.example')
        with self.assertRaisesRegex(ValueError, 'off-host'):
            self.run_build({str(now.year): Response(200, off_host)})
        with self.assertRaisesRegex(RuntimeError, '401'):
            self.run_build({str(now.year): Response(401, None)})

    def test_guards(self):
        year = str(fct.datetime.now(fct.timezone.utc).year)
        usd = dict(RECORDS, **{'p6.xml': record('P6', 'PTDC/X/6/2024', pi=('60', 'Rui Dias'), streams=[('USD', '10')])})
        with self.assertRaisesRegex(ValueError, 'not EUR'):
            self.run_build({year: Response(200, LISTING)}, records=usd)
        with self.assertRaisesRegex(ValueError, 'refusing upload'):
            self.run_build({year: Response(200, LISTING)}, min_rows=10)
        no_people = {k: v.replace(b'<PrincipalInvestigator>', b'<X>').replace(b'</PrincipalInvestigator>', b'</X>') for k, v in RECORDS.items()}
        with self.assertRaisesRegex(ValueError, 'PI share'):
            self.run_build({year: Response(200, LISTING)}, records=no_people)
        with patch.dict(os.environ, {'SCIPROJ_API_PASSWORD': ''}), self.assertRaisesRegex(RuntimeError, 'required'):
            self.run_build({})   # before any HTTP

    def test_a_stream_without_an_amount_drops_the_total(self):
        year = str(fct.datetime.now(fct.timezone.utc).year)
        partial = record('P7', 'PTDC/X/7/2024', pi=('70', 'Rita Sousa'), amount='100').replace(
            b'<!--', b'<Funded><By><OrgUnit id="9"><Name>UE</Name></OrgUnit></By></Funded><!--')   # a second stream, no amount
        table, _, _ = self.run_build({year: Response(200, LISTING)}, records=dict(RECORDS, **{'p7.xml': partial}))
        rows = {r['funder_award_id']: r for r in table.to_pylist()}
        self.assertIsNone(rows['PTDC/X/7/2024']['amount'])   # never the 100.00 partial sum
        self.assertEqual(rows['2023.16009.ICDT']['amount'], '249998.40')   # complete streams still sum
        self.assertNotIn('_partial_sum', table.schema.names)
        total = json.loads(table.schema.metadata[b'openalex.funder_total'])   # what the gate reads
        self.assertEqual(total['value'] - sum(total['excluded'].values()), table.num_rows)
        self.assertEqual((total['amount_dropped_partial'], total['amount_dropped_partial_examples']),
                         (1, [['PTDC/X/7/2024', '100.00']]))

    def test_non_finite_amounts_and_an_id_less_pi_stay_out(self):
        year = str(fct.datetime.now(fct.timezone.utc).year)
        recs = dict(RECORDS, **{
            'p8.xml': record('P8', 'PTDC/X/8/2024', pi=('80', 'Ana Lima'), amount='Infinity'),
            'p9.xml': record('P9', 'PTDC/X/9/2024', pi=('', 'Rui Lopes'), members=[('', 'Rui Lopes'), ('', 'Eva Nunes')]),
        })
        table, _, _ = self.run_build({year: Response(200, LISTING)}, records=recs)
        rows = {r['funder_award_id']: r for r in table.to_pylist()}
        self.assertIsNone(rows['PTDC/X/8/2024']['amount'])   # never "inf"
        self.assertEqual([m['name'] for m in json.loads(rows['PTDC/X/9/2024']['team_json'])], ['Eva Nunes'])   # PI left out by name
        mixed = dict(RECORDS, **{'p10.xml': record('P10', 'PTDC/X/10/2024', pi=('100', 'Ana Silva'),
                                                   members=[('', 'Ana Silva'), ('101', 'Ana Silva'), ('102', 'Rui Melo')])})
        table, _, _ = self.run_build({year: Response(200, LISTING)}, records=mixed)
        team = json.loads({r['funder_award_id']: r for r in table.to_pylist()}['PTDC/X/10/2024']['team_json'])
        self.assertEqual([(m['name'], m['person_id']) for m in team], [('Ana Silva', '101'), ('Rui Melo', '102')])   # same-name colleague kept

    def test_sentry_debug_log_never_carries_the_dump_token(self):
        logger = logging.getLogger('sentry_sdk.errors')
        record = logging.LogRecord(logger.name, logging.DEBUG, __file__, 1, '[Tracing] GET %s',
                                   ('https://api.ptcris.pt/services/getFileDump/secretTok',), None)
        ours = [f for f in logger.filters if isinstance(f, fct._RedactToken)]   # sentry adds its own debug-only filter
        self.assertTrue(ours)
        for f in ours:
            f.filter(record)
        self.assertNotIn('secretTok', record.getMessage())
        self.assertIn('getFileDump/***', record.getMessage())

    def test_sentry_events_never_carry_the_dump_token(self):
        event = {'breadcrumbs': {'values': [
            {'category': 'httplib', 'data': {'url': 'https://api.ptcris.pt/services/getFileDump/secretTok', 'method': 'GET'}},
            {'message': 'GET https://api.ptcris.pt/services/getFileDump/secretTok 200'}]}}
        out = fct._redact_dump_links(event, {})
        self.assertNotIn('secretTok', json.dumps(out))
        self.assertIn('getFileDump/***', out['breadcrumbs']['values'][0]['data']['url'])

    def test_a_failed_download_names_the_status_never_the_token(self):
        # 7-8 Dec 2026: every dump link answered 404 "No service was found." and the run said only "download failed".
        # A real local server, so the streamed response is closed by award_fetch.download before the message is built.
        import http.server
        import threading
        import award_fetch

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                body = b'<html><body>No service was found.</body></html>'
                self.send_response(404)
                self.send_header('Content-Type', 'text/html;charset=utf-8')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass
        server = http.server.HTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        url = f'http://127.0.0.1:{server.server_port}/services/getFileDump/secretTok'
        year = str(fct.datetime.now(fct.timezone.utc).year)

        class RealDownloads(Session):   # the listing is faked; the download is a real request
            def get(self, url, params=None, headers=None, timeout=None, **kw):
                if params:
                    return super().get(url, params, headers, timeout)
                return real.get(url, timeout=timeout, **kw)
        real = award_fetch.http_session()
        self.addCleanup(real.close)
        session = RealDownloads({year: Response(200, LISTING)})
        with tempfile.TemporaryDirectory() as tmp, patch.object(fct, 'http_session', lambda: session), \
                patch.object(fct, 'pick_dump', lambda files: ('getDumpXML20261202_PUB.zip', url)), \
                patch.object(award_fetch.time, 'sleep', lambda s: None):
            with self.assertRaises(RuntimeError) as caught:
                fct.build(Path(tmp))
        message = str(caught.exception)
        self.assertTrue(message.endswith('getDumpXML20261202_PUB.zip: HTTP 404 Not Found'), message)
        self.assertNotIn('secretTok', message)
        self.assertIsNone(caught.exception.__cause__)
        self.assertTrue(caught.exception.__suppress_context__)   # the URL in the requests error never reaches the traceback
        self.assertEqual(fct.download_failure(ConnectionError('https://api.ptcris.pt/services/getFileDump/secretTok')),
                         'ConnectionError')

    def test_download_token_never_reaches_a_log_record(self):
        import logging
        with self.assertLogs('urllib3.connectionpool', 'WARNING') as logs:
            logging.getLogger('urllib3.connectionpool').warning("Retrying (%r) after connection broken by '%r': %s",
                                                                 'Retry(total=3)', 'err', '/services/getFileDump/wYfZsecretTok+1')
        self.assertNotIn('secretTok', ''.join(logs.output))
        self.assertIn('getFileDump/***', ''.join(logs.output))

    def test_published_research_area_in_portuguese(self):
        pt = (subject('Ciências Naturais/Física') + subject(' Ciências  Naturais/Física ') + subject('') + subject('n/a')
              + subject('Matemática') + subject('Natural Sciences/Physical Sciences', 'en'))
        self.assertEqual(description(subjects=pt, comment=''), 'Ciências Naturais/Física; Matemática')   # cleaned, deduped

    def test_a_record_with_only_comments_takes_them_by_the_same_rule(self):
        self.assertEqual(description(), 'Matemática')
        old = (legacy('Ciências Naturais e do Ambiente') + legacy('Natural and Environmental Sciences', 'en')
               + legacy('Ciências Agrárias') + legacy('Ciências Agrárias'))
        self.assertEqual(description(comment=old), 'Ciências Naturais e do Ambiente; Ciências Agrárias')   # pt, deduped
        self.assertEqual(description(comment=legacy('Civil Engineering', 'en')), 'Civil Engineering')        # else en
        self.assertIsNone(description(comment=legacy('https://metadata.un.org/sdg/9', 'pt', 'https://metadata.un.org/sdg')))
        self.assertIsNone(description(comment=''))

    def test_published_research_area_wins_over_the_comment(self):
        both = subject('Ciências Naturais/Química') + subject('Natural Sciences/Chemical Sciences', 'en')
        self.assertEqual(description(comment=legacy('Ciências Exatas/Química'), subjects=both), 'Ciências Naturais/Química')

    def test_published_english_when_no_portuguese(self):
        en = subject('Natural Sciences/Physical Sciences', 'en') + subject('', 'pt')
        self.assertEqual(description(comment=legacy('Fis'), subjects=en), 'Natural Sciences/Physical Sciences')

    def test_sdg_and_openalex_topics_are_never_a_research_area(self):
        self.assertEqual(description(comment=legacy('Fis'), extension=EXTENSION), 'Fis')   # falls back to the comment
        self.assertIsNone(description(comment='', extension=EXTENSION))
        self.assertEqual(description(comment=legacy('Fis'), subjects=subject('Ciências Naturais/Física'), extension=EXTENSION),
                         'Ciências Naturais/Física')

    def test_other_schemes_inside_project_are_ignored(self):
        other = (subject('Oceanografia', 'pt', 'https://w3id.org/cerif/vocab/Keywords') + '<Subject xml:lang="pt">Oceanografia</Subject>'
                 + subject('https://openalex.org/14', 'pt', 'https://openalex.org/topics')
                 + subject('https://metadata.un.org/sdg/14', 'pt', 'https://metadata.un.org/sdg'))
        self.assertEqual(description(comment=legacy('Fis'), subjects=other), 'Fis')
        self.assertEqual(description(comment=legacy('Fis'), subjects=other + subject('Ciências Naturais/Física')),
                         'Ciências Naturais/Física')

    def test_prefix(self):
        self.assertEqual(fct.API, 'https://api.ptcris.pt/services/searches/projects/dump')
        import award_fetch
        self.assertEqual(award_fetch.destination('fct_sciproj', fct.datetime(2026, 11, 9))[0], 'openalex-ingest')
        self.assertTrue(award_fetch.destination('fct_sciproj', fct.datetime(2026, 11, 9))[1].startswith('awards/fct_sciproj/'))


if __name__ == '__main__':
    unittest.main()
