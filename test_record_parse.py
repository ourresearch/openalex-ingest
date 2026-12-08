"""Offline checks for records whose XML ElementTree refuses (oxjob #3127): python -m unittest -v test_record_parse.
No network, S3 or database."""
import gzip
import json
import os
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

from lxml import etree
from sickle.response import XMLParser  # the recover-mode parser sickle reads every page with

os.environ.setdefault("SOURCES_DATABASE_URL", "postgresql://test:test@127.0.0.1:1/test")

import repositories as R  # noqa: E402

OAI = "http://www.openarchives.org/OAI/2.0/"
DC = "http://purl.org/dc/elements/1.1/"


def listed(record_xml):
    """record.raw as sickle makes it: the record element of a page parsed in recover mode, serialized alone."""
    page = (f'<OAI-PMH xmlns="{OAI}"><ListRecords>{record_xml}</ListRecords></OAI-PMH>').encode()
    elem = etree.XML(page, parser=XMLParser).find(f".//{{{OAI}}}record")
    return etree.tostring(elem, encoding="unicode")


def record(identifier, metadata):
    return (f'<record><header><identifier>{identifier}</identifier><datestamp>2016-09-07</datestamp></header>'
            f'<metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="{DC}">'
            f'{metadata}</oai_dc:dc></metadata></record>')


def rec(identifier, raw):
    return SimpleNamespace(header=SimpleNamespace(identifier=identifier, datestamp="2016-09-07"), raw=raw)


OAI_DC = "http://www.openarchives.org/OAI/2.0/oai_dc/"
GOOD = listed(record("oai:x:1", "<dc:title>Plain title</dc:title>"))
# MathML in a title with no xmlns:mml anywhere in the page
MATHML = listed(record("oai:x:2", "<dc:title>On <mml:math><mml:mi>x</mml:mi></mml:math> spaces</dc:title>"))
HOPELESS = '<record xmlns="http://www.openarchives.org/OAI/2.0/"><header><identifier>oai:x:4</identifier></header><a></record>'
_DC_OPEN = (f'<oai_dc:dc xmlns:oai_dc="{OAI_DC}" xmlns:dc="{DC}" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" '
            'xsi:schemaLocation="http://www.openarchives.org/OAI/2.0/oai_dc/  http://www.openarchives.org/OAI/2.0/oai_dc.xsd">')
_RECORD_OPEN = '<record xmlns="http://www.openarchives.org/OAI/2.0/" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">'
# record.raw of oai:ojs.pkp.sfu.ca:article/1289 (fountainjournals.com, set JMSS) as the harvester listed it on 8 Dec 2026,
# abstract cut: an OJS test title closed oai_dc:dc early, and it stopped that feed's walk every day
FOUNTAIN_1289 = (_RECORD_OPEN + '<header><identifier>oai:ojs.pkp.sfu.ca:article/1289</identifier><datestamp>2026-03-29T08:46:35Z'
                 '</datestamp><setSpec>JMSS:ART</setSpec></header><metadata>' + _DC_OPEN +
                 '<dc:title xml:lang=""/>en""&gt;Test</oai_dc:dc><dc:title xml:lang="en">Appraisal of Indigenous Interview '
                 'Programme Presentation: A Study of Masoyinbo</dc:title><dc:creator xml:lang="en">Akintunde, Raheem '
                 'Adegbenga</dc:creator></metadata></record>')
# record.raw of oai:muse.jhu.edu:/article/33343 (Project MUSE), record ~21,400 of its 2016-09-07 listing: the error every
# daily MUSE run stopped at ("unbound prefix: line 1, column 658")
MUSE_33343 = (_RECORD_OPEN + '<header><identifier>oai:muse.jhu.edu:/article/33343</identifier>'
              '<datestamp>2016-09-07</datestamp><setSpec>tech</setSpec></header><metadata>'
              + _DC_OPEN.replace('oai_dc/  http', 'oai_dc/              http') +
              '<dc:title>The Culture of Wilderness: Agriculture as Colonization in the American West </dc:title> (review) '
              '</oai_dc:dc><dc:description>Technology and Culture - Volume 40, Number 2, April 1999</dc:description>'
              '<dc:publisher>Johns Hopkins University Press</dc:publisher><dc:date>1999-04-01</dc:date>'
              '<dc:identifier>https://muse.jhu.edu/pub/1/article/33343</dc:identifier><dc:type>text</dc:type>'
              '<dc:format>text/html</dc:format><dc:creator>R. Douglas Hurt</dc:creator></metadata></record>')


def dc_fields(elem):
    """The dc:* elements where Walden reads them: <metadata>/<oai_dc:dc>/dc:*."""
    dc = elem.find(f"{{{OAI}}}metadata/{{{OAI_DC}}}dc")
    return [(e.tag.split("}")[1], (e.text or "").strip()) for e in dc if e.tag.startswith(f"{{{DC}}}")]


class RepairRecordXml(unittest.TestCase):
    def test_listed_records_are_refused_as_listed(self):
        for raw in (MATHML, FOUNTAIN_1289):
            with self.assertRaises(ET.ParseError):
                ET.fromstring(raw)
        with self.assertRaisesRegex(ET.ParseError, "unbound prefix: line 1, column 658"):
            ET.fromstring(MUSE_33343)

    def test_mathml_gets_its_namespace_and_keeps_its_text(self):
        elem = ET.fromstring(R.repair_record_xml(MATHML))
        title = elem.find(f".//{{{DC}}}title")
        self.assertEqual("".join(title.itertext()), "On x spaces")
        self.assertIsNotNone(title.find("{http://www.w3.org/1998/Math/MathML}math"))

    def test_muse_record_keeps_every_field_inside_oai_dc(self):
        fields = dc_fields(ET.fromstring(R.repair_record_xml(MUSE_33343)))
        self.assertEqual([f for f, _ in fields],
                         ["title", "description", "publisher", "date", "identifier", "type", "format", "creator"])
        self.assertIn(("creator", "R. Douglas Hurt"), fields)

    def test_fountain_record_keeps_its_title_and_creator_inside_oai_dc(self):
        fields = dc_fields(ET.fromstring(R.repair_record_xml(FOUNTAIN_1289)))
        self.assertIn(("title", "Appraisal of Indigenous Interview Programme Presentation: A Study of Masoyinbo"), fields)
        self.assertIn(("creator", "Akintunde, Raheem Adegbenga"), fields)

    def test_unknown_undeclared_prefix_is_not_guessed(self):
        self.assertIsNone(R.repair_record_xml(listed(record("oai:x:5", "<dc:title>a <foo:b>c</foo:b></dc:title>"))))

    def test_prefix_declared_further_in_is_left_alone(self):
        raw = listed(record("oai:x:6", '<dc:title>a <foo:b xmlns:foo="urn:x">c</foo:b> <mml:mi>x</mml:mi></dc:title>'))
        fixed = R.repair_record_xml(raw)
        self.assertNotIn('xmlns:foo="http', fixed)
        ET.fromstring(fixed)

    def test_quoted_gt_in_a_root_attribute(self):
        self.assertIsNone(R.declare_missing_prefixes(f'<record a="x>y" xmlns:dc="{DC}"><dc:title>a</dc:title></record>'))

    def test_no_repair_that_applies_is_none(self):
        self.assertIsNone(R.repair_record_xml(f'<record xmlns:dc="{DC}"><dc:title>a</dc:title></record>'))
        self.assertIsNone(R.repair_record_xml(HOPELESS))


class FakeS3:
    def __init__(self):
        self.put = {}

    def head_object(self, Bucket, Key):
        if Key not in self.put:
            raise R.ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {}

    def put_object(self, Bucket, Key, Body, ContentType, Metadata):
        self.put[Key] = (gzip.decompress(Body).decode(), Metadata)


def harvester(endpoint_id="094c7585538cba87263", prefix="oai_dc"):
    ep = SimpleNamespace(id=endpoint_id, metadata_prefix=prefix, fetch_via_zyte=False, pmh_url="http://x/oai")
    with patch.object(R.EndpointHarvester, "detect_date_format", return_value="%Y-%m-%d"):
        return R.EndpointHarvester(ep, db_session=None)


class SaveBatch(unittest.TestCase):
    def test_bad_records_no_longer_stop_the_batch(self):
        h, s3 = harvester(), FakeS3()
        h.save_batch(s3, "bucket", 5, [rec("oai:x:1", GOOD), rec("oai:x:2", MATHML), rec("oai:x:4", HOPELESS)], "2016-09-07")
        (main_key, (main, meta)), = [(k, v) for k, v in s3.put.items() if not k.startswith("malformed/")]
        self.assertTrue(main_key.startswith("held/repositories/094c7585538cba87263/2016/09/07/"))
        self.assertEqual(meta["record_count"], "2")
        self.assertEqual(len(ET.fromstring(main)), 2)
        (aside_key, (aside, aside_meta)), = [(k, v) for k, v in s3.put.items() if k.startswith("malformed/")]
        self.assertRegex(aside_key, r"^malformed/094c7585538cba87263/2016/09/07/[0-9a-f]{12}\.jsonl\.gz$")
        line, = [json.loads(x) for x in aside.splitlines()]
        self.assertEqual((line["identifier"], line["raw"]), ("oai:x:4", HOPELESS))
        self.assertIn("mismatched tag", line["error"])
        self.assertEqual((h.records_repaired, h.records_unparsed), (1, 1))

    def test_a_record_defusedxml_refuses_is_set_aside(self):
        h, s3 = harvester("other"), FakeS3()
        h.save_batch(s3, "bucket", 1, [rec("oai:x:1", GOOD), rec("oai:x:7", '<!DOCTYPE r [<!ENTITY a "b">]><r>&a;</r>')],
                     "2016-09-07")
        self.assertEqual(sorted(k.split("/")[0] for k in s3.put), ["malformed", "repositories"])

    def test_only_unparseable_records_write_no_batch_file(self):
        h, s3 = harvester("other"), FakeS3()
        h.save_batch(s3, "bucket", 1, [rec("oai:x:4", HOPELESS)], "2016-09-07")
        self.assertEqual([k.split("/")[0] for k in s3.put], ["malformed"])

    def test_a_broken_feed_still_stops_the_walk(self):
        h, s3 = harvester("other"), FakeS3()
        with self.assertRaises(ET.ParseError):
            h.save_batch(s3, "bucket", 1, [rec(f"oai:x:{i}", HOPELESS) for i in range(6)] + [rec("oai:x:1", GOOD)] * 4,
                         "2016-09-07")
        self.assertEqual(s3.put, {})

    def test_a_saved_batch_is_skipped_on_the_next_run(self):
        h, s3 = harvester("other"), FakeS3()
        batch = [rec("oai:x:1", GOOD), rec("oai:x:2", MATHML)]
        h.save_batch(s3, "bucket", 1, batch, "2016-09-07")
        first = dict(s3.put)
        h.save_batch(s3, "bucket", 1, batch, "2016-09-07")
        self.assertEqual(s3.put, first)

    def test_clean_batch_is_written_as_before(self):
        h, s3 = harvester("other"), FakeS3()
        h.save_batch(s3, "bucket", 1, [rec("oai:x:1", GOOD)], "2016-09-07")
        (key, (body, meta)), = s3.put.items()
        self.assertTrue(key.startswith("repositories/other/2016/09/07/"))
        expected = ET.Element("oai_records")
        expected.append(ET.fromstring(GOOD))
        self.assertEqual(body, ET.tostring(expected, encoding="unicode", method="xml"))
        self.assertEqual((meta["record_count"], h.records_repaired, h.records_unparsed), ("1", 0, 0))


if __name__ == "__main__":
    unittest.main()
