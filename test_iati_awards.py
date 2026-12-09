"""Offline checks for the IATI fetcher (FCDO, Sida, Norad): python -m pytest -q test_iati_awards.py."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from defusedxml import EntitiesForbidden
import pyarrow.parquet as pq

from award_schemas import IATI_SCHEMA
import iati_awards as iati

BULK = "https://bulk-data.iatistandard.org"
ORGS = {"reporting_orgs": [
    {"short_name": "fcdo", "organisation_identifier": "GB-GOV-1"},
    {"short_name": "sida", "organisation_identifier": "SE-0"},
    {"short_name": "norad", "organisation_identifier": "NO-BRC-971277882"},
    {"short_name": "other", "organisation_identifier": "XM-1"}]}


def activity(iid, body, updated="2026-11-02T00:00:00Z", hierarchy="1"):
    return (f'<iati-activity last-updated-datetime="{updated}" default-currency="GBP" hierarchy="{hierarchy}">'
            f'<iati-identifier>{iid}</iati-identifier><reporting-org ref="GB-GOV-1" type="10"><narrative>FCDO</narrative>'
            f'</reporting-org>{body}</iati-activity>')


def activities(*acts, ns=""):
    return f'<?xml version="1.0"?><iati-activities version="2.03"{ns}>{"".join(acts)}</iati-activities>'


FCDO_CHILD = ('<title><narrative>Vaccine trials</narrative></title><description type="1"><narrative>Trials in Kenya'
              '</narrative></description><participating-org role="1" ref="GB-GOV-1"><narrative>FCDO</narrative>'
              '</participating-org><participating-org role="4" ref="GB-CHC-1"><narrative>Some Trust</narrative>'
              '</participating-org><activity-date type="2" iso-date="2024-01-15"/><activity-date type="3" '
              'iso-date="2027-12-31"/><recipient-country code="KE" percentage="100"/><sector vocabulary="1" '
              'code="12182" percentage="100"/><budget type="1" status="2"><period-start iso-date="2024-04-01"/>'
              '<period-end iso-date="2025-03-31"/><value value-date="2024-04-01">500000</value></budget>'
              '<transaction><transaction-type code="2"/><transaction-date iso-date="2024-01-15"/><value '
              'value-date="2024-01-15">750000</value><receiver-org ref="GB-COH-0001"><narrative>Oxford Vaccine Ltd'
              '</narrative></receiver-org></transaction>')
FCDO_FILES = {
    "fcdo-org": '<?xml version="1.0"?><iati-organisations version="2.03"></iati-organisations>',
    "fcdo-set-1": activities(
        activity("GB-GOV-1-300123", '<title><narrative>Malaria programme</narrative></title>'
                 '<related-activity type="2" ref="GB-GOV-1-300123-101"/>'),
        activity("GB-GOV-1-300123-101", FCDO_CHILD, hierarchy="2"),
        activity("GB-GOV-1-300123-102", '<title><narrative>Roads</narrative></title><sector code="21020"/>'
                 '<budget><value>100</value></budget>', hierarchy="2")),
    "fcdo-set-2": activities(activity("GB-GOV-1-300123-101", "<title><narrative>Old copy</narrative></title>",
                                      updated="2025-01-01T00:00:00Z", hierarchy="2")),
}


class Bulk:
    """Serves the Bulk Data Service's two indexes (get_json) and its cached XML files (download)."""

    def __init__(self, files, publisher="fcdo", fail=None):
        self.files, self.fail, self.downloads = files, fail, []
        self.datasets = {"index_created": "2026-12-09T03:00:00Z", "datasets": [
            {"short_name": name, "reporting_org_short_name": publisher, "source_url": f"https://pub.example/{name}.xml",
             "last_known_good_dataset": {"cached_dataset_xml_url": f"{BULK}/{publisher}/{name}.xml"}}
            for name in files] + [
            {"short_name": f"{publisher}-gone", "reporting_org_short_name": publisher, "last_known_good_dataset": None},
            {"short_name": "other-1", "reporting_org_short_name": "other",
             "last_known_good_dataset": {"cached_dataset_xml_url": f"{BULK}/other/other-1.xml"}}]}

    def get_json(self, session, url):
        return {f"{BULK}/reporting-orgs": ORGS, f"{BULK}/datasets-full": self.datasets}[url]

    def download(self, session, url, path):
        name = url.rsplit("/", 1)[1][:-4]
        self.downloads.append(name)
        if name == self.fail:
            raise OSError("connection reset")
        path.write_text(self.files[name], encoding="utf-8")


class IatiFetcherTest(unittest.TestCase):
    def build(self, bulk, short):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        with patch.object(iati, "get_json", bulk.get_json), patch.object(iati, "download", bulk.download), \
                patch.object(iati, "FILE_DELAY", 0):
            path = iati.build(None, {}, short, f"iati_{short}", Path(tmp.name))
        self.assertEqual([p.name for p in Path(tmp.name).iterdir()], [path.name])   # each XML deleted once read
        return pq.read_table(path)

    def test_fcdo_leaf_award_and_the_laptop_columns(self):
        bulk = Bulk(FCDO_FILES)
        table = self.build(bulk, "fcdo")
        self.assertTrue(table.schema.equals(IATI_SCHEMA, check_metadata=False))
        self.assertEqual(bulk.downloads, ["fcdo-org", "fcdo-set-1", "fcdo-set-2"])     # sorted; never other publishers'
        [row] = table.to_pylist()                    # the programme groups, the road is not research, the old copy loses
        self.assertEqual({k: row[k] for k in ("iati_identifier", "title", "funder_award_id", "openalex_funder_id",
                                              "provenance", "publisher_org_id", "parent_title", "landing_page_url",
                                              "award_amount", "award_currency", "award_amount_basis", "award_start_date",
                                              "award_end_date", "lead_org_name", "lead_org_country", "research_rule_ids",
                                              "is_research", "ship", "dataset_name", "source_xml_url")},
                         {"iati_identifier": "GB-GOV-1-300123-101", "title": "Vaccine trials", "funder_award_id": "300123-101",
                          "openalex_funder_id": "4320330760", "provenance": "iati_fcdo", "publisher_org_id": "GB-GOV-1",
                          "parent_title": "Malaria programme",
                          "landing_page_url": "https://devtracker.fcdo.gov.uk/programme/GB-GOV-1-300123/summary",
                          "award_amount": "500000.0", "award_currency": "GBP", "award_amount_basis": "budget",
                          "award_start_date": "2024-01-15", "award_end_date": "2027-12-31",
                          "lead_org_name": "Oxford Vaccine Ltd", "lead_org_country": "GB", "research_rule_ids": '["dac_12182"]',
                          "is_research": "true", "ship": "true", "dataset_name": "fcdo-set-1",
                          "source_xml_url": "https://pub.example/fcdo-set-1.xml"})
        total = json.loads(table.schema.metadata[b"openalex.funder_total"])             # what the funder-total gate reads
        self.assertEqual({k: total[k] for k in ("value", "files", "files_without_copy", "activities_parsed",
                                                "duplicate_identifiers", "awards", "research_awards", "shipped")},
                         {"value": 3, "files": 3, "files_without_copy": ["fcdo-gone"], "activities_parsed": 4,
                          "duplicate_identifiers": 1, "awards": 2, "research_awards": 1, "shipped": 1})

    def test_norad_routes_two_funders_and_reads_the_activity_page(self):
        def norad(iid, funder_ref, page=""):
            return activity(iid, f'<title><narrative>NORHED II: {iid}</narrative></title><participating-org role="1" '
                                 f'ref="{funder_ref}"/><sector code="11420"/><budget><value>2000000</value></budget>{page}')
        page = '<document-link url="https://norad.example/p/1" format="text/html"><category code="A12"/></document-link>'
        table = self.build(Bulk({"norad-2025": activities(norad("NO-BRC-971277882-QZA-12/0345", "NO-BRC-971277882", page),
                                                          norad("NO-BRC-971277882-QZA-13/0001", "NO-BRC-972417920"))},
                                publisher="norad"), "norad")
        self.assertEqual([(r["funder_award_id"], r["openalex_funder_id"], r["landing_page_url"], r["research_rule_ids"])
                          for r in table.to_pylist()],
                         [("QZA-12/0345", "4320332589", "https://norad.example/p/1", '["norad_norhed"]'),
                          ("QZA-13/0001", "4320310117",                                  # MFA; no page: d-portal
                           "https://d-portal.org/q.html?aid=NO-BRC-971277882-QZA-13/0001", '["norad_norhed"]')])

    def test_sida_contribution_rolls_up_its_slices(self):
        ns = ' xmlns:sida="http://sida.se/ns"'
        parent = activity("SE-0-SE-6-1234567", '<title><narrative>Research cooperation Uganda</narrative></title>'
                                               '<participating-org role="3" ref="SE-6"/><related-activity type="2" '
                                               'ref="SE-0-SE-6-1234567-UG"/><sida:strategy code="1140103">Research '
                                               'cooperation 2022-2028</sida:strategy>')
        child = activity("SE-0-SE-6-1234567-UG", '<participating-org role="4" ref="UG-1"><narrative>Makerere University'
                                                 '</narrative></participating-org><activity-date type="2" '
                                                 'iso-date="2023-07-01"/><transaction><transaction-type code="2"/><value '
                                                 'currency="SEK">9000000</value><receiver-org ref="UG-1"><narrative>'
                                                 'Makerere University</narrative></receiver-org></transaction>',
                         hierarchy="2")
        [row] = self.build(Bulk({"sida-1": activities(parent, child, ns=ns)}, publisher="sida"), "sida").to_pylist()
        self.assertEqual({k: row[k] for k in ("funder_award_id", "openalex_funder_id", "award_amount", "award_currency",
                                              "award_amount_basis", "award_start_date", "lead_org_name",
                                              "lead_org_country", "research_rule_ids", "landing_page_url")},
                         {"funder_award_id": "1234567", "openalex_funder_id": "4320307875", "award_amount": "9000000.0",
                          "award_currency": "SEK", "award_amount_basis": "children_commitment",
                          "award_start_date": "2023-07-01", "lead_org_name": "Makerere University",
                          "lead_org_country": "UG", "research_rule_ids": '["sida_research_cooperation"]',
                          "landing_page_url": "https://openaid.se/en/contributions/SE-0-SE-6-1234567"})

    def test_a_failed_or_unsafe_file_fails_the_row(self):
        with self.assertRaises(OSError):
            self.build(Bulk(FCDO_FILES, fail="fcdo-set-2"), "fcdo")                      # never a partial corpus
        bomb = ('<?xml version="1.0"?><!DOCTYPE x [<!ENTITY a "aaaa">]><iati-activities version="2.03">'
                + activity("GB-GOV-1-9", "<title><narrative>&a;</narrative></title>") + "</iati-activities>")
        with self.assertRaises(EntitiesForbidden):
            self.build(Bulk({"fcdo-set-1": bomb}), "fcdo")

    def test_main_runs_one_object_per_walden_row_and_names_failures(self):
        calls = []

        def run(source, build, schema):
            calls.append((source, schema))
            if source == "iati_norad":
                raise ValueError("Output shrank from 247 to 200; refusing upload")
        with patch.object(iati, "run", run), self.assertRaises(SystemExit) as stop:
            iati.main()
        self.assertEqual(calls, [("iati_sida", IATI_SCHEMA), ("iati_norad", IATI_SCHEMA), ("iati_fcdo", IATI_SCHEMA)])
        self.assertIn("['iati_norad']", str(stop.exception))
        self.assertEqual(len(iati.RULES), 13)
        self.assertEqual({k: len(v) for k, v in iati.CONFIGS.items()}, {"sida": 1, "norad": 2, "fcdo": 1})


if __name__ == "__main__":
    unittest.main()
