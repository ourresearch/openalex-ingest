"""Offline check: an OAI base URL that already carries a query string keeps it, and the verb follows '&' (oxjob #954).
python -m unittest -v test_oai_get_url. No network, S3 or database."""
import os
import unittest
from unittest.mock import patch

os.environ.setdefault("SOURCES_DATABASE_URL", "postgresql://test:test@127.0.0.1:1/test")

import repositories as R

XML = b'<?xml version="1.0"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><Identify/></OAI-PMH>'


def resp(url):
    r = R.requests.Response()
    r.status_code, r._content, r.url, r.encoding = 200, XML, url, "utf-8"
    r.headers["Content-Type"] = "text/xml"
    return r


class OaiGetUrl(unittest.TestCase):
    def test_plain_base_takes_question_mark(self):
        self.assertEqual(R.oai_get_url("https://h.example/oai", {"verb": "Identify"}),
                         "https://h.example/oai?verb=Identify")

    def test_base_with_query_string_takes_ampersand(self):
        self.assertEqual(R.oai_get_url("https://ijlsss.com/?ijlsss_oai=1",
                                       {"verb": "ListRecords", "metadataPrefix": "oai_dc", "from": "2024-01-01"}),
                         "https://ijlsss.com/?ijlsss_oai=1&verb=ListRecords&metadataPrefix=oai_dc&from=2024-01-01")

    def test_base_ending_in_separator_adds_none(self):
        self.assertEqual(R.oai_get_url("https://h.example/oai?", {"verb": "Identify"}), "https://h.example/oai?verb=Identify")
        self.assertEqual(R.oai_get_url("https://h.example/?a=1&", {"verb": "Identify"}),
                         "https://h.example/?a=1&verb=Identify")

    def test_harvest_requests_the_joined_url(self):
        seen = []
        with patch.object(R, "_tls_tolerant_request", side_effect=lambda m, url, **kw: seen.append(url) or resp(url)), \
                patch.object(R.host_rate_limiter, "pace"):
            R.MySickle("https://ijlsss.com/?ijlsss_oai=1").harvest(verb="Identify")
        self.assertEqual(seen, ["https://ijlsss.com/?ijlsss_oai=1&verb=Identify"])


if __name__ == "__main__":
    unittest.main()
