"""Offline check: a host that let our fixed address through for the page checks' name gets that name on direct requests,
every other host keeps USER_AGENT, and Zyte requests keep USER_AGENT everywhere (oxjob #2207).
python -m unittest -v test_page_check_user_agent. No network, S3 or database."""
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


class PageCheckUserAgent(unittest.TestCase):
    def names_sent(self, endpoint, **kw):
        seen = []
        sickle = R.MySickle(endpoint, max_retries=1, **kw)
        record = lambda *a, headers=None, **k: seen.append((headers or {}).get("User-Agent")) or resp(a[-1])
        with patch.object(R, "_tls_tolerant_request", side_effect=record), \
                patch.object(R, "zyte_available", return_value=True), \
                patch.object(R, "zyte_get", side_effect=lambda url, headers, **k: seen.append(headers.get("User-Agent")) or resp(url)), \
                patch.object(R.host_rate_limiter, "pace"), patch.object(R, "sleep"):
            sickle.harvest(verb="Identify")
        return seen

    def test_listed_host_gets_the_page_check_name(self):
        self.assertEqual(self.names_sent("http://hub.hku.hk/oai/request"), [R.PAGE_CHECK_USER_AGENT])

    def test_other_hosts_keep_the_harvester_name(self):
        self.assertEqual(self.names_sent("https://ok.example/oai"), [R.USER_AGENT])

    def test_zyte_keeps_the_harvester_name_on_a_listed_host(self):
        self.assertEqual(self.names_sent("http://hub.hku.hk/oai/request", fetch_via_zyte=True), [R.USER_AGENT])

    def test_the_page_check_name_is_taxicabs(self):
        self.assertTrue(R.PAGE_CHECK_USER_AGENT.startswith("OpenAlexHarvester/1.0 "))
        self.assertEqual(R.PAGE_CHECK_USER_AGENT.split(" ", 1)[1], R.USER_AGENT.split(" ", 1)[1])


if __name__ == "__main__":
    unittest.main()
