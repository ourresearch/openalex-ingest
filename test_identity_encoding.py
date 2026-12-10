"""Offline check: a body cut short (gzip sent with the uncompressed Content-Length) switches the harvest to identity
encoding for the rest of the run, without spending a retry (oxjob #1226).
python -m unittest -v test_identity_encoding. No network, S3 or database."""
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


def gzip_lying_server(seen):
    """Cuts the body short unless asked for identity, like reflexion.hec.ca."""
    def request(method, url, headers=None, **kw):
        seen.append(dict(headers or {}))
        if (headers or {}).get("Accept-Encoding") != "identity":
            raise R.requests.exceptions.ChunkedEncodingError("Connection broken: IncompleteRead(534 bytes read, 688 more expected)")
        return resp(url)
    return request


class IdentityEncoding(unittest.TestCase):
    def harvest(self, endpoint, server, sickle=None):
        sickle = sickle or R.MySickle(endpoint, max_retries=1)
        with patch.object(R, "_tls_tolerant_request", side_effect=server), \
                patch.object(R.host_rate_limiter, "pace"), patch.object(R, "sleep"):
            return sickle, sickle.harvest(verb="Identify")

    def test_cut_short_body_retries_as_identity_without_spending_a_retry(self):
        seen = []
        sickle, r = self.harvest("https://repo.example/oai", gzip_lying_server(seen))
        self.assertEqual(r.http_response.content, XML)
        self.assertEqual([h.get("Accept-Encoding") for h in seen], [None, "identity"])
        self.assertTrue(sickle.identity_encoding)

    def test_identity_sticks_for_the_rest_of_the_run(self):
        seen = []
        sickle, _ = self.harvest("https://repo.example/oai", gzip_lying_server(seen))
        self.harvest(None, gzip_lying_server(seen), sickle=sickle)
        self.assertEqual([h.get("Accept-Encoding") for h in seen], [None, "identity", "identity"])

    def test_listed_host_asks_for_identity_from_the_first_request(self):
        seen = []
        self.harvest("https://reflexion.hec.ca/in/rest/oai", gzip_lying_server(seen))
        self.assertEqual([h.get("Accept-Encoding") for h in seen], ["identity"])

    def test_identity_that_still_fails_raises_after_one_extra_request(self):
        seen = []

        def always_cut(method, url, headers=None, **kw):
            seen.append(dict(headers))
            raise R.requests.exceptions.ChunkedEncodingError("Connection broken: IncompleteRead(534 bytes read, 688 more expected)")
        with self.assertRaises(R.requests.exceptions.ChunkedEncodingError):
            self.harvest("https://repo.example/oai", always_cut)
        self.assertEqual([h.get("Accept-Encoding") for h in seen], [None, "identity"])

    def test_body_cut_without_a_content_length_keeps_gzip(self):
        seen = []

        def reset(method, url, headers=None, **kw):
            seen.append(dict(headers))
            raise R.requests.exceptions.ChunkedEncodingError("Connection broken: ConnectionResetError(54, 'reset by peer')")
        with self.assertRaises(R.requests.exceptions.ChunkedEncodingError):
            self.harvest("https://repo.example/oai", reset)
        self.assertEqual([h.get("Accept-Encoding") for h in seen], [None])

    def test_zyte_never_gets_accept_encoding(self):
        seen = []
        sickle = R.MySickle("https://reflexion.hec.ca/in/rest/oai", max_retries=1, fetch_via_zyte=True)
        with patch.object(R, "zyte_available", return_value=True), \
                patch.object(R, "zyte_get", side_effect=lambda url, headers, **kw: seen.append(dict(headers)) or resp(url)), \
                patch.object(R.host_rate_limiter, "pace"):
            sickle.harvest(verb="Identify")
        self.assertEqual(seen, [{"User-Agent": R.USER_AGENT}])

    def test_other_hosts_keep_the_default_encoding(self):
        seen = []
        self.harvest("https://ok.example/oai", lambda m, url, headers=None, **kw: seen.append(dict(headers)) or resp(url))
        self.assertEqual(seen, [{"User-Agent": R.USER_AGENT}])


if __name__ == "__main__":
    unittest.main()
