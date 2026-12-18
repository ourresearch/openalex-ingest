"""Offline check: a closing tag typed `<?em>` no longer cuts a ListRecords page short (oxjob #3127).
python -m unittest -v test_stray_pi. No network, S3 or database."""
import os
import unittest
from unittest.mock import patch

os.environ.setdefault("SOURCES_DATABASE_URL", "postgresql://test:test@127.0.0.1:1/test")

import repositories as R

OAI = "{http://www.openarchives.org/OAI/2.0/}"


def record(n, title):
    return (f'<record><header><identifier>oai:x:{n}</identifier><datestamp>2019-08-14</datestamp></header><metadata>'
            f'<oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" '
            f'xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>{title}</dc:title></oai_dc:dc></metadata></record>')


def page(*titles):
    body = "".join(record(i, t) for i, t in enumerate(titles, 1))
    return (f'<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">'
            f'<ListRecords>{body}<resumptionToken completeListSize="569411" cursor="1001">6099360</resumptionToken>'
            f'</ListRecords></OAI-PMH>').encode()


def server(content):
    def request(method, url, headers=None, **kw):
        r = R.requests.Response()
        r.status_code, r._content, r.url, r.encoding = 200, content, url, "utf-8"
        r.headers["Content-Type"] = "text/xml"
        return r
    return request


class StrayPI(unittest.TestCase):
    def list_records(self, content):
        sickle = R.MySickle("https://muse.example/oai", max_retries=1)
        with patch.object(R, "_tls_tolerant_request", side_effect=server(content)), \
                patch.object(R.host_rate_limiter, "pace"), patch.object(R, "sleep"):
            return sickle.harvest(verb="ListRecords", metadataPrefix="oai_dc")

    def test_typo_closing_tag_keeps_the_rest_of_the_page_and_its_token(self):
        r = self.list_records(page("A", "Kaiser. <em>International Organizations.<?em> New York.", "C"))
        self.assertEqual(len(r.xml.findall(f".//{OAI}record")), 3)
        self.assertEqual(r.xml.find(f".//{OAI}resumptionToken").text, "6099360")
        self.assertIn(b"<em>International Organizations.</em> New York.", r.http_response.content)

    def test_clean_page_is_left_as_received(self):
        content = page("A", "B <em>C</em>").replace(b"<OAI-PMH", b'<?xml-stylesheet type="text/xsl" href="x.xsl"?><OAI-PMH', 1)
        self.assertEqual(self.list_records(content).http_response.content, content)

    def test_declaration_and_real_instructions_never_match(self):
        for s in (b'<?xml version="1.0"?>', b'<?xml-stylesheet href="a.xsl"?>', b"<?pi?>", b"<?pi data?>"):
            self.assertIsNone(R.MySickle._XML_STRAY_PI.search(s), s)


class UnopenedCloser(unittest.TestCase):
    """A closer the page never opens (`</br>`, `</bk>`: MUSE's Leonardo reviews, 2020-07-25) no longer cuts the page."""
    list_records = StrayPI.list_records

    def test_unopened_closers_keep_the_rest_of_the_page_and_its_token(self):
        r = self.list_records(page("A", "The Webcam as an Emerging Cinematic Medium</br> by A. Author. 2018.", "C",
                                   "A Forest of Symbols </bk>\nby A. Author", "Six <i>Concepts</i>. 190 pp.</BR >"))
        self.assertEqual(len(r.xml.findall(f".//{OAI}record")), 5)
        self.assertEqual(r.xml.find(f".//{OAI}resumptionToken").text, "6099360")
        self.assertIn(b"Cinematic Medium  by A. Author.", r.http_response.content)
        self.assertIn(b"Six <i>Concepts</i>. 190 pp. <", r.http_response.content)
        for tag in (b"</br", b"</bk", b"</BR"):
            self.assertNotIn(tag, r.http_response.content)

    def test_paired_and_self_closed_tags_are_left_as_received(self):
        content = page("A<br></br>B", "C<br/>D", "E<br />F", 'G<i class="x">H</i>', "<em>I</em>")
        self.assertEqual(self.list_records(content).http_response.content, content)

    def test_a_name_that_opens_anywhere_is_never_touched(self):
        content = page("A<b>B</b>", "C</b>D")  # stray, but `b` opens on the page: left for a stack-based repair
        self.assertEqual(self.list_records(content).http_response.content, content)


if __name__ == "__main__":
    unittest.main()
