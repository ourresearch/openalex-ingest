"""Offline checks of the Omega-PSIR oai_dc rewrite (oxjob #2942): python -m unittest -v test_omega_psir.

Fixtures are records from the Polish Platform of Medical Research's feed (https://ppm.edu.pl/oai), trimmed."""
import os
import re
import unittest
import xml.etree.ElementTree as ET

os.environ.setdefault("SOURCES_DATABASE_URL", "postgresql://test:test@127.0.0.1:1/test")

import omega_psir as O

HEAD = ('<record xmlns="http://www.openarchives.org/OAI/2.0/" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">'
        '<header><identifier>{id}</identifier><datestamp>2026-12-05T01:03:56Z</datestamp>{sets}</header><metadata>'
        '<oai_dc:dc xmlns:dc="http://purl.org/dc/terms/" xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" '
        'xsi:schemaLocation="http://www.openarchives.org/OAI/2.0/oai_dc/ http://www.openarchives.org/OAI/2.0/oai_dc.xsd">')
TAIL = '</oai_dc:dc></metadata></record>'


def rec(body, id="SUM3f254cbdd12d44e09c44a50ebb73a280", sets=("PAPERS", "openaire_cris_publications")):
    return HEAD.format(id=id, sets="".join(f"<setSpec>{s}</setSpec>" for s in sets)) + body + TAIL


ARTICLE = rec(
    '<dc:identifier format="id">SUM3f254cbdd12d44e09c44a50ebb73a280</dc:identifier>'
    '<dc:type>article</dc:type>'
    '<dc:identifier format="doi">10.1111/andr.13512</dc:identifier>'
    '<dc:identifier id="SUM33" prefix="application/pdf" format="file">https://ppm.edu.pl/seam/resource/rest/download/'
    'SUM33?entityId=SUM3f254cbdd12d44e09c44a50ebb73a280&amp;entityType=article</dc:identifier>'
    '<dc:title>Current trends in non-surgical management of Peyronie&amp;apos;s disease-a narrative review</dc:title>'
    '<dc:description prefix="score">140</dc:description>'
    '<dc:description format="collation">505-517</dc:description>'
    '<dc:description format="no">3</dc:description>'
    '<dc:relation format="url">https://onlinelibrary.wiley.com/doi/10.1111/andr.13512</dc:relation>'
    '<dc:identifier format="uri">https://ppm.edu.pl/info/article/SUM3f254cbdd12d44e09c44a50ebb73a280/</dc:identifier>'
    '<dc:creator id="SUMf26">Anna Kozub</dc:creator>'
    '<dc:creator id="SUM290">Agata Suleja</dc:creator>'
    '<dc:source prefix="date">2024</dc:source>'
    '<dc:source format="journalissue name">Andrology</dc:source>'
    '<dc:source format="ISSN">2047-2919</dc:source>'
    '<dc:language format="code">en</dc:language>'
    '<dc:language format="PL">angielski</dc:language>'
    '<dc:language format="EN">English</dc:language>'
    '<dc:rights>true</dc:rights>'
    '<dc:subject>Penile Induration</dc:subject>')

CHAPTER = rec(
    '<dc:identifier format="id">SUMdf7a</dc:identifier><dc:type>book</dc:type>'
    '<dc:title>Molecular characterization of Clostridioides difficile strains</dc:title>'
    '<dc:description prefix="score">0</dc:description>'
    '<dc:identifier format="uri">https://ppm.edu.pl/info/article/SUMdf7a/</dc:identifier>'
    '<dc:creator>Julia Dziarska</dc:creator>'
    '<dc:source prefix="date">2023</dc:source>'
    '<dc:source format="book name">SIMC International Medical Congress Of Silesia, Katowice, May 17-20</dc:source>',
    id="SUMdf7a")

THESIS = rec(
    '<dc:identifier format="id">SUM854b</dc:identifier><dc:type>phd</dc:type>'
    '<dc:title xml:lang="en">Analysis of the nutritional status of children aged 10-13</dc:title>'
    '<dc:title xml:lang="pl">Analiza stopnia odżywienia dzieci w wieku 10-13 lat</dc:title>'
    '<dc:description format="abstract" xml:lang="en">Background: nutrition disorders in children.</dc:description>'
    '<dc:description format="abstract" xml:lang="pl">Wstęp: zaburzenia odżywienia u dzieci.</dc:description>'
    '<dc:description format="keywords" xml:lang="pl">otyłość, dzieci</dc:description>'
    '<dc:description format="status">finished</dc:description>'
    '<dc:contributor format="supervisor">Marek Kucharzewski</dc:contributor>'
    '<dc:creator>Agnieszka Kordek</dc:creator>'
    '<dc:date>2021</dc:date><dc:date prefix="defenseDate">2021-11-18</dc:date>'
    '<dc:identifier format="uri">https://ppm.edu.pl/info/phd/SUM854b/</dc:identifier>'
    '<dc:publisher>Śląski Uniwersytet Medyczny</dc:publisher>'
    '<dc:publisher format="publisherLocation">Katowice</dc:publisher>'
    '<dc:language format="code">pl</dc:language>',
    id="SUM854b", sets=("PHD_THESES",))

DATASET = rec(
    '<dc:identifier format="id">UMB83d8</dc:identifier>'
    '<dc:identifier format="doi">Doi:10.18150/6QXRPF</dc:identifier>'
    '<dc:title xml:lang="en">Raw data for project: cannabigerol and hepatocyte matrix proteins</dc:title>'
    '<dc:description format="versionNo">1.0</dc:description>'
    '<dc:description format="topVersion">true</dc:description>'
    '<dc:isVersionOf format="first">https://ppm.edu.pl/info/researchdata/UMB83d8/</dc:isVersionOf>'
    '<dc:identifier format="uri">https://ppm.edu.pl/info/researchdata/UMB83d8/</dc:identifier>'
    '<dc:date>2024</dc:date>',
    id="UMB83d8", sets=("openaire_cris_products", "RESEARCH_DATA"))

# Newer Omega-PSIR releases (University of Opole, SGH, SGGW; oxjob #2939) name each field's kind in `prefix` and put a
# file's MIME type in `format`, the other way round from PPM. Trimmed from cris.sgh.waw.pl/oai, 6 Dec 2026.
PREFIX_CHAPTER = rec(
    '<dc:identifier prefix="id">SGH6ac6</dc:identifier><dc:type>book</dc:type>'
    '<dc:identifier prefix="doi">10.1007/978-3-030-55277-0_1</dc:identifier>'
    '<dc:identifier id="SGH75e5" prefix="file" format="application/pdf">https://cris.sgh.waw.pl/seam/resource/rest/'
    'download/SGH75e5?entityId=SGH6ac6&amp;entityType=article</dc:identifier>'
    '<dc:title>Financialization of the Economy Versus Fintech Processes in the Perspective of 2030</dc:title>'
    '<dc:description prefix="abstract" xml:lang="en">The phenomenon of financialization is multifaceted.</dc:description>'
    '<dc:description prefix="keywords" xml:lang="en">financialization, economy</dc:description>'
    '<dc:description prefix="score">20</dc:description>'
    '<dc:description prefix="collation">1-14</dc:description>'
    '<dc:relation prefix="url">https://rd.springer.com/chapter/10.1007/978-3-030-55277-0_1</dc:relation>'
    '<dc:identifier prefix="uri">https://cris.sgh.waw.pl/info/article/SGH6ac6/</dc:identifier>'
    '<dc:creator id="SGH82c1">Piotr Staszkiewicz</dc:creator>'
    '<dc:publisher prefix="publisherLocation">Cham</dc:publisher>'
    '<dc:publisher>Springer</dc:publisher>'
    '<dc:source prefix="date">2021</dc:source>'
    '<dc:source prefix="book name">Digitalization in Finance and Accounting: 20th Annual Conference on Finance and '
    'Accounting (ACFA 2019) Prague, Czech Republic</dc:source>'
    '<dc:language prefix="code">en</dc:language>'
    '<dc:language prefix="PL">angielski</dc:language>'
    '<dc:language prefix="EN">English</dc:language>',
    id="SGH6ac6")

DELETED = ('<record xmlns="http://www.openarchives.org/OAI/2.0/"><header status="deleted">'
           '<identifier>UML3a4d</identifier><datestamp>2021-05-31T08:02:42Z</datestamp>'
           '<setSpec>BOOKS</setSpec></header></record>')

PLAIN_DC = ('<record xmlns="http://www.openarchives.org/OAI/2.0/"><header><identifier>oai:x.org:1</identifier>'
            '<datestamp>2026-01-01</datestamp></header><metadata>'
            '<oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" '
            'xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:dcterms="http://purl.org/dc/terms/">'
            '<dc:title>A title</dc:title><dc:description>An abstract</dc:description>'
            '<dcterms:license>http://creativecommons.org/licenses/by/4.0/</dcterms:license>'
            '</oai_dc:dc></metadata></record>')


def fields(xml):
    """Rewrite a record and return its Dublin Core fields as {name: [texts]} (all must be in the elements namespace)."""
    el = ET.fromstring(xml)
    assert O.normalise(el)
    wrapper = el.find(f"{O.OAI}metadata")[0]
    out = {}
    for c in wrapper:
        assert c.tag.startswith(O.DC), c.tag
        assert not c.attrib
        out.setdefault(c.tag[len(O.DC):], []).append(c.text)
    return out


class Rewrite(unittest.TestCase):
    def test_article(self):
        f = fields(ARTICLE)
        self.assertEqual(f["title"], ["Current trends in non-surgical management of Peyronie's disease-a narrative review"])
        self.assertEqual(f["creator"], ["Anna Kozub", "Agata Suleja"])
        self.assertEqual(f["date"], ["2024"])
        self.assertEqual(f["source"], ["Andrology"])
        self.assertEqual(f["type"], ["article"])
        self.assertEqual(f["language"], ["en"])
        # the record page first, then the DOI; no internal id, no file links (behind a robot check)
        self.assertEqual(f["identifier"], ["https://ppm.edu.pl/info/article/SUM3f254cbdd12d44e09c44a50ebb73a280/",
                                           "doi:10.1111/andr.13512"])
        self.assertNotIn("description", f)  # points score, pages and issue are not abstracts
        self.assertNotIn("rights", f)  # "true"
        self.assertEqual(f["relation"], ["https://onlinelibrary.wiley.com/doi/10.1111/andr.13512"])

    def test_paper_in_a_book_is_a_chapter(self):
        f = fields(CHAPTER)
        self.assertEqual(f["type"], ["book chapter"])  # as PPM's own CERIF types it, conference books included
        self.assertEqual(f["source"], ["SIMC International Medical Congress Of Silesia, Katowice, May 17-20"])
        self.assertEqual(f["date"], ["2023"])

    def test_book_name_outside_papers_keeps_book(self):
        f = fields(CHAPTER.replace("<setSpec>PAPERS</setSpec>", "<setSpec>BOOKS</setSpec>"))
        self.assertEqual(f["type"], ["book"])

    def test_thesis(self):
        f = fields(THESIS)
        self.assertEqual(f["title"], ["Analiza stopnia odżywienia dzieci w wieku 10-13 lat"])  # the record's language
        self.assertEqual(f["description"], ["Wstęp: zaburzenia odżywienia u dzieci.",
                                            "Background: nutrition disorders in children."])
        self.assertEqual(f["subject"], ["otyłość, dzieci"])
        self.assertEqual(f["type"], ["doctoral thesis"])
        self.assertEqual(f["date"], ["2021", "2021-11-18"])
        self.assertEqual(f["publisher"], ["Śląski Uniwersytet Medyczny"])
        self.assertEqual(f["contributor"], ["Marek Kucharzewski"])

    def test_dataset(self):
        f = fields(DATASET)
        self.assertEqual(f["type"], ["dataset"])
        self.assertEqual(f["identifier"], ["https://ppm.edu.pl/info/researchdata/UMB83d8/", "doi:10.18150/6QXRPF"])
        self.assertNotIn("description", f)

    def test_kind_in_prefix(self):
        f = fields(PREFIX_CHAPTER)
        self.assertEqual(f["identifier"], ["https://cris.sgh.waw.pl/info/article/SGH6ac6/",
                                           "doi:10.1007/978-3-030-55277-0_1"])  # no internal id, no file link
        self.assertEqual(f["description"], ["The phenomenon of financialization is multifaceted."])
        self.assertEqual(f["subject"], ["financialization, economy"])
        self.assertEqual(f["type"], ["book chapter"])
        self.assertEqual(f["source"], ["Digitalization in Finance and Accounting: 20th Annual Conference on Finance and "
                                       "Accounting (ACFA 2019) Prague, Czech Republic"])
        self.assertEqual(f["date"], ["2021"])
        self.assertEqual(f["language"], ["en"])
        self.assertEqual(f["publisher"], ["Springer"])

    def test_empty_format_is_no_format(self):
        f = fields(PREFIX_CHAPTER.replace('prefix="doi"', 'prefix="doi" format=""'))
        self.assertIn("doi:10.1007/978-3-030-55277-0_1", f["identifier"])

    def test_untouched(self):
        for xml in (DELETED, PLAIN_DC):
            el = ET.fromstring(xml)
            before = ET.tostring(el)
            self.assertFalse(O.normalise(el))
            self.assertEqual(ET.tostring(el), before)


class Doi(unittest.TestCase):
    def test_cleaning(self):
        cases = {
            "10.1111/andr.13512": "10.1111/andr.13512",
            "10.1002/mds.26298Digital Object Identifier (DOI)": "10.1002/mds.26298",
            "Doi:10.18150/6QXRPF": "10.18150/6QXRPF",
            "http://dx.doi.org/10.26106/bwv5-gb97": "10.26106/bwv5-gb97",
            "10.1234/abc.": "10.1234/abc",
            # never guessed: spaces left inside, two DOIs run together, trailing words
            "10.7150/ ijms .14110": None,
            "10.1234/foo 10.5678/bar": None,
            "10.1234/foo10.5678/bar": None,
            "10.1002/mds.26298 PMID: 123": None,
            "brak": None,
            "10.1234/": None,
        }
        for text, want in cases.items():
            self.assertEqual(O.clean_doi(text), want, text)


class Scope(unittest.TestCase):
    def test_only_the_listed_endpoint(self):
        import repositories as R
        self.assertEqual(R.OMEGA_PSIR_ENDPOINTS, {"xbp2fynxef69uwbyhpnn", "6irzd58p3gu9h7depurj", "eqllhoxqvyx34r2y81v1",
                                                  "fak05iotao18ujytlwcv", "rla44bbywndf2ndvs1m0", "4yj2eirars8uc4fwxttz",
                                                  "ntgi5lhuodtpe4r2j5yi"})

    def test_mixed_namespaces_untouched(self):
        mixed = ARTICLE.replace('<dc:subject>Penile Induration</dc:subject>',
                                '<x:subject xmlns:x="http://purl.org/dc/elements/1.1/">Penile Induration</x:subject>')
        el = ET.fromstring(mixed)
        self.assertFalse(O.normalise(el))


class AsSaved(unittest.TestCase):
    def test_prefixes_repo_py_reads(self):
        """Serialised as save_batch does, the fields carry the dc: prefix inside the ns1:dc wrapper (Repo.py's schema)."""
        root = ET.Element("oai_records")
        for xml in (DELETED, ARTICLE, THESIS):
            el = ET.fromstring(xml)
            O.normalise(el)
            root.append(el)
        out = ET.tostring(root, encoding="unicode", method="xml")
        self.assertIn("<ns1:dc ", out)
        self.assertIn("<dc:title>Current trends", out)
        self.assertIn("<dc:date>2024</dc:date>", out)
        self.assertNotRegex(out, r"<ns[1-9]\d*:(title|creator|identifier)")  # ns0 is the OAI header's
        self.assertIsNone(re.search(r"purl\.org/dc/terms", out))


if __name__ == "__main__":
    unittest.main()
