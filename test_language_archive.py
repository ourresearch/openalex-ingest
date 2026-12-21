"""Offline checks of The Language Archive's CMD rewrite (oxjob #3749): python -m unittest -v test_language_archive.

Fixtures are records from https://archive.mpi.nl/oai2 (metadataPrefix=cmd), trimmed; participants renamed."""
import hashlib
import os
import re
import unittest
import xml.etree.ElementTree as ET
from unittest import mock

os.environ.setdefault("SOURCES_DATABASE_URL", "postgresql://test:test@127.0.0.1:1/test")

import language_archive as L

OAI = "{http://www.openarchives.org/OAI/2.0/}"
DC = "{http://purl.org/dc/elements/1.1/}"
WRAP = '<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">{}</OAI-PMH>'

SESSION = """<record><header><identifier>oai:www.mpi.nl:tla_1839_00_0000_0000_0014_DDEB_7</identifier><datestamp>2021-12-14T07:14:53Z</datestamp><setSpec>tla_1839_00_0000_0000_0009_8262_2</setSpec></header><metadata><cmd:CMD xmlns:cmd="http://www.clarin.eu/cmd/" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" CMDVersion="1.1" xsi:schemaLocation="http://www.clarin.eu/cmd/ http://catalog.clarin.eu/ds/ComponentRegistry/rest/registry/profiles/clarin.eu:cr1:p_1407745712035/xsd"><cmd:Header xmlns:lat="http://lat.mpi.nl/"><cmd:MdCreator>Editor - Profile:local/SESSION.Profile.xml</cmd:MdCreator><cmd:MdCreationDate>2011-03-07</cmd:MdCreationDate><cmd:MdSelfLink lat:flatURI="tla:1839_00_0000_0000_0014_DDEB_7">https://hdl.handle.net/1839/00-0000-0000-0014-DDEB-7</cmd:MdSelfLink><cmd:MdProfile>clarin.eu:cr1:p_1407745712035</cmd:MdProfile><cmd:MdCollectionDisplayName>MPI für Bildungsforschung</cmd:MdCollectionDisplayName></cmd:Header><cmd:Components xmlns:lat="http://lat.mpi.nl/"><cmd:lat-session><cmd:Name>MPIB_Family_1992-08-25</cmd:Name><cmd:Title>Family, 25aug1992</cmd:Title><cmd:Date>1992-08-25</cmd:Date><cmd:descriptions><cmd:Description xml:lang="deu">Familie X
25. August 1992
Diskussionskarten
Würfelspiel "Mäxchen"</cmd:Description><cmd:Description xml:lang="eng">family X
25 august 1992
stimulus cards
German children's dice game "Mäxchen"</cmd:Description></cmd:descriptions><cmd:Project><cmd:Name>Transition to Adolescence in the Family (TAF) / Von der Kindheit zur Jugend in der Familie (KJF)</cmd:Name><cmd:Title>Transition to Adolescence in the Family (TAF) / Von der Kindheit zur Jugend in der Familie (KJF)</cmd:Title></cmd:Project><cmd:Actors><cmd:Actor><cmd:Role>Researcher</cmd:Role><cmd:Name>Kurt Kreppner</cmd:Name><cmd:FullName>Kurt Kreppner</cmd:FullName><cmd:Anonymized>false</cmd:Anonymized></cmd:Actor><cmd:Actor><cmd:Role>Participant</cmd:Role><cmd:Name>Child1 Family</cmd:Name><cmd:FullName>Child1 Family</cmd:FullName><cmd:Anonymized>true</cmd:Anonymized></cmd:Actor><cmd:Actor><cmd:Role>Participant</cmd:Role><cmd:Name>Child2 Family</cmd:Name><cmd:FullName>Child2 Family</cmd:FullName><cmd:Anonymized>true</cmd:Anonymized></cmd:Actor><cmd:Actor><cmd:Role>Participant</cmd:Role><cmd:Name>Child3 Family</cmd:Name><cmd:FullName>Child3 Family</cmd:FullName><cmd:Anonymized>true</cmd:Anonymized></cmd:Actor><cmd:Actor><cmd:Role>Participant</cmd:Role><cmd:Name>Father Family</cmd:Name><cmd:FullName>Father Family</cmd:FullName><cmd:Anonymized>true</cmd:Anonymized></cmd:Actor><cmd:Actor><cmd:Role>Participant</cmd:Role><cmd:Name>Mother Family</cmd:Name><cmd:FullName>Mother Family</cmd:FullName><cmd:Anonymized>true</cmd:Anonymized></cmd:Actor></cmd:Actors><cmd:References/></cmd:lat-session></cmd:Components></cmd:CMD></metadata></record>"""

PHOTO_SESSION = """<record><header><identifier>oai:www.mpi.nl:lat_1839_00_0000_0000_000E_F6EC_8</identifier><datestamp>2023-05-08T14:20:29Z</datestamp><setSpec>lat_1839_00_0000_0000_000E_F6D1_4</setSpec></header><metadata><cmd:CMD xmlns:cmd="http://www.clarin.eu/cmd/" xmlns:foxml="info:fedora/fedora-system:def/foxml#" xmlns:xd="http://www.oxygenxml.com/ns/doc/xsl" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xmlns:xsii="http://www.w3.org/2001/XMLSchema-instance" CMDVersion="1.1" xsi:schemaLocation="http://www.clarin.eu/cmd/ http://catalog.clarin.eu/ds/ComponentRegistry/rest/registry/profiles/clarin.eu:cr1:p_1407745712035/xsd"><cmd:Header xmlns:lat="http://lat.mpi.nl/"><cmd:MdCreator>Editor - Profile:local/SESSION.Profile.xml</cmd:MdCreator><cmd:MdCreationDate>2010-01-13</cmd:MdCreationDate><cmd:MdSelfLink lat:flatURI="lat:1839_00_0000_0000_000E_F6EC_8">https://hdl.handle.net/1839/f8894dbc-c2d3-44f3-80df-349afab3e523</cmd:MdSelfLink><cmd:MdProfile>clarin.eu:cr1:p_1407745712035</cmd:MdProfile><cmd:MdCollectionDisplayName>MPI corpora : Language and Cognition : oceania : Papua New Guinea : Yele</cmd:MdCollectionDisplayName></cmd:Header><cmd:Components xmlns:lat="http://lat.mpi.nl/"><cmd:lat-session><cmd:Name>R04Aug27_001_025</cmd:Name><cmd:Title>R04Aug27_001_025</cmd:Title><cmd:Date>2004-08-27</cmd:Date><cmd:descriptions><cmd:Description>Photos made on the 2004 fieldtrip.</cmd:Description></cmd:descriptions><cmd:Project><cmd:Name>Rossel</cmd:Name><cmd:Title>Documentation of Yélî Dnye, language of Rossel Island</cmd:Title><cmd:descriptions><cmd:Description>Ongoing documentation project, 1995 onwards</cmd:Description></cmd:descriptions></cmd:Project><cmd:Actors><cmd:Actor><cmd:Role>Photographer,Collector,Researcher</cmd:Role><cmd:Name>Stephen C. Levinson</cmd:Name><cmd:FullName>Stephen C. Levinson</cmd:FullName><cmd:Anonymized>Unspecified</cmd:Anonymized></cmd:Actor></cmd:Actors><cmd:References/></cmd:lat-session></cmd:Components></cmd:CMD></metadata></record>"""

BUNDLE = """<record><header><identifier>oai:www.mpi.nl:mpi_1839_1bc09b47_849b_48c7_9efd_f507408821f5</identifier><datestamp>2025-06-12T13:02:30Z</datestamp><setSpec>mpi_1839_22fee0c0_62ed_4093_a570_8dde8ba23def</setSpec></header><metadata><cmd:CMD xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xmlns:cmd="http://www.clarin.eu/cmd/" CMDVersion="1.1" xsi:schemaLocation="http://www.clarin.eu/cmd/ http://catalog.clarin.eu/ds/ComponentRegistry/rest/registry/profiles/clarin.eu:cr1:p_1685529187068/xsd"><cmd:Header xmlns:lat="http://lat.mpi.nl/"><cmd:MdCreator>curator@example.org</cmd:MdCreator><cmd:MdCreationDate>2025-06-12</cmd:MdCreationDate><cmd:MdSelfLink lat:flatURI="mpi:1839_1bc09b47_849b_48c7_9efd_f507408821f5">https://hdl.handle.net/1839/1bc09b47-849b-48c7-9efd-f507408821f5</cmd:MdSelfLink><cmd:MdProfile>clarin.eu:cr1:p_1685529187068</cmd:MdProfile></cmd:Header><cmd:Components xmlns:lat="http://lat.mpi.nl/"><cmd:MPI_Bundle><cmd:Title>Analysis Scripts </cmd:Title><cmd:DataType>Other</cmd:DataType><cmd:ResearchField>Cognitive Science</cmd:ResearchField><cmd:Date>2025-06-12</cmd:Date><cmd:Description><cmd:Description>This folder contains the analysis scripts, used to analyze the data as part of project 1.</cmd:Description></cmd:Description><cmd:Contributor><cmd:Name>Sara Mazzini</cmd:Name><cmd:Role>researcher</cmd:Role><cmd:Role>depositor</cmd:Role></cmd:Contributor><cmd:Project><cmd:ProjectName>Intra and inter-brain synchrony during face-to-face dialogue</cmd:ProjectName><cmd:ProjectDescription>Archive of my dissertation project, consisting in one dual-EEG dataset, which was analysed over two experimental studies. The EEG recordings were acquired as dyads engaged in a referential communication task in a clear and in a noisy dialogue condition.</cmd:ProjectDescription></cmd:Project><cmd:Content_Language><cmd:Name>Dutch</cmd:Name><cmd:Id>ISO639-3:nld</cmd:Id></cmd:Content_Language></cmd:MPI_Bundle></cmd:Components></cmd:CMD></metadata></record>"""
# A collection node as the IMDI conversion writes it: default namespace, no cmd: prefix (trimmed from
# tla_1839_00_0000_0000_0009_8262_2, renamed, with a made-up record id).
CORPUS = """<record><header><identifier>oai:www.mpi.nl:made_up_corpus</identifier><datestamp>2018-04-06T11:01:04Z</datestamp><setSpec>tla_1839_00_0000_0000_0008_E89E_2</setSpec></header><metadata><cmd:CMD xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xmlns:cmd="http://www.clarin.eu/cmd/" CMDVersion="1.1"><Header xmlns="http://www.clarin.eu/cmd/" xmlns:lat="http://lat.mpi.nl/"><MdCreator>IMDI API</MdCreator><cmd:MdSelfLink lat:flatURI="tla:1839_00_0000_0000_0009_8262_2">https://hdl.handle.net/1839/00-0000-0000-0009-8262-2</cmd:MdSelfLink><MdProfile>clarin.eu:cr1:p_1407745712064</MdProfile></Header><Resources xmlns="http://www.clarin.eu/cmd/"><JournalFileProxyList/></Resources><Components xmlns="http://www.clarin.eu/cmd/"><lat-corpus CollectionLevel="SubCollection"><Name>Family</Name><Title>Family</Title><CorpusLink ref="d1"><Name>MPIB_Family_1991-06-25</Name></CorpusLink><descriptions><Description xml:lang="eng">Sessions of one family</Description></descriptions></lat-corpus></Components></cmd:CMD></metadata></record>"""

# CLARIN NL profiles keep the record's title one level down (VALID: Session/Title; trimmed from
# tla_1839_00_6A499029_872C_4F17_AC57_4A7E36C24C9F), or as the elicitation material's name (SL-TLA, whose
# Project/Title is the report it comes from; trimmed from tla_1839_00_46D21848_87F1_487B_A48B_476B838DC041).
VALID = """<record><header><identifier>oai:www.mpi.nl:tla_1839_00_6A499029_872C_4F17_AC57_4A7E36C24C9F</identifier><datestamp>2020-01-01T00:00:00Z</datestamp><setSpec>tla_1839_00_x</setSpec></header><metadata><cmd:CMD xmlns:cmd="http://www.clarin.eu/cmd/" CMDVersion="1.1"><cmd:Header><cmd:MdSelfLink>https://hdl.handle.net/1839/00-6A499029-872C-4F17-AC57-4A7E36C24C9F</cmd:MdSelfLink></cmd:Header><cmd:Components><cmd:VALID><cmd:Session><cmd:Name>X_4</cmd:Name><cmd:Title>Mixed: SL Hearing Parents 4</cmd:Title><cmd:Project><cmd:Title>Geschreven tweede taalverwerving</cmd:Title></cmd:Project><cmd:Actors><cmd:Actor><cmd:Name>anonymised</cmd:Name></cmd:Actor></cmd:Actors></cmd:Session></cmd:VALID></cmd:Components></cmd:CMD></metadata></record>"""

SL_TLA = """<record><header><identifier>oai:www.mpi.nl:tla_1839_00_46D21848_87F1_487B_A48B_476B838DC041</identifier><datestamp>2020-01-01T00:00:00Z</datestamp><setSpec>tla_1839_00_y</setSpec></header><metadata><cmd:CMD xmlns:cmd="http://www.clarin.eu/cmd/" CMDVersion="1.1"><cmd:Header><cmd:MdSelfLink>https://hdl.handle.net/1839/00-46D21848-87F1-487B-A48B-476B838DC041</cmd:MdSelfLink></cmd:Header><cmd:Components><cmd:SL-TLA><cmd:ElicitationMaterialName>Nedelina_Ivanova_syntax_tasks_2</cmd:ElicitationMaterialName><cmd:Project><cmd:Title>Children's expressive skills in Icelandic Sign Language</cmd:Title></cmd:Project></cmd:SL-TLA></cmd:Components></cmd:CMD></metadata></record>"""

DELETED = """<record><header status="deleted"><identifier>oai:www.mpi.nl:tla_1839_x</identifier><datestamp>2024-01-01T00:00:00Z</datestamp></header></record>"""


def element(xml):
    return ET.fromstring(WRAP.format(xml)).find(f"{OAI}record")


def dc(record, field):
    return [e.text for e in record.iter(f"{DC}{field}")]


class Rewrite(unittest.TestCase):
    def test_session_credits_only_the_researcher(self):
        r = element(SESSION)
        self.assertTrue(L.normalise(r))
        self.assertEqual(dc(r, "creator"), ["Kurt Kreppner"])
        self.assertEqual(dc(r, "contributor"), [])
        self.assertNotIn("Child1", ET.tostring(r, encoding="unicode"))
        self.assertEqual(dc(r, "title"), ["Family, 25aug1992 (MPIB_Family_1992-08-25)"])  # one title; a session's Name tells it apart
        self.assertEqual(dc(r, "date"), ["1992-08-25"])
        self.assertEqual(dc(r, "identifier"), ["https://hdl.handle.net/1839/00-0000-0000-0014-DDEB-7"])
        self.assertEqual(dc(r, "type"), ["dataset"])
        self.assertTrue(dc(r, "description")[0].startswith("family X"))  # English first
        self.assertEqual(dc(r, "publisher"), [L.PUBLISHER])
        self.assertEqual(dc(r, "relation"), ["project: Transition to Adolescence in the Family (TAF) / Von der Kindheit "
                                             "zur Jugend in der Familie (KJF)", L.ANONYMISED_MARK])  # dc-26

    def test_role_list_and_project_description(self):
        r = element(PHOTO_SESSION)
        L.normalise(r)
        self.assertEqual(dc(r, "creator"), ["Stephen C. Levinson"])  # "Photographer,Collector,Researcher"
        self.assertEqual(dc(r, "description"), ["Photos made on the 2004 fieldtrip."])  # not the project's
        self.assertEqual(dc(r, "title"), ["R04Aug27_001_025"])  # Name equal to Title: once
        self.assertEqual(dc(r, "relation"), ["project: Documentation of Yélî Dnye, language of Rossel Island"])

    def test_flat_bundle(self):
        r = element(BUNDLE)
        L.normalise(r)
        self.assertEqual(dc(r, "creator"), ["Sara Mazzini"])  # roles researcher + depositor
        self.assertEqual(dc(r, "title"), ["Analysis Scripts"])
        self.assertEqual(dc(r, "language"), ["nld"])
        self.assertEqual(len(dc(r, "description")), 1)
        self.assertEqual(dc(r, "relation"), ["project: Intra and inter-brain synchrony during face-to-face dialogue"])

    def test_corpus_node_in_default_namespace(self):
        r = element(CORPUS)
        L.normalise(r)
        self.assertEqual(dc(r, "title"), ["Family"])
        self.assertEqual(dc(r, "creator"), [])
        self.assertEqual(dc(r, "date"), [])
        self.assertEqual(dc(r, "relation"), [])
        self.assertEqual(dc(r, "identifier"), ["https://hdl.handle.net/1839/00-0000-0000-0009-8262-2"])
        self.assertEqual([s.text for s in r.iter(f"{OAI}setSpec")], ["tla_1839_00_0000_0000_0008_E89E_2"])

    def test_unspecified_date_and_anonymised_researcher(self):
        xml = SESSION.replace("<cmd:Date>1992-08-25</cmd:Date>", "<cmd:Date>Unspecified</cmd:Date>").replace(
            "<cmd:Anonymized>false</cmd:Anonymized>", "<cmd:Anonymized>true</cmd:Anonymized>", 1)
        r = element(xml)
        L.normalise(r)
        self.assertEqual(dc(r, "date"), [])
        self.assertEqual(dc(r, "creator"), [])

    def test_name_without_anonymised_names(self):
        """With no Title, the Name is shown without an anonymised person's name, never dropped."""
        r = element(SESSION.replace("<cmd:Title>Family, 25aug1992</cmd:Title>", "<cmd:Title></cmd:Title>")
                    .replace("<cmd:Name>MPIB_Family_1992-08-25</cmd:Name>", "<cmd:Name>Snowman/Turkish/Ayla/Cycle1</cmd:Name>")
                    .replace("<cmd:FullName>Mother Family</cmd:FullName>", "<cmd:FullName>Ayla Example</cmd:FullName>"))
        L.normalise(r)
        self.assertEqual(dc(r, "title"), ["Snowman/Turkish/Cycle1"])
        self.assertEqual(L._redact("Frog goes to dinner (Mayer, 1974) - Wolvy", {"wolvy"}), "Frog goes to dinner (Mayer, 1974)")
        self.assertEqual(L._redact("Story retelling - second session - Tibbet", {"tibbet"}), "Story retelling - second session")

    def test_titles_kept_deeper(self):
        r = element(VALID)
        L.normalise(r)
        self.assertEqual(dc(r, "title"), ["Mixed: SL Hearing Parents 4"])  # not the Project's title
        r = element(SL_TLA)
        L.normalise(r)
        self.assertEqual(dc(r, "title"), ["Nedelina_Ivanova_syntax_tasks_2"])  # not the report's

    def test_review_v1_rules(self):
        """Placeholders are no names or titles; a date range or time keeps its first day; hdl: handles become URLs;
        metadata that is not CMD raises instead of being emptied."""
        xml = (SESSION.replace("<cmd:FullName>Kurt Kreppner</cmd:FullName>", "<cmd:FullName>Unspecified</cmd:FullName>")
               .replace("<cmd:Date>1992-08-25</cmd:Date>", "<cmd:Date>1992-08-25/1992-08-26</cmd:Date>")
               .replace("<cmd:Title>Family, 25aug1992</cmd:Title>", "<cmd:Title>Unknown</cmd:Title>")
               .replace(">https://hdl.handle.net/1839/00-0000-0000-0014-DDEB-7<", ">hdl:1839/00-0000-0000-0014-DDEB-7<"))
        r = element(xml)
        L.normalise(r)
        self.assertEqual(dc(r, "creator"), ["Kurt Kreppner"])  # FullName a placeholder: Name
        self.assertEqual(dc(r, "date"), ["1992-08-25"])
        # no Title: the Name; role words of an anonymised name ("Father Family") name no one and stay
        self.assertEqual(dc(r, "title"), ["MPIB_Family_1992-08-25"])
        self.assertEqual(dc(r, "identifier"), ["https://hdl.handle.net/1839/00-0000-0000-0014-DDEB-7"])
        not_cmd = element('''<record><header><identifier>oai:www.mpi.nl:x</identifier></header><metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/"/></metadata></record>''')
        with self.assertRaises(ValueError):
            L.normalise(not_cmd)

    def test_collection_keeps_its_title(self):
        """A collection is named by its Title alone; a session's Name is added only when it says something new."""
        r = element(CORPUS.replace("<Name>Family</Name><Title>Family</Title>", "<Name>FAM_1</Name><Title>Family</Title>"))
        L.normalise(r)
        self.assertEqual(dc(r, "title"), ["Family"])
        r = element(SESSION.replace("<cmd:Name>MPIB_Family_1992-08-25</cmd:Name>", "<cmd:Name>family 25aug1992</cmd:Name>"))
        L.normalise(r)
        self.assertEqual(dc(r, "title"), ["Family, 25aug1992"])  # the Name only repeats the Title

    def test_session_name_words(self):
        """The Name is added by words, not characters; a Name holding the Title replaces it; a Name never adds the name
        of a person the record marks anonymised."""
        r = element(PHOTO_SESSION.replace("<cmd:Title>R04Aug27_001_025</cmd:Title>", "<cmd:Title>R04Aug27</cmd:Title>"))
        L.normalise(r)
        self.assertEqual(dc(r, "title"), ["R04Aug27_001_025"])
        r = element(SESSION.replace("<cmd:Name>MPIB_Family_1992-08-25</cmd:Name>", "<cmd:Name>1</cmd:Name>")
                    .replace("<cmd:Title>Family, 25aug1992</cmd:Title>", "<cmd:Title>Session 1992</cmd:Title>"))
        L.normalise(r)
        self.assertEqual(dc(r, "title"), ["Session 1992 (1)"])
        r = element(SESSION.replace("<cmd:Name>MPIB_Family_1992-08-25</cmd:Name>", "<cmd:Name>Ivo Example - Lasso</cmd:Name>")
                    .replace("<cmd:Title>Family, 25aug1992</cmd:Title>", "<cmd:Title>LDB_Lasso</cmd:Title>")
                    .replace("<cmd:FullName>Father Family</cmd:FullName>", "<cmd:FullName>Ivo Example</cmd:FullName>"))
        L.normalise(r)
        self.assertEqual(dc(r, "title"), ["LDB_Lasso"])

    def test_deleted_record_untouched(self):
        r = element(DELETED)
        self.assertFalse(L.normalise(r))

    def test_batch_file_reads_as_repo_py_expects(self):
        """save_batch appends each record to <oai_records> and serialises with ElementTree: the wrapper must come out
        as ns1:dc (or an alias Repo.py reads) with dc: fields, and no CMD namespace may be left in the file."""
        root = ET.Element("oai_records")
        for xml in (SESSION, CORPUS, BUNDLE, DELETED, PHOTO_SESSION):
            r = element(xml)
            L.normalise(r)
            root.append(r)
        out = ET.tostring(root, encoding="unicode", method="xml")
        self.assertEqual(out.count("<ns1:dc"), 4)
        self.assertNotIn("clarin.eu/cmd", out)
        self.assertEqual(out.count("<dc:creator>"), 3)
        self.assertRegex(out, r'xmlns:ns1="http://www.openarchives.org/OAI/2.0/oai_dc/"')


    def test_title_walden_keys_to_nothing_falls_back(self):
        """A Title walden's key drops entirely ("A", "In", "...") is no title: the Name is used, else none; a deeper
        title is found past it."""
        ns = "http://www.clarin.eu/cmd/"

        def comp(title, name, deep=""):
            inner = f"<Content><Title>{deep}</Title></Content>" if deep else ""
            return ET.fromstring(f'<Session xmlns="{ns}"><Name>{name}</Name><Title>{title}</Title>{inner}</Session>')
        self.assertEqual(L.title_of(comp("A", "kloe_2004_03")), "kloe_2004_03")
        self.assertEqual(L.title_of(comp("In", "...")), "")
        self.assertEqual(L.title_of(comp("The Snowman", "x")), "The Snowman (x)")

    def test_anonymised_names_kept_out_of_every_text(self):
        """The archive's own Title, its descriptions and its project text lose the words of a name the record marks
        anonymised (made-up names)."""
        ns = "http://www.clarin.eu/cmd/"
        rec = ET.fromstring(
            '<record xmlns="http://www.openarchives.org/OAI/2.0/"><header><identifier>oai:www.mpi.nl:x_1</identifier>'
            '<datestamp>2024-01-01T00:00:00Z</datestamp></header><metadata>'
            f'<CMD xmlns="{ns}"><Header><MdSelfLink>hdl:1839/x-1</MdSelfLink></Header><Components><Session>'
            '<Name>ivo_dinner</Name><Title>Ivo at dinner</Title>'
            '<descriptions><Description>Ivo and his sister eat.</Description></descriptions>'
            '<Project><Title>Ivo family corpus</Title></Project>'
            '<MDGroup><Actors><Actor><Name>Ivo</Name><Role>Child</Role><Anonymized>true</Anonymized></Actor></Actors></MDGroup>'
            '</Session></Components></CMD></metadata></record>')
        self.assertTrue(L.normalise(rec))
        dc = {}
        for el in rec.iter():
            if el.tag.startswith("{http://purl.org/dc/elements/1.1/}"):
                dc.setdefault(el.tag.rsplit("}", 1)[1], []).append(el.text)
        text = " ".join(v for vs in dc.values() for v in vs)
        self.assertNotIn("Ivo", text)
        self.assertEqual(dc["title"], ["at dinner"])
        self.assertEqual(dc["relation"], ["project: family corpus", L.ANONYMISED_MARK])  # dc-26: the fact, no name


    def test_anonymised_name_forms(self):
        """Short names, names with digits and accents are hidden; role words, function words and codes are not; no
        bracket is left empty or alone (made-up names)."""
        hide = set()
        for w in ("Li", "Ayla2", "Zoë", "Mother", "P01", "De", "JK", "bh"):
            hide |= L._hidden_forms(w)
        self.assertEqual(hide, {"li", "ayla2", "ayla", "zoe"})
        self.assertEqual(L._redact("Ah ts'in by Zoe (Ahts7in_Zoe)", hide), "Ah ts'in (Ahts7in)")
        self.assertEqual(L._redact("Session 60 (Ayla and II)", hide), "Session 60 (II)")
        self.assertEqual(L._redact("Li at dinner", hide), "at dinner")
        self.assertEqual(L._redact("Ayla1 and Zoe play", hide), "play")
        self.assertEqual(L._redact("Story (Ayla)", hide), "Story")
        self.assertEqual(L._redact("Ayla (2001)", hide), "(2001)")
        self.assertEqual(L._redact("P01 with Mother, de Vries", hide), "P01 with Mother, de Vries")

    def test_anonymised_names_as_displayed(self):
        """Review v11: a name that only shows once entities are decoded, tags dropped or UTF-8 read right is hidden
        too, and a name written encoded in the record is hidden as displayed (made-up names)."""
        hide = L._hidden_forms("Ayla") | L._hidden_forms("\u0930\u093e\u092e")  # Ayla, and a Devanagari name
        self.assertEqual(L._redact("Story by Ay&#108;a", hide), "Story")
        self.assertEqual(L._redact("Story by Ay&amp;#108;a2", hide), "Story")
        self.assertEqual(L._redact("Story (Ay<b>la</b>)", hide), "Story")
        self.assertEqual(L._redact("Session \u0930&amp;#2366;\u092e1", hide), "Session")
        self.assertNotIn("ayla", L._redact("Story by Ayla &amp; Bo", hide).lower())
        self.assertEqual(L._redact("Space Games AME &amp; NMP", hide), "Space Games AME &amp; NMP")  # nothing hidden: as it was
        mojibake = "Zo\u00eb".encode("utf-8").decode("latin-1")
        self.assertEqual(L._redact(f"Story by {mojibake}", L._hidden_forms("Zo\u00eb")), "Story")
        ns = "http://www.clarin.eu/cmd/"
        rec = ET.fromstring(
            '<record xmlns="http://www.openarchives.org/OAI/2.0/"><header><identifier>oai:www.mpi.nl:x_2</identifier>'
            '<datestamp>2024-01-01T00:00:00Z</datestamp></header><metadata>'
            f'<CMD xmlns="{ns}"><Header><MdSelfLink>hdl:1839/x-2</MdSelfLink></Header><Components><Session>'
            '<Name>s_1</Name><Title>Ivo at dinner</Title></Session><Session><Name>s_2</Name>'
            '<MDGroup><Actors><Actor><Name>I&amp;#118;o</Name><Anonymized>true</Anonymized></Actor></Actors></MDGroup>'
            '</Session></Components></CMD></metadata></record>')
        self.assertTrue(L.normalise(rec))
        titles = [el.text for el in rec.iter() if el.tag == "{http://purl.org/dc/elements/1.1/}title"]
        self.assertEqual(titles, ["at dinner (s_1)"])  # a name hidden in a second component, written encoded

    def test_anonymised_names_any_digits_compatibility_forms_and_containers(self):
        """Review v12: digits of any script after a name, compatibility forms (a ligature, fullwidth letters), a name in
        a second Components container or a second name element, all hidden; and the last check drops a text that still
        shows one (made-up names)."""
        hide = L._hidden_forms("\u0930\u093e\u092e") | L._hidden_forms("Sofia") | L._hidden_forms("Ayla")
        self.assertEqual(L._redact("Session \u0930\u093e\u092e\u0967", hide), "Session")  # Devanagari digit one
        self.assertEqual(L._redact("Session \u0930\u093e\u092e\u0661\u0662", hide), "Session")  # Arabic-Indic digits
        self.assertEqual(L._redact("Session So\ufb01a", hide), "Session")  # the fi ligature
        self.assertEqual(L._redact("Session \uff21\uff59\uff4c\uff41", hide), "Session")  # fullwidth
        self.assertEqual(L._hidden_forms("\u0930\u093e\u092e\u0967"), {"\u0930\u093e\u092e\u0967", "\u0930\u093e\u092e"})
        ns = "http://www.clarin.eu/cmd/"
        def rec(comps):
            return ET.fromstring(
                '<record xmlns="http://www.openarchives.org/OAI/2.0/"><header><identifier>oai:www.mpi.nl:x_3</identifier>'
                '<datestamp>2024-01-01T00:00:00Z</datestamp></header><metadata>'
                f'<CMD xmlns="{ns}"><Header><MdSelfLink>hdl:1839/x-3</MdSelfLink></Header>{comps}</CMD></metadata></record>')
        def titles(r):
            return [el.text for el in r.iter() if el.tag == "{http://purl.org/dc/elements/1.1/}title"]
        r = rec('<Components><Session><Name>s_1</Name><Title>Ayla at dinner</Title></Session></Components>'
                '<Components><Session><MDGroup><Actors><Actor><Name>Ayla</Name><Anonymized>true</Anonymized></Actor>'
                '</Actors></MDGroup></Session></Components>')
        self.assertTrue(L.normalise(r))
        self.assertEqual(titles(r), ["at dinner (s_1)"])  # the name is in a second Components container
        r = rec('<Components><Session><Name>s_1</Name><Title>Bo and Ayla at dinner</Title><MDGroup><Actors><Actor>'
                '<Name>Bo</Name><Name>Ayla</Name><Anonymized>true</Anonymized></Actor></Actors></MDGroup></Session>'
                '</Components>')
        self.assertTrue(L.normalise(r))
        self.assertNotIn("ayla", " ".join(titles(r)).lower())  # the second Name element counts
        # the last check: were a redaction ever to leave a displayed name, the text is not written
        real = L._redact
        try:
            L._redact = lambda text, hidden: text
            r = rec('<Components><Session><Name>s_1</Name><Title>Ayla at dinner</Title><Description>With Ay&amp;#108;a'
                    '</Description><MDGroup><Actors><Actor><Name>Ayla</Name><Anonymized>true</Anonymized></Actor>'
                    '</Actors></MDGroup></Session></Components>')
            self.assertTrue(L.normalise(r))
            shown = [el.text for el in r.iter() if el.tag.rsplit("}", 1)[-1] in ("title", "description")]
            self.assertFalse(any("ayla" in L._fold(x) for t in shown for x in L._shown(t)), shown)
        finally:
            L._redact = real

    def test_anonymised_names_nested_contact_languages_and_handles(self):
        """Review v14: an anonymised person's names count wherever they sit under the person (a name holding elements,
        a Contact's name), but the names of their languages do not; a handle that is not an opaque archive handle is not
        written (made-up names)."""
        ns = "http://www.clarin.eu/cmd/"
        def rec(actor, title="Ayla and Bo at Dutch class", link="hdl:1839/00-0000-0000-0001-2345-6"):
            return ET.fromstring(
                '<record xmlns="http://www.openarchives.org/OAI/2.0/"><header><identifier>oai:www.mpi.nl:x_5</identifier>'
                f'<datestamp>2024-01-01T00:00:00Z</datestamp></header><metadata><CMD xmlns="{ns}"><Header>'
                f'<MdSelfLink>{link}</MdSelfLink></Header><Components><Session><Name>s_1</Name><Title>{title}</Title>'
                f'<MDGroup><Actors><Actor>{actor}<Anonymized>true</Anonymized></Actor></Actors></MDGroup></Session>'
                '</Components></CMD></metadata></record>')
        def dc(r, field):
            return [el.text for el in r.iter() if el.tag == "{http://purl.org/dc/elements/1.1/}" + field]
        r = rec("<Name><GivenName>Ayla</GivenName></Name>")
        self.assertTrue(L.normalise(r))
        self.assertNotIn("Ayla", " ".join(dc(r, "title")))
        r = rec("<Contact><Name>Bo Tester</Name></Contact>")
        self.assertTrue(L.normalise(r))
        self.assertNotIn("Bo", (" ".join(dc(r, "title"))).split())
        r = rec("<Name>Sofia</Name><Actor_Languages><Actor_Language><Name>Dutch</Name></Actor_Language></Actor_Languages>")
        self.assertTrue(L.normalise(r))
        self.assertIn("Dutch", " ".join(dc(r, "title")))  # a language's name is not the person's
        self.assertEqual(dc(r, "identifier"), ["https://hdl.handle.net/1839/00-0000-0000-0001-2345-6"])
        r = rec("<Name>Sofia</Name>", link="hdl:1839/Ayla-123")
        self.assertTrue(L.normalise(r))
        self.assertEqual(dc(r, "identifier"), [])  # not an opaque handle: no URL written

    def test_a_record_left_with_no_title_by_its_anonymised_people_still_has_one(self):
        """Review v15: the second harvest of a record whose only title was a person the archive now marks anonymised
        replaces the first (an untitled record is dropped downstream, which would leave the first copy shown); since
        review v16 a record with no anonymised person and no title gets the neutral title too (made-up names)."""
        ns = "http://www.clarin.eu/cmd/"
        def rec(title, flag):
            return ET.fromstring(
                '<record xmlns="http://www.openarchives.org/OAI/2.0/"><header><identifier>oai:www.mpi.nl:x_7</identifier>'
                f'<datestamp>2024-01-01T00:00:00Z</datestamp></header><metadata><CMD xmlns="{ns}"><Header>'
                '<MdSelfLink>hdl:1839/00-0000-0000-0001-2345-7</MdSelfLink></Header><Components><Session><Name>...</Name>'
                f'<Title>{title}</Title><MDGroup><Actors><Actor><Name>Ayla Quillon</Name>'
                f'<Anonymized>{flag}</Anonymized></Actor></Actors></MDGroup></Session></Components></CMD></metadata></record>')
        def titles(r):
            return [el.text for el in r.iter() if el.tag == "{http://purl.org/dc/elements/1.1/}title"]
        first, second, blank = rec("Ayla Quillon", "false"), rec("Ayla Quillon", "true"), rec("", "false")
        for r in (first, second, blank):
            self.assertTrue(L.normalise(r))
        self.assertEqual(titles(first), ["Ayla Quillon"])
        self.assertEqual(titles(second), ["Untitled session"])
        self.assertEqual(titles(blank), ["Untitled session"])  # review v16: every record keeps a title
        self.assertNotIn("Ayla", ET.tostring(second, encoding="unicode"))

    def test_a_listed_collection_is_not_named_for_the_participant_below_it(self):
        """dc-31: a collection titled with the name of a person its sessions mark anonymised, which its own record does
        not say, is on a list by the hash of its record id (made-up ids and names here): a neutral title of its own, its
        description kept unless that names the person too; any other collection keeps both."""
        ns, about = "http://www.clarin.eu/cmd/", "Sessions with Ayla, recorded at home"
        def rec(rid):
            return ET.fromstring(
                f'<record xmlns="http://www.openarchives.org/OAI/2.0/"><header><identifier>{rid}</identifier>'
                f'<datestamp>2024-01-01T00:00:00Z</datestamp></header><metadata><CMD xmlns="{ns}"><Header>'
                '<MdSelfLink>hdl:1839/00-0000-0000-0001-2345-7</MdSelfLink></Header><Components><lat-corpus><Name>Ayla</Name>'
                f'<Title>Ayla</Title><descriptions><Description>{about}</Description></descriptions></lat-corpus>'
                '</Components></CMD></metadata></record>')
        key = lambda rid: hashlib.sha256(rid.encode()).hexdigest()[:16]
        a, b, c = "oai:www.mpi.nl:made_up_1", "oai:www.mpi.nl:made_up_2", "oai:www.mpi.nl:made_up_3"
        listed = {"title": frozenset({key(a), key(b)}), "description": frozenset({key(b)})}
        with mock.patch.object(L, "NAMES_SOMEONE_BELOW", listed):
            got = {}
            for rid in (a, b, c):
                got[rid] = rec(rid)
                self.assertTrue(L.normalise(got[rid]))
        for rid in (a, b):
            (t,) = dc(got[rid], "title")
            self.assertRegex(t, r"^Recordings of a participant \(collection \d{10}\)$")
        self.assertNotEqual(dc(got[a], "title"), dc(got[b], "title"))
        self.assertEqual([dc(got[r], "description") for r in (a, b, c)], [[about], [], [about]])
        self.assertEqual(dc(got[c], "title"), ["Ayla"])
        self.assertNotIn("Ayla", ET.tostring(got[b], encoding="unicode"))
        for field, hashes in L.NAMES_SOMEONE_BELOW.items():  # the real list: hashes only, nothing anyone can read
            self.assertTrue(hashes and all(re.fullmatch(r"[0-9a-f]{16}", h) for h in hashes), field)

    def test_a_listed_study_carries_the_mark_that_keeps_its_byline_empty(self):
        """dc-32 to dc-34: a study whose sessions credit a person whom other sessions of it hide is on a list by the hash
        of its record id (made-up ids here): it gets the mark, so the nightly never fills its byline from below, and keeps
        everything else; an unlisted one gets none; a listed one that hides someone itself gets the mark once."""
        ns = "http://www.clarin.eu/cmd/"
        def rec(rid, actor=""):
            return ET.fromstring(
                f'<record xmlns="http://www.openarchives.org/OAI/2.0/"><header><identifier>{rid}</identifier>'
                f'<datestamp>2024-01-01T00:00:00Z</datestamp></header><metadata><CMD xmlns="{ns}"><Header>'
                '<MdSelfLink>hdl:1839/00-0000-0000-0001-2345-7</MdSelfLink></Header><Components><lat-corpus><Name>Coast</Name>'
                f'<Title>Songs of the coast</Title>{actor}</lat-corpus></Components></CMD></metadata></record>')
        a, b = "oai:www.mpi.nl:made_up_1", "oai:www.mpi.nl:made_up_2"
        hidden = "<Actors><Actor><Name>Ayla</Name><Role>Speaker</Role><Anonymized>true</Anonymized></Actor></Actors>"
        with mock.patch.object(L, "CREDITS_SOMEONE_BELOW", frozenset({hashlib.sha256(a.encode()).hexdigest()[:16]})):
            got = [rec(a), rec(b), rec(a, hidden), rec(b, hidden)]
            for r in got:
                self.assertTrue(L.normalise(r))
        self.assertEqual([dc(r, "relation") for r in got], [[L.ANONYMISED_MARK], [], [L.ANONYMISED_MARK], [L.ANONYMISED_MARK]])
        self.assertEqual({tuple(dc(r, "title")) for r in got}, {("Songs of the coast",)})
        self.assertTrue(all(re.fullmatch(r"[0-9a-f]{16}", h) for h in L.CREDITS_SOMEONE_BELOW) and len(L.CREDITS_SOMEONE_BELOW) == 14)

    def test_a_listed_session_credits_no_one_and_keeps_the_rest(self):
        """dc-35: a session on CREDITS_WITHHELD (made-up ids here) gets no dc:creator, and keeps its title; an unlisted one
        keeps its researcher."""
        ns = "http://www.clarin.eu/cmd/"
        def rec(rid):
            return ET.fromstring(
                f'<record xmlns="http://www.openarchives.org/OAI/2.0/"><header><identifier>{rid}</identifier>'
                f'<datestamp>2024-01-01T00:00:00Z</datestamp></header><metadata><CMD xmlns="{ns}"><Header>'
                '<MdSelfLink>hdl:1839/00-0000-0000-0001-2345-7</MdSelfLink></Header><Components><lat-session><Name>Coast</Name>'
                '<Title>Songs of the coast</Title><Actors><Actor><Name>Ayla Quillon</Name><Role>Researcher</Role>'
                '<Anonymized>false</Anonymized></Actor></Actors></lat-session></Components></CMD></metadata></record>')
        a, b = "oai:www.mpi.nl:made_up_1", "oai:www.mpi.nl:made_up_2"
        with mock.patch.object(L, "CREDITS_WITHHELD", frozenset({hashlib.sha256(a.encode()).hexdigest()[:16]})):
            got = [rec(a), rec(b)]
            for r in got:
                self.assertTrue(L.normalise(r))
        self.assertEqual([dc(r, "creator") for r in got], [[], ["Ayla Quillon"]])
        self.assertEqual([dc(r, "title") for r in got], [["Songs of the coast"]] * 2)
        self.assertTrue(all(re.fullmatch(r"[0-9a-f]{16}", h) for h in L.CREDITS_WITHHELD) and len(L.CREDITS_WITHHELD) == 2)

    def test_a_later_copy_that_drops_or_pseudonymises_the_name_still_replaces_the_first(self):
        """Review v16: the archive replaces the name with a pseudonym, or removes the person, and empties the title: the
        second copy is still titled, so it replaces the first; a fallback that would show a hidden name is not used."""
        ns = "http://www.clarin.eu/cmd/"
        def rec(title, actor):
            return ET.fromstring(
                '<record xmlns="http://www.openarchives.org/OAI/2.0/"><header><identifier>oai:www.mpi.nl:x_8</identifier>'
                f'<datestamp>2024-01-02T00:00:00Z</datestamp></header><metadata><CMD xmlns="{ns}"><Header>'
                '<MdSelfLink>hdl:1839/00-0000-0000-0001-2345-7</MdSelfLink></Header><Components><Session><Name>...</Name>'
                f'<Title>{title}</Title><MDGroup><Actors>{actor}</Actors></MDGroup></Session></Components></CMD>'
                '</metadata></record>')
        def titles(r):
            return [el.text for el in r.iter() if el.tag == "{http://purl.org/dc/elements/1.1/}title"]
        for actor in ("<Actor><Name>Child1 Family</Name><Anonymized>true</Anonymized></Actor>",
                      "<Actor><Name>P01</Name><Anonymized>true</Anonymized></Actor>", ""):
            r = rec("", actor)
            self.assertTrue(L.normalise(r))
            self.assertEqual(titles(r), ["Untitled session"], actor)
        r = rec("", "<Actor><Name>Session</Name><Anonymized>true</Anonymized></Actor>")
        self.assertTrue(L.normalise(r))
        self.assertEqual(titles(r), ["Untitled record"])
        # review v17: an anonymised person named "Untitled" (and "Record") leaves only the digits-only fallback
        r = rec("Untitled", "<Actor><Name>Untitled Record</Name><Anonymized>true</Anonymized></Actor>")
        self.assertTrue(L.normalise(r))
        (t,) = titles(r)
        self.assertRegex(t, r"^\d{10}$")
        self.assertNotIn("Untitled", ET.tostring(r, encoding="unicode"))
        r2 = rec("Untitled", "<Actor><Name>Untitled Record</Name><Anonymized>true</Anonymized></Actor>")
        L.normalise(r2)
        self.assertEqual(titles(r2), [t])  # the same record id always gets the same label

    def test_no_credit_for_a_name_the_record_also_marks_anonymised(self):
        """Review v18: the same person listed as an anonymised speaker and as a Researcher is not credited, whatever the
        order of the name's words; a Researcher who only shares a surname still is (made-up names)."""
        ns = "http://www.clarin.eu/cmd/"
        def rec(people):
            return ET.fromstring(
                '<record xmlns="http://www.openarchives.org/OAI/2.0/"><header><identifier>oai:www.mpi.nl:x_10</identifier>'
                f'<datestamp>2024-01-01T00:00:00Z</datestamp></header><metadata><CMD xmlns="{ns}"><Header>'
                '<MdSelfLink>hdl:1839/00-0000-0000-0001-2345-8</MdSelfLink></Header><Components><Session><Name>s1</Name>'
                f'<Title>Family talk</Title><MDGroup><Actors>{people}</Actors></MDGroup></Session></Components></CMD>'
                '</metadata></record>')
        def creators(r):
            return [el.text for el in r.iter() if el.tag == "{http://purl.org/dc/elements/1.1/}creator"]
        anon = "<Actor><Name>Ayla Quillon</Name><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>"
        for credited in ("Ayla Quillon", "Quillon, Ayla", "AYLA QUILLON", "contributor"):
            person = (f"<Actor><Name>{credited}</Name><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>"
                      if credited != "contributor" else
                      "<Contributor><Name>Ayla Quillon</Name><Role>Researcher</Role></Contributor>")
            r = rec(anon + person)
            self.assertTrue(L.normalise(r))
            self.assertEqual(creators(r), [], credited)
            self.assertNotIn("Ayla", ET.tostring(r, encoding="unicode"))
        r = rec(anon + "<Actor><Name>Bo Quillon</Name><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>")
        self.assertTrue(L.normalise(r))
        self.assertEqual(creators(r), ["Bo Quillon"])
        # review v19 (both): the anonymised name given in parts, or written with an entity, is still that name
        for anon2 in ("<Actor><GivenName>Ayla</GivenName><FamilyName>Quillon</FamilyName><Role>Speaker</Role>"
                      "<Anonymized>true</Anonymized></Actor>",
                      "<Actor><Name><GivenName>Ayla</GivenName><FamilyName>Quillon</FamilyName></Name><Role>Speaker</Role>"
                      "<Anonymized>true</Anonymized></Actor>",
                      "<Actor><Name>Ay&amp;#108;a Quillon</Name><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>"):
            r = rec(anon2 + "<Contributor><Name>Ayla Quillon</Name><Role>Researcher</Role></Contributor>"
                    "<Actor><Name>Bo Quillon</Name><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>")
            self.assertTrue(L.normalise(r))
            self.assertEqual(creators(r), ["Bo Quillon"], anon2)
        # review v20 (GPT): the Researcher's other name is the anonymised speaker's name: no credit
        r = rec("<Actor><Name>Ayla Quillon</Name><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>"
                "<Actor><Name>Ayla Quillon</Name><FullName>Dr Ayla Quillon</FullName><Role>Researcher</Role>"
                "<Anonymized>false</Anonymized></Actor>"
                "<Actor><GivenName>Bo</GivenName><FamilyName>Quillon</FamilyName><Role>Researcher</Role>"
                "<Anonymized>false</Anonymized></Actor>")
        self.assertTrue(L.normalise(r))
        self.assertEqual(creators(r), ["Bo Quillon"])
        # dc-30 (review v31, GPT): a participant's code under the role Researcher is no credit, with no flag anywhere, and
        # nor is any other name of that person; an address or bare initials are no name; short real names stay
        one = lambda names, flag="Unspecified": rec(f"<Actor>{names}<Role>Researcher</Role><Anonymized>{flag}</Anonymized></Actor>")
        for names, want in (("<Name>P03</Name>", []), ("<Name>Child1 Ayla</Name>", []), ("<Name>Mother</Name>", []),
                            ("<Name>Mother of Bo</Name>", []), ("<Name>Actor 02</Name>", []), ("<Name>speaker_A</Name>", []),
                            ("<Name>P03</Name><FullName>Ayla Quillon</FullName>", []),
                            ("<Name>Ayla Quillon</Name><FullName>Child1</FullName>", []),
                            ("<GivenName>Sister</GivenName><FamilyName>Quillon</FamilyName>", []),
                            ("<Name>AQ</Name>", []), ("<Name>A.Q.</Name>", []), ("<Name>ayla.quillon@example.org</Name>", []),
                            ("<Name>Ayla Quillon</Name><FullName>AQ</FullName>", ["Ayla Quillon"]),
                            ("<Name>ayla@example.org</Name><FullName>Ayla Quillon</FullName>", ["Ayla Quillon"]),
                            ("<Name>Bo</Name>", ["Bo"]), ("<Name>A.Quillon</Name>", ["A.Quillon"]), ("<Name>\u5c9a\u6ce2</Name>", ["\u5c9a\u6ce2"]),
                            ("<Name>Sonia Quillon</Name>", ["Sonia Quillon"]), ("<Name>Childs, Ayla</Name>", ["Childs, Ayla"])):
            r = one(names)
            self.assertTrue(L.normalise(r))
            self.assertEqual(creators(r), want, names)
        # a speaker anonymised by given and family name: a Researcher sharing only the family name keeps the credit
        r = rec("<Actor><GivenName>Ayla</GivenName><FamilyName>Quillon</FamilyName><Role>Speaker</Role>"
                "<Anonymized>true</Anonymized></Actor>"
                "<Actor><GivenName>Bo</GivenName><FamilyName>Quillon</FamilyName><Role>Researcher</Role>"
                "<Anonymized>false</Anonymized></Actor>")
        self.assertTrue(L.normalise(r))
        self.assertEqual(creators(r), ["Bo Quillon"])
        # review v21 (GPT): the Researcher's only name holds the anonymised name whole with a title, or the anonymised
        # name holds the Researcher's whole: no credit either way; a one-word name (a kinship name) is never "held"
        # dc-24 (review v22): both sides dressed differently, a title on one and a degree on the other
        for anon_, res_ in (("Ayla Quillon", "Dr Ayla Quillon"), ("Ayla Quillon", "Quillon, Ayla, PhD"),
                            ("Dr Ayla Quillon", "Ayla Quillon"), ("Dr Ayla Quillon", "Ayla Quillon, PhD"),
                            ("Prof. Ayla Quillon", "Quillon, Ayla, MA"),
                            # dc-25 (review v23): dotted degrees, as one word or two
                            ("Dr. Ayla Quillon", "Ayla Quillon, Ph.D."), ("Ayla Quillon", "Quillon, Ayla, M.A."),
                            ("Ayla Quillon Ph. D.", "Dr Ayla Quillon"), ("Ayla Quillon Ph. D.", "Quillon, Ayla, M.A.")):
            r = rec(f"<Actor><Name>{anon_}</Name><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>"
                    f"<Actor><FullName>{res_}</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>"
                    "<Actor><FullName>Bo Quillon</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>")
            self.assertTrue(L.normalise(r))
            self.assertEqual(creators(r), ["Bo Quillon"], (anon_, res_))
        # dc-27 (review v27, GPT): a one-word name with a title or a degree is that word exactly ("Dr 岚波" is an
        # anonymised "岚波", a name written without spaces), either way round
        for anon_, res_ in (("岚波", "Dr 岚波"), ("Dr 岚波", "岚波"), ("Ivo", "Prof. Ivo"), ("Ivo, PhD", "Ivo")):
            r = rec(f"<Actor><Name>{anon_}</Name><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>"
                    f"<Actor><FullName>{res_}</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>"
                    "<Actor><FullName>Bo Quillon</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>")
            self.assertTrue(L.normalise(r))
            self.assertEqual(creators(r), ["Bo Quillon"], (anon_, res_))
        # ... and one word still never holds a longer name nor is held in one, titled or not
        r = rec("<Actor><Name>Dr Ivo</Name><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>"
                "<Actor><FullName>Prof. Sofia Ivo</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>")
        self.assertTrue(L.normalise(r))
        self.assertEqual(creators(r), ["Prof. Sofia Ivo"])
        r = rec("<Actor><Name>Ivo</Name><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>"
                "<Actor><FullName>Sofia Ivo Quillon</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>")
        self.assertTrue(L.normalise(r))
        self.assertEqual(creators(r), ["Sofia Ivo Quillon"])
        # dc-28 (review v28, Gemini): after one word, "Ma" written as a name is a surname (the credit stays); a degree
        # after a comma, with dots, in capitals, or Jr or Sr is a degree (no credit)
        anon_given = ("<Actor><GivenName>Ayla</GivenName><FamilyName>Quillon</FamilyName><Role>Speaker</Role>"
                      "<Anonymized>true</Anonymized></Actor>")
        for res_, kept in (("Ayla Ma", True), ("Ayla Ba", True), ("Ayla MA", False), ("Ayla, Ma", False),
                           ("Ayla M.A.", False), ("Ayla Jr", False), ("Ayla PhD", False)):
            r = rec(anon_given + f"<Actor><FullName>{res_}</FullName><Role>Researcher</Role>"
                    "<Anonymized>false</Anonymized></Actor>")
            self.assertTrue(L.normalise(r))
            self.assertEqual(creators(r), [res_] if kept else [], res_)
        # dc-28 (review v28, GPT): a given and a family name in a script written without spaces are also the name
        # written whole, either way round, on both sides
        anon_cjk = ("<Actor><FamilyName>岚</FamilyName><GivenName>波</GivenName><Role>Speaker</Role>"
                    "<Anonymized>true</Anonymized></Actor>")
        for res_ in ("<FullName>岚波</FullName>", "<FullName>波岚</FullName>", "<FullName>Dr 岚波</FullName>"):
            r = rec(anon_cjk + f"<Actor>{res_}<Role>Researcher</Role><Anonymized>false</Anonymized></Actor>"
                    "<Actor><FullName>Bo Quillon</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>")
            self.assertTrue(L.normalise(r))
            self.assertEqual(creators(r), ["Bo Quillon"], res_)
        r = rec("<Actor><FullName>岚波</FullName><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>"
                "<Actor><GivenName>波</GivenName><FamilyName>岚</FamilyName><Role>Researcher</Role>"
                "<Anonymized>false</Anonymized></Actor>"
                "<Actor><FullName>Bo Quillon</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>")
        self.assertTrue(L.normalise(r))
        self.assertEqual(creators(r), ["Bo Quillon"])
        # one character of it alone is not the name: a Researcher sharing the family character keeps the credit
        r = rec(anon_cjk + "<Actor><FullName>岚明</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>")
        self.assertTrue(L.normalise(r))
        self.assertEqual(creators(r), ["岚明"])
        # Latin parts are never run together
        self.assertEqual(L._closed("Ayla Quillon"), [])
        # dc-29 (review v30, GPT): the same name written with a space on one side and without on the other, in one name
        # element, either way round, with a title, and in scripts whose words fold (Hangul, Thai)
        self.assertEqual(L._closed("Dr 岚 波"), ["Dr 岚波", "Dr 波岚"])
        for anon_, res_ in (("岚 波", "岚波"), ("岚波", "岚 波"), ("岚 波", "波岚"), ("岚 波", "Dr 岚波"), ("Dr 岚 波", "岚波"),
                            ("岚・波", "岚波"), ("김 민", "김민"), ("김민", "김 민"), ("อัย ลา", "อัยลา")):
            r = rec(f"<Actor><FullName>{anon_}</FullName><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>"
                    f"<Actor><FullName>{res_}</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>")
            L.normalise(r)
            self.assertEqual(creators(r), [], (anon_, res_))
        for res_ in ("岚 明", "岚明", "明 波"):  # one shared character is no shared name
            r = rec("<Actor><FullName>岚 波</FullName><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>"
                    f"<Actor><FullName>{res_}</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>")
            L.normalise(r)
            self.assertEqual(creators(r), [res_])
        # a title or degree word inside a name is part of the name: "Ma" is a given name here, kept credited
        r = rec("<Actor><Name>Dr Ayla Quillon</Name><Role>Speaker</Role><Anonymized>true</Anonymized></Actor>"
                "<Actor><FullName>Ma Ayla Bo</FullName><Role>Researcher</Role><Anonymized>false</Anonymized></Actor>")
        self.assertTrue(L.normalise(r))
        self.assertEqual(creators(r), ["Ma Ayla Bo"])

    def test_a_name_split_inside_a_nested_name_element(self):
        """Review v16: <Name><GivenName>A<em>y</em>la</GivenName><FamilyName>Quillon</FamilyName></Name> hides "Ayla"."""
        ns = "http://www.clarin.eu/cmd/"
        r = ET.fromstring(
            '<record xmlns="http://www.openarchives.org/OAI/2.0/"><header><identifier>oai:www.mpi.nl:x_9</identifier>'
            f'<datestamp>2024-01-01T00:00:00Z</datestamp></header><metadata><CMD xmlns="{ns}"><Header>'
            '<MdSelfLink>hdl:1839/00-0000-0000-0001-2345-7</MdSelfLink></Header><Components><Session><Name>s_1</Name>'
            '<Title>Session Ayla</Title><MDGroup><Actors><Actor><Role>Participant</Role><Name><GivenName>A<em>y</em>la'
            '</GivenName><FamilyName>Quillon</FamilyName></Name><Anonymized>true</Anonymized></Actor></Actors></MDGroup>'
            '</Session></Components></CMD></metadata></record>')
        self.assertTrue(L.normalise(r))
        self.assertNotIn("Ayla", ET.tostring(r, encoding="unicode"))

    def test_anonymised_names_split_by_elements_or_written_in_symbols(self):
        """Review v15: a name an element splits inside a word (A<em>y</em>la) is the word XML gives, and a name written
        only in compatibility characters (circled letters) counts as the letters it shows (made-up names)."""
        ns = "http://www.clarin.eu/cmd/"
        def rec(actor, title="Session Ayla"):
            return ET.fromstring(
                '<record xmlns="http://www.openarchives.org/OAI/2.0/"><header><identifier>oai:www.mpi.nl:x_6</identifier>'
                f'<datestamp>2024-01-01T00:00:00Z</datestamp></header><metadata><CMD xmlns="{ns}"><Header>'
                '<MdSelfLink>hdl:1839/00-0000-0000-0001-2345-7</MdSelfLink></Header><Components><Session><Name>s_1</Name>'
                f'<Title>{title}</Title><MDGroup><Actors><Actor>{actor}<Anonymized>true</Anonymized></Actor></Actors>'
                '</MDGroup></Session></Components></CMD></metadata></record>')
        def title(r):
            return " ".join(el.text or "" for el in r.iter() if el.tag == "{http://purl.org/dc/elements/1.1/}title")
        for actor in ("<Name>A<em>y</em>la</Name>", "<Name>\u24b6\u24e8\u24db\u24d0</Name>",
                      "<Name><GivenName>Ayla</GivenName><FamilyName>Quillon</FamilyName></Name>"):
            r = rec(actor)
            self.assertTrue(L.normalise(r))
            self.assertNotIn("Ayla", title(r).split(), actor)

    def test_anonymised_names_invisible_and_compatibility_characters(self):
        """Review v13: a name split by an invisible character, or written in mathematical, circled, superscript-digit
        or enclosing-mark forms, is hidden; a person with any Anonymized flag true is never credited, and a person in a
        second CMD is hidden (made-up names)."""
        hide = L._hidden_forms("Ayla")
        for shown in ("Session Ay\u200bla", "Session Ay\u00adla", "Session \U0001d400yla", "Session \u24b6\u24e8\u24db\u24d0",
                      "Session Ay\u00b2la", "Session A\u20ddyla"):
            self.assertFalse(any(L._holds(x, hide) for x in L._shown(L._redact(shown, hide))), shown)
        ns = "http://www.clarin.eu/cmd/"
        def rec(cmds):
            return ET.fromstring(
                '<record xmlns="http://www.openarchives.org/OAI/2.0/"><header><identifier>oai:www.mpi.nl:x_4</identifier>'
                '<datestamp>2024-01-01T00:00:00Z</datestamp></header><metadata>'
                + "".join(f'<CMD xmlns="{ns}"><Header><MdSelfLink>hdl:1839/x-4</MdSelfLink></Header>{c}</CMD>' for c in cmds)
                + '</metadata></record>')
        def dc(r, field):
            return [el.text for el in r.iter() if el.tag == "{http://purl.org/dc/elements/1.1/}" + field]
        r = rec(['<Components><Session><Name>s_1</Name><Title>Field trip</Title><MDGroup><Actors><Actor><Role>Researcher</Role>'
                 '<FullName>Ayla Example</FullName><Anonymized>false</Anonymized><Anonymized>true</Anonymized></Actor>'
                 '<Actor><Role>Researcher</Role><FullName>Bo Tester</FullName></Actor></Actors></MDGroup></Session></Components>'])
        self.assertTrue(L.normalise(r))
        self.assertEqual(dc(r, "creator"), ["Bo Tester"])  # conflicting flags: anonymised, never credited
        r = rec(['<Components><Session><Name>s_1</Name><Title>Ayla at dinner</Title></Session></Components>',
                 '<Components><Session><MDGroup><Actors><Actor><Name>Ayla</Name><Anonymized>true</Anonymized></Actor>'
                 '</Actors></MDGroup></Session></Components>'])
        self.assertTrue(L.normalise(r))
        self.assertEqual(dc(r, "title"), ["at dinner (s_1)"])  # the name is in a second CMD

    def test_anonymised_names_any_unicode_form(self):
        """A name typed with a separate accent mark (NFD) is the same name as the composed one (NFC), in the name and in
        the text, and a mark inside a word does not split it (made-up names)."""
        nfc, nfd = "R\u00e9mi", "Re\u0301mi"
        for name, text in ((nfc, nfd), (nfd, nfc), (nfd, nfd), (nfc, nfc)):
            ns = "http://www.clarin.eu/cmd/"
            comp = ET.fromstring(f'<Session xmlns="{ns}"><MDGroup><Actors><Actor><Name>{name} Quillon</Name>'
                                 '<Role>Child</Role><Anonymized>true</Anonymized></Actor></Actors></MDGroup></Session>')
            hide = L._anonymised_words(comp)
            self.assertEqual(hide, {"remi", "quillon"})
            self.assertEqual(L._redact(f"Bath time with {text} Quillon (2019)", hide), "Bath time (2019)")
            self.assertEqual(L._redact(f"Snowman/{text}/Cycle1", hide), "Snowman/Cycle1")
        self.assertEqual(L._words("Ka\u0301lma\u0301n at play"), ["kálmán", "at", "play"])
        # marks outside the Latin blocks: Hebrew vowel points (Mn) and a Devanagari vowel sign (Mc) stay in their word
        plain, pointed = "\u05d3\u05e0\u05d9\u05d0\u05dc", "\u05d3\u05b8\u05e0\u05b4\u05d9\u05d0\u05b5\u05dc"
        self.assertEqual(len(L._words(f"{pointed} at play")), 3)
        self.assertEqual(len(L._words("\u0915\u093f\u0930\u0923 at play")), 3)
        self.assertEqual(len(L._words("ivo\U000e01ef at play")), 3)  # the last mark Unicode lists
        ns = "http://www.clarin.eu/cmd/"
        for name, text in ((plain, pointed), (pointed, plain), (pointed, pointed)):
            comp = ET.fromstring(f'<Session xmlns="{ns}"><MDGroup><Actors><Actor><Name>{name}</Name>'
                                 '<Role>Child</Role><Anonymized>true</Anonymized></Actor></Actors></MDGroup></Session>')
            self.assertEqual(L._redact(f"Snowman/{text}/Cycle1", L._anonymised_words(comp)), "Snowman/Cycle1")

    def test_anonymised_names_in_scripts_written_without_spaces(self):
        """dc-25 (review v23, GPT): a name in Han, Hangul or Thai script runs into the words around it; a text that
        holds it is dropped, a two-character name counts, and the record still gets a title (made-up names)"""
        ns = "http://www.clarin.eu/cmd/"
        for name, text in (("岚波", "岚波的录音"), ("김민", "김민의 녹음"), ("อัยลา", "เสียงของอัยลา")):
            comp = ET.fromstring(f'<Session xmlns="{ns}"><Name>{text}</Name><Title>{text} 2019</Title><MDGroup><Actors>'
                                 f'<Actor><Name>{name}</Name><Role>Child</Role><Anonymized>true</Anonymized></Actor>'
                                 '</Actors></MDGroup></Session>')
            hide = L._anonymised_words(comp)
            self.assertTrue(hide, name)
            self.assertEqual(L._redact(f"{text} 2019", hide), "", name)
            self.assertNotIn(name, L.title_of(comp))
            self.assertEqual(L._redact("Frog story 2019", hide), "Frog story 2019")
        r = element(SESSION.replace("<cmd:Title>Family, 25aug1992</cmd:Title>", "<cmd:Title>岚波的录音</cmd:Title>")
                    .replace("<cmd:Name>Child1 Family</cmd:Name><cmd:FullName>Child1 Family</cmd:FullName>",
                             "<cmd:Name>岚波</cmd:Name><cmd:FullName>岚波</cmd:FullName>"))
        self.assertTrue(L.normalise(r))
        self.assertFalse(any("岚波" in ET.tostring(e, encoding="unicode") for e in r.iter()))
        # one character alone is too common to be a name: "岚" hides nothing
        self.assertEqual(L._hidden_forms("岚"), set())
        # dc-28 (review v28, GPT): given and family name apart, each one character: the name run together, either way
        # round, is hidden from text; each character alone still is not
        for parts in ("<FamilyName>岚</FamilyName><GivenName>波</GivenName>", "<GivenName>波</GivenName><FamilyName>岚</FamilyName>",
                      "<Name><FamilyName>岚</FamilyName><GivenName>波</GivenName></Name>"):
            comp = ET.fromstring(f'<Session xmlns="{ns}"><Name>s1</Name><Title>岚波的录音</Title><MDGroup><Actors>'
                                 f'<Actor>{parts}<Role>Child</Role><Anonymized>true</Anonymized></Actor>'
                                 '</Actors></MDGroup></Session>')
            hide = L._anonymised_words(comp)
            self.assertEqual(L._redact("岚波的录音", hide), "", parts)
            self.assertEqual(L._redact("波岚的录音", hide), "", parts)
            self.assertEqual(L._redact("岚山的录音", hide), "岚山的录音", parts)
            self.assertNotIn("岚波", L.title_of(comp))
        # dc-29 (review v30, GPT): the name written with a space on either side, in one name element or in the text
        for name, text in (("岚 波", "岚波的录音"), ("岚波", "岚 波 的录音"), ("岚 波", "录音・岚・波"), ("김 민", "김민의 녹음"),
                           ("김민", "김 민 의 녹음"), ("อัย ลา", "เสียงของอัยลา"), ("อัยลา", "เสียงของ อัย ลา")):
            comp = ET.fromstring(f'<Session xmlns="{ns}"><Name>s1</Name><Title>{text}</Title><MDGroup><Actors>'
                                 f'<Actor><FullName>{name}</FullName><Anonymized>true</Anonymized></Actor></Actors></MDGroup></Session>')
            hide = L._anonymised_words(comp)
            self.assertEqual(L._redact(text, hide), "", (name, text))
            self.assertNotIn(text, L.title_of(comp))
            self.assertEqual(L._redact("岚山 的 录音", hide), "岚山 的 录音")

    def test_a_record_that_hides_someone_says_so(self):
        """dc-26 (review v25): a record marking anyone anonymised carries ANONYMISED_MARK in dc:relation, the fact and
        no name, even when the hidden name is a word of the mark; a record hiding no one does not (made-up names)"""
        r = element(PHOTO_SESSION)  # Anonymized "Unspecified": hides no one
        L.normalise(r)
        self.assertNotIn(L.ANONYMISED_MARK, dc(r, "relation"))
        for name in ("Ayla Quillon", "Participants", "Anonymised"):
            r = element(SESSION.replace("<cmd:Name>Child1 Family</cmd:Name><cmd:FullName>Child1 Family</cmd:FullName>",
                                        f"<cmd:Name>{name}</cmd:Name><cmd:FullName>{name}</cmd:FullName>"))
            L.normalise(r)
            self.assertEqual(dc(r, "relation")[-1], L.ANONYMISED_MARK, name)
            self.assertEqual(dc(r, "relation").count(L.ANONYMISED_MARK), 1, name)
        # an anonymised person with no name at all still makes the record one that hides someone
        r = element(PHOTO_SESSION.replace("<cmd:Anonymized>Unspecified</cmd:Anonymized></cmd:Actor>",
                                          "<cmd:Anonymized>Unspecified</cmd:Anonymized></cmd:Actor><cmd:Actor><cmd:Role>"
                                          "Participant</cmd:Role><cmd:Anonymized>true</cmd:Anonymized></cmd:Actor>"))
        L.normalise(r)
        self.assertEqual(dc(r, "relation")[-1], L.ANONYMISED_MARK)

    def test_title_keyable_after_redaction(self):
        """A Title that is only stopwords once a name is gone is no title; a direct Title that is only such a name does
        not hide a deeper one (made-up names)."""
        ns = "http://www.clarin.eu/cmd/"
        actor = ('<MDGroup><Actors><Actor><Name>Ivo</Name><Role>Child</Role><Anonymized>true</Anonymized></Actor>'
                 '</Actors></MDGroup>')
        c = ET.fromstring(f'<Session xmlns="{ns}"><Name>Session 1</Name><Title>The Ivo</Title>{actor}</Session>')
        self.assertEqual(L.title_of(c), "Session 1")
        c = ET.fromstring(f'<Session xmlns="{ns}"><Name>Ivo</Name><Title>Ivo</Title>'
                          f'<Content><Title>Frog story retelling</Title></Content>{actor}</Session>')
        self.assertEqual(L.title_of(c), "Frog story retelling")


if __name__ == "__main__":
    unittest.main()

