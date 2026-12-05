"""croris.py: CROSBI API publications become the oai_dc records Repo.py reads (oxjob #2941). Offline; records shaped
like the API's (trimmed copies of publications 972224 and 396474 as served on 4 Dec 2026)."""
from datetime import date
import json
import xml.etree.ElementTree as ET

import defusedxml.ElementTree as DefusedET
import pytest
from sickle.oaiexceptions import NoRecordsMatch

import croris

OAI = f"{{{croris.OAI_NS}}}"
DC = f"{{{croris.DC_NS}}}"

ARTICLE = {
    "crosbiId": 972224,
    "autori": "Mõts, Gerli; Varik, Merle; Treial, Mai; Kalambura, Sanja; Tamm, Anna-Liisa",
    "naslov": "Ethical regulation of human research in educational institutions for health professions: "
              "A cross-national study",
    "vrsta": "prilog u časopisu", "tip": "izvorni znanstveni rad", "godina": "2026",
    "casopis": "Research ethics review", "doi": "10.1177/17470161261495270", "issn": "1747-0161",
    "status": "objavljeno",
    "naslovi": [{"cfLangCode": "en", "naziv": "Ethical regulation of human research in educational institutions for "
                 "health professions: A cross-national study", "original": True, "cfTrans": "o"}],
    "sazeci": [{"cfLangCode": "en", "naziv": "Introduction: International research collaboration\x02 is valued.",
                "original": True, "cfTrans": "o"}],
    "kljucneRijeci": [{"cfLangCode": "en", "naziv": "research ethics; ethical approval", "original": True}],
    "osobeResources": {"_embedded": {"osobe": [{"crorisId": 29396, "ime": "Sanja", "prezime": "Kalambura"}]}},
}
THESIS = {
    "crosbiId": 396474, "bibIrbId": 771149, "autori": "Maloča, Ana",
    "naslov": "Genetske i epigenetske promjene u raku jajnika",
    "vrsta": "ocjenski radovi", "tip": "završni rad (sveučilišni)", "godina": "2015", "mentori": "Šerman, Ljiljana",
    "naslovi": [{"cfLangCode": "hr", "naziv": "Genetske i epigenetske promjene u raku jajnika", "original": True},
                {"cfLangCode": "en", "naziv": "Genetic and epigenetic changes in ovarian cancer", "original": False}],
    "sazeci": [{"cfLangCode": "en", "original": False},  # an empty translation slot comes first
               {"cfLangCode": "hr", "naziv": "Tema ovog rada su genetske promjene.", "original": True}],
    "kljucneRijeci": [{"cfLangCode": "hr", "naziv": "Rak; Rak jajnika; Genetika", "original": True},
                      {"cfLangCode": "en", "naziv": "Cancer; Ovarian cancer; Genetics", "original": False}],
}


def parse(rec, stamp="2026-12-04"):
    xml = croris.to_oai_record(rec, stamp)
    DefusedET.fromstring(xml)  # what save_batch does with every record
    root = ET.fromstring(xml)
    dc = root.find(f"{OAI}metadata/{{{croris.OAI_DC_NS}}}dc")
    return root, {t: [e.text for e in dc.findall(f"{DC}{t}")] for t in
                  ("title", "creator", "contributor", "type", "identifier", "rights", "date", "language", "publisher",
                   "description", "subject")}


def test_header_uses_crorises_own_oai_identifier():
    root, _ = parse(ARTICLE)
    assert root.find(f"{OAI}header/{OAI}identifier").text == "oai:croris.hr:Publication/1944448"
    assert root.find(f"{OAI}header/{OAI}datestamp").text == "2026-12-04"
    assert croris.crosbi_id("oai:croris.hr:Publication/1944448") == 972224
    assert croris.crosbi_id("oai:croris.hr:Publication/7") is None
    assert croris.crosbi_id("oai:croris.hr:Person/8") is None


def test_article_keeps_whole_byline_doi_and_landing_page():
    _, f = parse(ARTICLE)
    assert f["title"] == [ARTICLE["naslov"]]
    # the whole byline in order, not only the one author registered in CroRIS
    assert f["creator"] == ["Mõts, Gerli", "Varik, Merle", "Treial, Mai", "Kalambura, Sanja", "Tamm, Anna-Liisa"]
    # the landing page first (Repo.py takes the first html URL), then the DOI
    assert f["identifier"] == ["https://www.croris.hr/crosbi/publikacija/resolve/croris/972224",
                               "https://doi.org/10.1177/17470161261495270"]
    assert f["type"] == ["info:eu-repo/semantics/article", "prilog u časopisu", "izvorni znanstveni rad"]
    assert f["date"] == ["2026"]
    assert f["language"] == ["en"]
    assert f["subject"] == ["research ethics", "ethical approval"]
    assert f["description"] == ["Introduction: International research collaboration is valued."]  # control char gone
    assert f["rights"] == []  # a metadata record: never an open copy


def test_thesis_student_is_author_and_level_is_typed():
    _, f = parse(THESIS)
    assert f["creator"] == ["Maloča, Ana"]  # the mentor is not an author
    assert f["type"][0] == "info:eu-repo/semantics/bachelorThesis"
    assert f["language"] == ["hr"]
    assert f["description"] == ["Tema ovog rada su genetske promjene."]  # the original, not the empty translation
    assert f["subject"] == ["Rak", "Rak jajnika", "Genetika"]
    assert f["identifier"] == ["https://www.croris.hr/crosbi/publikacija/resolve/croris/396474"]


@pytest.mark.parametrize("kind,tip,want", [
    ("ocjenski radovi", "doktorska disertacija", "doctoralThesis"),
    ("ocjenski radovi", "doktorski rad", "doctoralThesis"),
    ("ocjenski radovi", "završni specijalistički (sveučilišni)", "masterThesis"),
    ("ocjenski radovi", "magistarski rad", "masterThesis"),
    ("ocjenski radovi", "diplomski rad (sveučilišni)", "masterThesis"),
    ("ocjenski radovi", "završni rad (stručni)", "bachelorThesis"),
    ("prilog u časopisu", "pregledni rad (znanstveni)", "review"),
    ("prilog sa skupa (u zborniku)", "izvorni znanstveni rad", "conferenceObject"),
    ("prilog u knjizi", "stručni rad", "bookPart"),
    ("urednička knjiga", "zbornik radova s konferencije", "book"),
])
def test_types(kind, tip, want):
    assert croris.eu_repo_type({"vrsta": kind, "tip": tip}) == f"info:eu-repo/semantics/{want}"


def test_other_works_keep_only_their_own_type_strings():
    _, f = parse({**THESIS, "vrsta": "druge vrste radova", "tip": "prijevod/translation"})
    assert f["type"] == ["druge vrste radova", "prijevod/translation"]


def test_doi_is_cleaned():
    for raw in ("https://doi.org/10.5559/di.32.1.05", "doi: 10.5559/di.32.1.05.", " 10.5559/di.32.1.05 "):
        _, f = parse({**ARTICLE, "doi": raw})
        assert f["identifier"][1] == "https://doi.org/10.5559/di.32.1.05"
    _, f = parse({**ARTICLE, "doi": "nema"})
    assert len(f["identifier"]) == 1


# ---- the walks, against a fake API -------------------------------------------------------------------------------

class Resp:
    def __init__(self, status, body):
        self.status_code = status
        self.text = body if isinstance(body, str) else json.dumps(body)
        self.content = self.text.encode()

    def json(self):
        return json.loads(self.text)


class FakeApi:
    """Pages of `per_page` publications numbered 1..n; past the end the API's bare 'Error'. `flaky` pages answer
    'Error' once before answering. OAI: `oai_pages` lists of (identifier, datestamp), chained by resumption tokens."""

    def __init__(self, n=250, per_page=100, flaky=(), oai_pages=None, gone=(), outage=0, created=None):
        self.n, self.per_page, self.flaky, self.oai_pages, self.gone = n, per_page, set(flaky), oai_pages or [], set(gone)
        self.outage = outage  # the next `outage` page requests answer 'Error', as the API does while failing
        self.created = created  # created-last-month ids; default the newest publication
        self.headers = {}
        self.calls = []

    def pub(self, i):
        return {**ARTICLE, "crosbiId": i, "naslov": f"Publication number {i}", "doi": None}

    def get(self, url, params=None, timeout=None, headers=None):
        self.calls.append((url, dict(params or {})))
        if url == croris.API_URL + "/created-last-month":
            ids = self.created if self.created is not None else [self.n]
            return Resp(200, {"_embedded": {"publikacijeIds": ids}})
        if url == croris.API_URL:
            p = params["pageNumber"]
            if self.outage:
                self.outage -= 1
                return Resp(200, "Error")
            if p in self.flaky:
                self.flaky.discard(p)
                return Resp(200, "Error")
            ids = range((p - 1) * self.per_page + 1, min(p * self.per_page, self.n) + 1)
            if not ids:
                return Resp(200, "Error")
            return Resp(200, {"_embedded": {"publikacije": [self.pub(i) for i in ids]}})
        if url.startswith(croris.API_URL + "/"):
            i = int(url.rsplit("/", 1)[1])
            return Resp(404, {"type": "RESOURCE_NOT_FOUND"}) if i in self.gone else Resp(200, self.pub(i))
        if url == croris.OAI_URL:
            if not self.oai_pages:
                return Resp(200, f'<OAI-PMH xmlns="{croris.OAI_NS}"><error code="noRecordsMatch"/></OAI-PMH>')
            k = int(params.get("resumptionToken", 0))
            heads = "".join(f"<header><identifier>{i}</identifier><datestamp>{d}</datestamp></header>"
                            for i, d in self.oai_pages[k])
            token = f"<resumptionToken>{k + 1}</resumptionToken>" if k + 1 < len(self.oai_pages) else "<resumptionToken/>"
            return Resp(200, f'<OAI-PMH xmlns="{croris.OAI_NS}"><ListIdentifiers>{heads}{token}</ListIdentifiers></OAI-PMH>')
        raise AssertionError(url)


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(croris, "sleep", lambda s: None)


def test_first_harvest_walks_every_page_in_order_and_sizes_it_first():
    api = FakeApi(n=250, flaky={2})
    recs = croris.CrorisRecords(session=api, workers=3)
    assert recs.total == 250  # known before the walk, as completeListSize would be
    got = list(recs)
    assert [r.header.identifier for r in got] == [f"oai:croris.hr:Publication/{2 * i}" for i in range(1, 251)]
    assert {r.header.datestamp for r in got} == {croris.datetime.now(croris.timezone.utc).date().isoformat()}


def test_a_page_that_keeps_failing_inside_the_list_ends_the_run():
    api = FakeApi(n=250)
    recs = croris.CrorisRecords(session=api, workers=2)
    api.flaky = {2}
    real_get = api.get
    api.get = lambda url, params=None, timeout=None, headers=None: (Resp(200, "Error") if url == croris.API_URL and params["pageNumber"] == 2
                                                      else real_get(url, params, timeout))
    with pytest.raises(Exception, match="gave up"):
        list(recs)


def test_daily_window_reads_listed_publications_by_id_with_their_stamps():
    pages = [[("oai:croris.hr:Publication/20", "2026-12-03"), ("oai:croris.hr:Publication/7", "2026-12-03")],
             [("oai:croris.hr:Publication/44", "2026-12-04"), ("oai:croris.hr:Publication/60", "2026-12-04")]]
    api = FakeApi(oai_pages=pages, gone={30})
    recs = croris.CrorisRecords(first=date(2026, 12, 3), last=date(2026, 12, 4), session=api)
    assert recs.total == 4
    got = [(r.header.identifier, r.header.datestamp) for r in recs]
    # the odd identifier is not a publication and publication 30 is gone from the API: both skipped
    assert got == [("oai:croris.hr:Publication/20", "2026-12-03"), ("oai:croris.hr:Publication/44", "2026-12-04")]
    oai = [p for u, p in api.calls if u == croris.OAI_URL]
    assert oai[0]["from"] == "2026-12-03" and oai[0]["until"] == "2026-12-04" and oai[0]["set"] == croris.OAI_SET


def test_empty_window_raises_no_records_match():
    with pytest.raises(NoRecordsMatch):
        croris.CrorisRecords(first=date(2026, 12, 3), last=date(2026, 12, 4), session=FakeApi())


def test_bulk_restamp_is_read_as_a_whole_walk(monkeypatch):
    monkeypatch.setattr(croris, "BULK_WINDOW", 3)
    pages = [[(f"oai:croris.hr:Publication/{2 * i}", "2025-05-26") for i in range(1, 6)]]
    api = FakeApi(n=120, oai_pages=pages)
    recs = croris.CrorisRecords(first=date(2025, 5, 25), last=date(2025, 5, 27), session=api)
    got = list(recs)
    assert len(got) == 120 and {r.header.datestamp for r in got} == {"2025-05-27"}  # the window's last day
    assert not any(u.startswith(croris.API_URL + "/") and not u.endswith("month") for u, _ in api.calls)


def test_listing_stops_once_past_the_bulk_window(monkeypatch):
    monkeypatch.setattr(croris, "BULK_WINDOW", 3)
    pages = [[(f"oai:croris.hr:Publication/{2 * (10 * k + i)}", "2025-05-26") for i in range(1, 3)] for k in range(50)]
    api = FakeApi(n=120, oai_pages=pages)
    croris.CrorisRecords(first=date(2025, 5, 25), last=date(2025, 5, 27), session=api)
    assert sum(1 for u, _ in api.calls if u == croris.OAI_URL) == 2  # 4 listed > 3: the other 48 pages go unlisted


def test_an_outage_while_sizing_does_not_cut_the_walk_short():
    api = FakeApi(n=250, outage=3)  # sizing's first probe and the walk's first asks all see 'Error'
    assert len(list(croris.CrorisRecords(session=api, workers=2))) == 250


def test_publications_added_during_the_walk_are_read_too():
    api = FakeApi(n=250)
    recs = croris.CrorisRecords(session=api, workers=2)
    api.n = 330
    assert len(list(recs)) == 330


def test_walk_that_ends_before_the_newest_ids_fails():
    recs = croris.CrorisRecords(session=FakeApi(n=250, created=[260, 400]), workers=2)
    with pytest.raises(Exception, match="cut short"):
        list(recs)


def test_an_error_object_inside_the_list_is_not_read_as_an_empty_page():
    api = FakeApi(n=250)
    recs = croris.CrorisRecords(session=api, workers=2)
    real_get = api.get
    api.get = lambda url, params=None, timeout=None, headers=None: (
        Resp(200, {"type": "BAD_REQUEST", "httpStatusCode": 400}) if url == croris.API_URL and params["pageNumber"] == 1
        else real_get(url, params, timeout))
    with pytest.raises(Exception, match="gave up"):
        list(recs)


def test_a_crash_inside_the_walk_is_never_an_index_error(monkeypatch):
    recs = croris.CrorisRecords(session=FakeApi(n=250), workers=2)
    monkeypatch.setattr(croris, "croris_record", lambda rec, stamp: [][0])
    with pytest.raises(RuntimeError) as e:
        next(recs)
    assert "list index out of range" not in str(e.value)  # _iter_records_safe would skip it as one bad record


def test_unpublished_conference_contributions_are_left_out():
    api = FakeApi(n=5)
    real_pub = api.pub
    api.pub = lambda i: {**real_pub(i), "vrsta": "prilog sa skupa (neobjavljen)"} if i == 3 else real_pub(i)
    got = [r.header.identifier for r in croris.CrorisRecords(session=api, workers=2)]
    assert got == [f"oai:croris.hr:Publication/{2 * i}" for i in (1, 2, 4, 5)]


def test_year_as_number_or_with_a_full_stop():
    for y in (2015, "2015.", " 2015 "):
        _, f = parse({**THESIS, "godina": y})
        assert f["date"] == ["2015"]


def test_daily_window_skips_a_few_records_that_wont_read_but_not_many():
    pages = [[(f"oai:croris.hr:Publication/{2 * i}", "2026-12-03") for i in range(1, 31)]]
    api = FakeApi(oai_pages=pages)
    real_get = api.get
    bad = {3, 4}
    api.get = lambda url, params=None, timeout=None, headers=None: (
        Resp(200, "Error") if url.startswith(croris.API_URL + "/") and int(url.rsplit("/", 1)[1]) in bad
        else real_get(url, params, timeout))
    assert len(list(croris.CrorisRecords(first=date(2026, 12, 3), last=date(2026, 12, 3), session=api))) == 28
    bad.update(range(5, 20))
    with pytest.raises(Exception, match="won't read"):
        list(croris.CrorisRecords(first=date(2026, 12, 3), last=date(2026, 12, 3), session=api))


def test_daily_window_never_takes_one_publication_for_another():
    pages = [[("oai:croris.hr:Publication/20", "2026-12-03"), ("oai:croris.hr:Publication/22", "2026-12-03")]]
    api = FakeApi(oai_pages=pages)
    real_pub = api.pub
    api.pub = lambda i: {**real_pub(i), "crosbiId": 99} if i == 11 else real_pub(i)
    got = croris.CrorisRecords(first=date(2026, 12, 3), last=date(2026, 12, 3), session=api)
    assert [r.header.identifier for r in got] == ["oai:croris.hr:Publication/20"]


def test_rate_limit_waits_without_spending_tries():
    api = FakeApi(n=150)
    real_get = api.get
    left = {"429": 7}

    def get(url, params=None, timeout=None, headers=None):
        if url == croris.API_URL and left["429"]:
            left["429"] -= 1
            return Resp(429, "Too many requests. Please try again later.")
        return real_get(url, params, timeout)
    api.get = get
    assert len(list(croris.CrorisRecords(session=api, workers=2))) == 150  # 7 429s > ATTEMPTS, still read


def test_oai_asks_for_xml_and_the_api_for_json():
    seen = {}
    api = FakeApi(oai_pages=[[("oai:croris.hr:Publication/20", "2026-12-03")]])
    real_get = api.get

    def get(url, params=None, timeout=None, headers=None):
        seen[url] = headers["Accept"]
        return real_get(url, params, timeout)
    api.get = get
    list(croris.CrorisRecords(first=date(2026, 12, 3), last=date(2026, 12, 3), session=api))
    assert seen[croris.OAI_URL] == "text/xml"  # the feed answers 406 to anything else
    assert "json" in seen[croris.API_URL + "/10"]
