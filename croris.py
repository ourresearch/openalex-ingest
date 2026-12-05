"""CroRIS (Croatia's research information system) read from its CROSBI API and served as oai_dc records (oxjob #2941).

CROSBI, the Croatian Scientific Bibliography (bib.irb.hr), became CroRIS's bibliography module on 7 Jul 2023: every
CROSBI record lives on in CroRIS (bib.irb.hr/<n> redirects there), so this one feed covers both. CroRIS has an OAI-PMH
feed (https://www.croris.hr/oai-pmh-api/), but it serves only oai_cerif_openaire, whose <Authors> lists only the authors
registered in CroRIS (1 of the 24 on a 2026 article) and carries no link to the record. The CROSBI API
(https://www.croris.hr/crosbi-api/publikacija) has the whole byline, the DOI and the record's type. So the harvester
reads that API for the endpoints in repositories.CRORIS_ENDPOINTS and writes each record as an oai_dc record under the
OAI identifier CroRIS itself uses (oai:croris.hr:Publication/<n>, n = twice the API's crosbiId), so Repo.py parses it
with its usual rules and its DOI and title-author keys attach it to works we already hold.

- A first harvest walks the API's pages (100 records each, ~3 s a page, 9,641 pages in Dec 2026) WORKERS at a time and
  stamps every record with the day of the walk: the API gives no modification date.
- A daily window lists the publications the OAI feed stamped in it (ListIdentifiers, by day; ~550 a day in Dec 2026)
  and reads each from the API. A window listing more than BULK_WINDOW (CroRIS re-stamped its whole feed on 2025-05-26)
  is read as a whole walk instead, quicker than one request per record.
- The OAI feed reports no deletions (deletedRecord=no); a listed record the API no longer serves is skipped.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from time import sleep, time
from types import SimpleNamespace
import logging
import re
import xml.etree.ElementTree as ET

import requests
from sickle.oaiexceptions import NoRecordsMatch

LOGGER = logging.getLogger('openalex-ingest')  # common.py's logger, without importing common (it needs the database)

API_URL = "https://www.croris.hr/crosbi-api/publikacija"
OAI_URL = "https://www.croris.hr/oai-pmh-api/"
OAI_SET = "openaire_cris_publications"
OAI_PREFIX = "oai_cerif_openaire"
LANDING_URL = "https://www.croris.hr/crosbi/publikacija/resolve/croris/{}"  # the resolver CroRIS's own links use
USER_AGENT = "OpenAlex/1.0 (+https://help.openalex.org/how-to/repositories/; mailto:support@openalex.org)"
PAGE_SIZE = 100  # the API's maximum
WORKERS = 4  # API requests in flight at once
BULK_WINDOW = 20_000
OAI_NS = "http://www.openarchives.org/OAI/2.0/"
OAI_DC_NS = "http://www.openarchives.org/OAI/2.0/oai_dc/"
DC_NS = "http://purl.org/dc/elements/1.1/"
OAI_ID = re.compile(r"^oai:croris\.hr:Publication/(\d+)$")
DOI = re.compile(r"10\.\d{4,9}/\S+")
# Characters XML 1.0 forbids: ElementTree writes them without complaint and the harvester's parser then rejects the
# record (nva.py, 19 Nov 2026).
XML_INVALID = re.compile("[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff￾￿]")

# CROSBI's kind of work (vrsta) -> the info:eu-repo type Repo.py maps (repo_types.py). Its subtype (tip) tells theses
# apart and marks review articles. Both Croatian strings follow as further dc:type values, the classifier's evidence.
EU_REPO_TYPE = {
    "prilog u časopisu": "info:eu-repo/semantics/article",                      # journal contribution
    "prilog sa skupa (u zborniku)": "info:eu-repo/semantics/conferenceObject",  # conference paper in proceedings
    "prilog sa skupa (neobjavljen)": "info:eu-repo/semantics/conferenceObject",  # conference contribution, unpublished
    "prilog sa skupa (u časopisu)": "info:eu-repo/semantics/conferenceObject",  # conference paper in a journal
    "autorska knjiga": "info:eu-repo/semantics/book",                           # authored book
    "urednička knjiga": "info:eu-repo/semantics/book",                          # edited book
    "prilog u knjizi": "info:eu-repo/semantics/bookPart",                       # chapter
}
THESIS_KIND = "ocjenski radovi"  # graded works: theses of every level, told apart by tip
THESIS_TYPE = (  # tip prefix -> type, first match wins
    ("doktorsk", "info:eu-repo/semantics/doctoralThesis"),   # doktorska disertacija
    ("magistar", "info:eu-repo/semantics/masterThesis"),     # magistarski rad
    ("specijalist", "info:eu-repo/semantics/masterThesis"),  # specijalistički rad
    ("diplomsk", "info:eu-repo/semantics/masterThesis"),     # diplomski rad (Bologna master's)
    ("završn", "info:eu-repo/semantics/bachelorThesis"),     # završni rad (bachelor's)
)
REVIEW_TIP = "pregledni rad"  # pregledni rad (znanstveni): review article


def _clean(value):
    return XML_INVALID.sub("", str(value)).strip() if value is not None else ""


def oai_identifier(cid):
    return f"oai:croris.hr:Publication/{2 * int(cid)}"


def crosbi_id(identifier):
    """The API id behind an OAI publication identifier, or None."""
    m = OAI_ID.match(identifier or "")
    if not m or int(m.group(1)) % 2:
        return None
    return int(m.group(1)) // 2


def eu_repo_type(rec):
    kind, tip = (rec.get("vrsta") or "").strip().lower(), (rec.get("tip") or "").strip().lower()
    if kind == THESIS_KIND:
        return next((t for prefix, t in THESIS_TYPE if tip.startswith(prefix)), None)
    if kind == "prilog u časopisu" and tip.startswith(REVIEW_TIP):
        return "info:eu-repo/semantics/review"
    return EU_REPO_TYPE.get(kind)


def _original(texts):
    """The text in the record's own language (original=true), else the first one with text."""
    texts = [t for t in texts or [] if _clean(t.get("naziv"))]
    return next((t for t in texts if t.get("original")), texts[0] if texts else None)


def _doi(value):
    m = DOI.search(value or "")
    return m.group(0).rstrip(".,;") if m else None


def croris_record(rec, stamp):
    """What the harvester reads from a sickle Record: header.identifier, header.datestamp, raw."""
    return SimpleNamespace(header=SimpleNamespace(identifier=oai_identifier(rec["crosbiId"]), datestamp=stamp,
                                                  deleted=False),
                           raw=to_oai_record(rec, stamp))


def to_oai_record(rec, stamp):
    """One CROSBI API publication -> an OAI-PMH <record> with oai_dc metadata, as an XML string."""
    record = ET.Element(f"{{{OAI_NS}}}record")
    header = ET.SubElement(record, f"{{{OAI_NS}}}header")
    ET.SubElement(header, f"{{{OAI_NS}}}identifier").text = oai_identifier(rec["crosbiId"])
    ET.SubElement(header, f"{{{OAI_NS}}}datestamp").text = stamp
    ET.SubElement(header, f"{{{OAI_NS}}}setSpec").text = OAI_SET
    dc = ET.SubElement(ET.SubElement(record, f"{{{OAI_NS}}}metadata"), f"{{{OAI_DC_NS}}}dc")

    def add(tag, value):
        value = _clean(value)
        if value:
            ET.SubElement(dc, f"{{{DC_NS}}}{tag}").text = value

    title = _original(rec.get("naslovi"))
    add("title", rec.get("naslov") or (title or {}).get("naziv"))
    # autori is the byline as entered, "Surname, Given; Surname, Given" (the API's osobe lists only people registered
    # in CroRIS). A thesis's byline is its student; mentors and editors are not authors.
    for name in (rec.get("autori") or "").split(";"):
        add("creator", name)
    for kw in (((_original(rec.get("kljucneRijeci")) or {}).get("naziv")) or "").split(";"):
        add("subject", kw)
    add("description", (_original(rec.get("sazeci")) or {}).get("naziv"))
    add("publisher", rec.get("izdavac"))
    year = (rec.get("godina") or "").strip()
    if re.fullmatch(r"\d{4}", year):
        add("date", year)
    add("type", eu_repo_type(rec))
    add("type", rec.get("vrsta"))
    add("type", rec.get("tip"))
    add("identifier", LANDING_URL.format(rec["crosbiId"]))
    doi = _doi(rec.get("doi"))
    if doi:
        add("identifier", f"https://doi.org/{doi}")
    if title and title.get("cfLangCode"):
        add("language", title["cfLangCode"])
    # No dc:rights: CroRIS holds the record, not the text (its OpenAIRE export says metadata only), so the location
    # is not an open copy.
    return ET.tostring(record, encoding="unicode")


def _is_json(r):
    return r.text.lstrip().startswith("{")


class CrorisRecords:
    """Iterator over a first harvest (first=None) or a daily window, the stand-in for sickle's ListRecords result in
    EndpointHarvester.call_pmh_endpoint. `total` is known before the walk, as with an OAI feed's completeListSize; an
    empty window raises NoRecordsMatch."""

    ATTEMPTS = 6

    def __init__(self, first=None, last=None, deadline=None, deadline_error=TimeoutError, session=None,
                 workers=WORKERS):
        self.deadline, self.deadline_error = deadline, deadline_error
        self.workers = workers
        self.http = session or requests.Session()
        self.http.headers.update({"User-Agent": USER_AGENT, "Accept": "application/hal+json, application/json"})
        today = datetime.now(timezone.utc).date()
        if first is None:
            self._gen = self._walk(today.isoformat())
            return
        listed = self._list(first, last or today)
        if not listed:
            raise NoRecordsMatch(f"CroRIS: no publications stamped in [{first}, {last}]")
        if len(listed) > BULK_WINDOW:
            LOGGER.warning(f"CroRIS: {len(listed)} publications stamped in [{first}, {last}]: walking the whole API "
                           f"instead of reading them one by one")
            self._gen = self._walk(max(stamp for _, stamp in listed))
        else:
            self.total = len(listed)
            self._gen = self._by_id(listed)

    def _walk(self, stamp):
        """Size the whole walk now (so `total` is known before it starts), then walk."""
        last, on_last = self._last_page()
        self.total = max(0, last - 1) * PAGE_SIZE + on_last
        LOGGER.info(f"CroRIS: walking {last} pages ({self.total} publications) of the CROSBI API")
        return self._walk_pages(last, stamp)

    def _left(self):
        return None if self.deadline is None else self.deadline - time()

    def _get(self, url, params=None, want=_is_json, missing_ok=False):
        """One request, retried with backoff while the answer isn't the one asked for: the API answers a failure
        (and a page past its end) with HTTP 200 and the bare text 'Error'. missing_ok: a 404 returns None."""
        err = None
        for attempt in range(self.ATTEMPTS):
            if (left := self._left()) is not None and left <= 0:
                raise self.deadline_error("CroRIS: deadline reached")
            try:
                r = self.http.get(url, params=params, timeout=(30, 180))
                if r.status_code == 404 and missing_ok:
                    return None
                if r.status_code == 200 and want(r):
                    return r
                err = f"HTTP {r.status_code}: {r.text[:120]!r}"
                if 400 <= r.status_code < 500 and r.status_code != 429:
                    raise requests.exceptions.HTTPError(err, response=r)
            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
                err = repr(e)
            if attempt + 1 < self.ATTEMPTS:
                LOGGER.warning(f"CroRIS retry {attempt + 1}: {url} {params or ''}: {err}")
                wait = 5 * 2 ** attempt
                sleep(wait if left is None else max(0, min(wait, self._left())))
        raise requests.exceptions.ConnectionError(f"CroRIS: gave up on {url} {params or ''}: {err}")

    def _page_records(self, n):
        """The publications on page n (1-based); [] past the end."""
        r = self._get(API_URL, {"pageNumber": n, "pageSize": PAGE_SIZE}, want=lambda r: _is_json(r) or r.text.strip() == "Error")
        return (r.json().get("_embedded") or {}).get("publikacije") or [] if _is_json(r) else []

    def _last_page(self):
        """The API's last page and how many publications it holds: the API gives no total. Past the end it answers
        'Error', which a failing request also answers, so each probe that says 'past the end' is asked again."""
        def exists(n):
            return bool(self._page_records(n)) or bool(self._page_records(n))
        if not exists(1):
            return 0, 0
        lo, hi = 1, 2
        while exists(hi):
            lo, hi = hi, hi * 2
        while lo + 1 < hi:  # exists(lo), not exists(hi)
            mid = (lo + hi) // 2
            lo, hi = (mid, hi) if exists(mid) else (lo, mid)
        return lo, len(self._page_records(lo))

    def _page(self, n):
        """Page n of the walk. A page inside the list that answers 'Error' is asked again (_get) before giving up."""
        r = self._get(API_URL, {"pageNumber": n, "pageSize": PAGE_SIZE})
        return (r.json().get("_embedded") or {}).get("publikacije") or []

    def _walk_pages(self, last, stamp):
        """Every publication, page by page in order, `workers` pages in flight, each record stamped `stamp`.
        shortcut: offset paging, so a publication deleted mid-walk shifts later pages by one and one record at a page
        boundary can be missed until it next changes; a few a walk at most (CroRIS deletes ~100 a month)."""
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            pending, nxt = {}, 1
            for n in range(1, last + 1):
                while nxt <= last and len(pending) < 2 * self.workers:
                    pending[nxt] = pool.submit(self._page, nxt)
                    nxt += 1
                yield from self._records(pending.pop(n).result(), stamp)

    def _list(self, first, last):
        """(identifier, datestamp) of each publication the OAI feed stamped from `first` to `last`, days inclusive."""
        params = {"verb": "ListIdentifiers", "metadataPrefix": OAI_PREFIX, "set": OAI_SET,
                  "from": first.isoformat()[:10], "until": last.isoformat()[:10]}
        out = []
        while True:
            root = ET.fromstring(self._get(OAI_URL, params, want=lambda r: "<OAI-PMH" in r.text).content)
            error = root.find(f"{{{OAI_NS}}}error")
            if error is not None:
                if error.get("code") == "noRecordsMatch":
                    return out
                raise requests.exceptions.HTTPError(f"CroRIS OAI error {error.get('code')}: {error.text}")
            for h in root.iter(f"{{{OAI_NS}}}header"):
                if h.get("status") != "deleted":
                    out.append((h.findtext(f"{{{OAI_NS}}}identifier"), h.findtext(f"{{{OAI_NS}}}datestamp")))
            token = root.find(f".//{{{OAI_NS}}}resumptionToken")
            if token is None or not (token.text or "").strip():
                return out
            params = {"verb": "ListIdentifiers", "resumptionToken": token.text.strip()}

    def _one(self, cid):
        r = self._get(f"{API_URL}/{cid}", missing_ok=True)
        return None if r is None else r.json()

    def _by_id(self, listed):
        """The listed publications, read from the API `workers` at a time, in the order listed."""
        ids = []
        for ident, stamp in listed:
            cid = crosbi_id(ident)
            if cid is None:
                LOGGER.warning(f"CroRIS: skipped {ident}: not a publication identifier")
            else:
                ids.append((cid, ident, stamp))
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            for start in range(0, len(ids), 50):
                chunk = ids[start:start + 50]
                for (cid, ident, stamp), rec in zip(chunk, pool.map(self._one, [c for c, _, _ in chunk])):
                    if rec is None:
                        LOGGER.warning(f"CroRIS: skipped {ident}: the API has no publication {cid}")
                    else:
                        yield from self._records([rec], stamp)

    def _records(self, recs, stamp):
        for rec in recs:
            # A generator that raises is finished, and the harvester's _iter_records_safe would read that as the end
            # of the feed: skip a record that won't convert instead.
            try:
                yield croris_record(rec, stamp)
            except (KeyError, TypeError, AttributeError, ValueError) as e:
                LOGGER.warning(f"CroRIS: skipped publication {rec.get('crosbiId')}: {e!r}")

    def __iter__(self):
        return self

    def __next__(self):
        return next(self._gen)
