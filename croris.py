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
- The OAI feed reports no deletions (deletedRecord=no); a listed record the API no longer serves is skipped. Odd
  OAI publication numbers are journals, not publications: skipped.
- Unpublished conference contributions (a talk or poster with no published text: 5% of a 2,500-record sample, Dec 2026)
  are left out: the record is a CV line, not a work anyone can read (SKIP_KINDS).
- The API serves its pages in crosbiId order, so a publication added mid-walk lands on a later page; the walk reads on
  past the page it sized until the API says 'Error' END_ASKS times running, then checks it reached the newest ids.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from time import sleep, time
from types import SimpleNamespace
import logging
import re
import threading
import xml.etree.ElementTree as ET

from defusedxml.ElementTree import fromstring as safe_fromstring
import requests
from sickle.oaiexceptions import NoRecordsMatch

LOGGER = logging.getLogger('openalex-ingest')  # common.py's logger, without importing common (it needs the database)

API_URL = "https://www.croris.hr/crosbi-api/publikacija"
OAI_URL = "https://www.croris.hr/oai-pmh-api/"
OAI_SET = "openaire_cris_publications"
OAI_PREFIX = "oai_cerif_openaire"
LANDING_URL = "https://www.croris.hr/crosbi/publikacija/resolve/croris/{}"  # the resolver CroRIS's own links use
USER_AGENT = "OpenAlex/1.0 (+https://help.openalex.org/how-to/repositories/; mailto:support@openalex.org)"
JSON = "application/hal+json, application/json"  # the API; the OAI feed answers text/xml only (406 otherwise)
PAGE_SIZE = 100  # the API's maximum
WORKERS = 4  # API requests in flight at once
BULK_WINDOW = 20_000
END_ASKS, END_WAIT = 3, 10  # 'Error' past the last page is believed after 3 asks, 10 s then 20 s apart
NEWEST_CHECKED = 100  # a walk must reach the 100th-newest id the API lists as created last month
MAX_SKIPPED = 0.01  # a daily window fails when more than this share of its records won't read (min 10)
OAI_NS = "http://www.openarchives.org/OAI/2.0/"
OAI_DC_NS = "http://www.openarchives.org/OAI/2.0/oai_dc/"
DC_NS = "http://purl.org/dc/elements/1.1/"
OAI_ID = re.compile(r"^oai:croris\.hr:Publication/(\d+)$")
DOI = re.compile(r"10\.\d{4,9}/\S+")
# Characters XML 1.0 forbids: ElementTree writes them without complaint and the harvester's parser then rejects the
# record (nva.py, 19 Nov 2026).
XML_INVALID = re.compile("[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]")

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
SKIP_KINDS = {"prilog sa skupa (neobjavljen)"}  # unpublished conference contribution: no text exists
THESIS_TYPE = (  # tip prefix -> type, first match wins
    ("doktorsk", "info:eu-repo/semantics/doctoralThesis"),   # doktorski rad, doktorska disertacija
    ("završni specijalist", "info:eu-repo/semantics/masterThesis"),  # postgraduate specialist thesis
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
    year = str(rec.get("godina") or "").strip().rstrip(".")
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


_END = object()  # the API's answer past its last page (also, alas, its answer to a failure)


def _publications(r):
    """A page's publications; None for anything else (an error object, a cut-off body), which is asked again."""
    try:
        pubs = r.json()["_embedded"]["publikacije"]
    except (ValueError, KeyError, TypeError):
        return None
    return pubs if isinstance(pubs, list) and pubs else None


def _page_or_end(r):
    return _END if r.text.strip() == "Error" else _publications(r)


def _publication(r):
    try:
        rec = r.json()
    except ValueError:
        return None
    return rec if isinstance(rec, dict) and "crosbiId" in rec else None


def _oai(r):
    try:
        return safe_fromstring(r.content)
    except Exception:  # a cut-off or non-XML body: asked again
        return None


def _created_ids(r):
    try:
        ids = r.json()["_embedded"]["publikacijeIds"]
    except (ValueError, KeyError, TypeError):
        return None
    return ids if isinstance(ids, list) else None


class CrorisRecords:
    """Iterator over a first harvest (first=None) or a daily window, the stand-in for sickle's ListRecords result in
    EndpointHarvester.call_pmh_endpoint. `total` is known before the walk, as with an OAI feed's completeListSize; an
    empty window raises NoRecordsMatch. A failure raises out of next() (never as IndexError or AttributeError, which
    _iter_records_safe would skip, reading the finished generator as the end of the feed)."""

    ATTEMPTS = 6
    RATE_LIMITED = 8  # 429s in a row before giving up: ~25 min of waiting
    _FAILED = object()

    def __init__(self, first=None, last=None, deadline=None, deadline_error=TimeoutError, session=None,
                 workers=WORKERS):
        self.deadline, self.deadline_error = deadline, deadline_error
        self.workers = workers
        self._session, self._local = session, threading.local()
        today = datetime.now(timezone.utc).date()
        if first is None:
            self._gen = self._walk(today.isoformat())
            return
        until = last or today
        listed = self._list(first, until)
        if not listed:
            raise NoRecordsMatch(f"CroRIS: no publications stamped in [{first}, {until}]")
        if len(listed) > BULK_WINDOW:
            LOGGER.warning(f"CroRIS: over {BULK_WINDOW} publications stamped in [{first}, {until}]: walking the whole "
                           f"API instead of reading them one by one")
            self._gen = self._walk(until.isoformat()[:10])
        else:
            self.total = len(listed)
            self._gen = self._by_id(listed)

    @property
    def http(self):
        """The injected session, else one per thread (requests.Session isn't safe to share across threads)."""
        if self._session is not None:
            return self._session
        if not hasattr(self._local, "s"):
            self._local.s = requests.Session()
            self._local.s.headers.update({"User-Agent": USER_AGENT})
        return self._local.s

    def _left(self):
        return None if self.deadline is None else self.deadline - time()

    def _sleep(self, seconds):
        left = self._left()
        if left is not None and left <= 0:
            raise self.deadline_error("CroRIS: deadline reached")
        sleep(seconds if left is None else max(0, min(seconds, left)))

    def _get(self, url, params=None, parse=_publications, missing_ok=False, accept=JSON):
        """One request, retried with backoff until parse() makes something of the answer (a failure often comes as
        HTTP 200 with the bare text 'Error'). Returns parse's value; missing_ok: a 404 returns None. A 429 (the API
        allows ~40 requests in a burst, Dec 2026; it sends no Retry-After) waits longer and isn't counted as a try,
        up to RATE_LIMITED times running."""
        err, attempt, limited = None, 0, 0
        while attempt < self.ATTEMPTS:
            if (left := self._left()) is not None and left <= 0:
                raise self.deadline_error("CroRIS: deadline reached")
            try:
                r = self.http.get(url, params=params, headers={"Accept": accept}, timeout=(30, 180))
                if r.status_code == 404 and missing_ok:
                    return None
                if r.status_code == 200 and (value := parse(r)) is not None:
                    return value
                err = f"HTTP {r.status_code}: {r.text[:120]!r}"
                if r.status_code == 429 and limited < self.RATE_LIMITED:
                    limited += 1
                    LOGGER.warning(f"CroRIS rate-limited ({limited}): {url} {params or ''}")
                    self._sleep(min(30 * 2 ** (limited - 1), 300))
                    continue
                if 400 <= r.status_code < 500 and r.status_code != 429:
                    raise requests.exceptions.HTTPError(err, response=r)
            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
                err = repr(e)
            attempt += 1
            if attempt < self.ATTEMPTS:
                LOGGER.warning(f"CroRIS retry {attempt}: {url} {params or ''}: {err}")
                self._sleep(5 * 2 ** (attempt - 1))
        raise requests.exceptions.ConnectionError(f"CroRIS: gave up on {url} {params or ''}: {err}")

    @staticmethod
    def _params(n):
        return {"pageNumber": n, "pageSize": PAGE_SIZE}

    def _page(self, n):
        """Page n, inside the list: an 'Error' or an empty page is asked again (_get) before giving up."""
        return self._get(API_URL, self._params(n))

    def _probe(self, n):
        """Page n, where the list may end: its publications, or [] once the API has said 'Error' END_ASKS times."""
        for ask in range(END_ASKS):
            value = self._get(API_URL, self._params(n), parse=_page_or_end)
            if value is not _END:
                return value
            if ask + 1 < END_ASKS:
                self._sleep(END_WAIT * 2 ** ask)
        return []

    def _last_page(self):
        """Roughly the API's last page and how many publications it holds (it gives no total), for `total` and to
        know where the walk starts probing for the end. Two quick asks a probe: an undershoot only makes the walk
        probe sooner, and the walk reads on to the API's confirmed end."""
        def ask(n):
            return self._get(API_URL, self._params(n), parse=_page_or_end) is not _END

        def exists(n):
            return ask(n) or ask(n)
        if not exists(1):
            return 1, 0
        lo, hi = 1, 2
        while exists(hi):
            lo, hi = hi, hi * 2
        while lo + 1 < hi:  # exists(lo), not exists(hi)
            mid = (lo + hi) // 2
            lo, hi = (mid, hi) if exists(mid) else (lo, mid)
        return lo, len(self._probe(lo))

    def _newest_floor(self):
        ids = sorted(self._get(f"{API_URL}/created-last-month", parse=_created_ids))
        return ids[-min(NEWEST_CHECKED, len(ids))] if ids else 0

    def _walk(self, stamp):
        """Size the walk now (so `total` is known before it starts), then walk."""
        floor = self._newest_floor()
        last, on_last = self._last_page()
        self.total = (last - 1) * PAGE_SIZE + on_last
        LOGGER.info(f"CroRIS: walking ~{last} pages ({self.total} publications) of the CROSBI API")
        return self._walk_pages(last, stamp, floor)

    def _walk_pages(self, last, stamp, floor):
        """Every publication, page by page in order, 2 x workers pages in flight, each record stamped `stamp`. Pages
        before `last` must hold publications; from `last` on, the walk reads until a short page or the API's
        confirmed end, then checks it got as far as `floor` (an id created last month).
        shortcut: offset paging, so a publication deleted mid-walk shifts later pages by one and one record at a page
        boundary can be missed until it next changes; a few a walk at most (CroRIS deletes ~100 a month)."""
        pool = ThreadPoolExecutor(max_workers=self.workers)
        pending, n, nxt, last_id = {}, 1, 1, 0
        try:
            while True:
                while len(pending) < 2 * self.workers:
                    pending[nxt] = pool.submit(self._page if nxt < last else self._probe, nxt)
                    nxt += 1
                pubs = pending.pop(n).result()
                yield from self._records(pubs, stamp)
                if pubs:
                    last_id = max(last_id, int(pubs[-1]["crosbiId"]))
                if n >= last and len(pubs) < PAGE_SIZE:
                    break
                n += 1
        finally:
            pool.shutdown(wait=False, cancel_futures=True)
        if last_id < floor:
            raise requests.exceptions.ConnectionError(
                f"CroRIS: walk ended at page {n}, id {last_id}, before id {floor} (created last month): cut short")
        LOGGER.info(f"CroRIS: walk read {n} pages, to id {last_id}")

    def _list(self, first, last):
        """(identifier, datestamp) of each publication the OAI feed stamped from `first` to `last`, days inclusive;
        stops listing once past BULK_WINDOW."""
        params = {"verb": "ListIdentifiers", "metadataPrefix": OAI_PREFIX, "set": OAI_SET,
                  "from": first.isoformat()[:10], "until": last.isoformat()[:10]}
        out = []
        while True:
            root = self._get(OAI_URL, params, parse=_oai, accept="text/xml")
            error = root.find(f"{{{OAI_NS}}}error")
            if error is not None:
                if error.get("code") == "noRecordsMatch":
                    return out
                raise requests.exceptions.HTTPError(f"CroRIS OAI error {error.get('code')}: {error.text}")
            for h in root.iter(f"{{{OAI_NS}}}header"):
                if h.get("status") != "deleted":
                    out.append((h.findtext(f"{{{OAI_NS}}}identifier"), h.findtext(f"{{{OAI_NS}}}datestamp")))
            token = root.find(f".//{{{OAI_NS}}}resumptionToken")
            if token is None or not (token.text or "").strip() or len(out) > BULK_WINDOW:
                return out
            params = {"verb": "ListIdentifiers", "resumptionToken": token.text.strip()}

    def _one(self, cid):
        """Publication cid from the API; None if it has none; _FAILED if it won't read (counted, skipped)."""
        try:
            rec = self._get(f"{API_URL}/{cid}", parse=_publication, missing_ok=True)
        except self.deadline_error:
            raise
        except requests.exceptions.RequestException as e:
            LOGGER.warning(f"CroRIS: publication {cid} won't read: {e}")
            return self._FAILED
        if rec is not None and int(rec["crosbiId"]) != cid:
            LOGGER.warning(f"CroRIS: asked for publication {cid}, got {rec['crosbiId']}")
            return self._FAILED
        return rec

    def _by_id(self, listed):
        """The listed publications, read from the API `workers` at a time, in the order listed. A few that won't
        read are skipped (read again when next stamped); more than MAX_SKIPPED of the window fails it."""
        ids = [(cid, ident, stamp) for ident, stamp in dict.fromkeys(listed)
               if (cid := crosbi_id(ident)) is not None]  # odd numbers are journals
        allowed, failed = max(10, int(MAX_SKIPPED * len(ids))), 0
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            for start in range(0, len(ids), 50):
                chunk = ids[start:start + 50]
                for (cid, ident, stamp), rec in zip(chunk, pool.map(self._one, [c for c, _, _ in chunk])):
                    if rec is self._FAILED:
                        failed += 1
                        if failed > allowed:
                            raise requests.exceptions.ConnectionError(
                                f"CroRIS: {failed} of {len(ids)} listed publications won't read")
                    elif rec is None:
                        LOGGER.warning(f"CroRIS: skipped {ident}: the API has no publication {cid}")
                    else:
                        yield from self._records([rec], stamp)

    def _records(self, recs, stamp):
        for rec in recs:
            if (rec.get("vrsta") or "").strip().lower() in SKIP_KINDS:
                continue
            # A generator that raises is finished: skip a record that won't convert instead.
            try:
                yield croris_record(rec, stamp)
            except (KeyError, TypeError, AttributeError, ValueError) as e:
                LOGGER.warning(f"CroRIS: skipped publication {rec.get('crosbiId')}: {e!r}")

    def __iter__(self):
        return self

    def __next__(self):
        try:
            return next(self._gen)
        except (IndexError, AttributeError) as e:
            # _iter_records_safe skips these as one bad record, then reads the finished generator as the feed's end.
            # The message leaves out the error's text, which that wrapper also matches ('list index out of range').
            raise RuntimeError(f"CroRIS: harvest failed ({type(e).__name__})") from e
