"""RePEc (economics papers) read from its rsync file server and served as oai_dc records (oxjob #2571).

RePEc's OAI-PMH server (oai.repec.org) has answered 502 to every request since 5 Jun 2025. RePEc also publishes every
record as a file on its rsync server, which Thomas Krichel, who runs RePEc, recommended (Dec 2026). The harvester reads
those for the endpoints in repositories.REPEC_ENDPOINTS and writes each as an oai_dc record under the identifier the
OAI server gave it (oai:RePEc:<archive>:<series>:<item>), so Repo.py parses it with its usual rules.

- The files read are the AMF ones (RePEc-AMF), not the oai_dc ones the OAI server sent (RePEc-OAI-DC), which are made
  from them and lose the date and call a chapter a book, under the book's title beside its own. On 1,000 random records
  (Dec 2026) AMF dated 99.7% of articles and 95% of working papers; oai_dc dated none.
- A window is the files last written in it, a few thousand a day; finding them lists all ~6 million, about 3 minutes.
  The .oai/ folders (the dead server's own index by date) are not used: for some series they stop in 2023.
- SKIP_ARCHIVES are left out. Files above the series level describe archives and series, not papers.
- A record RePEc withdraws loses its file, which a window can't show (the OAI feed reported no deletions either).
"""
from contextlib import contextmanager
from datetime import date, datetime, timezone
from types import SimpleNamespace
from urllib.parse import quote
import logging
import os
import re
import subprocess
import tempfile
import xml.etree.ElementTree as ET

import defusedxml.ElementTree as DefusedET
from defusedxml.common import DefusedXmlException
from sickle.oaiexceptions import NoRecordsMatch

from nva import DC_NS, OAI_DC_NS, OAI_NS

LOGGER = logging.getLogger('openalex-ingest')  # common.py's logger, without importing common (it needs the database)

RSYNC_URL = "rsync://rsync.repec.org/RePEc-AMF/"
AMF = "{http://amf.openlib.org}"
# Archives whose works reach OpenAlex from their own source: HAL and arXiv, which it harvests, and publishers that
# register their works with Crossref (26 Dec 2026: 95% or more of the RePEc records matched to a work sat on one Crossref
# describes; Cambridge 91%). RePEc's copy adds next to nothing there, and makes duplicates: a Springer or Palgrave chapter
# comes with no DOI, the book's address and a title like "Introduction"; a Cambridge or Chicago book without its subtitle.
# And shz, the help pages and tutorials of the SHAZAM program: not papers (1,360 new works on 29 Dec 2026).
SKIP_ARCHIVES = ("hal", "arx", "aac", "ajn", "ajp", "bhx", "bla", "bpj", "caa", "cje", "cog", "cup", "dbk", "dem",
                 "eee", "ekm", "eme", "epw", "eur", "gam", "gvu", "hin", "hop", "ibn", "ier", "inm", "jda", "jfr",
                 "jns", "kap", "mcb", "mes", "mth", "nat", "now", "ntj", "oup", "pal", "plo", "rbs", "rfa", "rje",
                 "rnd", "sae", "shz", "spr", "src", "ssi", "taf", "tpr", "ucp", "uwp", "vrs", "wly", "wsi", "zib")
CHUNK = 10_000  # files fetched at a time
IO_TIMEOUT = 600  # seconds of silence before rsync gives up
MAX_SKIPPED = 0.01  # a chunk fails when more than this share of its files is missing or won't parse (min 10)
# "-rw-r--r--   1,040 2025/05/29 17:48:11 bis/biswps/793.amf.xml"
LISTED = re.compile(r"^-\S+\s+[\d,]+\s+(\d{4})/(\d\d)/(\d\d) \d\d:\d\d:\d\d (.+\.amf\.xml)$")
# RePEc's own page for a record (it redirects there by handle), for the one in five that give no link: Repo.py drops a
# record with none, and those hold 9 in 10 of the works OpenAlex has only from MAG (10,000 random records, Dec 2026).
RECORD_PAGE = "https://econpapers.repec.org/"
# RePEc's record type -> the dc:type Repo.py maps (repo_types.py). Paper, article and book keep the names RePEc's OAI
# server used; a chapter is the one kind of record with no type.
DC_TYPE = {None: "info:eu-repo/semantics/bookPart", "code": "software"}


@contextmanager
def _rsync(*args, ok=(0,), **kwargs):
    """A running rsync, file dates in UTC. Leaving the block waits for it and raises unless its exit code is in `ok`."""
    with tempfile.TemporaryFile("w+", errors="replace") as err:  # a pipe could fill up while its output is read
        proc = subprocess.Popen(["rsync", f"--timeout={IO_TIMEOUT}", *args], stderr=err, text=True, errors="replace",
                                env={**os.environ, "TZ": "UTC"}, **kwargs)
        try:
            yield proc
        except BaseException:
            proc.kill()
            raise
        finally:
            proc.wait()
        if proc.returncode not in ok:
            err.seek(0)
            raise ConnectionError(f"RePEc: rsync exited {proc.returncode}: {err.read().strip()[-300:]}")


def parse_listing(lines, first, last):
    """(date written, path) of each paper's file last written from `first` to `last`, days inclusive."""
    for line in lines:
        m = LISTED.match(line.rstrip("\n"))
        if m and m[4].count("/") >= 2 and first <= (day := date(int(m[1]), int(m[2]), int(m[3]))) <= last:
            yield day, m[4]


def list_files(first, last):
    """The papers' files written from `first` to `last`, oldest first. Lists the whole tree."""
    skip = [f"--exclude=/{a}/" for a in SKIP_ARCHIVES]
    with _rsync("-r", "--list-only", "--exclude=.oai/", *skip, RSYNC_URL, stdout=subprocess.PIPE) as proc:
        return sorted(parse_listing(proc.stdout, first, last))


def fetch(paths, folder):
    """Copy these files into `folder`. Exit 23 and 24: some are gone since the listing (read_files counts them)."""
    with tempfile.NamedTemporaryFile("w", suffix=".txt") as wanted:
        wanted.write("".join(f"{p}\n" for p in paths))
        wanted.flush()
        with _rsync("-r", f"--files-from={wanted.name}", RSYNC_URL, f"{folder}/", ok=(0, 23, 24)):
            pass


def _text(element, path):
    return (element.findtext(path) or "").strip()


def _date(text):
    """A working paper's own date (created before modified), else the date of the journal issue."""
    dates = {d.get("event"): d.text.strip() for d in text.iter(f"{AMF}date") if (d.text or "").strip()}
    return dates.get("created") or next(iter(dates.values()), "") or _text(text, f"{AMF}serial/{AMF}issuedate")


def _name(person):
    family, given = _text(person, f"{AMF}familyname"), _text(person, f"{AMF}givenname")
    return f"{family}, {given}" if family and given else _text(person, f"{AMF}name")


def to_oai_record(xml, stamp):
    """One AMF file -> what the harvester reads from a sickle Record: header.identifier, header.datestamp, raw."""
    text = DefusedET.fromstring(xml).find(f"{AMF}text")
    if text is None or not (text.get("id") or "").startswith("RePEc:"):
        raise ValueError("no paper in it")
    handle = text.get("id").strip()
    identifier = f"oai:{handle}"
    record = ET.Element(f"{{{OAI_NS}}}record")
    header = ET.SubElement(record, f"{{{OAI_NS}}}header")
    ET.SubElement(header, f"{{{OAI_NS}}}identifier").text = identifier
    ET.SubElement(header, f"{{{OAI_NS}}}datestamp").text = stamp
    ET.SubElement(header, f"{{{OAI_NS}}}setSpec").text = "RePEc"
    dc = ET.SubElement(ET.SubElement(record, f"{{{OAI_NS}}}metadata"), f"{{{OAI_DC_NS}}}dc")

    def add(tag, value):
        if value:
            ET.SubElement(dc, f"{{{DC_NS}}}{tag}").text = value

    add("identifier", handle)
    kind = _text(text, f"{AMF}type") or None  # the item's own: a chapter's book has one too, further down
    add("type", DC_TYPE.get(kind, kind))
    add("title", _text(text, f"{AMF}title"))
    add("description", _text(text, f"{AMF}abstract"))
    for keyword in re.split(r"[,;]", _text(text, f"{AMF}keywords")):
        add("subject", keyword.strip())
    add("date", _date(text))
    for person in text.findall(f"{AMF}hasauthor/{AMF}person"):
        add("creator", _name(person))
    links = [*text.findall(f"{AMF}displaypage"), *text.findall(f"{AMF}file/{AMF}url")]  # landing page first
    links = [link for link in dict.fromkeys((e.text or "").strip() for e in links) if link]
    for link in links or [RECORD_PAGE + quote(handle, safe=":/(),;")]:
        add("identifier", link)
    return SimpleNamespace(header=SimpleNamespace(identifier=identifier, datestamp=stamp),
                           raw=ET.tostring(record, encoding="unicode"))


def read_files(files):
    """The records of these (date written, path) files, in order, fetched CHUNK at a time."""
    for start in range(0, len(files), CHUNK):
        chunk, skipped = files[start:start + CHUNK], 0
        with tempfile.TemporaryDirectory(prefix="repec-") as folder:
            fetch([p for _, p in chunk], folder)
            for day, path in chunk:
                try:
                    with open(os.path.join(folder, path), "rb") as f:
                        record = to_oai_record(f.read(), day.isoformat())
                except (OSError, ET.ParseError, DefusedXmlException, ValueError) as e:
                    skipped += 1
                    LOGGER.warning(f"RePEc: skipped {path}: {e}")
                    if skipped > max(10, MAX_SKIPPED * len(chunk)):
                        raise ConnectionError(f"RePEc: {skipped} of {len(chunk)} files missing or unreadable") from e
                    continue
                yield record


class RepecRecords:
    """Iterator over the records written in a window, the stand-in for sickle's ListRecords result in
    EndpointHarvester.call_pmh_endpoint. `total` is known before the first record; an empty window raises
    NoRecordsMatch."""

    def __init__(self, first, last=None):
        if first is None:
            raise ValueError("RePEc: set most_recent_date_harvested first; its backlog is loaded in batches (#2571)")
        last = last or datetime.now(timezone.utc).date()
        files = list_files(first, last)
        if not files:
            raise NoRecordsMatch(f"RePEc: no files written in [{first}, {last}]")
        self.total = len(files)
        LOGGER.info(f"RePEc: {self.total} files written in [{first}, {last}]")
        self._records = read_files(files)

    def __iter__(self):
        return self

    def __next__(self):
        return next(self._records)
