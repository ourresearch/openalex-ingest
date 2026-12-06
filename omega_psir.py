"""Omega-PSIR's oai_dc rewritten into the Dublin Core that walden's Repo.py reads (oxjob #2942).

Omega-PSIR (the CRIS behind the Polish Platform of Medical Research, ppm.edu.pl, and other Polish universities) binds
the `dc` prefix of its oai_dc to the DCMI *terms* namespace (http://purl.org/dc/terms/) instead of the elements one.
The harvester re-serialises each record with ElementTree, which names that unregistered namespace ns3, so every field
reached S3 as <ns3:title>, <ns3:creator>, ... while Repo.py reads `dc:title`, `dc:creator`: the Platform's 5.3M
harvested rows (Apr-Dec 2026) all parsed with no title and none reached a work.

It also tells its fields apart by attributes that a Spark XML schema drops:
- the year is <dc:source prefix="date">, and the record has no dc:date;
- the journal is <dc:source format="journalissue name"> (a chapter's book: format="book name"), next to the ISSN;
- the first dc:description is the ministry's points score (prefix="score"), then pages, issue, ISBN; abstracts are
  format="abstract" and keyword lists format="keywords";
- the DOI is bare in <dc:identifier format="doi">, beside the internal id (format="id"), the record page (format="uri")
  and its files (format="file", which answer non-browsers with a robot check);
- dc:rights is the word "true"; dc:language comes three times (code, Polish name, English name).

normalise() rewrites such a record in place into plain Dublin Core elements: one title (the one in the record's own
language), creators, the year as dc:date, the journal or book as the only dc:source, abstracts only as dc:description,
the record page as the first identifier, the DOI as doi:<DOI>, the language code, and a dc:type the walden type
vocabulary knows (a PAPERS record of type "book" sits in a book: a chapter). Records in any other shape are left
untouched, and repositories.py calls this only for the endpoints it lists (OMEGA_PSIR_ENDPOINTS).
"""
import html
import re

OAI = "{http://www.openarchives.org/OAI/2.0/}"
OAI_DC = "{http://www.openarchives.org/OAI/2.0/oai_dc/}"
DCTERMS = "{http://purl.org/dc/terms/}"
DC = "{http://purl.org/dc/elements/1.1/}"
XML_LANG = "{http://www.w3.org/XML/1998/namespace}lang"

# Part of each S3 file's content hash when a record in it was rewritten, so a batch saved before this rewrite existed
# (same records, same datestamps) is written again instead of skipped as already there. Bump it when the rewrite changes.
VERSION = "omega-psir-dc-1"

BOOK_PARTS = {"journalissue name", "book name"}
# PPM's dc:type and set -> a value walden's RAW_TYPE_RANKING_MAP knows (repo_types.py)
TYPE_BY_SET = {
    "BOOKS": "book",
    "PHD_THESES": "doctoral thesis",
    "MASTERS_THESES": "master thesis",
    "BACHELORS_THESES": "bachelor thesis",
    "REPORTS": "report",
    "RESEARCH_DATA": "dataset",
}
DOI_JUNK = re.compile(r"(?i)digital\s+object\s+identifier\s*(\(doi\))?")
DOI_PREFIX = re.compile(r"(?i)^(https?://(dx\.)?doi\.org/|doi\s*:\s*)")
DOI_SHAPE = re.compile(r"10\.\d{4,9}/[^\s]*[0-9A-Za-z][^\s]*")


def clean_doi(text):
    """The DOI in an Omega-PSIR doi field, else None. Seen: '10.1002/mds.26298Digital Object Identifier (DOI)',
    'Doi:10.18150/6QXRPF', 'http://dx.doi.org/10.26106/bwv5-gb97'. Never guessed: a value with whitespace left inside
    ('10.7150/ ijms .14110', 2 of 1,020 sampled) or two DOIs gives None, and the record keys on its title instead."""
    s = DOI_PREFIX.sub("", DOI_JUNK.sub("", text or "").strip()).strip().rstrip(".,;")
    return s if DOI_SHAPE.fullmatch(s) and len(re.findall(r"10\.\d{4,9}/", s)) == 1 else None


def _text(el):
    return html.unescape(el.text or "").strip()


def is_omega_psir_dc(wrapper):
    """An oai_dc wrapper whose fields are in the DCMI terms namespace and none in the elements one."""
    if wrapper is None or wrapper.tag != f"{OAI_DC}dc":
        return False
    children = list(wrapper)
    return any(c.tag.startswith(DCTERMS) for c in children) and not any(c.tag.startswith(DC) for c in children)


def normalise(record):
    """Rewrite an Omega-PSIR oai_dc record (an <oai:record> Element) in place; True when it was rewritten."""
    metadata = record.find(f"{OAI}metadata")
    wrapper = metadata[0] if metadata is not None and len(metadata) else None
    if not is_omega_psir_dc(wrapper):
        return False
    sets = [_text(s) for s in record.findall(f"{OAI}header/{OAI}setSpec")]

    titles, creators, contributors, subjects, abstracts = [], [], [], [], []
    dates, types, landing, dois, other_ids, sources, languages = [], [], [], [], [], [], []
    publishers, relations, rights, formats, in_book = [], [], [], [], False
    for c in wrapper:
        if not c.tag.startswith(DCTERMS):
            continue
        name, fmt, prefix, text = c.tag[len(DCTERMS):], c.get("format"), c.get("prefix"), _text(c)
        plain = fmt is None and prefix is None
        if prefix and (fmt is None or "/" in fmt):
            # Newer Omega-PSIR releases (Opole, SGH, SGGW: oxjob #2939) name the field's kind in prefix ("doi", "uri",
            # "abstract", "book name") and put a file's MIME type in format; PPM names it in format, keeps prefix for
            # "date" and "score" and puts the MIME type there.
            fmt = prefix
        if not text:
            continue
        if name == "title":
            titles.append(((c.get(XML_LANG) or "").lower() or None, text))
        elif name == "creator":
            creators.append(text)
        elif name == "contributor":
            contributors.append(text)
        elif name == "subject":
            subjects.append(text)
        elif name == "description":
            if fmt == "abstract" or plain:
                abstracts.append(((c.get(XML_LANG) or "").lower() or None, text))
            elif fmt == "keywords":
                subjects.append(text)
            # else: points score, pages, issue, volume, ISBN, status, version: not abstracts
        elif name == "date":
            dates.append(text)
        elif name == "source":
            if prefix == "date":
                dates.append(text)
            elif fmt in BOOK_PARTS or plain:
                sources.append(text)
                in_book = in_book or fmt == "book name"
            # else: ISSN
        elif name == "identifier":
            if fmt == "doi":
                doi = clean_doi(text)
                if doi:
                    dois.append(f"doi:{doi}")
            elif fmt == "uri":
                landing.append(text)
            elif plain:
                other_ids.append(text)
            # else: the internal id (it is the OAI identifier) and the file links (behind a robot check)
        elif name == "language":
            if fmt == "code" or plain:
                languages.append(text.lower())
        elif name == "publisher":
            if plain:
                publishers.append(text)
        elif name == "relation":
            relations.append(text)
        elif name == "rights":
            if text.lower() not in ("true", "false"):
                rights.append(text)
        elif name == "type":
            types.append(text)
        elif name == "format":
            formats.append(text)
        # else: isVersionOf (a dataset's versions)

    language = languages[0] if languages else None
    title = _pick(titles, language)
    abstracts = [t for lang, t in abstracts if lang == language] + [t for lang, t in abstracts if lang != language]
    dc_type = _type(types, sets, in_book)

    for c in list(wrapper):
        wrapper.remove(c)
    fields = [("title", [title] if title else []), ("creator", creators), ("contributor", contributors),
              ("subject", subjects), ("description", abstracts), ("date", dates), ("type", [dc_type] if dc_type else []),
              ("identifier", landing + dois + other_ids), ("source", sources[:1]), ("language", languages[:1]),
              ("publisher", publishers[:1]), ("relation", relations), ("rights", rights), ("format", formats)]
    for name, values in fields:
        for v in _unique(values):
            el = wrapper.makeelement(f"{DC}{name}", {})
            el.text = v
            wrapper.append(el)
    return True


def _unique(values):
    seen = set()
    return [v for v in values if not (v in seen or seen.add(v))]


def _pick(titles, language):
    """The title in the record's own language, else the first without a language, else the first."""
    for want in (lambda lang: language and lang == language, lambda lang: lang is None, lambda lang: True):
        for lang, text in titles:
            if want(lang):
                return text
    return None


def _type(types, sets, in_book):
    raw = types[0].strip().lower() if types else None
    if raw == "book" and in_book and "PAPERS" in sets:
        return "book chapter"  # PPM's own CERIF rendering types these c_3248, book part (conference abstracts too)
    if raw == "phd":
        return "doctoral thesis"
    if raw in (None, "other"):
        for s in sets:
            if s in TYPE_BY_SET:
                return TYPE_BY_SET[s]
    return types[0] if types else None
