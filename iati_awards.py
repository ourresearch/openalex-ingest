"""IATI awards (FCDO, Sida, Norad), weekly, for walden's three rows iati_fcdo, iati_sida and iati_norad. No key needed.

Ports walden's laptop script scripts/local/iati_to_s3.py (origin 9f32232; its last run wrote the 2026-10-02 objects) with
its two data files (iati_publishers.csv, the enabled rows, and iati_research_rules.csv). The parser, the
activity-or-transaction classification, the research filter and derive_awards() are copied unchanged, so every object
has the 2 Oct objects' 106 string columns (IATI_SCHEMA) and the same rows for the same input files.
One module, one object per walden row, each under its own prefix s3://openalex-ingest/awards/iati_<publisher>/
(award_fetch.run once per row). The 2 Oct laptop objects (iati_<publisher>/iati_<publisher>_projects.parquet) stay where
they are; the Awards job reads each folder's newest object, so the first run's objects take their place.
Source: IATI's Bulk Data Service (https://bulk-data.iatistandard.org), a daily cached copy of every registered file.
  reporting-orgs gives the publisher's IATI organisation id; datasets-full lists its files (the last known good copies).
  Each file is downloaded once, 1 s apart, stream-parsed with defusedxml (no entity declarations, no external
  references) and deleted. A failed file fails its row: a partial corpus is never written. A file the service holds no
  copy of is skipped and named in the footer, as the laptop skipped it. Activities listed in two files keep the most
  recently updated copy.
Rows: the activities derive_awards() ships (ship = 'true': an award, admitted by a research rule, routed to an OpenAlex
  funder), in file order. The footer (openalex.funder_total) records the publisher's activity count, the files read, and
  how many activities became awards, research awards and rows.
Dropped laptop parts: the registry fallback (--source registry), the local XML cache, the smoke-test limits, the
  --allow-shrink and --allow-partial overrides, the local all-activities and summary files, and the Windows shim.
Run all three: python -m iati_awards. Weekly: the Scheduler entry is a cron with no --scheduled flag (award_fetch.is_due
is day 1 for every source but NSF). A failed row does not stop the others; the process exits nonzero naming each one.
"""
import csv
from collections import Counter
from datetime import datetime, timezone
import io
import json
import re
import sys
import time

from defusedxml.ElementTree import iterparse
import pyarrow as pa
import pyarrow.parquet as pq

from award_fetch import download, http_session, run
from award_schemas import IATI_SCHEMA

BULK_BASE = "https://bulk-data.iatistandard.org"
BULK_REPORTING_ORGS = f"{BULK_BASE}/reporting-orgs"
BULK_DATASETS_INDEX = f"{BULK_BASE}/datasets-full"
USER_AGENT = "OpenAlex-IATI-Ingest/1.0 (+https://openalex.org)"
FILE_DELAY = 1.0          # seconds before each request to the Bulk Data Service

# walden scripts/local/iati_publishers.csv (origin 9f32232): its enabled rows, unchanged. One row per (publisher, OpenAlex
# funder); derive_awards() says how each column is used.
PUBLISHERS_CSV = r'''publisher_ref,openalex_funder_id,funder_name,research_filter,funder_org_refs,award_level,award_id_regex,landing_page_template,min_research_share,amount_basis
sida,4320307875,Styrelsen för Internationellt Utvecklingssamarbete,dac_research;sida_programme,SE-6,top,^(?:SE-0-SE-6-)+(.+)$,https://openaid.se/en/contributions/{iati_identifier},50,commitment|disbursement|budget
norad,4320332589,Direktoratet for Utviklingssamarbeid,dac_research;norad_programme,NO-BRC-971277882,leaf,^NO-BRC-971277882-(.+)$,document_link,50,commitment|budget|disbursement
norad,4320310117,Utenriksdepartementet,dac_research;norad_programme,NO-BRC-972417920|NO-BRC-972417920-1,leaf,^NO-BRC-971277882-(.+)$,document_link,50,commitment|budget|disbursement
fcdo,4320330760,"Foreign, Commonwealth and Development Office",dac_research,GB-GOV-1|GB-1|GB-GOV-3,leaf,^GB-(?:GOV-)?1-(.+)$,https://devtracker.fcdo.gov.uk/programme/{parent_or_self}/summary,50,budget|commitment|disbursement
'''

# walden scripts/local/iati_research_rules.csv (origin 9f32232), unchanged: the research filter is data, not code.
RULES_CSV = r'''rule_set,rule_id,field,qualifier,match,value,note
dac_research,dac_11182,sector,1,exact,11182,Educational research
dac_research,dac_12182,sector,1,exact,12182,Medical research
dac_research,dac_12382,sector,1,exact,12382,Research for prevention and control of NCDs
dac_research,dac_23182,sector,1,exact,23182,Energy research
dac_research,dac_23082,sector,1,exact,23082,Energy research (withdrawn code; still present on older activities)
dac_research,dac_31182,sector,1,exact,31182,Agricultural research
dac_research,dac_31282,sector,1,exact,31282,Forestry research
dac_research,dac_31382,sector,1,exact,31382,Fishery research
dac_research,dac_32182,sector,1,exact,32182,Technological research and development
dac_research,dac_41082,sector,1,exact,41082,Environmental research
dac_research,dac_43082,sector,1,exact,43082,Research/scientific institutions
sida_programme,sida_research_cooperation,extension,,regex,"""text"": ""Research cooperation [0-9]{4}",Sida strategy 'Research cooperation 2015-2022' / '2022-2028' (strategy codes 1140102 and 1140103)
norad_programme,norad_norhed,title,,regex,(?i)\bNORHED\b,Norwegian Programme for Capacity Development in Higher Education and Research for Development (coded 11420 higher education)
'''

XML_LANG = "{http://www.w3.org/XML/1998/namespace}lang"

# IATI 1.x used words where 2.x uses numeric codes. Map them so one notebook
# can read both.
V1_DATE_TYPES = {"start-planned": "1", "start-actual": "2", "end-planned": "3", "end-actual": "4"}
V1_ORG_ROLES = {"funding": "1", "accountable": "2", "extending": "3", "implementing": "4"}
V1_TRANSACTION_TYPES = {
    "IF": "1", "C": "2", "D": "3", "E": "4", "IR": "5", "LR": "6", "R": "7",
    "QP": "8", "QS": "9", "CG": "10",
}

# Child elements of <iati-activity> that this parser reads.
CAPTURED_TAGS = {
    "iati-identifier", "reporting-org", "title", "description", "participating-org",
    "other-identifier", "activity-status", "activity-date", "activity-scope",
    "recipient-country", "recipient-region", "location", "sector", "tag",
    "policy-marker", "collaboration-type", "default-flow-type", "default-finance-type",
    "default-aid-type", "default-tied-status", "budget", "planned-disbursement",
    "transaction", "related-activity", "document-link", "humanitarian-scope",
    "capital-spend",
}


def slugify(short_name: str) -> str:
    """`gac-amc` -> `gac_amc`; used in file names, S3 keys and provenance."""
    return re.sub(r"[^a-z0-9]+", "_", short_name.lower()).strip("_")


# ---------------------------------------------------------------------------
# Parsing (publisher-agnostic; stdlib only)
# ---------------------------------------------------------------------------

def get_narratives(elem, default_lang: str = "und") -> dict:
    """Collect language -> narrative text for an element with `narrative` children.

    A narrative with no xml:lang inherits `default_lang` (the activity's
    xml:lang). IATI 1.x has no `narrative` children: the text sits directly on
    the element, so fall back to that.
    """
    out: dict = {}
    if elem is None:
        return out
    for n in elem.findall("narrative"):
        lang = (n.attrib.get(XML_LANG) or default_lang or "und").lower()
        if n.text and n.text.strip() and lang not in out:
            out[lang] = n.text.strip()
    if not out and elem.text and elem.text.strip():
        lang = (elem.attrib.get(XML_LANG) or default_lang or "und").lower()
        out[lang] = elem.text.strip()
    return out


def en_or_first(narratives: dict):
    if not narratives:
        return None
    return narratives.get("en") or next(iter(narratives.values()))


def _attr(elem, name):
    if elem is None:
        return None
    v = elem.attrib.get(name)
    return v.strip() if isinstance(v, str) and v.strip() else None


def _code(parent, tag):
    return _attr(parent.find(tag), "code")


def _text(elem):
    return elem.text.strip() if elem is not None and elem.text and elem.text.strip() else None


def _to_float(s):
    try:
        return float(str(s).replace(",", ""))
    except (TypeError, ValueError):
        return None


def _org(elem, default_lang, activity_id_attr=None):
    """Serialise a provider-org / receiver-org / participating-org element."""
    if elem is None:
        return None
    names = get_narratives(elem, default_lang)
    out = {
        "ref": _attr(elem, "ref"),
        "type": _attr(elem, "type"),
        "name": en_or_first(names),
    }
    if activity_id_attr:
        out["activity_id"] = _attr(elem, activity_id_attr)
    return out


def _extension_to_obj(elem):
    """Generic JSON for an element in a non-IATI namespace (publisher extension)."""
    obj = {"tag": elem.tag}
    if elem.attrib:
        obj["attrs"] = dict(elem.attrib)
    if elem.text and elem.text.strip():
        obj["text"] = elem.text.strip()
    kids = [_extension_to_obj(c) for c in list(elem)]
    if kids:
        obj["children"] = kids
    return obj


def _sum_by_currency(pairs):
    """[(value, currency)] -> (total_in_dominant_currency, dominant_currency, {cur: total})."""
    by = {}
    n = Counter()
    for value, cur in pairs:
        v = _to_float(value)
        if v is None:
            continue
        cur = cur or "UNKNOWN"
        by[cur] = by.get(cur, 0.0) + v
        n[cur] += 1
    if not by:
        return None, None, {}
    dominant = n.most_common(1)[0][0]
    return by[dominant], (None if dominant == "UNKNOWN" else dominant), by


def parse_activity(act, source_url: str, iati_version: str = None,
                   max_related_siblings: int = 0) -> dict:
    """Map one iati-activity element to a flat dict of strings.

    Superset of `idrc_to_s3.parse_activity`: the IDRC columns keep their names
    and meaning. Multi-row sub-elements are JSON strings so the notebook (or
    workstream E) decides how to flatten them.

    `max_related_siblings`: related-activity type 3 (sibling) refs kept per
    activity. Parent/child/co-funded/third-party refs are always kept in full.
    Sida lists every sibling on every component (~227 refs per activity), which
    is derivable from the shared parent, so the default keeps none and records
    the count.
    """
    default_lang = (act.attrib.get(XML_LANG) or "und").lower()
    default_currency = _attr(act, "default-currency")

    iati_id = _text(act.find("iati-identifier"))

    rep = act.find("reporting-org")
    rep_names = get_narratives(rep, default_lang)

    title_n = get_narratives(act.find("title"), default_lang)

    # Description type 1 = general, 2 = objectives, 3 = target groups, 4 = other
    descs: dict = {}
    for d in act.findall("description"):
        t = d.attrib.get("type", "1")
        narr = get_narratives(d, default_lang)
        if t in descs:
            for k, v in narr.items():
                descs[t].setdefault(k, v)
        else:
            descs[t] = narr
    desc_general = descs.get("1", {})

    # Activity dates: 1 planned-start, 2 actual-start, 3 planned-end, 4 actual-end
    dates = {"1": None, "2": None, "3": None, "4": None}
    for d in act.findall("activity-date"):
        t = d.attrib.get("type")
        t = V1_DATE_TYPES.get(t, t)
        iso = d.attrib.get("iso-date") or (_text(d) if iati_version and iati_version.startswith("1") else None)
        if t in dates and iso and dates[t] is None:
            dates[t] = iso[:10]

    def value_parts(v):
        if v is None:
            return None, None, None
        return _text(v), (_attr(v, "currency") or default_currency), _attr(v, "value-date")

    # Budgets (type 1 = original, 2 = revised; status 1 = indicative, 2 = committed)
    budgets = []
    for b in act.findall("budget"):
        val, cur, vdate = value_parts(b.find("value"))
        budgets.append({
            "status": b.attrib.get("status"),
            "type": b.attrib.get("type"),
            "period_start": _attr(b.find("period-start"), "iso-date"),
            "period_end": _attr(b.find("period-end"), "iso-date"),
            "value": val,
            "currency": cur,
            "value_date": vdate,
        })

    planned_disbursements = []
    for pd_ in act.findall("planned-disbursement"):
        val, cur, vdate = value_parts(pd_.find("value"))
        planned_disbursements.append({
            "type": pd_.attrib.get("type"),
            "period_start": _attr(pd_.find("period-start"), "iso-date"),
            "period_end": _attr(pd_.find("period-end"), "iso-date"),
            "value": val,
            "currency": cur,
            "value_date": vdate,
            "provider_org": _org(pd_.find("provider-org"), default_lang, "provider-activity-id"),
            "receiver_org": _org(pd_.find("receiver-org"), default_lang, "receiver-activity-id"),
        })

    # Transactions, with provider/receiver orgs (the sub-award signal)
    transactions = []
    for t in act.findall("transaction"):
        val, cur, vdate = value_parts(t.find("value"))
        ttype = _code(t, "transaction-type")
        ttype = V1_TRANSACTION_TYPES.get(ttype, ttype)
        aid_types = [
            {"code": a.attrib.get("code"), "vocabulary": a.attrib.get("vocabulary")}
            for a in t.findall("aid-type")
        ]
        transactions.append({
            "ref": _attr(t, "ref"),
            "type": ttype,
            "date": _attr(t.find("transaction-date"), "iso-date"),
            "value": val,
            "currency": cur,
            "value_date": vdate,
            "description": en_or_first(get_narratives(t.find("description"), default_lang)),
            "provider_org": _org(t.find("provider-org"), default_lang, "provider-activity-id"),
            "receiver_org": _org(t.find("receiver-org"), default_lang, "receiver-activity-id"),
            "sectors": [
                {"code": s.attrib.get("code"), "vocabulary": s.attrib.get("vocabulary")}
                for s in t.findall("sector")
            ] or None,
            "recipient_country": _code(t, "recipient-country"),
            "recipient_region": _code(t, "recipient-region"),
            "flow_type": _code(t, "flow-type"),
            "finance_type": _code(t, "finance-type"),
            "aid_types": aid_types or None,
            "tied_status": _code(t, "tied-status"),
            "disbursement_channel": _code(t, "disbursement-channel"),
            "humanitarian": _attr(t, "humanitarian"),
        })

    # Participating organisations (role 1=funding, 2=accountable, 3=extending, 4=implementing)
    participating = []
    for po in act.findall("participating-org"):
        narr = get_narratives(po, default_lang)
        role = po.attrib.get("role")
        role = V1_ORG_ROLES.get((role or "").lower(), role)
        participating.append({
            "role": role,
            "type": po.attrib.get("type"),
            "ref": po.attrib.get("ref"),
            "name": en_or_first(narr),
            "name_en": narr.get("en"),
            "name_fr": narr.get("fr"),
            "name_es": narr.get("es"),
            "names": narr or None,
            "activity_id": po.attrib.get("activity-id"),
            "crs_channel_code": po.attrib.get("crs-channel-code"),
        })

    # Recipient countries / regions — ALL of them, with percentages
    recipient_countries = [
        {"code": (rc.attrib.get("code") or "").upper() or None,
         "percentage": rc.attrib.get("percentage"),
         "name": en_or_first(get_narratives(rc, default_lang))}
        for rc in act.findall("recipient-country")
    ]
    recipient_regions = [
        {"code": rr.attrib.get("code"), "percentage": rr.attrib.get("percentage"),
         "vocabulary": rr.attrib.get("vocabulary"),
         "vocabulary_uri": rr.attrib.get("vocabulary-uri"),
         "name": en_or_first(get_narratives(rr, default_lang))}
        for rr in act.findall("recipient-region")
    ]

    # Sectors. vocabulary absent = "1" (OECD DAC 5-digit purpose code).
    sectors = [
        {"code": s.attrib.get("code"), "vocabulary": s.attrib.get("vocabulary"),
         "percentage": s.attrib.get("percentage"),
         "vocabulary_uri": s.attrib.get("vocabulary-uri"),
         "name": en_or_first(get_narratives(s, default_lang))}
        for s in act.findall("sector")
    ]

    tags = [
        {"code": t.attrib.get("code"), "vocabulary": t.attrib.get("vocabulary"),
         "vocabulary_uri": t.attrib.get("vocabulary-uri"),
         "name": en_or_first(get_narratives(t, default_lang))}
        for t in act.findall("tag")
    ]

    policy_markers = [
        {"code": p.attrib.get("code"), "vocabulary": p.attrib.get("vocabulary"),
         "significance": p.attrib.get("significance")}
        for p in act.findall("policy-marker")
    ]

    # Related activities: 1 parent, 2 child, 3 sibling, 4 co-funded, 5 third party
    related = []
    sibling_count = 0
    for ra in act.findall("related-activity"):
        rtype = ra.attrib.get("type")
        if rtype == "3":
            sibling_count += 1
            if sibling_count > max_related_siblings:
                continue
        related.append({"ref": ra.attrib.get("ref"), "type": rtype})

    other_identifiers = []
    for oi in act.findall("other-identifier"):
        owner = oi.find("owner-org")
        other_identifiers.append({
            "ref": oi.attrib.get("ref") or _text(oi),
            "type": oi.attrib.get("type"),
            "owner_ref": _attr(owner, "ref"),
            "owner_name": en_or_first(get_narratives(owner, default_lang)),
        })

    locations = []
    for loc in act.findall("location"):
        locations.append({
            "ref": loc.attrib.get("ref"),
            "name": en_or_first(get_narratives(loc.find("name"), default_lang)),
            "reach": _code(loc, "location-reach"),
            "pos": _text(loc.find("point/pos")),
            "location_ids": [
                {"code": li.attrib.get("code"), "vocabulary": li.attrib.get("vocabulary")}
                for li in loc.findall("location-id")
            ] or None,
        })

    document_links = [
        {"url": dl.attrib.get("url"), "format": dl.attrib.get("format"),
         "title": en_or_first(get_narratives(dl.find("title"), default_lang)),
         "categories": [c.attrib.get("code") for c in dl.findall("category")] or None}
        for dl in act.findall("document-link")
    ]

    default_aid_types = [
        {"code": a.attrib.get("code"), "vocabulary": a.attrib.get("vocabulary")}
        for a in act.findall("default-aid-type")
    ]

    humanitarian_scopes = [
        {"code": h.attrib.get("code"), "type": h.attrib.get("type"),
         "vocabulary": h.attrib.get("vocabulary")}
        for h in act.findall("humanitarian-scope")
    ]

    # Publisher extensions (foreign namespace) and anything not captured
    extensions = []
    uncaptured = Counter()
    for child in list(act):
        tag = child.tag
        if isinstance(tag, str) and tag.startswith("{"):
            extensions.append(_extension_to_obj(child))
        elif tag not in CAPTURED_TAGS:
            uncaptured[tag] += 1

    # Convenience totals (strings). Budgets: a revised budget (type 2) replaces
    # the original (type 1) for the same period, so they are not double counted.
    periods = {}
    for b in budgets:
        key = (b["period_start"], b["period_end"])
        cur = periods.get(key)
        if cur is None or (b.get("type") == "2" and cur.get("type") != "2"):
            periods[key] = b
        elif b.get("type") == cur.get("type"):
            # same period, same type listed twice: keep both by widening the key
            periods[(key, len(periods))] = b
    budget_total, budget_currency, _ = _sum_by_currency(
        [(b["value"], b["currency"]) for b in periods.values()])

    def tx_total(types):
        return _sum_by_currency([(t["value"], t["currency"]) for t in transactions if t["type"] in types])

    commit_total, commit_cur, _ = tx_total({"2"})
    disb_total, disb_cur, _ = tx_total({"3"})
    exp_total, exp_cur, _ = tx_total({"4"})
    incoming_total, incoming_cur, _ = tx_total({"1", "11"})

    def num(x):
        return None if x is None else repr(round(x, 2))

    def dumps(x):
        return json.dumps(x, ensure_ascii=False)

    return {
        # Identifiers
        "iati_identifier": iati_id,
        "reporting_org_ref": _attr(rep, "ref"),
        "reporting_org_type": _attr(rep, "type"),
        "reporting_org_name": en_or_first(rep_names),
        "reporting_org_secondary_reporter": _attr(rep, "secondary-reporter"),
        "hierarchy": _attr(act, "hierarchy"),
        "other_identifiers_json": dumps(other_identifiers),
        # Titles / descriptions: best single value, IDRC-compatible per-language
        # columns, and every language as JSON
        "title": en_or_first(title_n),
        "title_en": title_n.get("en"),
        "title_fr": title_n.get("fr"),
        "title_es": title_n.get("es"),
        "titles_json": dumps(title_n),
        "description": en_or_first(desc_general),
        "description_en": desc_general.get("en"),
        "description_fr": desc_general.get("fr"),
        "description_es": desc_general.get("es"),
        "descriptions_json": dumps(descs),
        # Dates kept as ISO strings so Spark parses them with TRY_TO_DATE
        "planned_start": dates["1"],
        "actual_start": dates["2"],
        "planned_end": dates["3"],
        "actual_end": dates["4"],
        # Status / scope / classifications
        "activity_status_code": _code(act, "activity-status"),
        "activity_scope_code": _code(act, "activity-scope"),
        "collaboration_type_code": _code(act, "collaboration-type"),
        "default_flow_type_code": _code(act, "default-flow-type"),
        "default_finance_type_code": _code(act, "default-finance-type"),
        "default_aid_types_json": dumps(default_aid_types),
        "default_tied_status_code": _code(act, "default-tied-status"),
        "humanitarian": _attr(act, "humanitarian"),
        "default_currency": default_currency,
        "default_lang": default_lang,
        # Money (JSON arrays keep every row; totals are a convenience)
        "budgets_json": dumps(budgets),
        "planned_disbursements_json": dumps(planned_disbursements),
        "transactions_json": dumps(transactions),
        "total_budget": num(budget_total),
        "total_budget_currency": budget_currency,
        "total_commitment": num(commit_total),
        "total_commitment_currency": commit_cur,
        "total_disbursement": num(disb_total),
        "total_disbursement_currency": disb_cur,
        "total_expenditure": num(exp_total),
        "total_expenditure_currency": exp_cur,
        "total_incoming": num(incoming_total),
        "total_incoming_currency": incoming_cur,
        "n_transactions": str(len(transactions)),
        # Orgs / geography / sectors
        "participating_orgs_json": dumps(participating),
        "recipient_countries_json": dumps(recipient_countries),
        "recipient_regions_json": dumps(recipient_regions),
        "sectors_json": dumps(sectors),
        "tags_json": dumps(tags),
        "policy_markers_json": dumps(policy_markers),
        "locations_json": dumps(locations),
        "humanitarian_scopes_json": dumps(humanitarian_scopes),
        # Hierarchy / links
        "related_activities_json": dumps(related),
        "n_related_siblings": str(sibling_count),
        "document_links_json": dumps(document_links),
        # Publisher extensions and what was not read
        "extensions_json": dumps(extensions),
        "uncaptured_elements_json": dumps(dict(uncaptured)),
        # Provenance
        "iati_version": iati_version,
        "last_updated_datetime": _attr(act, "last-updated-datetime"),
        "source_xml_url": source_url,
        "downloaded_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
    }


def iter_activities(xml_path, source_url: str, max_related_siblings: int = 0):
    """Stream-parse one IATI file, yielding a `parse_activity` dict per activity.

    Organisation files (`<iati-organisations>`) yield nothing. Streaming keeps
    memory flat on Sida's 1.3 GB of XML.
    """
    version = None
    root = None
    depth = 0
    for event, el in iterparse(str(xml_path), events=("start", "end")):   # defusedxml
        if event == "start":
            if root is None:
                root = el
                if root.tag != "iati-activities":
                    return
                version = root.attrib.get("version")
            depth += 1
            continue
        depth -= 1
        if depth == 1 and el.tag == "iati-activity":
            yield parse_activity(el, source_url, iati_version=version,
                                 max_related_siblings=max_related_siblings)
            root.clear()



# ---------------------------------------------------------------------------
# Classification level: activity or transaction
# ---------------------------------------------------------------------------
# IATI lets a publisher state recipient countries/regions and sectors EITHER on
# the activity OR on its transactions, not both. US agencies, Elrha, GARDP,
# Grand Challenges Canada, LSE and Sida's level-2 slices use transactions only.
# The functions below read whichever level the publisher used, turn it into
# percentage shares, and say where the shares came from.

def _reported_shares(items) -> tuple:
    """Activity-level shares from [(key, percentage-or-None)].

    Percentages are used as published. Entries without one share what is left
    of 100 equally; if none has a percentage the split is equal.
    Returns ({key: pct}, basis) with basis `reported` or `equal_split`.
    """
    out: dict = {}
    missing = []
    any_pct = False
    for key, pct in items:
        p = _to_float(pct)
        if p is None:
            if key not in out:
                missing.append(key)
                out[key] = 0.0
        else:
            any_pct = True
            out[key] = out.get(key, 0.0) + p
    if not out:
        return {}, None
    if missing:
        left = max(0.0, 100.0 - sum(out.values())) if any_pct else 100.0
        each = left / len(missing)
        for key in missing:
            out[key] += each
    basis = "reported" if (any_pct or len(out) == 1) else "equal_split"
    return {k: round(v, 4) for k, v in out.items()}, basis


def _tx_shares(txs, keys_of) -> tuple:
    """Value-weighted shares of a transaction-level classification.

    `keys_of(t)` gives the classification key(s) one transaction carries. The
    weight is the net value of outgoing commitments; if those carry no positive
    value, disbursements + expenditure; then incoming funds/commitments; and if
    no transaction has a usable value, an equal split over the keys seen.
    Returns ({key: pct}, basis).
    """
    for label, types in (("commitment", ("2",)), ("disbursement", ("3", "4")), ("incoming", ("1", "11"))):
        sums: dict = {}
        for t in txs:
            if t.get("type") not in types:
                continue
            v = _to_float(t.get("value"))
            if v is None:
                continue
            for k in keys_of(t):
                sums[k] = sums.get(k, 0.0) + v
        positive = {k: v for k, v in sums.items() if v > 0}
        total = sum(positive.values())
        if total > 0:
            return {k: round(100.0 * v / total, 4) for k, v in positive.items()}, f"transaction_{label}"
    keys = []
    for t in txs:
        for k in keys_of(t):
            if k not in keys:
                keys.append(k)
    if keys:
        return {k: round(100.0 / len(keys), 4) for k in keys}, "transaction_equal_split"
    return {}, None


def classify_own(row: dict) -> dict:
    """One activity's own recipient geography and sectors, from whichever level it used.

    Returns
      geo            {("country"|"region", code): pct}   countries and regions share one 100
      geo_level      "activity" | "transaction" | None
      geo_basis      reported | equal_split | transaction_commitment | transaction_disbursement |
                     transaction_incoming | transaction_equal_split | None
      sectors        {vocabulary: {code: pct}}            each vocabulary sums to 100
      sector_level, sector_basis                          same vocabulary of values
    An absent sector vocabulary is "1" (OECD DAC 5-digit), as the standard says.
    """
    txs = None

    items = [(("country", c["code"]), c.get("percentage"))
             for c in json.loads(row["recipient_countries_json"]) if c.get("code")]
    items += [(("region", g["code"]), g.get("percentage"))
              for g in json.loads(row["recipient_regions_json"]) if g.get("code")]
    geo, geo_basis = _reported_shares(items)
    geo_level = "activity" if geo else None
    if not geo:
        txs = json.loads(row["transactions_json"])

        def geo_keys(t):
            c = (t.get("recipient_country") or "").upper()
            if c:
                return [("country", c)]
            g = t.get("recipient_region")
            return [("region", g)] if g else []
        geo, geo_basis = _tx_shares(txs, geo_keys)
        geo_level = "transaction" if geo else None

    by_vocab: dict = {}
    for s in json.loads(row["sectors_json"]):
        if s.get("code"):
            by_vocab.setdefault(s.get("vocabulary") or "1", []).append((s["code"], s.get("percentage")))
    sectors = {v: _reported_shares(items_)[0] for v, items_ in by_vocab.items()}
    sector_basis = None
    if sectors:
        bases = {_reported_shares(items_)[1] for items_ in by_vocab.values()}
        sector_basis = "reported" if "reported" in bases else "equal_split"
    sector_level = "activity" if sectors else None
    if not sectors:
        if txs is None:
            txs = json.loads(row["transactions_json"])
        vocabs = []
        for t in txs:
            for s in t.get("sectors") or []:
                v = s.get("vocabulary") or "1"
                if s.get("code") and v not in vocabs:
                    vocabs.append(v)
        for v in vocabs:
            shares, basis = _tx_shares(
                txs, lambda t, v=v: [s["code"] for s in (t.get("sectors") or [])
                                     if s.get("code") and (s.get("vocabulary") or "1") == v])
            if shares:
                sectors[v] = shares
                sector_basis = sector_basis or basis
        sector_level = "transaction" if sectors else None

    return {"geo": geo, "geo_level": geo_level, "geo_basis": geo_basis,
            "sectors": sectors, "sector_level": sector_level, "sector_basis": sector_basis}


def _weighted_merge(parts) -> dict:
    """[(weight, {key: pct})] -> {key: pct} summing to 100. Zero weights fall back to equal weights."""
    parts = [(w, shares) for w, shares in parts if shares]
    if not parts:
        return {}
    if sum(w for w, _ in parts) <= 0:
        parts = [(1.0, shares) for _, shares in parts]
    total = sum(w for w, _ in parts)
    out: dict = {}
    for w, shares in parts:
        for k, p in shares.items():
            out[k] = out.get(k, 0.0) + (w / total) * p
    return {k: round(v, 4) for k, v in out.items()}


# ---------------------------------------------------------------------------
# Research filter (rules are data: iati_research_rules.csv)
# ---------------------------------------------------------------------------

def load_rules(text=RULES_CSV) -> list:
    """Read the rules CSV. Columns: rule_set, rule_id, field, qualifier, match, value, note."""
    rules = []
    for row in csv.DictReader(io.StringIO(text)):
        if not row.get("rule_id") or row["rule_id"].startswith("#"):
            continue
        row = {k: (v or "").strip() for k, v in row.items()}
        if row["match"] == "regex":
            row["_re"] = re.compile(row["value"])
        rules.append(row)
    return rules


def _match(rule, candidate) -> bool:
    if candidate is None:
        return False
    m = rule["match"]
    if m == "exact":
        return str(candidate) == rule["value"]
    if m == "prefix":
        return str(candidate).startswith(rule["value"])
    if m == "regex":
        return bool(rule["_re"].search(str(candidate)))
    raise ValueError(f"rule {rule['rule_id']}: unknown match type {m!r}")


def apply_research_rules(row: dict, rules: list, rule_sets, classification: dict = None) -> dict:
    """Evaluate `rules` (restricted to `rule_sets`) against one parsed activity.

    Returns {"research_rule_ids": [...], "research_sector_share": float|None}.
    Supported `field` values:
      sector            qualifier = sector vocabulary ("1" = DAC 5-digit; an
                        absent vocabulary counts as "1"). Uses the activity's
                        sectors, or the sectors on its transactions when the
                        activity has none (shares weighted by transaction
                        value): see `classify_own`.
      tag               qualifier = tag vocabulary
      participating_org qualifier = role ("1".."4", blank = any); value tested
                        against the org ref and the org name
      title, description, extension, iati_identifier, aid_type   (qualifier unused)
    `classification`: pass `classify_own(row)` if already computed.
    """
    wanted = set(rule_sets)
    active = [r for r in rules if r["rule_set"] in wanted]
    if not active:
        return {"research_rule_ids": [], "research_sector_share": None}

    sectors = (classification or classify_own(row))["sectors"]
    tags = orgs = aid_types = None
    hits = []
    share = None
    for r in active:
        field = r["field"]
        ok = False
        if field == "sector":
            for code, pct in sectors.get(r["qualifier"] or "1", {}).items():
                if _match(r, code):
                    ok = True
                    share = (share or 0.0) + pct
        elif field == "tag":
            if tags is None:
                tags = json.loads(row["tags_json"])
            ok = any((not r["qualifier"] or (t.get("vocabulary") or "") == r["qualifier"])
                     and _match(r, t.get("code")) for t in tags)
        elif field == "participating_org":
            if orgs is None:
                orgs = json.loads(row["participating_orgs_json"])
            ok = any((not r["qualifier"] or o.get("role") == r["qualifier"])
                     and (_match(r, o.get("ref")) or _match(r, o.get("name"))) for o in orgs)
        elif field == "aid_type":
            if aid_types is None:
                aid_types = json.loads(row["default_aid_types_json"])
            ok = any(_match(r, a.get("code")) for a in aid_types)
        elif field == "title":
            ok = _match(r, row.get("titles_json"))
        elif field == "description":
            ok = _match(r, row.get("descriptions_json"))
        elif field == "extension":
            ok = _match(r, row.get("extensions_json"))
        elif field == "iati_identifier":
            ok = _match(r, row.get("iati_identifier"))
        else:
            raise ValueError(f"rule {r['rule_id']}: unknown field {field!r}")
        if ok:
            hits.append(r["rule_id"])
    return {"research_rule_ids": hits,
            "research_sector_share": None if share is None else round(min(share, 100.0), 2)}


def load_publishers(text=PUBLISHERS_CSV) -> list:
    """Read iati_publishers.csv, skipping blank lines and `#` comments."""
    lines = [ln for ln in io.StringIO(text) if ln.strip() and not ln.lstrip().startswith("#")]
    return [{k: (v or "").strip() for k, v in row.items()} for row in csv.DictReader(lines)]


# ---------------------------------------------------------------------------
# From activities to awards (grain, roll-up, funder routing, ids, amounts)
# ---------------------------------------------------------------------------

# IATI org identifiers start with a registration-agency prefix. When the prefix
# starts with an ISO 3166-1 alpha-2 code (GB-COH-..., KE-NCB-...), that is the
# country the organisation is registered in. These prefixes are not countries:
NON_COUNTRY_ORG_PREFIXES = {"XM", "XI", "XR", "XE", "XN", "XX", "ZZ", "EU"}

# Strings publishers put in an organisation's name when they do not name it:
# the OECD DAC channel *categories* (CRSChannelCode codelist, codes ending 000)
# and plain placeholders. Sida's older activities name the implementer only as
# "University, college or other teaching institution, research institute or
# think-tank". These must never become an award's recipient organisation.
PLACEHOLDER_ORG_NAMES = frozenset(x.lower() for x in [
    "Public sector institutions", "Donor government", "Recipient government",
    "Third country government (delegated co-operation)",
    "Non-governmental organisations (NGOs) and civil society", "International NGO",
    "Donor country-based NGO", "Developing country-based NGO",
    "Public-private partnerships (PPPs) and networks", "Public-private partnership (PPP)",
    "Network", "Multilateral organisations", "United Nations agency, fund or commission (UN)",
    "European Union institution (EU)", "International Monetary Fund (IMF)",
    "World Bank Group (WB)", "World Trade Organisation (WTO)", "Regional development bank",
    "Other multilateral institution", "Others",
    "University, college or other teaching institution, research institute or think-tank",
    "Other", "Private sector institution", "Private sector in provider country",
    "Private sector in recipient country", "Private sector in third country",
    "Central government", "Local government", "Other public entities in donor country",
    "Other public entities in recipient country",
    "United Nations agency, fund or commission", "European Union institution",
    "Donor country NGO", "Dev. country based NGOs", "University College Research Other",
    "Regering i givarlandet", "Mottagarlandets regering", "Odefinierat",
    "Internal decision Letter of Co",
    "Sida administrative activity implemented by procured partner",
    "Misc", "Miscellaneous", "Not applicable", "N/A", "NA", "None", "Undefined", "Unknown",
    "Unspecified", "Various", "Multiple", "Correction", "Redacted", "Withheld", "TBC", "TBD",
    "Supplier Name Redacted", "Name Redacted", "Name withheld", "Not available", "Excluded",
])


def is_placeholder_org_name(name, also=()) -> bool:
    """True when `name` is empty, a channel category or a placeholder.

    `also`: extra names to reject for this activity (the publisher itself and
    its funding/extending organisations: a funder is not its own recipient).
    Sida writes "ACRONYM/Full name", so the part after the first "/" is tested too.
    """
    if not name or not str(name).strip():
        return True
    n = re.sub(r"[\u2010-\u2015\u2212]", "-", str(name)).strip().lower()
    candidates = {n}
    if "/" in n:
        candidates.add(n.split("/", 1)[1].strip())
    reject = PLACEHOLDER_ORG_NAMES | {str(a).strip().lower() for a in also if a}
    return bool(candidates & reject)


DEFAULT_AMOUNT_BASIS = ["commitment", "budget", "disbursement"]
DEFAULT_MIN_RESEARCH_SHARE = 50.0
DEFAULT_LANDING_PAGE = "https://d-portal.org/q.html?aid={iati_identifier}"


def _rule_sets(cfgs: list) -> list:
    out = []
    for c in cfgs:
        for s in (c.get("research_filter") or "").split(";"):
            if s.strip() and s.strip() not in out:
                out.append(s.strip())
    return out


def org_country_from_ref(ref):
    """`GB-COH-03259922` -> `GB`; `XM-DAC-41114` -> None."""
    if not ref or len(ref) < 3 or ref[2] != "-":
        return None
    cc = ref[:2].upper()
    if not cc.isalpha() or cc in NON_COUNTRY_ORG_PREFIXES:
        return None
    return cc


def _f(row, key):
    return _to_float(row.get(key))


def _own_amounts(row) -> dict:
    """{basis: (value, currency)} for one activity's own money."""
    out = {}
    for basis, key in (("commitment", "total_commitment"), ("budget", "total_budget")):
        v = _f(row, key)
        if v is not None:
            out[basis] = (v, row.get(f"{key}_currency"))
    d, e = _f(row, "total_disbursement"), _f(row, "total_expenditure")
    if d is not None or e is not None:
        out["disbursement"] = ((d or 0.0) + (e or 0.0),
                               row.get("total_disbursement_currency") or row.get("total_expenditure_currency"))
    return out


def derive_awards(rows: list, cfgs: list, rules: list, publisher: dict) -> dict:
    """Decide which activities are awards and fill the award-level columns in place.

    `cfgs` = this publisher's row(s) of iati_publishers.csv. One row is the
    usual case. Several rows route activities to different OpenAlex funders by
    `funder_org_refs` (a shared-reporting publisher such as Norway's file, which
    carries Norad, the MFA and other ministries: runbook §2.3.2).

    award_level (first cfg row):
      leaf  every activity that carries money is an award; a parent that only
            groups children is not (its title becomes `parent_title`). FCDO:
            programme (hierarchy 1) -> components (hierarchy 2) hold the money.
      top   every top-level activity is an award and its children roll up into
            it (money, organisations, countries). Sida: one contribution
            (hierarchy 1) is cut into hundreds of country/year slices.
    """
    main = cfgs[0]
    level = (main.get("award_level") or "leaf").lower()
    if level not in ("leaf", "top"):
        raise ValueError(f"award_level must be leaf or top, got {level!r}")
    basis_order = [b.strip() for b in (main.get("amount_basis") or "").split("|") if b.strip()] \
        or DEFAULT_AMOUNT_BASIS
    min_share = _to_float(main.get("min_research_share"))
    if min_share is None:
        min_share = DEFAULT_MIN_RESEARCH_SHARE
    id_re = re.compile(main["award_id_regex"]) if main.get("award_id_regex") else None
    landing = main.get("landing_page_template") or DEFAULT_LANDING_PAGE
    rule_sets = _rule_sets(cfgs)
    slug = publisher["slug"]

    by_id = {r["iati_identifier"]: r for r in rows}

    # --- hierarchy: parent/child links stated from either side ---------------
    parent_of: dict = {}
    for r in rows:
        iid = r["iati_identifier"]
        for rel in json.loads(r["related_activities_json"]):
            ref = rel.get("ref")
            if ref not in by_id or ref == iid:
                continue
            if rel.get("type") == "1":
                parent_of.setdefault(iid, ref)
            elif rel.get("type") == "2":
                parent_of.setdefault(ref, iid)
    children_of: dict = {}
    for child, parent in parent_of.items():
        children_of.setdefault(parent, []).append(child)

    # --- per-activity classification and research rules (own evidence only) ---
    own_cls = {}
    own_hits = {}
    for r in rows:
        cls = classify_own(r)
        own_cls[r["iati_identifier"]] = cls
        own_hits[r["iati_identifier"]] = apply_research_rules(r, rules, rule_sets, cls)

    def money_weight(row_) -> float:
        a = _own_amounts(row_)
        return abs(next((a[b][0] for b in basis_order if b in a), 0.0))

    stats = {"award_level": level, "awards": 0, "research_awards": 0,
             "research_awards_unrouted": 0, "shipped": 0, "rule_hits": Counter(),
             "shipped_by_funder": Counter(), "amount_basis": Counter(),
             "shipped_geo_level": Counter(), "shipped_sector_level": Counter()}
    seen_award_keys: dict = {}

    for r in rows:
        iid = r["iati_identifier"]
        kids = [by_id[c] for c in children_of.get(iid, [])]
        parent = by_id.get(parent_of.get(iid))
        own = _own_amounts(r)
        has_money = bool(own) or r.get("budgets_json") not in (None, "[]")

        r["parent_iati_identifier"] = parent["iati_identifier"] if parent else None
        r["parent_title"] = parent.get("title") if parent else None
        r["n_children"] = str(len(kids))

        # --- children roll-up --------------------------------------------------
        child_sums = {}
        if kids:
            for basis in ("commitment", "budget", "disbursement"):
                pairs = []
                for k in kids:
                    a = _own_amounts(k).get(basis)
                    if a:
                        pairs.append(a)
                total, cur, _ = _sum_by_currency(pairs)
                if total is not None:
                    child_sums[basis] = (total, cur)
        for basis in ("commitment", "budget", "disbursement"):
            v = child_sums.get(basis)
            r[f"children_total_{basis}"] = None if v is None else repr(round(v[0], 2))
            r[f"children_total_{basis}_currency"] = None if v is None else v[1]

        # --- is this activity an award? ----------------------------------------
        if level == "top":
            is_award = parent is None
        else:
            is_award = has_money or not kids
        r["is_award"] = "true" if is_award else "false"
        r["award_level"] = level

        # --- organisations: own, plus children's when rolling up ---------------
        orgs = json.loads(r["participating_orgs_json"])
        txs = json.loads(r["transactions_json"])
        if level == "top" and kids:
            seen = {(o.get("role"), o.get("ref"), o.get("name")) for o in orgs}
            child_orgs = []
            for k in kids:
                for o in json.loads(k["participating_orgs_json"]):
                    key = (o.get("role"), o.get("ref"), o.get("name"))
                    if key not in seen:
                        seen.add(key)
                        child_orgs.append({kk: o.get(kk) for kk in
                                           ("role", "type", "ref", "name", "crs_channel_code")})
                txs = txs + json.loads(k["transactions_json"])
            r["children_participating_orgs_json"] = json.dumps(child_orgs, ensure_ascii=False)
            orgs = orgs + child_orgs
        else:
            r["children_participating_orgs_json"] = None

        # Lead (recipient) organisation: who receives the money.
        #  1. the receiver-org with the largest outgoing commitments + disbursements
        #  2. else the first implementing org (role 4)
        #  3. else the first accountable org (role 2) that is not the reporter
        lead = None
        lead_basis = None
        own_names = {publisher["short_name"], r.get("reporting_org_name")} | {
            o.get("name") for o in orgs if o.get("role") in ("1", "3")}
        received = {}
        order = []
        for t in txs:
            ro = t.get("receiver_org")
            if t.get("type") in ("2", "3") and ro and not is_placeholder_org_name(ro.get("name"), own_names):
                key = (ro.get("ref"), ro.get("name"))
                if key not in received:
                    order.append(key)
                    received[key] = [0.0, ro]
                received[key][0] += abs(_to_float(t.get("value")) or 0.0)
        if received:
            best = max(order, key=lambda k: received[k][0])
            lead, lead_basis = received[best][1], "transaction_receiver"
        if lead is None:
            for o in orgs:
                if o.get("role") == "4" and not is_placeholder_org_name(o.get("name"), own_names):
                    lead, lead_basis = o, "implementing"
                    break
        if lead is None:
            for o in orgs:
                if o.get("role") == "2" and not is_placeholder_org_name(o.get("name"), own_names) \
                        and o.get("ref") != r.get("reporting_org_ref"):
                    lead, lead_basis = o, "accountable"
                    break
        r["lead_org_name"] = lead.get("name") if lead else None
        r["lead_org_ref"] = lead.get("ref") if lead else None
        r["lead_org_type"] = lead.get("type") if lead else None
        r["lead_org_country"] = org_country_from_ref(lead.get("ref")) if lead else None
        r["lead_org_basis"] = lead_basis

        # --- recipient countries / regions (own, transaction-level, children) --
        countries, regions = [], []
        def add_geo(row_, txs_):
            for c in json.loads(row_["recipient_countries_json"]):
                if c.get("code") and c["code"] not in countries:
                    countries.append(c["code"])
            for g in json.loads(row_["recipient_regions_json"]):
                if g.get("code") and g["code"] not in regions:
                    regions.append(g["code"])
            for t in txs_:
                c = (t.get("recipient_country") or "").upper()
                if c and c not in countries:
                    countries.append(c)
                g = t.get("recipient_region")
                if g and g not in regions:
                    regions.append(g)
        add_geo(r, json.loads(r["transactions_json"]))
        if level == "top" and kids and not countries and not regions:
            for k in kids:
                add_geo(k, json.loads(k["transactions_json"]))
        r["recipient_country_codes"] = "|".join(countries) or None
        r["recipient_region_codes"] = "|".join(regions) or None

        # --- derived geography and sectors, with shares and the level used ------
        # Own activity level, else own transactions (value-weighted); if the
        # activity has neither: its children rolled up by their money, else
        # its parent's. `*_level` says which: activity | transaction | children
        # | parent. These never feed back into `recipient_country_codes`.
        cls = own_cls[iid]
        geo, geo_level, geo_basis = cls["geo"], cls["geo_level"], cls["geo_basis"]
        secs, sec_level, sec_basis = cls["sectors"], cls["sector_level"], cls["sector_basis"]
        if not geo and kids:
            geo = _weighted_merge([(money_weight(k), own_cls[k["iati_identifier"]]["geo"]) for k in kids])
            if geo:
                geo_level, geo_basis = "children", "children_value"
        if not geo and parent is not None and own_cls[parent["iati_identifier"]]["geo"]:
            pc = own_cls[parent["iati_identifier"]]
            geo, geo_level, geo_basis = pc["geo"], "parent", pc["geo_basis"]
        if not secs and kids:
            vocabs = []
            for k in kids:
                for v in own_cls[k["iati_identifier"]]["sectors"]:
                    if v not in vocabs:
                        vocabs.append(v)
            for v in vocabs:
                merged = _weighted_merge([(money_weight(k), own_cls[k["iati_identifier"]]["sectors"].get(v, {}))
                                          for k in kids])
                if merged:
                    secs = dict(secs)
                    secs[v] = merged
            if secs:
                sec_level, sec_basis = "children", "children_value"
        if not secs and parent is not None and own_cls[parent["iati_identifier"]]["sectors"]:
            pc = own_cls[parent["iati_identifier"]]
            secs, sec_level, sec_basis = pc["sectors"], "parent", pc["sector_basis"]

        def geo_list(kind):
            items = sorted(((code, pct) for (k_, code), pct in geo.items() if k_ == kind),
                           key=lambda x: (-x[1], x[0]))
            return json.dumps([{"code": c_, "percentage": p_} for c_, p_ in items])
        r["derived_recipient_countries_json"] = geo_list("country")
        r["derived_recipient_regions_json"] = geo_list("region")
        r["recipient_geo_level"] = geo_level
        r["recipient_geo_share_basis"] = geo_basis
        r["derived_sectors_json"] = json.dumps([
            {"code": c_, "vocabulary": v, "percentage": p_}
            for v in sorted(secs) for c_, p_ in sorted(secs[v].items(), key=lambda x: (-x[1], x[0]))])
        r["sector_level"] = sec_level
        r["sector_share_basis"] = sec_basis

        # --- research admission --------------------------------------------------
        res = own_hits[iid]
        ids = list(res["research_rule_ids"])
        share = res["research_sector_share"]
        sector_rule_ids = {x["rule_id"] for x in rules if x["field"] == "sector"}
        non_sector_hit = any(i not in sector_rule_ids for i in ids)
        child_share = child_programme_share = None
        if level == "top" and kids:
            # Money-weighted share of the children that are research on their
            # own evidence: a programme (non-sector) rule counts the whole
            # child, a sector rule counts the child's research sector share.
            tot = adm = adm_programme = 0.0
            for k in kids:
                w = money_weight(k)
                kres = own_hits[k["iati_identifier"]]
                kshare = kres["research_sector_share"]
                k_non_sector = any(i not in sector_rule_ids for i in kres["research_rule_ids"])
                tot += w
                adm += w * (1.0 if k_non_sector else (kshare or 0.0) / 100.0)
                adm_programme += w if k_non_sector else 0.0
                for i in kres["research_rule_ids"]:
                    if f"child:{i}" not in ids and i not in ids:
                        ids.append(f"child:{i}")
            if tot > 0:
                child_share = round(100.0 * adm / tot, 2)
                child_programme_share = round(100.0 * adm_programme / tot, 2)
        # Admitted when: a programme rule matches the activity itself; or its
        # research sector share reaches the threshold; or (rolled-up parents)
        # children under a programme rule hold that share of the money; or the
        # parent has no sectors of its own and its children reach the threshold.
        admitted = non_sector_hit or (share is not None and share >= min_share)
        if not admitted and child_programme_share is not None and child_programme_share >= min_share:
            admitted = True
        if not admitted and share is None and child_share is not None and child_share >= min_share:
            admitted = True
        r["research_rule_ids"] = json.dumps(ids) if ids else None
        r["research_sector_share"] = None if share is None else repr(share)
        r["children_research_share"] = None if child_share is None else repr(child_share)
        r["is_research"] = "true" if admitted else "false"

        # --- funder routing -------------------------------------------------------
        funder_cfg = None
        refs_123 = {o.get("ref") for o in orgs if o.get("role") in ("1", "2", "3") and o.get("ref")}
        default_cfg = None
        for c in cfgs:
            wanted = [x.strip() for x in (c.get("funder_org_refs") or "").split("|") if x.strip()]
            if not wanted:
                default_cfg = default_cfg or c
            elif refs_123 & set(wanted):
                funder_cfg = c
                break
        funder_cfg = funder_cfg or default_cfg
        r["openalex_funder_id"] = (funder_cfg or {}).get("openalex_funder_id") or None
        r["publisher_short_name"] = publisher["short_name"]
        r["publisher_slug"] = slug
        r["publisher_org_id"] = publisher["org_id"]
        r["provenance"] = f"iati_{slug}"

        # --- award id, landing page, amount --------------------------------------
        award_id = iid
        if id_re is not None:
            m = id_re.search(iid)
            if m and m.groups() and m.group(1):
                award_id = m.group(1)
        r["funder_award_id"] = award_id
        # Landing page: the publisher's own page. `document_link` = the activity's
        # own "activity web page" link (IATI document category A12).
        page = None
        if landing == "document_link":
            for dl in json.loads(r["document_links_json"]):
                if dl.get("url") and "A12" in (dl.get("categories") or []):
                    page = dl["url"]
                    break
        else:
            page = landing.format(iati_identifier=iid, funder_award_id=award_id,
                                  parent_or_self=r["parent_iati_identifier"] or iid)
        r["landing_page_url"] = page or DEFAULT_LANDING_PAGE.format(iati_identifier=iid)

        amount = currency = basis_used = None
        for b in basis_order:
            if b in own and own[b][0] > 0:
                amount, currency, basis_used = own[b][0], own[b][1], b
                break
        if amount is None and level == "top":
            for b in basis_order:
                if b in child_sums and child_sums[b][0] > 0:
                    amount, currency, basis_used = child_sums[b][0], child_sums[b][1], f"children_{b}"
                    break
        r["award_amount"] = None if amount is None else repr(round(amount, 2))
        r["award_currency"] = currency if amount is not None else None
        r["award_amount_basis"] = basis_used

        # Award dates: own; a rolled-up parent with none takes its children's span
        start = r.get("actual_start") or r.get("planned_start")
        end = r.get("actual_end") or r.get("planned_end")
        if level == "top" and kids and (not start or not end):
            ks = [k.get("actual_start") or k.get("planned_start") for k in kids]
            ke = [k.get("actual_end") or k.get("planned_end") for k in kids]
            start = start or min([x for x in ks if x], default=None)
            end = end or max([x for x in ke if x], default=None)
        r["award_start_date"] = start
        r["award_end_date"] = end

        ship = is_award and admitted and bool(r["openalex_funder_id"])
        r["ship"] = "true" if ship else "false"
        if is_award:
            stats["awards"] += 1
            if admitted:
                stats["research_awards"] += 1
                stats["rule_hits"].update(ids)
                if not r["openalex_funder_id"]:
                    stats["research_awards_unrouted"] += 1
        if ship:
            stats["shipped_geo_level"][geo_level or "none"] += 1
            stats["shipped_sector_level"][sec_level or "none"] += 1
            stats["shipped"] += 1
            stats["shipped_by_funder"][r["openalex_funder_id"]] += 1
            stats["amount_basis"][basis_used or "none"] += 1
            key = (r["openalex_funder_id"], award_id.lower())
            if key in seen_award_keys:
                # A duplicate funder_award_id silently merges two awards downstream.
                raise RuntimeError(
                    f"{slug}: funder_award_id collision {award_id!r} from {iid!r} and "
                    f"{seen_award_keys[key]!r}. Fix award_id_regex in iati_publishers.csv.")
            seen_award_keys[key] = iid

    stats["shipped_by_funder"] = dict(stats["shipped_by_funder"])
    stats["amount_basis"] = dict(stats["amount_basis"])
    stats["shipped_geo_level"] = dict(stats["shipped_geo_level"])
    stats["shipped_sector_level"] = dict(stats["shipped_sector_level"])
    return stats


# ---------------------------------------------------------------------------
# Discovery, download and one object per walden row (new in openalex-ingest)
# ---------------------------------------------------------------------------

CONFIGS: dict = {}
for _row in load_publishers():
    CONFIGS.setdefault(_row["publisher_ref"].lower(), []).append(_row)
RULES = load_rules()


def get_json(session, url):
    time.sleep(FILE_DELAY)
    with session.get(url, timeout=(15, 300)) as response:
        response.raise_for_status()
        return response.json()


def bulk_files(short, index) -> tuple:
    """The publisher's files in the Bulk Data Service, as the laptop's discover_xml_urls(source='bulk') listed them.

    Returns ([{name, url, source_url}], [names of files the service holds no copy of]).
    """
    files, skipped = [], []
    for d in index["datasets"]:
        if d.get("reporting_org_short_name") != short:
            continue
        good = d.get("last_known_good_dataset") or {}
        url = good.get("cached_dataset_xml_url") or good.get("cached_dataset_url_xml")
        if url:
            files.append({"name": d["short_name"], "url": url, "source_url": d.get("source_url")})
        else:
            skipped.append(d.get("short_name"))
    return sorted(files, key=lambda f: f["name"]), sorted(skipped)


def build(session, index, short, source, workdir):
    if not index:          # both indexes, once per run
        orgs = get_json(session, BULK_REPORTING_ORGS)["reporting_orgs"]
        datasets = get_json(session, BULK_DATASETS_INDEX)
        index.update(orgs=orgs, datasets=datasets["datasets"], created=datasets.get("index_created"))
    orgs = [o for o in index["orgs"] if (o.get("short_name") or "").lower() == short]
    if len(orgs) != 1:
        raise ValueError(f"{short}: {len(orgs)} entries in the Bulk Data Service's reporting-orgs index")
    publisher = {"short_name": orgs[0]["short_name"], "org_id": orgs[0].get("organisation_identifier"),
                 "slug": slugify(orgs[0]["short_name"])}
    if f"iati_{publisher['slug']}" != source:
        raise ValueError(f"{short}: provenance iati_{publisher['slug']} is not the row {source}")
    files, skipped = bulk_files(publisher["short_name"], index)
    if not files:
        raise ValueError(f"{short}: no files in the Bulk Data Service's datasets index")
    by_id: dict = {}
    n_parsed = n_dupes = n_no_id = 0
    path = workdir / "file.xml"
    for ent in files:
        time.sleep(FILE_DELAY)
        download(session, ent["url"], path)
        for row in iter_activities(path, ent.get("source_url") or ent["url"]):
            n_parsed += 1
            iid = row["iati_identifier"]
            if not iid:
                n_no_id += 1
                continue
            row["dataset_name"] = ent["name"]
            prev = by_id.get(iid)
            if prev is not None:
                n_dupes += 1
                # keep the most recently updated copy
                if (row.get("last_updated_datetime") or "") < (prev.get("last_updated_datetime") or ""):
                    continue
            by_id[iid] = row
        path.unlink()
        print(f"{source}: {ent['name']} read ({len(by_id)} activities so far)", flush=True)
    rows = list(by_id.values())
    stats = derive_awards(rows, CONFIGS[short], RULES, publisher)
    shipped = [r for r in rows if r["ship"] == "true"]
    if shipped and set(shipped[0]) != set(IATI_SCHEMA.names):
        raise ValueError(f"{short}: columns differ from IATI_SCHEMA: {sorted(set(shipped[0]) ^ set(IATI_SCHEMA.names))}")
    total = {"measure": f"activities (unique iati-identifier) in {publisher['short_name']}'s files on IATI's Bulk Data Service",
             "value": len(rows), "index_created": index["created"], "files": len(files), "files_without_copy": skipped,
             "activities_parsed": n_parsed, "duplicate_identifiers": n_dupes, "missing_identifier": n_no_id,
             "awards": stats["awards"], "research_awards": stats["research_awards"],
             "research_awards_unrouted": stats["research_awards_unrouted"], "shipped": stats["shipped"],
             "shipped_by_funder": stats["shipped_by_funder"], "rule_hits": dict(stats["rule_hits"].most_common())}
    schema = IATI_SCHEMA.with_metadata({"openalex.funder_total": json.dumps(total)})   # the gate reads it
    out = workdir / f"{source}.parquet"
    pq.write_table(pa.Table.from_pylist(shipped, schema=schema), out)
    print(f"{source}: {len(rows)} activities in {len(files)} files, {stats['awards']} awards, "
          f"{stats['research_awards']} research, {len(shipped)} rows", flush=True)
    return out


def main():
    failed = []
    index: dict = {}
    with http_session() as session:
        session.headers["User-Agent"] = USER_AGENT
        for short in CONFIGS:
            source = f"iati_{slugify(short)}"
            try:
                run(source, lambda workdir, short=short, source=source: build(session, index, short, source, workdir),
                    IATI_SCHEMA)
            except Exception as error:            # one publisher failing does not stop the others
                print(f"{source}: {type(error).__name__}: {error}", flush=True)
                failed.append(source)
    if failed:
        raise SystemExit(f"IATI: failed rows {failed}; the others were uploaded")


if __name__ == "__main__":
    sys.exit(main())
