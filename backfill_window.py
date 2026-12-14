"""One-off backfill of a date window a daily walk can't finish (oxjob #2627/#2380: LA Referencia's 24 Nov and 15 Oct 2026).

LA Referencia re-stamped 2.87M records on 24 Nov 2026. Its resumption tokens page only whole-day windows, and its
pages slow with depth (0.6 s at the start of a list, 14 s at 2.5M), so 24 Nov alone takes ~3 days to walk: longer
than any run. This script walks one window as one list and saves its place in S3 after every batch it saves; run it
again and it carries on from the saved resumption token (LA Referencia's tokens hold the window and the offset, so
they stay good across runs). Batches go where the daily harvest puts them, with the same names, so Walden reads them
the same way. It never touches the endpoint's registry row: the session that loads it closes before the walk.

    python backfill_window.py --endpoint-id xfaytpa8kuwx8d2xs2dz --from 2026-11-24T00:00:00Z --until 2026-11-25T00:00:00Z

--stop-after-hours ends a run cleanly before Heroku cuts a one-off dyno (24 h); --dry-run walks pages without saving.

--skip-held KEY (oxjob #2727, CyberLeninka): saves only records OpenAlex lacks. KEY is a gzip text file in the bucket, one
line per held record: the first 16 hex digits of md5(<key>), where <key> is the first group of --held-key-regex on the
record's identifier (default: a CyberLeninka article slug). A record with no key is saved. The token is then saved every
--save-every-pages pages too, so a cut re-walks little even when a stretch of pages saves nothing.
--min-interval keeps that many seconds between requests (a host's per-address limit; CyberLeninka allows 1 a second).
--folder saves the batches outside repositories/ (a quarantine Walden does not read) until a bar passes.
--set walks another OAI set than the registry row's (oxjob #2428: all-uu, while the daily harvest stays on the old one until the
release). It needs --folder: records of a set the endpoint isn't on never go straight to repositories/.
"""
import argparse
from array import array
from bisect import bisect_left
import gzip
import hashlib
import json
import logging
import re
from time import sleep, time

from sickle.models import Record

import repositories as R
from common import S3_BUCKET, Session

OAI = "{http://www.openarchives.org/OAI/2.0/}"
STATE_FOLDER = "backfill-state"  # outside repositories/, so Walden never reads it

logger = logging.getLogger("backfill")


class LostList(Exception):
    """The server answered an error part-way through the list; the saved token stays where it was."""


def state_key(endpoint_id, frm, until, oai_set=None):
    return f"{STATE_FOLDER}/{endpoint_id}/{frm}_{until}{'_' + oai_set if oai_set else ''}.json"


def load_state(s3, key):
    try:
        return json.loads(s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read())
    except s3.exceptions.NoSuchKey:
        return {"token": None, "saved": 0, "done": False}


def save_state(s3, key, state):
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=json.dumps(state).encode(), ContentType="application/json")


def flush(harvester, s3, buffer, folder=None):
    """Save the buffered records one batch per datestamp day, as the daily walk does."""
    by_day = {}
    for record in buffer:
        by_day.setdefault((record.header.datestamp or "")[:10], []).append(record)
    for day, records in sorted(by_day.items()):
        harvester.save_batch(s3, S3_BUCKET, 1, records, day, folder=folder)


HELD_KEY_REGEX = r"cyberleninka\.ru/article/n/([^/?#]+)"


def held_hash(value):
    return int(hashlib.md5(value.encode("utf-8")).hexdigest()[:16], 16)


class Held:
    """A sorted array of 64-bit keys (2.5M keys ~ 20 MB, where a Python set would take ~200 MB)."""

    def __init__(self, keys):
        self.keys = array("Q", sorted(set(keys)))

    def __contains__(self, k):
        i = bisect_left(self.keys, k)
        return i < len(self.keys) and self.keys[i] == k

    def __len__(self):
        return len(self.keys)


def load_held(s3, key):
    """The held keys from a gzip text file of 16-hex md5 prefixes, one per line."""
    body = gzip.decompress(s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()).decode()
    return Held(int(line, 16) for line in body.split() if line)


def is_held(record, held, pattern):
    """Held, or a deleted tombstone (nothing to add)."""
    if record.header.deleted:
        return True
    m = pattern.search(record.header.identifier or "")
    return bool(m) and held_hash(re.sub(r"\.pdf$", "", m.group(1))) in held


def walk(harvester, sickle, s3, key, frm, until, stop_at=None, dry_run=False, held=None,
         held_key_regex=HELD_KEY_REGEX, min_interval=0.0, save_every_pages=50, folder=None):
    """Walk [frm, until] from the saved token (or the start), saving the token after every saved batch.
    With held, records whose key is in it are skipped (counted in state['skipped']) and the token is also saved every
    save_every_pages pages. Returns the state; state['done'] is True once the list ends."""
    state = load_state(s3, key)
    pattern = re.compile(held_key_regex)
    if held is not None:
        state.setdefault("skipped", 0)
    if state["done"]:
        logger.info(f"{key}: already done ({state['saved']} records)")
        return state
    if state["token"]:
        params = {"verb": "ListRecords", "resumptionToken": state["token"]}
        logger.info(f"{key}: resuming at {state['token']} after {state['saved']} records")
    else:
        params = {"verb": "ListRecords", "metadataPrefix": harvester.state.metadata_prefix or "oai_dc",
                  "from": frm, "until": until}
        if harvester.state.pmh_set:
            params["set"] = harvester.state.pmh_set
    buffer, listed, pages, skipped, last_call = [], 0, 0, 0, 0.0
    while True:
        if min_interval:
            sleep(max(0.0, last_call + min_interval - time()))
            last_call = time()
        xml = sickle.harvest(**params).xml
        error = xml.find(f".//{OAI}error")
        if error is not None:
            if error.get("code") == "noRecordsMatch" and "resumptionToken" not in params and not state["saved"]:
                state.update(done=True)  # the window is empty
                if not dry_run:
                    save_state(s3, key, state)
                break
            raise LostList(f"{error.get('code')} at {params} after {state['saved'] + len(buffer)} records")
        page = []
        for r in xml.iterfind(f".//{OAI}record"):
            # DiVA's Uppsala feed lists one record with no header (oxjob #2428): no id to file it under, and sickle's
            # Record raises on it, so every rerun would stop on the same page
            if r.find(f"{OAI}header") is None:
                logger.warning(f"{key}: a record with no header, skipped: {' '.join(''.join(r.itertext()).split())[:150]}")
                continue
            page.append(Record(r))
        listed += len(page)
        pages += 1
        if held is not None:
            kept = [r for r in page if not is_held(r, held, pattern)]
            skipped += len(page) - len(kept)
            page = kept
        buffer += page
        token = xml.find(f".//{OAI}resumptionToken")
        next_token = (token.text or "").strip() if token is not None else ""
        if token is not None and token.get("completeListSize"):
            state["list_size"] = int(token.get("completeListSize"))
        if (len(buffer) >= harvester.batch_size or not next_token
                or (held is not None and pages >= save_every_pages)):
            if not dry_run and buffer:
                flush(harvester, s3, buffer, folder)
            state.update(token=next_token or None, saved=state["saved"] + len(buffer), done=not next_token)
            if held is not None:
                state["skipped"] += skipped
                skipped, pages = 0, 0
            if not dry_run:
                save_state(s3, key, state)
            logger.info(f"{key}: {state['saved']} of {state.get('list_size')} saved"
                        + (f", {state['skipped']} held skipped" if held is not None else "")
                        + f", next {next_token or 'none'}")
            buffer = []
        if not next_token:
            break
        params = {"verb": "ListRecords", "resumptionToken": next_token}
        if stop_at and time() > stop_at and not buffer:
            if held is not None and pages:  # skipped pages since the last save: keep their progress
                state.update(token=next_token)
                state["skipped"] += skipped
                if not dry_run:
                    save_state(s3, key, state)
            logger.info(f"{key}: stopping for the night at {state['saved']} records; run again to carry on")
            break
    return state


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--endpoint-id", required=True)
    ap.add_argument("--from", dest="frm", required=True, help="the window's start, as the server takes it")
    ap.add_argument("--until", required=True, help="the window's end; keep both at midnight for LA Referencia")
    ap.add_argument("--stop-after-hours", type=float, default=None)
    ap.add_argument("--dry-run", action="store_true", help="walk without saving batches or the token")
    ap.add_argument("--skip-held", default=None, help="bucket key of the held-record file (gzip, 16-hex md5 per line)")
    ap.add_argument("--held-key-regex", default=HELD_KEY_REGEX)
    ap.add_argument("--save-every-pages", type=int, default=50)
    ap.add_argument("--min-interval", type=float, default=0.0, help="seconds between requests")
    ap.add_argument("--folder", default=None, help="save batches under this bucket folder instead of the endpoint's "
                    "(a quarantine Walden does not read; copy the files into repositories/<endpoint>/ to release them)")
    ap.add_argument("--set", dest="oai_set", default=None, help="walk this OAI set instead of the registry row's (with --folder)")
    a = ap.parse_args()
    if a.oai_set and (not a.folder or a.folder.strip("/").startswith("repositories")):
        ap.error("--set needs --folder outside repositories/")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

    with Session() as session:
        endpoint = session.get(R.Endpoint, a.endpoint_id)
        session.expunge(endpoint)
    if a.oai_set:
        endpoint.pmh_set = a.oai_set  # on this detached copy only: the registry row keeps its set
    harvester = R.EndpointHarvester(endpoint, None)
    sickle = R._get_my_sickle(endpoint.pmh_url, fetch_via_zyte=bool(endpoint.fetch_via_zyte))
    stop_at = time() + a.stop_after_hours * 3600 if a.stop_after_hours else None
    s3 = R._get_shared_s3_client()
    held = load_held(s3, a.skip_held) if a.skip_held else None
    if held is not None:
        logger.info(f"held set: {len(held):,} keys from {a.skip_held}")
    state = walk(harvester, sickle, s3, state_key(a.endpoint_id, a.frm, a.until, a.oai_set),
                 a.frm, a.until, stop_at=stop_at, dry_run=a.dry_run, held=held, held_key_regex=a.held_key_regex,
                 min_interval=a.min_interval, save_every_pages=a.save_every_pages, folder=a.folder)
    logger.info(f"{a.endpoint_id} {a.frm}..{a.until}: {'done' if state['done'] else 'not done'}, "
                f"{state['saved']} of {state.get('list_size')} records saved"
                + (f", {state['skipped']} held skipped" if held is not None else ""))


if __name__ == "__main__":
    main()
