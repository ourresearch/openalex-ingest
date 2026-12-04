"""One-off backfill of a date window a daily walk can't finish (oxjob #2627/#2380: LA Referencia's 24 Nov and 15 Oct 2026).

LA Referencia re-stamped 2.87M records on 24 Nov 2026. Its resumption tokens page only whole-day windows, and its
pages slow with depth (0.6 s at the start of a list, 14 s at 2.5M), so 24 Nov alone takes ~3 days to walk: longer
than any run. This script walks one window as one list and saves its place in S3 after every batch it saves; run it
again and it carries on from the saved resumption token (LA Referencia's tokens hold the window and the offset, so
they stay good across runs). Batches go where the daily harvest puts them, with the same names, so Walden reads them
the same way. It never touches the endpoint's registry row: the session that loads it closes before the walk.

    python backfill_window.py --endpoint-id xfaytpa8kuwx8d2xs2dz --from 2026-11-24T00:00:00Z --until 2026-11-25T00:00:00Z

--stop-after-hours ends a run cleanly before Heroku cuts a one-off dyno (24 h); --dry-run walks pages without saving.
"""
import argparse
import json
import logging
from time import time

from sickle.models import Record

import repositories as R
from common import S3_BUCKET, Session

OAI = "{http://www.openarchives.org/OAI/2.0/}"
STATE_FOLDER = "backfill-state"  # outside repositories/, so Walden never reads it

logger = logging.getLogger("backfill")


class LostList(Exception):
    """The server answered an error part-way through the list; the saved token stays where it was."""


def state_key(endpoint_id, frm, until):
    return f"{STATE_FOLDER}/{endpoint_id}/{frm}_{until}.json"


def load_state(s3, key):
    try:
        return json.loads(s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read())
    except s3.exceptions.NoSuchKey:
        return {"token": None, "saved": 0, "done": False}


def save_state(s3, key, state):
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=json.dumps(state).encode(), ContentType="application/json")


def flush(harvester, s3, buffer):
    """Save the buffered records one batch per datestamp day, as the daily walk does."""
    by_day = {}
    for record in buffer:
        by_day.setdefault((record.header.datestamp or "")[:10], []).append(record)
    for day, records in sorted(by_day.items()):
        harvester.save_batch(s3, S3_BUCKET, 1, records, day)


def walk(harvester, sickle, s3, key, frm, until, stop_at=None, dry_run=False):
    """Walk [frm, until] from the saved token (or the start), saving the token after every saved batch.
    Returns the state; state['done'] is True once the list ends."""
    state = load_state(s3, key)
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
    buffer, listed = [], 0
    while True:
        xml = sickle.harvest(**params).xml
        error = xml.find(f".//{OAI}error")
        if error is not None:
            if error.get("code") == "noRecordsMatch" and "resumptionToken" not in params and not state["saved"]:
                state.update(done=True)  # the window is empty
                if not dry_run:
                    save_state(s3, key, state)
                break
            raise LostList(f"{error.get('code')} at {params} after {state['saved'] + len(buffer)} records")
        page = [Record(r) for r in xml.iterfind(f".//{OAI}record")]
        buffer += page
        listed += len(page)
        token = xml.find(f".//{OAI}resumptionToken")
        next_token = (token.text or "").strip() if token is not None else ""
        if token is not None and token.get("completeListSize"):
            state["list_size"] = int(token.get("completeListSize"))
        if len(buffer) >= harvester.batch_size or not next_token:
            if not dry_run:
                flush(harvester, s3, buffer)
            state.update(token=next_token or None, saved=state["saved"] + len(buffer), done=not next_token)
            if not dry_run:
                save_state(s3, key, state)
            logger.info(f"{key}: {state['saved']} of {state.get('list_size')} saved, next {next_token or 'none'}")
            buffer = []
        if not next_token:
            break
        params = {"verb": "ListRecords", "resumptionToken": next_token}
        if stop_at and time() > stop_at and not buffer:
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
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

    with Session() as session:
        endpoint = session.get(R.Endpoint, a.endpoint_id)
        session.expunge(endpoint)
    harvester = R.EndpointHarvester(endpoint, None)
    sickle = R._get_my_sickle(endpoint.pmh_url, fetch_via_zyte=bool(endpoint.fetch_via_zyte))
    stop_at = time() + a.stop_after_hours * 3600 if a.stop_after_hours else None
    state = walk(harvester, sickle, R._get_shared_s3_client(), state_key(a.endpoint_id, a.frm, a.until),
                 a.frm, a.until, stop_at=stop_at, dry_run=a.dry_run)
    logger.info(f"{a.endpoint_id} {a.frm}..{a.until}: {'done' if state['done'] else 'not done'}, "
                f"{state['saved']} of {state.get('list_size')} records saved")


if __name__ == "__main__":
    main()
