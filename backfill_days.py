"""Harvest given days of one endpoint again, never touching its registry row (oxjob #2380).

TU Delft reads from/until as whole UTC days and leaves until's day out (DAY_WINDOW_HOSTS in repositories.py), so before
7 Dec 2026 every 30-day piece of walk_in_pieces lost its last day. Each day given here is walked as one piece
(call_pmh_endpoint with piece=True): batches go where the daily harvest puts them, with the same names; no checkpoint, no
health update, paced like the daily run. A day that fails is tried once more, then listed at the end.

    python backfill_days.py --endpoint-id tudelft_thesis 2001-01-29 2001-02-28 ...
"""
import argparse
import logging
from datetime import datetime, timedelta

import repositories as R
from common import S3_BUCKET, Session

logger = logging.getLogger("backfill")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--endpoint-id", required=True)
    ap.add_argument("days", nargs="+", type=R.parse_date, help="YYYY-MM-DD")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

    with Session() as session:
        endpoint = session.get(R.Endpoint, a.endpoint_id)
        session.expunge(endpoint)
    harvester = R.EndpointHarvester(endpoint, None)
    s3 = R._get_shared_s3_client()
    failed, total = [], 0
    for i, day in enumerate(a.days, 1):
        start = datetime(day.year, day.month, day.day)
        for attempt in (1, 2):
            before = harvester.metrics.record_count
            try:
                with R.host_rate_limiter.limit(endpoint.pmh_url):
                    harvester.call_pmh_endpoint(s3, S3_BUCKET, start, start + timedelta(days=1, seconds=-1), piece=True)
            except Exception as e:  # noqa: BLE001 - a failed day is retried, then listed
                logger.warning(f"BACKFILL {a.endpoint_id} {day} attempt {attempt}: {str(e)[:300]}")
                continue
            got = harvester.metrics.record_count - before
            total += got
            logger.info(f"BACKFILL {a.endpoint_id} {day}: {got} records | day {i}/{len(a.days)}, {total} in all")
            break
        else:
            failed.append(day.isoformat())
    logger.info(f"BACKFILL DONE {a.endpoint_id}: {total} records over {len(a.days)} days; "
                f"failed days ({len(failed)}): {' '.join(failed) or 'none'}")


if __name__ == "__main__":
    main()
