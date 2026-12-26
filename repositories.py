"""
Repository OAI-PMH Harvester

This module harvests metadata records from OAI-PMH repository endpoints
and saves them to S3 for processing by the OpenAlex pipeline.

SIMPLIFIED ARCHITECTURE (January 2026):
The harvester runs a single daily job that harvests ALL ~5,000 endpoints
in parallel (~15 minutes total). This replaced a complex 4-tier system
that scheduled endpoints separately based on reliability.

LEGACY COLUMNS (DO NOT USE):
The following endpoint columns are historical artifacts from the old tiering
system and are NOT used by the current harvester. They may be removed in a
future migration:

  - retry_interval: Was used for exponential backoff scheduling. Now ignored.
  - retry_at: Was used for scheduling retries. Now ignored.
  - is_core: Was used to prioritize "core" endpoints. Now ignored (all
    endpoints are treated equally and harvested daily).

These columns remain in the database because:
1. Removing them requires a migration and we haven't prioritized cleanup
2. They provide historical context about how endpoints were previously handled
3. Some downstream queries may still reference them

DO NOT add new logic that depends on these columns.

CURRENT HEALTH TRACKING:
The harvester now uses these columns to track endpoint health:

  - last_health_status: Current status from most recent harvest attempt
    Values: 'success', 'empty', 'first_harvest_timeout', 'blocked', 'timeout', 'connection_error',
    'malformed', 'oai_error' ('empty' = a first harvest, no checkpoint and no 'from', that
    returned 0 records; 'first_harvest_timeout' = a first harvest stopped at
    FIRST_HARVEST_DEADLINE_SECONDS with no checkpoint written)
  - last_health_check: Timestamp of last harvest attempt
  - last_response_time: Response time in seconds
  - last_error_message: Error details if harvest failed

LONG WALKS (oxjob #2380/#2627):
A walk still going after PIECE_AFTER_SECONDS (3 h) is walked again from its start one hour at a time (one day for
feeds that date records by day), saving the checkpoint after each piece. harvest_in_pieces marks such a walk as
under way, so a run cut by the dyno restart is resumed exactly where it stopped. Cleared when a walk reaches its end.

PARALLELIZATION:
- Uses ThreadPoolExecutor with 100 concurrent workers; a plain 403 paces the host and gets one retry;
  Cloudflare challenges switch the endpoint to Zyte (oxjob #1425)
- Rate-limited to max 3 concurrent requests per host (prevents overloading)
- 30-second connect / 60-second read timeout per request (oxjob #1425 H2, H2b); slow hosts get longer (TIMEOUT_BY_URL_PART)
- Endpoints flagged fetch_via_zyte are fetched through the Zyte API (plain mode); a Cloudflare
  challenge on a direct request flags the endpoint automatically (oxjob #1425; needs ZYTE_API_KEY)
- Total runtime: ~15 minutes for all ~5,000 endpoints
"""

import argparse
import base64
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import gc
import gzip
import hashlib
import json
import logging
import math
import os
import re
import threading
import uuid
from time import sleep, time
from typing import Optional, List, Tuple
from urllib.parse import urlparse

import boto3
from botocore.exceptions import BotoCoreError, ClientError
import defusedxml.ElementTree as DefusedET
from defusedxml import DefusedXmlException
from defusedxml.ElementTree import ParseError
import requests
from requests.adapters import HTTPAdapter
from requests.structures import CaseInsensitiveDict
import ssl
import certifi
from cryptography import x509
from cryptography.x509.oid import AuthorityInformationAccessOID, ExtensionOID
import shortuuid
from sickle import Sickle, oaiexceptions
from sickle.iterator import OAIItemIterator
from sickle.models import ResumptionToken
from sickle.oaiexceptions import NoRecordsMatch
from sickle.response import OAIResponse
from sqlalchemy import BigInteger, Column, Text, DateTime, Boolean, Interval, Float, select
import tenacity
import xml.etree.ElementTree as ET

from common import Base, LOGGER, S3_BUCKET, Session, db
import croris
import language_archive
import nva
import omega_psir
import repec


# =============================================================================
# CONFIGURATION
# =============================================================================

# Parallelization settings
MAX_WORKERS = 100           # Total concurrent harvesting threads
MAX_PER_HOST = 3            # Max concurrent requests to same host
REQUEST_TIMEOUT = 30        # Connect timeout (seconds); Python counts the TLS handshake here, slow hosts need 20-30 s (oxjob #1425 H2b)
# Read timeout (seconds). Small OJS installs routinely take 20-30 s to render a ListRecords
# page; at 15 s they failed every night while dead hosts still fail fast on connect
# (oxjob #1425 H2: 9 OJS feeds, 13K held records, plus 3 new #1417 feeds).
READ_TIMEOUT = 60
# (connect, read) timeouts for hosts that answer slower than READ_TIMEOUT, keyed by a piece of the OAI URL.
TIMEOUT_BY_URL_PART = {
    # OCLC CONTENTdm: a dated ListRecords takes ~110 s (cdm16084, 25 Nov 2026, oxjob #2626)
    'contentdm.oclc.org': (30, 300),
    'osti.gov/oai': (30, 300),
    'irdb.nii.ac.jp': (120, 600),
    # Engineering Transactions: ~100 s per OAI response from the harvester (oxjob #1407/#1417)
    'et.ippt.pan.pl': (60, 300),
    # IRUA (University of Antwerp): 88-115 s for the first ListRecords page from 2002 on, ~6 s for each page after (oxjob #227)
    'repository.uantwerpen.be/oai': (REQUEST_TIMEOUT, 300),
    # Wageningen (library.wur.nl): some oai_openaire ListRecords pages took over 30 s through the egress proxy; its
    # first full harvest died there after 187,600 of ~394K records (oxjob #2429)
    'library.wur.nl/oai': (120, 300),
    # UNICAMP (repositorio.unicamp.br/oai/artigo and /tese): every full 100-record ListRecords page takes 47-102 s, so
    # first walks died on the 60 s read timeout and restarted daily (oxjob #1287 article feed, #3031 theses feed)
    'repositorio.unicamp.br/oai': (REQUEST_TIMEOUT, 300),
    # Liverpool EPrints: pages answer in 0.4-5 s, but some went past 60 s and ended its first walk (oxjob #1287)
    'livrepository.liverpool.ac.uk/cgi/oai2': (REQUEST_TIMEOUT, 180),
    # University of Warsaw: from a datacenter every request, an empty window too, took 30-64 s to answer, TLS handshake
    # included, so its walk died at 400 records on the 30 s timeout (14 Dec 2026, oxjob #1013)
    'repozytorium.uw.edu.pl/server/oai': (120, 300),
    # The Language Archive: a page takes 1-2 s, but its network stalls for minutes at a time (21 Dec 2026: no TCP or TLS answer from
    # two networks), and its first harvest is 6,866 pages in one walk (oxjob #3749)
    'archive.mpi.nl/oai2': (120, 300),
}
# A plain 403 (not a Cloudflare challenge, which switches the endpoint to Zyte) paces the host
# (one request every SLOW_HOST_INTERVAL s, doubling per further 403) and gets one retry after
# BLOCKED_RETRY_WAITS. Measured 2026-10-03/04 (oxjob #1425): 5 of 644 non-Cloudflare 403s
# recovered on retry, and an end-of-run pass over the still-blocked rows cost ~4.5 min each
# (~70 h for 942), so the pass is off by default; --retry-blocked-threads N turns it on.
BLOCKED_RETRY_WAITS = (30,)
# no 'Harvester' in the name: bad-bot filters read it as an email harvester (oxjob #2348, 117 of 143 blocking sites)
USER_AGENT = 'OpenAlex/1.0 (+https://help.openalex.org/how-to/repositories/; mailto:support@openalex.org)'
# Hosts that let our fixed address (STATIC_IP_PROXY) through only for the name our page checks still use (Taxicab's
# fixed_address.USER_AGENT; the harvester's own until 21 Nov 2026), so direct requests to them carry that name. HKU
# Scholars Hub was asked on 1 Dec 2026 to let "44.208.99.237 with OpenAlexHarvester/1.0" through and did on
# 18 Dec: Taxicab's record pages and an OAI Identify from that address with that name pass, but the harvester's
# OpenAlex/1.0 met a Cloudflare challenge there on 20 Dec, from the same address (oxjob #2207). Zyte requests keep USER_AGENT.
PAGE_CHECK_USER_AGENT = 'OpenAlexHarvester/1.0 (+https://help.openalex.org/how-to/repositories/; mailto:support@openalex.org)'
PAGE_CHECK_UA_HOSTS = frozenset({'hub.hku.hk'})
# A dated ListRecords failing with one of these, while the same request without dates answers, means the server can't
# filter by date (oxjob #2626): the run walks the feed undated and keeps what's new. Not timeouts: those servers are slow,
# not refusing (CONTENTdm answered a dated request in 110 s; walking it undated took 25 min for 3 new records of 50,199).
DATE_REFUSAL_ERRORS = (requests.exceptions.HTTPError, oaiexceptions.BadArgument)
# One record a DSpace server can't render makes its whole ListRecords page answer HTTP 500, every time, so the walk died
# at the same offset every day and never reached the records after it. On 21 Dec 2026 13 feeds were stuck like this (NUS at
# 110,000 of 138,606; HKU Scholars Hub at 3,200), and on the 9 that answered a probe the next offset worked (oxjob #2207;
# #2377 skipped 12 such pages on 7 hosts in its own reader). MyOAIItemIterator reads such a page record by record and goes on.
# DSpace's tokens end in the offset: prefix/from/until/set/offset.
OFFSET_TOKEN_RE = re.compile(r'^([^/]*/[^/]*/[^/]*/[^/]*/)(\d+)$')
MAX_BAD_PAGES = 30      # a walk
MAX_LOST_ON_A_PAGE, MAX_LOST_ON_A_WALK = 3, 10  # every bad page read on 21 Dec 2026 had one bad record (#2377: 12 such pages
#                                     in 8.35M records); more is a failing server, so the walk fails
# shortcut: a page whose identifiers answer 500 too still fails the walk (KAIST at offset 700, every day); leaving out a whole
# page needs proof across days that it is the page and not an outage. Add it if a feed worth it turns up.
# OJS breaks the same way (La Tunisie Médicale stopped at 3,100 of 3,866 records every day in Dec 2026, on two articles whose
# own pages answer 500 too, oxjob #4026), but its tokens are the MD5 names of positions the server keeps, so no token can be
# made for the page after a bad one. ListIdentifiers gives its own tokens, at every 500th record, and OJS takes those in
# ListRecords too: _read_bad_ojs_page reads one by one up to the next of them, and the walk goes on by pages from there.
OJS_TOKEN_RE = re.compile(r'^[0-9a-f]{32}$')
MAX_OJS_ID_PAGES = 400  # identifier pages read to find the bad page's place: 200K records at OJS's default of 500 a page
MAX_ONE_BY_ONE = 1000   # records asked for singly at one bad page
SLOW_HOST_INTERVAL = 3.0
SLOW_HOST_MAX_INTERVAL = 15.0
# Hosts we must go easy on: host -> (seconds between our requests, piece of a piecewise walk), one harvest at a time.
# A paced walk goes by its host's piece, not by hour: an empty piece costs a whole interval.
PACED_HOSTS = {
    # https://oai.tudelft.nl/robots.txt: "User-agent: * ... Crawl-delay: 20" (3 Dec 2026, oxjob #2380). It serves 20 records a
    # page in ~8 s; nine streams at once drew 503s.
    'oai.tudelft.nl': (20.0, timedelta(days=30)),
    # Theseus (DSpace 7) went down under ~45 list requests a minute on 3 Dec 2026 and rebuilt its OAI index (oxjob #2380). It
    # stamped all 358K records between 28 Aug and 3 Dec 2026, up to ~30K on one day, so it goes by day: a page of 100 in ~2 s.
    'www.theseus.fi': (5.0, timedelta(days=1)),
    # Open Research Oklahoma (DSpace 7, hosted by Atmire) asks OAI-PMH and REST callers for at least 10 s between calls; a
    # faster caller trips its bot detection for 1-2 hours (1 Dec 2026, oxjob #2381). Its daily run is one page, but a full
    # walk (~450 pages of 100) would go back to back. 15 s leaves room for Taxicab's own pace there (120 fetches an hour,
    # walden 8f3392d2) so the two together stay under one call per 10 s.
    'openresearch.okstate.edu': (15.0, timedelta(days=30)),
    # Olympias (University of Ioannina, DSpace): an undated walk's pages take 60-112 s past ~17K records, so its first walk
    # died on the read timeout at 17,300 of 50,312 every day (7-8 Dec 2026, oxjob #2939). Dated windows answer in 1-11 s
    # a page, even 14,000 deep. Records are stamped from 2015-11-10, most on a few import days (2015-11-24: 14,835), so it
    # is walked in 30-day pieces from a checkpoint (harvest_in_pieces), not by hour (~97K hourly pieces).
    'olympias.lib.uoi.gr': (2.0, timedelta(days=30)),
    # CTU Prague (69K records, 46-68 s a page) and Odesa (44K): a whole walk takes 8-9 h, past the 6 h first-harvest deadline
    # and past PIECE_AFTER_SECONDS, which would start it again by the hour (~137K and ~167K pieces). An empty 30-day window
    # answers in under 1 s, so both are walked in 30-day pieces from a checkpoint (14 Dec 2026, oxjob #1013).
    'dspace.cvut.cz': (1.0, timedelta(days=30)),
    'dspace.onu.edu.ua': (1.0, timedelta(days=30)),
    # University of Warsaw (70,617 records, 707 pages at ~18 s each on 15 Dec): its walk from 2012 passes PIECE_AFTER_SECONDS,
    # so it is walked in pieces; windows answer in 0.4-1.4 s since 16 Dec (16 Dec 2026, oxjob #1013). 3-day pieces, not 30: its
    # 2024-01-20..02-18 window holds 36,299 records (~363 pages) and runs died after 6-111 requests (17-19 Dec), so the bulk
    # goes in pieces of 31-151 pages, each kept when it completes (19 Dec 2026, oxjob #1013).
    'repozytorium.uw.edu.pl': (1.0, timedelta(days=3)),
    # CNR IRIS (463K records) and DIAL Louvain (260K) list records in no date order, so an undated walk wrote a file each time
    # the day changed (CNR: 367,709 files for 393,119 records) and CNR hit the 6 h first-harvest deadline (11 Dec 2026, oxjob
    # #2939). Both answer a dated day, so they are walked by day from a checkpoint: ~1,050 and ~250 pieces, not by hour.
    'iris.cnr.it': (1.0, timedelta(days=1)),
    'research.dial.uclouvain.be': (1.0, timedelta(days=1)),
}
# Hosts that rebuild their OAI index in place, at no fixed hour. While one rebuilds, every list (a day's window too) is short
# but whole in itself, so a walk would take it and move the checkpoint past records it never listed. host -> the fewest
# records its whole list holds. Such a host is always walked in pieces from a start date, and the whole list's size is read
# before the walk and before each piece's checkpoint: under the floor, or moved by more than WHOLE_LIST_DRIFT since the last
# read (a rebuild still filling), the run stops (ListRebuilding); so does a piece that read fewer records than its list
# advertised. The next run starts a day before the checkpoint (run_start), as an unbroken run would.
# Theseus lists about 358.4K records, growing slowly; a rebuild refills it in steps of ~40K a few minutes apart, each step
# holding still for minutes, so the floor sits just under the whole list (oxjob #2380). Lower it if the repository ever
# deletes a thousand records.
# shortcut: a rebuild that starts and ends inside one piece passes both checks; a day piece takes at most ~35 min, a rebuild
# about an hour, and a list cut mid-piece raises on its lost token or its short count.
WHOLE_LIST_FLOOR = {'www.theseus.fi': 357_000}
WHOLE_LIST_DRIFT = 500
RETRY_BLOCKED_WORKERS = 0
# Cloudflare serves a managed challenge (cf-mitigated: challenge) to the harvester on ~709 endpoints /
# 335 hosts: it keys on our datacenter IP combined with the dyno's old-OpenSSL TLS fingerprint, so
# pacing and retries never clear it, while the same request fetched by Zyte's API does (oxjob #1425,
# 2026-10-03; Casey: "go the Zyte route but limit it to the endpoints that need it"). An endpoint
# with fetch_via_zyte set has every OAI request fetched through Zyte (plain httpResponseBody mode, no
# browser rendering, our User-Agent). The flag is seeded from #1425's probe and adopted automatically
# when a direct request answers a Cloudflare challenge and the Zyte fetch of the same URL succeeds.
# Without ZYTE_API_KEY the harvester just goes direct and logs it once.
ZYTE_API_URL = "https://api.zyte.com/v1/extract"
ZYTE_TIMEOUT = (15, 120)    # Zyte solves the challenge itself; 17 s seen for a slow host
# Hosts that answer an empty window, the end of a list AND an unknown resumption token all with the same HTTP 404 and an OAI
# body whose list is empty, no <error> (TU Delft, 3 Dec 2026, oxjob #2380): see LostTokenItemIterator.
EMPTY_404_HOSTS = {'oai.tudelft.nl': 20}  # host -> records on every page but a list's last
# Hosts whose from/until pick records by the UTC day of their datestamp, from's day up to but NOT including until's day, whatever
# time either carries, though Identify advertises seconds. TU Delft, 7 Dec 2026 (oxjob #2380), set thesis: until=2020-08-17T23:59:59Z
# lists nothing of 17 Aug and until=2020-08-18T00:00:00Z lists its 25 records; from=2020-08-07T16:56:10Z lists all of 7 Aug
# from 07:58. So every 30-day piece of a walk lost its last day. MySickle.harvest sends each window asked of such a host as
# whole days (day_window), and LostTokenItemIterator splits its windows there only at midnight.
DAY_WINDOW_HOSTS = {'oai.tudelft.nl'}
# Hosts that gzip a response but send the uncompressed size as its Content-Length, so a client that accepts gzip reads the
# whole compressed body, waits for bytes that never come, and fails with IncompleteRead ("Connection broken"). Asked for
# identity they answer correctly. Réflexion (HEC Montréal), 9 Dec 2026, oxjob #1226: Identify 1,222 bytes declared, 534 sent
# gzipped. MySickle.harvest also switches any other endpoint to identity on its first body cut short of its Content-Length
# (CUT_SHORT_BODY_RE); this set only spares the listed hosts that first failed request.
IDENTITY_ENCODING_HOSTS = frozenset({'reflexion.hec.ca'})
# requests raises a body cut short as ChunkedEncodingError. "N more expected" means the response declared a Content-Length,
# the shape of the bug above; a chunked stream cut short or a connection reset reads differently and keeps gzip.
CUT_SHORT_BODY_RE = re.compile(r'IncompleteRead\(\d+ bytes read, \d+ more expected\)')
ONE_DAY = timedelta(days=1)
EMPTY_OAI_LIST_RE = re.compile(rb'<OAI-PMH.*<(ListRecords|ListIdentifiers)(?:\s*/>|>\s*</\1>)\s*</OAI-PMH>', re.S)
BATCH_SIZE = 5000           # Records per S3 file
# Imperva/Incapsula answers a challenge page (HTTP 200, script /_Incapsula_Resource) to some requests from our IP and
# from Zyte's plain mode alike; a Zyte browser session passes it (KAUST, oxjob #883, 6/6 on 2026-11-15).
BOT_CHALLENGE_RE = re.compile(r"anubis|making sure you(?:'|&#39;|’)re not a bot|_Incapsula_Resource|Incapsula incident ID", re.I)
# Hosts whose 403s, once paced retries are spent, switch the endpoint to Zyte (an IP block, not
# Cloudflare). HAL: Jason, 2026-10-08 (oxjob #1588): "If we start getting blocked, I would like to
# switch to Zyte" rather than wait for HAL to allowlist our static IP.
ZYTE_AFTER_403_HOSTS = {"api.archives-ouvertes.fr"}
# Endpoints whose records must not land under repositories/, which Repo.py reads with a fixed oai_dc
# schema: each has its own S3 folder and its own walden pipeline. IRDB (jpcoar_2.0) -> IRDB.py; all of
# HAL in xml-tei -> HalTei.py (oxjob #1588; under repositories/ it would collide with the oai_dc HAL rows,
# same OAI ids and datestamps).
OWN_S3_FOLDER = {"irdb_nii_ac_jp": "irdb", "hal_tei": "hal-tei"}
# The same by metadata format: an endpoint switched to oai_openaire (OpenAIRE Guidelines v4, which carry the COAR access
# right and the file URLs that many repositories leave out of oai_dc) lands in openaire/<endpoint id>/, read by Repo.py's
# openaire flow (oxjob #2429). The endpoint keeps its id, so its records keep their sources and works.
PREFIX_S3_FOLDER = {"oai_openaire": "openaire"}
# Repo.py's openaire flow reads all of openaire/ and replaces each record's oai_dc row, so a feed goes there only after
# its dry run passed (oxjob #2429 ACCEPTANCE Test 3: some feeds' oai_openaire drops DOIs, dates or titles that their
# oai_dc carries). Any other endpoint switched to oai_openaire lands in openaire-trial/<id>/, which nothing in
# production reads: the dry run reads it there, and promoting a feed = adding its id here and moving its files to
# openaire/<id>/compacted/ (oxjobs openaire-format-repository-feeds work/compact_openaire.py --from openaire-trial).
OPENAIRE_LIVE_ENDPOINTS = {
    "0a26303df1172c2974a",  # Wageningen
    "aeb030e0234929b4830",  # Leiden
    "8dmo9jkujeyhzpu5sk6f",  # Montreal
    "zr8qlro9rnbj2bazpzzj",  # CWI
    "dz4r5qndbjwd5pdjylfa",  # Naturalis
    "4b568bea06eedf698a1",  # Aston (cgi)
    "0e7511e16a13645b5be",  # Aston (perl twin)
}
OPENAIRE_TRIAL_FOLDER = "openaire-trial"
# Feeds whose ListRecords does not reset per-record fields between records (oxjob #2662): a record with no dc:creator
# or dc:description repeats the previous record's in the same response, while GetRecord for the same identifier is
# right. Cairn.info did this to ~180K works (book reviews and front matter credited to another paper's author, with its
# abstract). On these feeds a record whose creator or description list equals the previous record's is fetched again
# with GetRecord. A list that differs from the previous record's is the record's own (943 of 943 checked against
# GetRecord); an equal one was carried about half the time (same author on consecutive chapters is common).
CARRYOVER_ENDPOINTS = {"asswjsx35xuxkrfsyfwn"}  # Cairn.info, oai.cairn.info/oai.php
# Omega-PSIR feeds whose oai_dc puts its fields in the DCMI terms namespace and tells them apart by attributes (year in
# dc:source prefix="date", a points score first in dc:description): omega_psir.normalise rewrites each record into the
# Dublin Core Repo.py reads before it is saved (oxjob #2942). Before it, all 5.3M of the Platform's rows parsed untitled.
OMEGA_PSIR_ENDPOINTS = {
    "xbp2fynxef69uwbyhpnn",  # Polish Platform of Medical Research, ppm.edu.pl/oai
    # oxjob #2939 wave 1 (its University of Opole canary reached repo_items untitled on 5 Dec); the five registered with
    # ready_to_run false until Opole's re-walk passes end to end
    "6irzd58p3gu9h7depurj",  # University of Opole, repo.uni.opole.pl/oai
    "eqllhoxqvyx34r2y81v1",  # Warsaw University of Life Sciences (SGGW), bw.sggw.edu.pl/oai
    "fak05iotao18ujytlwcv",  # Wroclaw University of Environmental and Life Sciences, bazawiedzy.upwr.edu.pl/oai
    "rla44bbywndf2ndvs1m0",  # University of Agriculture in Krakow, repo.urk.edu.pl/oai
    "4yj2eirars8uc4fwxttz",  # SGH Warsaw School of Economics, cris.sgh.waw.pl/oai
    "ntgi5lhuodtpe4r2j5yi",  # Maria Curie-Sklodowska University, bazawiedzy.umcs.pl/oai
}
# The Language Archive (MPI for Psycholinguistics, archive.mpi.nl/oai2), harvested in metadata_prefix cmd: its oai_dc
# names everyone in a recording as a contributor, children and parents beside the researcher, with no roles and no
# session date. language_archive.normalise rewrites each CMD record into the Dublin Core Repo.py reads, with only the
# people the record calls Researcher as creators (oxjob #3749).
LANGUAGE_ARCHIVE_ENDPOINTS = {"vhz35xysfiosw3jk2ihs"}


# Endpoints whose files go under held/<their usual folder>/, which nothing in production reads (a sibling of
# OPENAIRE_TRIAL_FOLDER, which stages oai_openaire feeds the same way). A release copies the records that passed a check
# to the usual folder; the endpoint stays here until its ongoing records pass the same check on their way in.
# Project MUSE (094c7585538cba87263, oxjob #3127) was held from 8 to 18 Dec 2026 and released once walden stopped a MUSE
# record from starting a work on its title alone (it binds by its page's DOI or the location matcher, or waits).
# The Language Archive (vhz35xysfiosw3jk2ihs, oxjob #3749) is held for its first harvest: night A plans every record's
# work from exactly these files (oxjobs work/held_harvest.py), then `la_fold.py release` copies them to repositories/
# and this set goes back to empty, so its daily records land as usual.
HELD_ENDPOINTS = {"vhz35xysfiosw3jk2ihs"}
HELD_S3_FOLDER = "held"


def s3_folder(endpoint):
    """Where an endpoint's harvested files go: its own folder, else its format's, else repositories/<id>; under held/
    while the endpoint is in HELD_ENDPOINTS."""
    if endpoint.id in OWN_S3_FOLDER:
        folder = OWN_S3_FOLDER[endpoint.id]
    elif endpoint.metadata_prefix == "oai_openaire" and endpoint.id not in OPENAIRE_LIVE_ENDPOINTS:
        folder = f"{OPENAIRE_TRIAL_FOLDER}/{endpoint.id}"
    else:
        folder = f"{PREFIX_S3_FOLDER.get(endpoint.metadata_prefix, 'repositories')}/{endpoint.id}"
    return f"{HELD_S3_FOLDER}/{folder}" if endpoint.id in HELD_ENDPOINTS else folder
# Endpoints read from NVA's search API instead of their OAI feed, whose oai_dc names supervisors as contributors and
# no author (nva.py, oxjob #2380). pmh_set holds the NVA instance types; records land as oai_dc under repositories/.
NVA_SEARCH_ENDPOINTS = {"nva_sikt", "nva_sikt_non_thesis"}
# CroRIS (Croatia's research information system, with the CROSBI bibliography) read from its CROSBI API, whose records
# have the whole byline and the DOI that its OAI feed's CERIF lacks (croris.py, oxjob #2941). Records land as oai_dc under
# repositories/.
CRORIS_ENDPOINTS = {"croris_crosbi"}
# RePEc read from its rsync file server: its OAI server has been down since June 2025 (repec.py, oxjob #2571). Records
# land as oai_dc under repositories/.
REPEC_ENDPOINTS = {"8da803012a7aa37d990"}
# Endpoints read from elsewhere in place of OAI ListRecords: their readers walk a window themselves, never in pieces.
API_READ_ENDPOINTS = NVA_SEARCH_ENDPOINTS | CRORIS_ENDPOINTS | REPEC_ENDPOINTS
# Smaller S3 batches where records are big: the buffer holds parsed records, and a HAL TEI record is
# ~26 KB of XML (oxjob #1588).
BATCH_SIZE_BY_ENDPOINT = {"hal_tei": 1000}
# Also start a new S3 file once a batch holds this much XML. HAL re-stamped ~400 big-collaboration papers
# (~4,770 authors, 1.56 MB of TEI each) on 2026-09-13: 1,000 of them would be a ~1.5 GB file, more than
# HalTei.py's parser UDF can return as one value (oxjob #1588, 2026-10-10).
BATCH_BYTES_BY_ENDPOINT = {"hal_tei": 32_000_000}
# The same cap by metadata format: Repo.py's openaire flow parses each file in one Python UDF call, up to 100 files a
# batch, so oai_openaire files stay small (a record is ~3 KB: ~1,300 records a file; oxjob #2429).
BATCH_BYTES_BY_PREFIX = {"oai_openaire": 4_000_000}
# A single record bigger than this is pathological: it goes to oversize/<endpoint id>/YYYY/MM/DD/ on its own,
# never into the endpoint's normal files, and is logged and counted (Jason, 2026-10-10, oxjob #1588). The
# biggest HAL TEI record seen is 1.56 MB.
MAX_RECORD_BYTES_BY_ENDPOINT = {"hal_tei": 16_000_000}
OVERSIZE_S3_FOLDER = "oversize"
# sickle parses each page with lxml in recover mode, which keeps a malformed record as best it can: an element whose
# prefix the feed never declared (MathML in a title) stays a literal 'mml:math' tag, and a record whose oai_dc:dc closes
# early keeps its later dc:* elements outside it, beyond the xmlns:dc. record.raw then carries an unbound prefix and
# save_batch's ElementTree parse refused it ("unbound prefix"): the batch never saved, the walk died at the same record
# every day, and the checkpoint never moved (Project MUSE from Jan 2025, stuck on 2016-09-07; oxjob #3127).
# repair_record_xml moves an early </oai_dc:dc> back to the end of <metadata>, where Walden reads dc:* (ns0:metadata /
# ns1:dc), and declares the known prefixes below on the record's root. A prefix not listed here and declared nowhere in
# the record is not guessed: that record is set aside.
UNDECLARED_PREFIX_NAMESPACES = {
    'dc': 'http://purl.org/dc/elements/1.1/',
    'oai_dc': 'http://www.openarchives.org/OAI/2.0/oai_dc/',
    'dcterms': 'http://purl.org/dc/terms/',
    'mml': 'http://www.w3.org/1998/Math/MathML',
    'jats': 'http://www.ncbi.nlm.nih.gov/JATS1',
    'xlink': 'http://www.w3.org/1999/xlink',
    'xsi': 'http://www.w3.org/2001/XMLSchema-instance',
}
# A record ElementTree still can't parse goes to malformed/<endpoint id>/YYYY/MM/DD/ as JSON lines (identifier, datestamp,
# error, raw), logged and counted, like an oversize record: one bad record must not stop a feed's walk (oxjob #3127).
# More than MAX_UNPARSED_PER_BATCH records and MAX_UNPARSED_SHARE of a batch failing is a broken feed, not a bad record:
# that batch raises as before, so the checkpoint stays put.
MALFORMED_S3_FOLDER = "malformed"
MAX_UNPARSED_PER_BATCH, MAX_UNPARSED_SHARE = 5, 0.1
_TAG_PREFIX_RE = re.compile(r'</?([A-Za-z_][\w.-]*):[A-Za-z_]')
_ATTR_PREFIX_RE = re.compile(r'\s([A-Za-z_][\w.-]*):[A-Za-z_][\w.-]*\s*=\s*["\']')
_DECLARED_PREFIX_RE = re.compile(r'\sxmlns:([A-Za-z_][\w.-]*)\s*=')
# group 1: the first element's attributes, quoted values kept whole
_FIRST_TAG_RE = re.compile(r'\s*<[A-Za-z_][\w.:-]*((?:"[^"]*"|\'[^\']*\'|[^>"\'])*)>')
_DC_CLOSE, _METADATA_CLOSE = '</oai_dc:dc>', '</metadata>'


def _reclose_early_dc(raw):
    """`raw` with an </oai_dc:dc> that dc:* elements follow moved to just before </metadata>; None if there is none."""
    close, end = raw.find(_DC_CLOSE), raw.rfind(_METADATA_CLOSE)
    if close < 0 or end < close or '<dc:' not in raw[close:end]:
        return None
    return raw[:close] + raw[close + len(_DC_CLOSE):end] + _DC_CLOSE + raw[end:]


def declare_missing_prefixes(raw):
    """`raw` with each known prefix it uses that its first element doesn't declare bound on that element, so each is in
    scope everywhere (a declaration further in only covers its own element). None when none is missing, or when a prefix
    is used that is neither known nor declared anywhere in the record."""
    first = _FIRST_TAG_RE.match(raw)
    if not first:
        return None
    used = set(_TAG_PREFIX_RE.findall(raw)) | set(_ATTR_PREFIX_RE.findall(raw))
    missing = used - set(_DECLARED_PREFIX_RE.findall(first.group(1))) - {'xml', 'xmlns'}
    if missing - set(UNDECLARED_PREFIX_NAMESPACES) - set(_DECLARED_PREFIX_RE.findall(raw)):
        return None
    declarations = ''.join(f' xmlns:{p}="{UNDECLARED_PREFIX_NAMESPACES[p]}"'
                           for p in sorted(missing & set(UNDECLARED_PREFIX_NAMESPACES)))
    return raw[:first.start(1)] + declarations + raw[first.start(1):] if declarations else None


def repair_record_xml(raw):
    """record.raw rewritten for the faults above (called only once ElementTree has refused it); None when neither
    applies."""
    reclosed = _reclose_early_dc(raw)
    return declare_missing_prefixes(reclosed or raw) or reclosed


EMPTY_FIRST_HARVEST_MSG = "First harvest (no 'from') returned no records"
# Wall-clock cap on one FIRST harvest (no checkpoint, whole feed). The daily --all-endpoints run
# (100 threads) finished all ~4,600 endpoints in 2h09m on 2026-09-28 and its slowest endpoint took
# 90 min; 6h lets a large new feed finish in one run while keeping a runaway walk from holding a
# worker thread and the dyno for most of the day. Checked after each record and by MySickle before
# every HTTP attempt and retry sleep, so the overrun is at most the one HTTP attempt already in
# flight (plus a <=10s tenacity backoff). Explicit --start-date runs checkpoint as they go and have
# no cap.
FIRST_HARVEST_DEADLINE_SECONDS = 6 * 3600
# Upper bound on a server-sent Retry-After (503/429); it was honoured uncapped.
MAX_RETRY_AFTER_SECONDS = 300


class FirstHarvestDeadline(Exception):
    """A first harvest hit FIRST_HARVEST_DEADLINE_SECONDS; recorded as 'first_harvest_timeout'."""


# A walk still going after this long starts its window again in pieces (walk_in_pieces). On 1 Dec 2026 the slowest
# walk of the daily run that finished took 2.4 h (sciencepress.mnhn.fr, 8,570 s); LA Referencia's never finished.
PIECE_AFTER_SECONDS = 3 * 3600


class WalkTooLong(Exception):
    """A walk passed PIECE_AFTER_SECONDS; harvest() walks the window again in pieces."""


class ListRebuilding(Exception):
    """A WHOLE_LIST_FLOOR host's list is short or still changing: its OAI index is being rebuilt."""


# Shared boto3 S3 client. boto3 clients are thread-safe and expensive to
# construct (event handlers, parsers, credential resolution), so we reuse
# one across all endpoint harvests instead of allocating per-harvest.
_s3_client_lock = threading.Lock()
_s3_client = None


def _get_shared_s3_client():
    global _s3_client
    if _s3_client is None:
        with _s3_client_lock:
            if _s3_client is None:
                _s3_client = boto3.client('s3')
    return _s3_client


# =============================================================================
# DATABASE MODEL
# =============================================================================

class Endpoint(Base):
    """
    Represents an OAI-PMH endpoint that we harvest metadata from.

    LEGACY COLUMNS (not used by current harvester - see module docstring):
      - retry_interval, retry_at, is_core

    CURRENT HEALTH TRACKING:
      - last_health_status, last_health_check, last_response_time, last_error_message
    """
    # oxjob #83.13 (Casey, 2026-09-01): registry table renamed from `endpoint`.
    __tablename__ = "oai_pmh_endpoint"

    id = Column(Text, primary_key=True)
    pmh_url = Column(Text)
    pmh_set = Column(Text)
    last_harvest_started = Column(DateTime)
    last_harvest_finished = Column(DateTime)
    most_recent_date_harvested = Column(DateTime)
    earliest_timestamp = Column(DateTime)
    email = Column(Text)
    error = Column(Text)
    harvest_identify_response = Column(Text)
    harvest_test_recent_dates = Column(Text)
    sample_pmh_record = Column(Text)
    policy_promises_no_submitted = Column(Boolean)
    policy_promises_no_submitted_evidence = Column(Text)
    ready_to_run = Column(Boolean)
    metadata_prefix = Column(Text)
    in_walden = Column(Boolean)

    # LEGACY COLUMNS - DO NOT USE (see module docstring)
    # These are from the old tiering system and are no longer used.
    retry_interval = Column(Interval)  # LEGACY: was for exponential backoff
    retry_at = Column(DateTime)         # LEGACY: was for scheduling retries
    is_core = Column(Boolean)           # LEGACY: was for tiering priority

    # CURRENT HEALTH TRACKING COLUMNS
    last_health_status = Column(Text)     # success, empty, first_harvest_timeout, blocked, timeout, connection_error, malformed, oai_error
    last_health_check = Column(DateTime)  # when we last tested
    last_response_time = Column(Float)    # seconds
    last_error_message = Column(Text)     # details if failed
    last_record_count = Column(BigInteger)  # records retrieved in the attempt stamped by last_health_check (partial on failure); oxjob #804
    fetch_via_zyte = Column(Boolean)      # OAI requests go through the Zyte API (Cloudflare challenge on the direct path); oxjob #1425
    # A walk too long for one run is under way in pieces: the next run resumes exactly at most_recent_date_harvested
    # and keeps walking in pieces; cleared when a walk reaches its end (walk_in_pieces; oxjob #2380/#2627)
    harvest_in_pieces = Column(Boolean)

    def __init__(self, **kwargs):
        super(self.__class__, self).__init__(**kwargs)
        if not self.id:
            self.id = shortuuid.uuid()[0:20].lower()
        if not self.metadata_prefix:
            self.metadata_prefix = 'oai_dc'


# =============================================================================
# STATE MANAGEMENT
# =============================================================================

class StateManager:
    """
    Database operations for endpoints.

    The old tiering methods (get_core_endpoints, get_reliable_non_core_endpoints,
    get_other_endpoints, get_abandoned_endpoints) have been removed. The new
    approach simply harvests all endpoints daily using get_all_harvestable_endpoints().
    """

    @staticmethod
    def get_endpoint(endpoint_id: str, session) -> Optional[Endpoint]:
        """Get a single endpoint by ID."""
        stmt = select(Endpoint).filter_by(id=endpoint_id)
        return session.execute(stmt).scalar_one_or_none()

    @staticmethod
    def update_endpoint_state(state: Endpoint, session):
        """Update an endpoint's state in the database."""
        session.merge(state)
        session.commit()

    @staticmethod
    def get_all_harvestable_endpoints(session, health_statuses=None) -> List[Endpoint]:
        """
        Get all endpoints that should be harvested.

        Criteria:
        - ready_to_run == True
        - in_walden == True (part of OpenAlex pipeline)
        - optionally last_health_status in `health_statuses` (re-run only e.g. the blocked ones)

        Unlike the old tiering system, this returns ALL harvestable endpoints.
        The parallelization handles the load efficiently.

        Uses yield_per() to avoid loading all 6K+ rows into memory at once.
        """
        stmt = select(Endpoint).filter(
            Endpoint.ready_to_run == True,
            Endpoint.in_walden == True
        )
        if health_statuses:
            stmt = stmt.filter(Endpoint.last_health_status.in_(list(health_statuses)))
        stmt = stmt.execution_options(yield_per=500)
        return list(session.execute(stmt).scalars())

    @staticmethod
    def update_health_status(
        endpoint: Endpoint,
        session,
        status: str,
        response_time: float,
        error_message: Optional[str] = None,
        record_count: Optional[int] = None
    ):
        """
        Update endpoint health tracking columns after a harvest attempt.

        Args:
            endpoint: The endpoint to update
            session: Database session
            status: One of 'success', 'empty', 'first_harvest_timeout', 'blocked',
                   'timeout', 'connection_error', 'malformed', 'oai_error'. 'empty' =
                   a first harvest (no checkpoint) that got 0 records;
                   'first_harvest_timeout' = a first harvest that hit its deadline.
            response_time: How long the request took in seconds
            error_message: Error details if status is not 'success'
            record_count: Records retrieved from the feed in this attempt
                   (0 for NoRecordsMatch; partial count on failure; None only
                   when the harvester never got far enough to count). oxjob #804.
        """
        endpoint.last_health_status = status
        endpoint.last_health_check = datetime.now(timezone.utc)
        endpoint.last_response_time = response_time
        endpoint.last_error_message = error_message
        endpoint.last_record_count = record_count
        session.merge(endpoint)
        session.commit()


# =============================================================================
# RATE LIMITING
# =============================================================================

class HostRateLimiter:
    """
    Per-host rate limiting using semaphores.

    Prevents overwhelming any single host with too many concurrent requests.
    Each host gets a semaphore allowing MAX_PER_HOST concurrent connections.
    """

    def __init__(self, max_per_host: int = MAX_PER_HOST):
        self.max_per_host = max_per_host
        self._semaphores = defaultdict(lambda: threading.Semaphore(self.max_per_host),
                                       {host: threading.Semaphore(1) for host in PACED_HOSTS})
        self._lock = threading.Lock()
        # host -> seconds between requests: its PACED_HOSTS pace, or once it has answered 403
        self._slow = {host: seconds for host, (seconds, _) in PACED_HOSTS.items()}
        self._next_slot = {}   # host -> epoch seconds when the next paced request may start
        self._pace_locks = defaultdict(threading.Lock)

    @staticmethod
    def _host(url):
        return urlparse(url).hostname

    def mark_slow(self, url: str, interval: float = SLOW_HOST_INTERVAL) -> float:
        """Pace a host after a 403: first call sets `interval`, each later one doubles it."""
        host = self._host(url)
        with self._lock:
            current = self._slow.get(host)
            cap = max(SLOW_HOST_MAX_INTERVAL, 2 * PACED_HOSTS.get(host, (0, None))[0])
            new = min(max(interval, current * 2), cap) if current else interval
            self._slow[host] = new
            return new

    def is_slow(self, url: str) -> bool:
        with self._lock:
            return self._host(url) in self._slow

    def pace(self, url: str):
        """Before a request: if the host is paced, wait for its next slot (serialises its threads)."""
        host = self._host(url)
        with self._lock:
            interval = self._slow.get(host)
        if not interval:
            return
        with self._pace_locks[host]:
            wait = self._next_slot.get(host, 0) - time()
            if wait > 0:
                sleep(wait)
            self._next_slot[host] = time() + interval

    def get_semaphore(self, url: str) -> threading.Semaphore:
        """Get the semaphore for a URL's host."""
        host = urlparse(url).hostname
        with self._lock:
            return self._semaphores[host]

    @contextmanager
    def limit(self, url: str):
        """Context manager that acquires/releases the host's semaphore."""
        semaphore = self.get_semaphore(url)
        semaphore.acquire()
        try:
            yield
        finally:
            semaphore.release()


# Global rate limiter instance
host_rate_limiter = HostRateLimiter()


# =============================================================================
# THREAD-LOCAL LOGGING
# =============================================================================

thread_local = threading.local()

def get_thread_logger():
    """Get a logger for the current thread."""
    if not hasattr(thread_local, "logger"):
        thread_local.logger = logging.getLogger(f"harvester.{threading.current_thread().name}")
        if not thread_local.logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
            handler.setFormatter(formatter)
            thread_local.logger.addHandler(handler)
            thread_local.logger.setLevel(logging.INFO)
            thread_local.logger.propagate = False
    return thread_local.logger


# =============================================================================
# METRICS LOGGING
# =============================================================================

class MetricsLogger:
    """Logs harvesting metrics at regular intervals."""

    def __init__(self, interval=5):
        self.interval = interval
        self.record_count = 0
        self.start_time = time()
        self.last_datestamp = None
        self.last_url = None
        self.running = False
        self.lock = threading.Lock()
        self.thread = None
        self.total_records = None
        self.logger = get_thread_logger()

    def start(self):
        self.running = True
        self.thread = threading.Thread(target=self._log_metrics)
        self.thread.daemon = True
        self.thread.start()

    def stop(self):
        self.running = False
        if self.thread:
            self.thread.join()

    def increment_count(self):
        with self.lock:
            self.record_count += 1

    def update_datestamp(self, datestamp):
        with self.lock:
            self.last_datestamp = datestamp

    def update_url(self, url):
        with self.lock:
            self.last_url = url

    def _log_metrics(self):
        while self.running:
            with self.lock:
                elapsed_time = time() - self.start_time
                records_per_second = self.record_count / elapsed_time if elapsed_time > 0 else 0
                datestamp = self.last_datestamp or "N/A"
                url = self.last_url or "N/A"
                LOGGER.info(
                    f"Harvested records: {self.record_count} | Total records: {self.total_records} | "
                    f"Speed: {records_per_second:.2f} records/sec | Last Datestamp: {datestamp} | "
                    f"Last URL: {url}")

            sleep(self.interval)


# =============================================================================
# ENDPOINT HARVESTER
# =============================================================================

class EndpointHarvester:
    """Harvests records from a single OAI-PMH endpoint."""

    def __init__(self, endpoint: Endpoint, db_session, batch_size=BATCH_SIZE):
        self.state = endpoint
        self.batch_size = BATCH_SIZE_BY_ENDPOINT.get(endpoint.id, batch_size)
        self.batch_bytes = BATCH_BYTES_BY_ENDPOINT.get(endpoint.id,
                                                       BATCH_BYTES_BY_PREFIX.get(endpoint.metadata_prefix, math.inf))
        self.max_record_bytes = MAX_RECORD_BYTES_BY_ENDPOINT.get(endpoint.id, math.inf)
        # sickle's record.raw re-serializes the record on every read: measure only where a cap is set
        self.measure_bytes = self.batch_bytes != math.inf or endpoint.id in MAX_RECORD_BYTES_BY_ENDPOINT
        self.db = db_session
        self.error = None
        self.metrics = MetricsLogger()
        self.logger = get_thread_logger()
        self.carryover_refetched = self.carryover_failed = 0  # oxjob #2662
        self.records_repaired = self.records_unparsed = 0  # oxjob #3127
        self._list_size = None  # the whole list's size when last read (WHOLE_LIST_FLOOR hosts)
        self.date_format = self.detect_date_format()

    def _adopt_zyte(self):
        """A direct request met a Cloudflare challenge and Zyte took over (oxjob #1425): remember it
        on the endpoint row, persisted by the health update that follows the harvest."""
        if not self.state.fetch_via_zyte:
            self.state.fetch_via_zyte = True
            self.logger.warning(f"Endpoint {self.state.id} now fetches via Zyte ({self.state.pmh_url})")

    def harvest(self, s3_bucket, first=None, last=None):
        """
        Harvest records from the endpoint over the given date range. first=None means a first harvest:
        no 'from' is sent, so the feed returns everything up to last. An endpoint flagged harvest_in_pieces, at a
        WHOLE_LIST_FLOOR host, or a walk still going after PIECE_AFTER_SECONDS, is walked in pieces (walk_in_pieces).
        """
        if isinstance(last, datetime):
            last = last.date()

        self.logger.info(f"Harvesting from {first} to {last} (UTC range)")

        if first is None and urlparse(self.state.pmh_url).hostname in WHOLE_LIST_FLOOR:
            raise ValueError(f"{self.state.pmh_url} rebuilds its OAI index: walk it in pieces from a start date "
                             f"(set most_recent_date_harvested), never as one undated first harvest (oxjob #2380)")

        try:
            self.metrics.start()
            self._check_whole_list()
            with self._get_s3_client() as s3_client:
                in_pieces = self.state.harvest_in_pieces or urlparse(self.state.pmh_url).hostname in WHOLE_LIST_FLOOR
                if first is not None and in_pieces and self.state.id not in API_READ_ENDPOINTS:
                    self.walk_in_pieces(s3_client, s3_bucket, first, last)
                    return
                if isinstance(first, datetime):
                    first = first.date()
                try:
                    self.call_pmh_endpoint(s3_client=s3_client, s3_bucket=s3_bucket, first=first, last=last)
                except WalkTooLong as e:
                    self.logger.warning(f"{e}: walking {self.state.pmh_url} again from {first} in pieces")
                    self.walk_in_pieces(s3_client, s3_bucket, first, last)
        finally:
            self.metrics.stop()

    def walk_in_pieces(self, s3_client, s3_bucket, start, last):
        """Walk from `start` to the end of `last` (or now) one hour at a time, or one day when the feed dates records
        by day, oldest first, saving the end of each finished piece as the checkpoint (it never moves back). A run that
        is cut (Heroku restarts the dyno about daily) loses at most the piece it was in; harvest_in_pieces stays set, so
        the next run resumes exactly there instead of a day earlier, and is cleared when a walk reaches its end.
        oxjob #2380/#2627: LA Referencia listed 5 Oct - 2 Dec 2026 (3.18M records, 2.87M stamped 24 Nov) in no date
        order, so no checkpoint could be saved mid-walk (#2111), and each daily run was cut after ~1M records and
        started again from 5 Oct. Its largest hour holds 297K records, a few hours' walk."""
        paced = PACED_HOSTS.get(urlparse(self.state.pmh_url).hostname)
        step = paced[1] if paced else timedelta(hours=1 if 'T' in self.date_format else 24)
        hourly = step < timedelta(days=1)
        if not isinstance(start, datetime):
            start = datetime(start.year, start.month, start.day)
        start = start.replace(minute=0, second=0, microsecond=0, **({} if hourly else {'hour': 0}))
        end = min(datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0),
                  datetime(last.year, last.month, last.day) + timedelta(days=1))
        if not self.state.harvest_in_pieces:
            self.state.harvest_in_pieces = True
            self._save_state()
        self.logger.info(f"Walking {self.state.pmh_url} from {start} to {end} in pieces of {step}")
        piece_start = start
        while piece_start < end:
            piece_end = min(piece_start + step, end)
            self.call_pmh_endpoint(s3_client, s3_bucket, piece_start, piece_end - timedelta(seconds=1), piece=True)
            self._check_whole_list()  # a piece read during a rebuild is short: it must not become the checkpoint
            if not self.state.most_recent_date_harvested or piece_end > self.state.most_recent_date_harvested:
                self.state.most_recent_date_harvested = piece_end
            self._save_state()
            piece_start = piece_end
        self.state.harvest_in_pieces = False
        self._save_state()
        self.logger.info(f"Checkpoint: {self.state.most_recent_date_harvested} complete (walked in pieces)")

    def _check_whole_list(self):
        """At a WHOLE_LIST_FLOOR host, raise ListRebuilding unless the whole list (no set, no dates) advertises at least the
        host's floor. One ListIdentifiers request, paced like the walk; an answer with no size fails closed too."""
        floor = WHOLE_LIST_FLOOR.get(urlparse(self.state.pmh_url).hostname)
        if floor is None:
            return
        size = self._whole_list_size()
        last, self._list_size = self._list_size, size
        if size is None or size < floor or (last is not None and abs(size - last) > WHOLE_LIST_DRIFT):
            raise ListRebuilding(f"{self.state.pmh_url} lists {size} records (floor {floor}, last read {last}): its OAI index "
                                 f"is being rebuilt; checkpoint left at {self.state.most_recent_date_harvested} (oxjob #2380)")

    def _whole_list_size(self):
        """The completeListSize of the whole list, or None when the answer has none (an OAI error, one short page)."""
        sickle = _get_my_sickle(self.state.pmh_url, fetch_via_zyte=bool(self.state.fetch_via_zyte))
        token = sickle.harvest(verb='ListIdentifiers', metadataPrefix=self.state.metadata_prefix).xml.find(
            './/' + sickle.oai_namespace + 'resumptionToken')
        size = token.attrib.get('completeListSize', '') if token is not None else ''
        return int(size) if size.isdigit() else None

    def _save_state(self):
        self.db.merge(self.state)
        self.db.commit()

    CARRYOVER_TRIES = 3          # GetRecord attempts per suspect record (oxjob #2662)
    CARRYOVER_BACKOFF_S = 2.0    # wait before retry n: 2 s, 4 s

    def _refetch_carried(self, sickle, records):
        """Records of a CARRYOVER_ENDPOINTS feed, each one that may carry the previous record's dc:creator or
        dc:description replaced by its GetRecord copy (oxjob #2662). The comparison is with the previous record as
        listed, so every record of a carried run is caught.
        A deleted record (no metadata) passes through and leaves the comparison as it was: the server may keep its
        fields across it, so the next record is compared with the last record that had metadata. Empty elements
        (<dc:description/>, None or blank in sickle's lists) count as no value, so two empty records are not suspect.
        GetRecord is tried CARRYOVER_TRIES times; a record that still fails keeps the listed copy, logged."""
        prev = None
        for record in records:
            if record.header.deleted:
                yield record
                continue
            md = getattr(record, 'metadata', None) or {}
            cur = tuple(tuple(v for v in (md.get(f) or ()) if v and v.strip()) for f in ('creator', 'description'))
            suspect = prev is not None and any(c and c == p for c, p in zip(cur, prev))
            prev = cur
            if suspect:
                for attempt in range(self.CARRYOVER_TRIES):
                    try:
                        record = sickle.GetRecord(identifier=record.header.identifier,
                                                  metadataPrefix=self.state.metadata_prefix)
                        self.carryover_refetched += 1
                        break
                    except Exception as e:  # noqa: BLE001 - the listed copy is still the best we have
                        if attempt + 1 < self.CARRYOVER_TRIES:
                            sleep(self.CARRYOVER_BACKOFF_S * 2 ** attempt)
                            continue
                        self.carryover_failed += 1
                        self.logger.warning(f"GetRecord failed {self.CARRYOVER_TRIES} times for "
                                            f"{record.header.identifier} (carry-over check): {e}")
            yield record

    def _iter_records_safe(self, records):
        """Iterate over OAI records, skipping any that fail to parse.

        Some OAI endpoints serve records that are not marked as deleted but
        have empty <metadata></metadata> elements (e.g. RWTH Aachen record
        oai:publications.rwth-aachen.de:52515). Sickle's Record.__init__
        calls .getchildren()[0] on the metadata element, which raises
        IndexError and kills the entire harvest. This wrapper catches
        per-record errors so the rest of the batch continues.
        """
        while True:
            try:
                record = next(records)
                yield record
            except StopIteration:
                break
            except (IndexError, AttributeError) as e:
                self.logger.warning(f"Skipping malformed OAI record: {e}")
                continue
            except Exception as e:
                # Re-raise errors that aren't record-parsing issues
                # (e.g. network errors, OAI protocol errors)
                if 'list index out of range' in str(e):
                    self.logger.warning(f"Skipping malformed OAI record: {e}")
                    continue
                raise

    def call_pmh_endpoint(self, s3_client, s3_bucket, first, last, piece=False):
        """piece=True: one piece of walk_in_pieces, which saves the checkpoint itself; this call saves none, never
        walks undated, and is never switched to pieces."""
        args = {
            'metadataPrefix': self.state.metadata_prefix,
        }

        # No 'from' on a first harvest. Identify's earliestDatestamp is not a safe
        # lower bound: figshare advertises 1800-01-01 and answers noRecordsMatch for
        # it; DSpace 7 advertises its last reindex time, so the window starts after
        # every record it has. Both left new endpoints at 0 records forever.
        #
        # A first harvest walks the whole feed, and feeds are not always in datestamp
        # order (figshare is newest-first). A mid-walk checkpoint would then land near
        # the newest date and a failed run would skip everything older on the next day.
        # So a first harvest persists no checkpoint until the walk completes, and then
        # writes the max datestamp it saw. A failed first harvest restarts from scratch.
        #
        # No 'until' on a first harvest either (oxjob #832). Some DSpace feeds keep a broken date index:
        # they serve every record to an undated ListRecords but answer any date argument with
        # noRecordsMatch (UCA riuca, Volyn evnuir) or a small recent subset (RepositorioTEC: 2,000 of
        # 11,917), so a first harvest bounded by 'until' got 0 records and the endpoint stayed empty.
        # The final checkpoint is capped at 'last' below, so a record stamped today (or a future-dated
        # one) can't move it past where the next daily run starts.
        first_harvest = first is None
        max_date_key = None
        min_date_key = None
        deadline = time() + FIRST_HARVEST_DEADLINE_SECONDS if first_harvest else None
        switch_at = (None if first_harvest or piece or self.state.id in API_READ_ENDPOINTS
                     else time() + PIECE_AFTER_SECONDS)
        iterated_before = self.metrics.record_count
        self.metrics.total_records = None  # a piece's completeListSize, never the previous piece's
        if not first_harvest:
            args['from'] = format_oai_datestamp(first, self.date_format)
            args['until'] = format_oai_datestamp(last, self.date_format)

        if self.state.pmh_set:
            args["set"] = self.state.pmh_set

        self.logger.info(f"OAI-PMH request parameters: {args}")

        # oxjob #2111: PMC lists a window in no datestamp order (2025-11-10, -12, -11, -09 ...) and mixes
        # in records stamped months before 'from'. A mid-walk checkpoint then jumped to the newest date
        # seen, and when the walk died the older records it hadn't reached were skipped for good: 411K
        # PMC articles, all free to read, never reached OpenAlex. So checkpoint mid-walk only while the
        # feed has stayed in order, and on an error after any step back put the checkpoint back where
        # this run found it: the next run re-walks the window and nothing is lost.
        in_order = True
        prev_date_key = None
        start_checkpoint = self.state.most_recent_date_harvested
        # Records whose header has no datestamp are kept, filed under the window's last day, and left
        # out of the order and checkpoint logic. PMC served oai:pubmedcentral.nih.gov:13700003 with an
        # empty <datestamp>, and every run that reached it died ("argument of type 'NoneType' is not
        # iterable"), every other day in Nov 2026.
        undated = []
        undated_key = (last.date() if isinstance(last, datetime) else last or datetime.now(timezone.utc).date()).isoformat()
        keep_from, skipped_old = None, 0  # set when the server refuses date filters (oxjob #2626)

        try:
            if self.state.id in NVA_SEARCH_ENDPOINTS:
                records = nva.NvaRecords(self.state.pmh_set, first=first, last=None if first_harvest else last,
                                         deadline=deadline, deadline_error=FirstHarvestDeadline)
                self.metrics.total_records = records.total
            elif self.state.id in CRORIS_ENDPOINTS:
                records = croris.CrorisRecords(first=first, last=None if first_harvest else last,
                                               deadline=deadline, deadline_error=FirstHarvestDeadline)
                self.metrics.total_records = records.total
            elif self.state.id in REPEC_ENDPOINTS:
                records = repec.RepecRecords(first=first, last=last)
                self.metrics.total_records = records.total
            else:
                my_sickle = _get_my_sickle(self.state.pmh_url, metrics_logger=self.metrics,
                                           fetch_via_zyte=bool(self.state.fetch_via_zyte),
                                           on_zyte_adopted=self._adopt_zyte)
                my_sickle.deadline = deadline  # MySickle stops retrying/sleeping past it
                try:
                    records = self._make_oai_request(my_sickle, **args)
                except DATE_REFUSAL_ERRORS:
                    # oxjob #2626: some servers refuse any 'from' or 'until' (many OJS: 500; some: 403) yet serve the
                    # same list undated. Walk it undated, keep records dated from 'first' on, and checkpoint only when
                    # the walk completes (an undated walk is in no date order).
                    no_dates = {k: v for k, v in args.items() if k not in ('from', 'until')}
                    if first_harvest or piece or not self._answers_without_dates(my_sickle, no_dates):
                        raise
                    self.logger.warning(f"{self.state.pmh_url} refuses date filters: walking it undated, "
                                        f"keeping records dated {first} or later")
                    args, keep_from, in_order = no_dates, first.isoformat(), False
                    records = self._make_oai_request(my_sickle, **args)

                if hasattr(records._items, 'oai_response'):
                    resumption_token_element = records._items.oai_response.xml.find(
                        './/' + records._items.sickle.oai_namespace + 'resumptionToken')
                    if resumption_token_element is not None:
                        complete_list_size = resumption_token_element.attrib.get('completeListSize')
                        if complete_list_size:
                            self.metrics.total_records = int(complete_list_size)
                            self.logger.info(f"Total records to harvest: {self.metrics.total_records}")
                if keep_from:
                    self.metrics.total_records = None  # the whole list's size, not what this window keeps

            # Group records by date
            records_by_date = {}
            bytes_by_date = {}
            batch_counters = {}
            current_date_processing = None
            records_saved = 0
            records_set_aside = 0

            # API readers (nva.py, croris.py, repec.py) are generators: one that raises is finished, and _iter_records_safe
            # would skip the error as one malformed record and then read the end of the feed (oxjob #2941).
            listed = records if self.state.id in API_READ_ENDPOINTS else self._iter_records_safe(records)
            if self.state.id in CARRYOVER_ENDPOINTS:
                listed = self._refetch_carried(my_sickle, listed)
            for record in listed:
                if keep_from and (record.header.datestamp or '9999')[:10] < keep_from:
                    skipped_old += 1
                    continue
                self.metrics.increment_count()
                self.metrics.update_datestamp(record.header.datestamp)

                datestamp = record.header.datestamp
                if not datestamp:
                    undated.append(record)
                    self.logger.warning(f"No datestamp on {record.header.identifier}: filed under {undated_key}")
                    continue
                date_key = datestamp.split('T')[0] if 'T' in datestamp else datestamp
                if prev_date_key is not None and date_key < prev_date_key:
                    if in_order:
                        self.logger.info(f"Feed out of datestamp order ({prev_date_key} then {date_key}): "
                                         f"no more mid-walk checkpoints this run")
                    in_order = False
                prev_date_key = date_key
                if max_date_key is None or date_key > max_date_key:
                    max_date_key = date_key
                if min_date_key is None or date_key < min_date_key:
                    min_date_key = date_key

                # Checkpoint when date changes.
                #
                # This MUST fire on any change, not just an increase. A feed that returns
                # records out of datestamp order (OpenEdition does: 2026-09-14, then 09-09,
                # then 09-11 ...) leaves the bucket for every date we step *down* from open,
                # and the final cleanup below used to write only the single date we happened
                # to end on -- silently dropping 20% of a 113,872-record walk while still
                # exiting 0 with "0 malformed, 0 OAI errors" (oxjob #1118, 2026-09-16).
                # On an ordered feed dates only ever increase, so `!=` is a no-op there.
                if current_date_processing and date_key != current_date_processing:
                    if current_date_processing in records_by_date and records_by_date[current_date_processing]:
                        records_saved += len(records_by_date[current_date_processing])
                        self.save_batch(s3_client, s3_bucket, batch_counters[current_date_processing],
                                        records_by_date[current_date_processing], current_date_processing)
                    # Drop the finished date's entries entirely so the dicts
                    # don't grow unbounded for endpoints walking through
                    # years of historical dates.
                    records_by_date.pop(current_date_processing, None)
                    bytes_by_date.pop(current_date_processing, None)
                    batch_counters.pop(current_date_processing, None)

                    checkpoint_dt = parse_datestamp(current_date_processing)
                    if in_order and not first_harvest and not piece and (not self.state.most_recent_date_harvested or checkpoint_dt > self.state.most_recent_date_harvested):
                        self.state.most_recent_date_harvested = checkpoint_dt
                        self.db.merge(self.state)
                        self.db.commit()
                        self.logger.info(f"Checkpoint: {current_date_processing} complete")

                current_date_processing = date_key

                if date_key not in records_by_date:
                    records_by_date[date_key] = []
                    bytes_by_date[date_key] = 0
                    batch_counters[date_key] = 1

                record_bytes = len(record.raw) if self.measure_bytes else 0
                if record_bytes > self.max_record_bytes:
                    self.save_batch(s3_client, s3_bucket, 1, [record], date_key,
                                    folder=f"{OVERSIZE_S3_FOLDER}/{self.state.id}")
                    self.logger.warning(f"Oversize record {record.header.identifier} ({record_bytes:,} bytes of XML) "
                                        f"set aside under {OVERSIZE_S3_FOLDER}/{self.state.id}/")
                    records_set_aside += 1
                    continue

                records_by_date[date_key].append(record)
                bytes_by_date[date_key] += record_bytes

                if len(records_by_date[date_key]) >= self.batch_size or bytes_by_date[date_key] >= self.batch_bytes:
                    records_saved += len(records_by_date[date_key])
                    self.save_batch(s3_client, s3_bucket, batch_counters[date_key],
                                    records_by_date[date_key], date_key)
                    records_by_date[date_key] = []
                    bytes_by_date[date_key] = 0
                    batch_counters[date_key] += 1

                # Checked after the record is buffered, so it is counted and saved. Raised inside
                # the try: the except below saves the open bucket to S3, and first_harvest keeps
                # it from writing a checkpoint.
                if deadline is not None and time() > deadline:
                    raise FirstHarvestDeadline("deadline reached between records")
                if switch_at is not None and not keep_from and time() > switch_at:
                    raise WalkTooLong(f"Walk still going after {PIECE_AFTER_SECONDS // 3600} h "
                                      f"({self.metrics.record_count - iterated_before} records)")

            # Final cleanup -- sweep EVERY bucket still open, not just the current date.
            # The `!=` flush above should leave at most one, but an early break or a future
            # change to the flush rule must not be able to resurrect the silent drop.
            for leftover_date in sorted(records_by_date):
                if records_by_date[leftover_date]:
                    records_saved += len(records_by_date[leftover_date])
                    self.save_batch(s3_client, s3_bucket,
                                    batch_counters.get(leftover_date, 1),
                                    records_by_date[leftover_date], leftover_date)
            if undated:
                # shortcut: one file however many; fine while undated records stay a handful a run
                records_saved += len(undated)
                self.save_batch(s3_client, s3_bucket, 1, undated, undated_key)
                self.logger.warning(f"Saved {len(undated)} record(s) with no datestamp under {undated_key}")

            iterated = self.metrics.record_count - iterated_before  # this call's; metrics count a walk's pieces together
            if keep_from:
                self.logger.info(f"Undated walk: kept {iterated}, skipped {skipped_old} dated before {keep_from}")
            if self.carryover_refetched or self.carryover_failed:
                self.logger.info(f"Carry-over check: {self.carryover_refetched} records fetched again with GetRecord, "
                                 f"{self.carryover_failed} failed (kept as listed) for {self.state.pmh_url}")
            if self.records_repaired or self.records_unparsed:
                self.logger.warning(
                    f"Malformed XML: repaired {self.records_repaired} record(s); set aside "
                    f"{self.records_unparsed} unparseable under s3://{s3_bucket}/{MALFORMED_S3_FOLDER}/{self.state.id}/ "
                    f"for {self.state.pmh_url}")

            # Reconcile: record_count counts records ITERATED, which is what made the drop
            # above invisible for as long as it existed. Compare against what we actually
            # wrote, and against the feed's own completeListSize when it gave us one.
            # Set-aside records are stored (under oversize/), so they count as accounted for, not lost.
            accounted = records_saved + records_set_aside
            if records_set_aside:
                self.logger.warning(
                    f"Oversize: set aside {records_set_aside} of {iterated} records "
                    f"(> {self.max_record_bytes:,} bytes of XML each) under "
                    f"s3://{s3_bucket}/{OVERSIZE_S3_FOLDER}/{self.state.id}/ for {self.state.pmh_url}")
            if accounted != iterated:
                self.logger.warning(
                    f"Record loss: iterated {iterated}, saved {records_saved}, set aside "
                    f"{records_set_aside} ({iterated - accounted} unsaved) for {self.state.pmh_url}")
            if self.metrics.total_records and accounted < self.metrics.total_records:
                self.logger.warning(
                    f"Short harvest: feed advertised {self.metrics.total_records}, "
                    f"saved {records_saved} + set aside {records_set_aside} for {self.state.pmh_url}")
                # a few records re-stamped out of the window while it is read are normal (5 of 358K on 3 Dec, oxjob #2380)
                short = self.metrics.total_records - accounted
                if urlparse(self.state.pmh_url).hostname in WHOLE_LIST_FLOOR and short > max(20, accounted // 100):
                    raise ListRebuilding(f"{self.state.pmh_url}: read {accounted} of the {self.metrics.total_records} "
                                         f"records its list advertised from {first} to {last} (oxjob #2380)")

            # First harvest: the walk completed, so the max datestamp seen is safe. Any other completed
            # walk covered every record up to 'last'; on an ordered feed the last date walked says so too.
            if first_harvest:
                final_date = min(max_date_key, last.isoformat()[:10]) if max_date_key else None
            elif in_order:
                final_date = current_date_processing
            else:
                final_date = last.isoformat()
            if final_date and not piece:
                checkpoint_dt = parse_datestamp(final_date)
                if not self.state.most_recent_date_harvested or checkpoint_dt > self.state.most_recent_date_harvested:
                    self.state.most_recent_date_harvested = checkpoint_dt
                    self.db.merge(self.state)
                    self.db.commit()
                    self.logger.info(f"Checkpoint: {final_date} complete (final)")

        except NoRecordsMatch:
            self.logger.info(f"No records found for {self.state.pmh_url} with args {args}")

        except Exception as e:
            if not isinstance(e, WalkTooLong):
                self.state.error = f"Error harvesting records: {str(e)}"

            # Save partial progress before raising
            # This ensures we don't re-harvest dates we've already completed
            try:
                # Save any pending records for the current date
                if 'current_date_processing' in dir() and current_date_processing:
                    if 'records_by_date' in dir() and records_by_date.get(current_date_processing):
                        batch_num = batch_counters.get(current_date_processing, 1)
                        self.save_batch(s3_client, s3_bucket, batch_num,
                                        records_by_date[current_date_processing], current_date_processing)
                        self.logger.info(f"Saved partial batch for {current_date_processing} before error")

                if undated:
                    self.save_batch(s3_client, s3_bucket, 1, undated, undated_key)
                    self.logger.info(f"Saved {len(undated)} record(s) with no datestamp before error")

                if piece:
                    pass  # walk_in_pieces leaves the checkpoint at the end of the last finished piece
                elif not first_harvest and not in_order:
                    # The walk stepped back in date, so records older than any checkpoint written
                    # this run may still be unread: put it back where this run found it (oxjob #2111).
                    # A None start (a manual --start-date run on a never-checkpointed endpoint) is left
                    # alone: None would turn the next run into a whole-feed first harvest.
                    if start_checkpoint is not None and self.state.most_recent_date_harvested != start_checkpoint:
                        self.state.most_recent_date_harvested = start_checkpoint
                        self.db.merge(self.state)
                        self.db.commit()
                        self.logger.info(f"Out-of-order walk failed: checkpoint back to {start_checkpoint.date()}")
                elif 'current_date_processing' in dir() and current_date_processing:
                    # Update checkpoint to last completed date (one before current)
                    # We don't checkpoint the current date since it may be incomplete.
                    # Never on a first harvest: its walk order is unknown (see above).
                    checkpoint_dt = parse_datestamp(current_date_processing) - timedelta(days=1)
                    if not first_harvest and checkpoint_dt > datetime(2000, 1, 1):
                        if not self.state.most_recent_date_harvested or checkpoint_dt > self.state.most_recent_date_harvested:
                            self.state.most_recent_date_harvested = checkpoint_dt
                            self.db.merge(self.state)
                            self.db.commit()
                            self.logger.info(f"Saved checkpoint at {checkpoint_dt.date()} before error")
            except Exception as save_error:
                self.logger.warning(f"Failed to save partial progress: {save_error}")

            if isinstance(e, FirstHarvestDeadline):
                raise FirstHarvestDeadline(
                    f"First harvest stopped at the {FIRST_HARVEST_DEADLINE_SECONDS // 3600}h deadline ({e}) after "
                    f"{self.metrics.record_count} records (datestamps {min_date_key} to {max_date_key}); "
                    f"no checkpoint written. Recover by hand with an explicit window, which checkpoints "
                    f"as it goes: python repositories.py --endpoint-id {self.state.id} --start-date YYYY-MM-DD") from e
            raise

    @tenacity.retry(
        stop=tenacity.stop_after_attempt(3),
        wait=tenacity.wait_exponential(multiplier=1, min=4, max=10),
        retry=tenacity.retry_if_exception_type((BotoCoreError, ClientError)),
        before=tenacity.before_log(LOGGER, logging.INFO),
        after=tenacity.after_log(LOGGER, logging.INFO),
        reraise=True
    )
    def save_batch(self, s3_client, s3_bucket, batch_number, records, date_key, folder=None):
        """Save a batch of records to S3, under the endpoint's folder unless `folder` is given."""
        try:
            date_path = self.get_datetime_path(date_key)

            # oxjob #1118: hash the record bodies as well as their identifiers. Keying on
            # identifiers alone made a re-harvest a no-op whenever a provider rewrote a
            # record's content without moving its datestamp -- the key matched, head_object
            # skipped, and the correction never landed. Cairn has been doing that for years
            # (DOIs, live URLs and access rights all added under frozen 2021 datestamps).
            # Identical content still skips; changed content now lands at a new key, which
            # is what Auto Loader needs to see it (overwriting a path does not re-trigger it).
            record_ids = sorted([r.header.identifier for r in records])
            record_bodies = sorted(str(r.raw) for r in records)
            # oxjob #2942: on an Omega-PSIR endpoint the oai_dc (fields in the DCMI terms namespace, told apart by
            # attributes) is rewritten into the plain Dublin Core Repo.py reads; the rewrite's version joins the hash
            # so batches saved before it are written again rather than skipped.
            rewrite = self.state.id in OMEGA_PSIR_ENDPOINTS
            # oxjob #3749: The Language Archive's CMD rewritten the same way, with its own version in the hash.
            rewrite_cmd = self.state.id in LANGUAGE_ARCHIVE_ENDPOINTS
            version = omega_psir.VERSION if rewrite else language_archive.VERSION if rewrite_cmd else ""
            content_hash = hashlib.md5(
                ("".join(record_ids) + "".join(record_bodies) + version).encode()
            ).hexdigest()[:12]
            if folder is None:
                folder = s3_folder(self.state)
            object_key = f"{folder}/{date_path}/{content_hash}.xml.gz"

            try:
                s3_client.head_object(Bucket=s3_bucket, Key=object_key)
                self.logger.info(f"Skipping existing batch: {object_key}")
                return date_key
            except ClientError as e:
                if e.response['Error']['Code'] != '404':
                    raise

            root = ET.Element('oai_records')
            if rewrite_cmd:  # which rewrite wrote these records, for a check before they are released (oxjob #3749)
                root.set('rewrite', language_archive.VERSION)
            unparsed = []

            for record in records:
                try:
                    record_elem = self._record_element(record)
                except (ParseError, DefusedXmlException) as e:
                    unparsed.append((record, e))
                    continue
                if rewrite:
                    omega_psir.normalise(record_elem)
                elif rewrite_cmd:
                    language_archive.normalise(record_elem)
                root.append(record_elem)

            if unparsed:
                if len(unparsed) > max(MAX_UNPARSED_PER_BATCH, MAX_UNPARSED_SHARE * len(records)):
                    raise unparsed[0][1]  # a broken feed, not a bad record: stop as before, checkpoint unmoved
                self._set_aside_unparsed(s3_client, s3_bucket, unparsed, date_path, content_hash)
                if len(root) == 0:
                    return date_key

            xml_content = ET.tostring(root, encoding='unicode', method='xml')
            compressed_content = gzip.compress(xml_content.encode('utf-8'))

            metadata = {
                'record_count': str(len(root)),
                'content_hash': content_hash,
                'timestamp': datetime.now(timezone.utc).isoformat()
            }

            s3_client.put_object(
                Bucket=s3_bucket,
                Key=object_key,
                Body=compressed_content,
                ContentType='application/x-gzip',
                Metadata=metadata
            )

            self.logger.info(f"Uploaded batch {batch_number} to {object_key}")
            return date_key

        except Exception as e:
            LOGGER.exception(f"Error saving batch {batch_number}")
            self.state.error = f"Error saving batch: {str(e)}"
            raise

    def _record_element(self, record):
        """The record parsed for its batch file, through repair_record_xml when ElementTree refuses it as listed. Raises
        the parse error when it can't be repaired (save_batch sets the record aside)."""
        try:
            return DefusedET.fromstring(record.raw)
        except ParseError as e:
            repaired = repair_record_xml(record.raw)
            if repaired is None:
                raise
            self.logger.info(f"Repairing record {record.header.identifier} ({e})")
        elem = DefusedET.fromstring(repaired)
        self.records_repaired += 1
        return elem

    def _set_aside_unparsed(self, s3_client, s3_bucket, unparsed, date_path, content_hash):
        """Store (record, error) pairs ElementTree can't parse under malformed/<endpoint id>/ (MALFORMED_S3_FOLDER), one
        JSON line each: identifier, datestamp, error, raw."""
        key = f"{MALFORMED_S3_FOLDER}/{self.state.id}/{date_path}/{content_hash}.jsonl.gz"
        lines = (json.dumps({"identifier": r.header.identifier, "datestamp": r.header.datestamp, "error": str(e),
                             "raw": str(r.raw)}, ensure_ascii=False) for r, e in unparsed)
        s3_client.put_object(Bucket=s3_bucket, Key=key, ContentType='application/x-gzip',
                             Body=gzip.compress(("\n".join(lines) + "\n").encode('utf-8')),
                             Metadata={'record_count': str(len(unparsed)), 'content_hash': content_hash})
        self.records_unparsed += len(unparsed)
        self.logger.warning(f"Set aside {len(unparsed)} unparseable record(s) under {key} for {self.state.pmh_url}")

    @contextmanager
    def _get_s3_client(self):
        yield _get_shared_s3_client()

    def detect_date_format(self):
        """Detect if the repository requires a full timestamp format or just 'YYYY-MM-DD'."""
        if self.state.id in REPEC_ENDPOINTS:
            return '%Y-%m-%d'  # its OAI server is down: nothing to ask
        try:
            my_sickle = _get_my_sickle(self.state.pmh_url, timeout=(10, READ_TIMEOUT),
                                       fetch_via_zyte=bool(self.state.fetch_via_zyte),
                                       on_zyte_adopted=self._adopt_zyte)
            identify = my_sickle.Identify()
            earliest = identify.earliestDatestamp

            if 'T' in earliest:
                self.logger.info("Repository supports full timestamp format 'YYYY-MM-DDTHH:MM:SSZ'")
                return '%Y-%m-%dT%H:%M:%SZ'
            else:
                self.logger.info("Repository supports date-only format 'YYYY-MM-DD'")
                return '%Y-%m-%d'
        except Exception as e:
            LOGGER.warning(f"Unable to determine date format; defaulting to 'YYYY-MM-DD': {e}")
            return '%Y-%m-%d'

    def _validate_record(self, record: str) -> bool:
        if not record.strip():
            LOGGER.warning("Empty record found")
            return False

        try:
            DefusedET.fromstring(record)
            return True
        except ParseError as e:
            LOGGER.warning(f"Invalid XML record: {str(e)}")
            return False

    def get_earliest_datestamp(self):
        if not self.state.pmh_url:
            LOGGER.warning("No PMH URL provided, returning default date")
            return datetime(2000, 1, 1)

        try:
            my_sickle = _get_my_sickle(self.state.pmh_url, timeout=(10, READ_TIMEOUT),
                                       fetch_via_zyte=bool(self.state.fetch_via_zyte),
                                       on_zyte_adopted=self._adopt_zyte)
            identify = my_sickle.Identify()
            earliest = identify.earliestDatestamp

            if earliest:
                try:
                    if 'T' in earliest:
                        return datetime.strptime(earliest, '%Y-%m-%dT%H:%M:%SZ')
                    else:
                        return datetime.strptime(earliest, '%Y-%m-%d')
                except ValueError:
                    LOGGER.warning(f"Could not parse earliest datestamp: {earliest}")
                    return datetime(2000, 1, 1)
            else:
                LOGGER.warning("No earliest datestamp found in Identify response")
                return datetime(2000, 1, 1)

        except Exception as e:
            LOGGER.error(f"Error getting earliest datestamp: {str(e)}")
            return datetime(2000, 1, 1)

    def get_datetime_path(self, date_key):
        """Get the date path for S3 storage from a date string (YYYY-MM-DD)"""
        dt = parse_datestamp(date_key)
        return f"{dt.year:04d}/{dt.month:02d}/{dt.day:02d}"

    @tenacity.retry(
        stop=tenacity.stop_after_attempt(3),
        wait=tenacity.wait_exponential(multiplier=1, min=4, max=10),
        retry=tenacity.retry_if_exception_type(requests.exceptions.RequestException),
        # Re-raise the last real exception, not tenacity.RetryError: classify_error and
        # last_error_message need the HTTP status (oxjob #1425 H1: 159 OJS rows read
        # "RetryError[... HTTPError]" and every 403 WAF block was filed as connection_error).
        reraise=True,
        before=tenacity.before_log(LOGGER, logging.INFO),
        after=tenacity.after_log(LOGGER, logging.INFO)
    )
    def _answers_without_dates(self, sickle, params):
        """One ListRecords request without from/until and without retries: does the feed answer it? (oxjob #2626)"""
        url = oai_get_url(sickle.endpoint, dict(verb='ListRecords', **params))
        try:
            if sickle.fetch_via_zyte and zyte_available():
                r = zyte_get(url, {'User-Agent': USER_AGENT})
            else:
                r = _tls_tolerant_request('get', url, headers=sickle.request_headers(), **sickle.request_args)
        except Exception:  # noqa: BLE001 - any failure means "no": the dated error stands
            return False
        return r.status_code == 200 and b'<OAI-PMH' in (r.content or b'')[:20000]

    def _make_oai_request(self, sickle, **kwargs):
        """Wrapper for OAI-PMH requests with retry logic"""
        return sickle.ListRecords(**kwargs)


# =============================================================================
# SICKLE OAI-PMH CLIENT CUSTOMIZATIONS
# =============================================================================

class MyOAIItemIterator(OAIItemIterator):
    _seen = 0  # records on the pages read so far
    _bad_pages = 0  # pages that answered HTTP 500
    _lost = ()      # identifiers of the records on them the server can't serve
    _joined = None  # the current token came from ListIdentifiers: the identifiers it gives there (_read_bad_ojs_page)

    def _next_response(self):
        """A list that answers noRecordsMatch on a resumption token before it has given the completeListSize it advertised
        was lost part-way (Theseus did at 276,500 of 358,280 while rebuilding its OAI index, 3 Dec 2026, oxjob #2380), and
        call_pmh_endpoint would read it as the end. Paced hosts raise; other hosts log a warning and keep the old reading.
        shortcut: warn-only elsewhere until the logs show how many hosts end a whole list this way; then raise everywhere."""
        token = self.resumption_token
        size = token.complete_list_size if token is not None else None
        if size and str(size).isdigit():  # count only lists that advertise a size: nothing to compare with otherwise
            self._seen += len(self.oai_response.xml.findall('.//' + self.sickle.oai_namespace + self.element))
        joined, self._joined = self._joined, None
        try:
            super()._next_response()
            if joined:
                self._check_join(joined, int(size))
        except requests.exceptions.HTTPError as e:
            if getattr(e.response, 'status_code', None) != 500 or not (self._read_bad_page() or self._read_bad_ojs_page()):
                raise
        except NoRecordsMatch:
            # overlaps call_pmh_endpoint's "Short harvest" warning; once the warn-only logs settle, make them one check
            if not (size and str(size).isdigit() and self._seen < int(size)):
                raise
            host = urlparse(self.sickle.endpoint).hostname
            msg = f"{host}: noRecordsMatch on a resumption token after {self._seen} of {size} listed records (lost list)"
            if host in PACED_HOSTS or joined:
                raise requests.exceptions.ConnectionError(msg) from None
            logging.getLogger("harvester.lost_list").warning(msg + "; read as the end (oxjob #2380)")
            raise

    def _read_bad_page(self):
        """The page at the current DSpace offset token answers HTTP 500 (see OFFSET_TOKEN_RE): list its identifiers, which
        needs no metadata, read each record with GetRecord, leave out (and log) the few that fail too, and go on at the next
        page. False: not such a page, or anything that looks like a failing server; the caller raises, and the next run
        starts from the old checkpoint. A finished walk moves the checkpoint past what it left out, so when in doubt, fail."""
        bad = self.resumption_token
        match = OFFSET_TOKEN_RE.match((bad.token or '') if bad else '')
        if (not match or self.verb != 'ListRecords' or self._bad_pages >= MAX_BAD_PAGES
                or not str(bad.complete_list_size or '').isdigit()):
            return False
        self._bad_pages += 1
        prefix, offset, size = match.group(1), int(match.group(2)), int(bad.complete_list_size)
        where = f"{self.sickle.endpoint} at offset {offset} of {size}"
        ns = './/' + self.sickle.oai_namespace
        try:
            page = self.sickle.harvest(verb='ListIdentifiers', resumptionToken=bad.token)
        except requests.exceptions.HTTPError as e:
            if getattr(e.response, 'status_code', None) != 500:
                raise
            return False
        identifiers = [h.findtext(self.sickle.oai_namespace + 'identifier') for h in page.xml.iterfind(ns + 'header')]
        after = offset + len(identifiers)
        token = page.xml.find(ns + 'resumptionToken')
        if (not identifiers or after > size or token is None or token.get('completeListSize') != bad.complete_list_size
                or (token.text or '') != (f"{prefix}{after}" if after < size else '')
                or int(token.get('cursor') or -1) <= int(bad.cursor or 0)):  # bad.cursor is the page before's
            return False  # an OAI error, a page read before, or a list that doesn't go on where this one should

        return self._read_one_by_one(page, identifiers, MAX_LOST_ON_A_PAGE, f"{where} answers HTTP 500", "oxjob #2207")

    def _read_one_by_one(self, page, identifiers, most, what, job):
        """GetRecord each of the identifiers, give out the records, and go on from the identifier list `page`'s token. False,
        with nothing changed, when the server can't serve more than `most` of them, or may be down."""
        records, lost = {}, []
        for identifier in identifiers:
            record = self._get_record(identifier)
            if record is not None:
                records[identifier] = record
                continue
            lost.append(identifier)
            if len(lost) > most or len(self._lost) + len(lost) > MAX_LOST_ON_A_WALK:
                return False
        if lost:  # was it the records, or a server down for a minute? Ask again, then for a record it has already served
            served = next((i for i in [*records, *self._ids(self.oai_response)] if i and i not in self._lost), None)
            for identifier in lost:
                record = self._get_record(identifier)
                if record is not None:
                    records[identifier] = record
            lost = [identifier for identifier in lost if identifier not in records]
            if lost and (served is None or self._get_record(served) is None):
                return False
        items = [records[identifier] for identifier in identifiers if identifier in records]
        self._lost += tuple(lost)
        self.oai_response = page
        self.resumption_token = self._get_resumption_token()
        self._items = iter(items)
        self._seen += len(identifiers)  # the page's own count is of <record>, and an identifier list has none
        LOGGER.warning(f"Bad page: {what}: read {len(items)} of {len(identifiers)} records one by "
                       f"one; left out {len(lost)} the server can't serve: {', '.join(lost)} ({job})")
        return True

    def _get_record(self, identifier):
        """The <record> element GetRecord answers with, or None when the server says it can't serve it: HTTP 500 or an OAI
        error. Any other answer fails the walk."""
        ns = './/' + self.sickle.oai_namespace
        try:
            answer = self.sickle.harvest(verb='GetRecord', identifier=identifier,
                                         metadataPrefix=self.params.get('metadataPrefix')).xml
        except requests.exceptions.HTTPError as e:
            if getattr(e.response, 'status_code', None) != 500:
                raise
            return None
        if answer.find(ns + 'error') is not None:
            return None
        record = answer.find(ns + self.element)
        if record is None or record.findtext(ns + 'identifier') != identifier:
            raise requests.exceptions.ConnectionError(f"{self.sickle.endpoint}: GetRecord of {identifier} gave another record, "
                                                      f"or none (oxjob #4026)")
        return record

    def _ids(self, response):
        """The identifiers on a list page of either verb, in order."""
        ns = self.sickle.oai_namespace
        return [h.findtext(ns + 'identifier') for h in response.xml.iterfind('.//' + ns + 'header')]

    def _read_bad_ojs_page(self):
        """_read_bad_page for OJS (see OJS_TOKEN_RE): walk ListIdentifiers with this walk's own arguments to the page that holds
        the place this walk has reached, read the identifiers from there to that page's end one by one, and go on by pages
        from its token. False unless both lists have the same size and agree on the page before that place."""
        bad = self.resumption_token
        size = str(bad.complete_list_size or '') if bad else ''
        if (not bad or not OJS_TOKEN_RE.match(bad.token or '') or self.verb != 'ListRecords'
                or self._bad_pages >= MAX_BAD_PAGES or not size.isdigit()):
            return False
        self._bad_pages += 1
        before = self._ids(self.oai_response)  # the page before the bad one: records, or the last bad page's identifiers
        if not before or bad.cursor != str(self._seen - len(before)):
            return False
        args = {**self.params, 'verb': 'ListIdentifiers'}
        start, listed, found = 0, [], None  # found: the page that holds our place, and its identifiers from there on
        for _ in range(MAX_OJS_ID_PAGES):
            try:
                page = self.sickle.harvest(**args)
            except requests.exceptions.HTTPError as e:
                if getattr(e.response, 'status_code', None) != 500:
                    raise
                return False
            earlier, listed = listed, self._ids(page)
            token = page.xml.find('.//' + self.sickle.oai_namespace + 'resumptionToken')
            if (not listed or None in listed
                    or (token is not None and (token.get('completeListSize'), token.get('cursor')) != (size, str(start)))):
                return False  # an OAI error, another list than ours, or a page out of its place
            end = start + len(listed)
            more = (token.text or '').strip() if token is not None else ''
            if end > int(size) or bool(more) != (end < int(size)):
                return False  # the list goes on past its size, or stops short of it
            if found:
                break  # `listed` is the page after ours, for _check_join
            if end > self._seen:
                skip = self._seen - start
                same = (earlier + listed[:skip])[-len(before):]  # the page before the bad one, as this list has it
                if same != before[-len(same):] or len(listed) - skip > MAX_ONE_BY_ONE:
                    return False
                found = page, listed[skip:]
                if not more:
                    listed = None  # ours is the last page
                    break
            start, args = end, {'verb': 'ListIdentifiers', 'resumptionToken': more}
        else:
            return False
        page, rest = found
        # no page limit: these can be five list pages, and one journal's bad records sit together (IEC's 4 of 55, 25 Dec 2026)
        if not self._read_one_by_one(page, rest, MAX_LOST_ON_A_WALK, f"{self.sickle.endpoint} at record {self._seen} of {size} "
                                     f"answers HTTP 500", "oxjob #4026"):
            return False
        self._joined = listed
        return True

    def _check_join(self, listed, size):
        """The first ListRecords page asked for with a token from ListIdentifiers must hold the records that token's own page
        lists, and go on unless they end the list; otherwise the walk fails, before a record is given out twice or skipped."""
        got = [r.findtext('.//' + self.sickle.oai_namespace + 'identifier')
               for r in self.oai_response.xml.iterfind('.//' + self.sickle.oai_namespace + self.element)]
        more = bool(self.resumption_token and (self.resumption_token.token or '').strip())
        n = min(len(got), len(listed))
        end = self._seen + len(got)
        if not got or got[:n] != listed[:n] or end > size or more != (end < size):
            raise requests.exceptions.ConnectionError(
                f"{self.sickle.endpoint}: the list doesn't go on at record {self._seen} after a page read one by one "
                f"(oxjob #4026)")

    def _get_resumption_token(self):
        resumption_token_element = self.oai_response.xml.find(
            './/' + self.sickle.oai_namespace + 'resumptionToken')
        if resumption_token_element is None:
            return None

        token = resumption_token_element.text
        cursor = resumption_token_element.attrib.get('cursor', None)
        complete_list_size = resumption_token_element.attrib.get('completeListSize', None)
        expiration_date = resumption_token_element.attrib.get('expirationDate', None)

        return ResumptionToken(
            token=token,
            cursor=cursor,
            complete_list_size=complete_list_size,
            expiration_date=expiration_date
        )


class OSTIItemIterator(MyOAIItemIterator):
    """Special handling for OSTI which needs metadataPrefix included with resumptionToken."""

    def _next_response(self):
        params = self.params
        if self.resumption_token:
            params = {
                'resumptionToken': self.resumption_token.token,
                'verb': self.verb,
                'metadataPrefix': params.get('metadataPrefix')
            }
        self.oai_response = self.sickle.harvest(**params)
        error = self.oai_response.xml.find('.//' + self.sickle.oai_namespace + 'error')
        if error is not None:
            code = error.attrib.get('code', 'UNKNOWN')
            description = error.text or ''
            try:
                raise getattr(oaiexceptions, code[0].upper() + code[1:])(description)
            except AttributeError:
                raise oaiexceptions.OAIError(description)
        self.resumption_token = self._get_resumption_token()
        self._items = self.oai_response.xml.iterfind(
            './/' + self.sickle.oai_namespace + self.element)


class LostTokenItemIterator(MyOAIItemIterator):
    """For EMPTY_404_HOSTS, which answer an empty window, the end of a list and an unknown or expired resumption token (TU Delft:
    after ~15 minutes) alike, with HTTP 404 and an empty list. Only a list's last page is short, so an empty page after a short
    one ends the list, and an empty page after a full one is either the end of a list whose length is an exact multiple of a page
    or a lost token. Then the window is split at the median datestamp of what was read and each part is walked afresh, again
    and again, until every part ends on a short page or empty from its first page: proof that it was read whole, whatever the
    order of the pages. Records the parts give that the first walk did not (by identifier and datestamp, so a newer version or
    a deletion is given too) are given out after it; re-sent records are kept once by the Repo pipeline.
    shortcut: a single second (at DAY_WINDOW_HOSTS, a single day: TU Delft's dates select whole days) that holds an exact
    multiple of a page can't be split; it is walked again (up to MAX_WALKS) and taken as whole when two walks read the same
    records. A token lost at the same record of a one-unit list twice is the risk left; a raise anywhere leaves the checkpoint
    where it was.
    Why not ask again from the last datestamp (the 4 Dec 2026 version): that assumes newest-first pages, TU Delft's are only
    roughly in order, and three sets (thesis, tudelft, chemical) failed every run at the same record (5-6 Dec, oxjob #2380)."""
    MAX_WALKS = 3
    _page = ()          # (identifier, datestamp) of the records on the page last read
    _given = None       # (identifier, datestamp) of every record given out so far
    _pending = None
    _unit = None        # the finest window the server tells apart: a day at DAY_WINDOW_HOSTS, else a second
    _begun = None       # when this list was first asked for (UTC, naive)
    # A record changed while a list is read comes back with its new datestamp from a list built on its old one: TU Delft
    # re-stamped ~10 records a minute on 8 Dec 2026, and one came back in a 2024 window stamped 6 s before it was served
    # (oxjob #2380). Such a record is given out (it is the newest version) but is no evidence about the window, so it is
    # not counted in the window's keys. A walk that meets more than RESTAMP_MAX of them, or a stamp from before the list
    # began or from the future, still raises: that is a server ignoring dates. RESTAMP_SLACK lets an index that lags its
    # records by minutes list one changed just before we asked; RESTAMP_AHEAD covers clock drift (TU Delft's: seconds).
    RESTAMP_SLACK = timedelta(minutes=15)
    RESTAMP_AHEAD = timedelta(minutes=2)
    RESTAMP_MAX = 5     # per walk: room for a small batch edit; one in ~50K records read on 7-8 Dec 2026

    def _next_response(self):
        on_token, previous = self.resumption_token is not None, self._page
        if self._begun is None:
            self._begun = datetime.now(timezone.utc).replace(tzinfo=None)
        self._read_page()
        if self._given is None:
            self._given = set()
        self._given.update(self._page)
        size = EMPTY_404_HOSTS[urlparse(self.sickle.endpoint).hostname]
        short = len(previous) < size
        if on_token and short and self._page:
            raise requests.exceptions.ConnectionError(f"{self.sickle.endpoint}: records after a short page, its page size changed")
        if not on_token or self._page or short:
            return
        frm, until = self.params.get('from'), self.params.get('until')
        unit = self._unit = ONE_DAY if urlparse(self.sickle.endpoint).hostname in DAY_WINDOW_HOSTS else timedelta(seconds=1)
        if not (frm and until and (unit == ONE_DAY or ('T' in frm and 'T' in until))):
            raise requests.exceptions.ConnectionError(
                f"{self.sickle.endpoint}: empty page after a full one ending {previous[-1]} in a list with no from/until "
                f"{'' if unit == ONE_DAY else 'to the second'}; can't tell its end from a lost token")
        LOGGER.info(f"Empty page after a full one from {self.sickle.endpoint} after {len(self._given)} records, ending "
                    f"{previous[-1]}: walking {frm} - {until} again in parts")
        lo, hi = _oai_unit(frm, unit), _oai_unit(until, unit)
        base, first = dict(self.params), sorted(d for _, d in self._given if d and lo <= _oai_unit(d, unit) <= hi)
        self._pending = {}  # (identifier, datestamp) -> item of every record any later walk read that wasn't given out
        self._split(base, lo, hi, first, size, 0)
        self.params, self.resumption_token, self._page = base, None, ()
        missed, self._pending = self._pending, None
        LOGGER.info(f"{self.sickle.endpoint}: {frm} - {until} read whole in parts; {len(missed)} records the first walk missed")
        self._given.update(missed)
        self._items = iter(list(missed.values()))

    def _unit_name(self):
        return 'day' if self._unit == ONE_DAY else 'second'

    def _changed_while_read(self, stamp):
        """The datestamp lies between when this list was first asked for and now (a date-only one by its day)."""
        lo, hi = self._begun - self.RESTAMP_SLACK, datetime.now(timezone.utc).replace(tzinfo=None) + self.RESTAMP_AHEAD
        if 'T' not in stamp:
            return lo.date() <= _oai_unit(stamp, ONE_DAY).date() <= hi.date()
        return lo <= _oai_unit(stamp, timedelta(seconds=1)) <= hi

    def _split(self, base, frm, until, datestamps, size, depth):
        """Walk [frm, until] (whole units: seconds, or days at DAY_WINDOW_HOSTS) in two parts, each until it is proven whole.
        The first split is at a record unit near the middle of what the first walk read (sorted `datestamps`, one per record);
        deeper ones halve the time, since a walk cut by a lost token read only part of its window and its median would peel
        a few records a level."""
        unit = self._unit
        if frm >= until:
            self._one_unit(base, frm, size, bool(datestamps))
            return
        mid = (_split_point(frm, until, datestamps, size, unit) if depth == 0
               else frm + unit * ((until - frm) // unit // 2 + 1))
        mid = min(max(mid, frm + unit), until)
        for a, b in ((frm, mid - unit), (mid, until)):
            seen = [d for d in datestamps if a <= _oai_unit(d, unit) <= b]
            keys, whole, read = self._walk(base, a, b, size)
            if whole and not read and seen:
                whole = False  # empty now, though an earlier walk read records here: no proof
            if not whole:
                self._split(base, a, b, sorted(seen + [d for i, d in set(keys) if d]), size, depth + 1)

    def _one_unit(self, base, start, size, read_before):
        """Fresh walks of one unit until one ends short or two read the same records. Never counts the walk that found the
        unit ambiguous: two token losses at the same page would agree (outside review, 7 Dec 2026). A day taken on agreement
        is logged: TU Delft's tokens last ~15 minutes from issue (a 5,179-record list walked whole), so agreement is a lost
        token twice at one page, or a list that ends on a whole page."""
        last = None
        for _ in range(self.MAX_WALKS):
            keys, whole, read = self._walk(base, start, start, size)
            if whole and (read or not read_before):
                return
            if keys and set(keys) == last:
                LOGGER.warning(f"{self.sickle.endpoint}: {start} ({self._unit_name()}) taken as whole: two walks read the same "
                               f"{len(last)} records, each ending on an empty page after a full one")
                return
            last = set(keys)
        raise requests.exceptions.ConnectionError(
            f"{self.sickle.endpoint}: {self.MAX_WALKS} walks of the one {self._unit_name()} "
            f"{start} each ended on an empty page after a full one and read different records; can't tell its end from a lost "
            f"token")

    def _walk(self, base, frm, until, size):
        """One walk of the units [frm, until] from its first page: ([(identifier, datestamp)] in the window, whole, read).
        whole: it ended on a short page (the page after it empty) or was empty from its first page; read: its first page had
        records (re-stamped ones too, which the keys leave out). Every record not given out yet goes into _pending, whatever
        the walk proves, so no record fetched is dropped."""
        ns, unit = self.sickle.oai_namespace, self._unit
        self.params = dict(base, **{'from': format_oai_datestamp(frm, base['from']),
                                    'until': format_oai_datestamp(until + (unit - timedelta(seconds=1)), base['until'])})
        # a day window goes out as until=<the next midnight> (day_window); a server that reads it as '<=' may add records
        # stamped on that very second
        edge = format_oai_datestamp(until + unit, 'T')[:19] if unit == ONE_DAY else None
        self.resumption_token, out, previous, changed = None, [], None, 0
        while True:
            self._read_page()
            for item in self.oai_response.xml.iterfind('.//' + ns + self.element):
                header = item if item.tag == ns + 'header' else item.find(ns + 'header')
                key = (header.findtext(ns + 'identifier'), header.findtext(ns + 'datestamp'))
                if key[1] and not frm <= _oai_unit(key[1], unit) <= until and key[1][:19] != edge:
                    changed += 1
                    why = (f"more than {self.RESTAMP_MAX} records of one walk were stamped since the list began"
                           if changed > self.RESTAMP_MAX else None if self._changed_while_read(key[1].strip())
                           else "it was not stamped while the list was read")
                    if why:
                        raise requests.exceptions.ConnectionError(
                            f"{self.sickle.endpoint}: {key} is outside the window asked for, {self.params['from']} - "
                            f"{self.params['until']}, and {why}: the dates were ignored")
                    LOGGER.info(f"{self.sickle.endpoint}: {key} was stamped while the list was read (window "
                                f"{self.params['from']} - {self.params['until']}): given out, not counted as read there")
                else:
                    out.append(key)
                if key not in self._given:
                    self._pending.setdefault(key, item)
            if previous is not None and len(previous) < size and self._page:
                raise requests.exceptions.ConnectionError(f"{self.sickle.endpoint}: records after a short page, its page size changed")
            if not self._page:
                return out, previous is None or len(previous) < size, previous is not None
            if not (self.resumption_token and self.resumption_token.token):
                return out, True, True
            previous = self._page

    def _read_page(self):
        super()._next_response()
        ns = self.sickle.oai_namespace
        self._page = [(h.findtext(ns + 'identifier'), h.findtext(ns + 'datestamp'))
                      for h in self.oai_response.xml.iter(ns + 'header')]


def _split_point(frm, until, datestamps, size, unit):
    """Where to split the units [frm, until]: the record unit nearest the middle of `datestamps` (sorted) that leaves neither
    part an exact multiple of a page as last read, so each part most likely ends on a short page; the window's middle when
    none read."""
    units = [_oai_unit(s, unit) for s in datestamps]
    n, best = len(units), None
    for k in sorted(range(1, n), key=lambda k: abs(k - n // 2)):
        if units[k] == units[k - 1]:
            continue  # records of one unit stay together
        mid = units[k]
        if not frm < mid <= until:
            continue
        best = best or mid
        if k % size and (n - k) % size:
            return mid
    return best or frm + unit * ((until - frm) // unit // 2)


def _oai_unit(stamp, unit):
    """The start of the second (or day, when unit is ONE_DAY) a datestamp falls in: '2021-11-26T11:58:19Z' -> datetime(2021,
    11, 26, 11, 58, 19), or datetime(2021, 11, 26) by day; a date-only stamp is its midnight."""
    stamp = stamp.strip()
    try:
        if unit == ONE_DAY or 'T' not in stamp:
            return datetime.strptime(stamp[:10], '%Y-%m-%d')
        return datetime.strptime(stamp[:19], '%Y-%m-%dT%H:%M:%S')
    except ValueError:
        raise requests.exceptions.ConnectionError(f"unreadable datestamp {stamp!r}") from None


def day_window(params):
    """params with from/until widened to whole UTC days for a DAY_WINDOW_HOSTS server: from to its day's midnight, until to the
    midnight after its day, which such a server reads as the end of until's day. Always a superset of the window asked
    (re-sent records are kept once), never less. A value keeps its form, with or without a time."""
    out = dict(params)
    for key, days in (('from', 0), ('until', 1)):
        value = out.get(key)
        if value:
            out[key] = format_oai_datestamp((datetime.strptime(value[:10], '%Y-%m-%d') + timedelta(days=days)).date(), value)
    return out


# =============================================================================
# ZYTE TRANSPORT (oxjob #1425)
# =============================================================================

_zyte_counter = {'requests': 0, 'warned': False}
_zyte_lock = threading.Lock()


class ZyteBan(Exception):
    """Zyte API 520: it could not get a ban-free response from the site. Not retried."""


class ZyteSessionExpired(requests.exceptions.ConnectionError):
    """Zyte API 422 "Session has expired": Zyte retires a session after a while, so a long walk
    outlives it (oxjob #883: a ~74K-record feed died at the same resumptionToken every day).
    zyte_get opens a new session and retries the same URL; uncaught it is a connection_error as before."""


def zyte_available() -> bool:
    if os.getenv("ZYTE_API_KEY"):
        return True
    with _zyte_lock:
        if not _zyte_counter['warned']:
            _zyte_counter['warned'] = True
            LOGGER.warning("ZYTE_API_KEY not set: endpoints flagged fetch_via_zyte are fetched directly")
    return False


def zyte_requests_made() -> int:
    with _zyte_lock:
        return _zyte_counter['requests']


def is_cloudflare_challenge(http_response) -> bool:
    """Cloudflare's managed/JS challenge; the header is authoritative, the title is the fallback."""
    if http_response.headers.get('cf-mitigated', '').lower() == 'challenge':
        return True
    return 'cf-ray' in http_response.headers and b'<title>Just a moment...</title>' in (http_response.content or b'')[:4000]


def is_bot_challenge(http_response) -> bool:
    """An HTML proof-of-work wall such as Anubis (HAL's, oxjob #1402), whatever the status code."""
    head = (http_response.content or b'')[:20000]
    if head.lstrip()[:5].lower() in (b'<?xml', b'<oai-'):
        return False
    return bool(BOT_CHALLENGE_RE.search(head.decode('utf-8', 'replace')))


def zyte_get(url: str, headers: dict, session_init_url: Optional[str] = None) -> requests.Response:
    """GET `url` through the Zyte API in plain mode (httpResponseBody, no browser) with our headers.

    session_init_url: for an Anubis-style wall, which plain mode alone does not pass (it returns the
    challenge page). The request then runs in a Zyte session, one per host, opened by a single browser
    visit to that URL; plain fetches in that session return the real raw body (tested on hal.science,
    oxjob #1588). Not Zyte's self-managed sessions with an opening action: those return the opening
    page for every URL. A session that meets the wall again, or that Zyte says has expired, is
    reopened once and the same URL (same resumptionToken) fetched again.

    Returns a requests.Response carrying the target site's status, headers and decoded body, so the
    caller's 403/503/raise_for_status/XML checks work unchanged. A failure of the Zyte call itself
    raises; classify_error maps it to connection_error."""
    if session_init_url:
        host = urlparse(url).hostname or ''
        for reopen in (False, True):
            session_id = _zyte_session_for(host, session_init_url, reopen=reopen)
            try:
                response = _zyte_plain(url, headers, session_id)
            except ZyteSessionExpired:
                if reopen:
                    raise
                LOGGER.info(f"Zyte session for {host} expired; opening a new one")
                continue
            if not is_bot_challenge(response):
                break
        return response
    return _zyte_plain(url, headers)


_zyte_sessions = {}  # host -> Zyte session id opened past a bot wall (oxjob #1588)


def _zyte_session_for(host: str, init_url: str, reopen: bool = False) -> str:
    with _zyte_lock:
        if host in _zyte_sessions and not reopen:
            return _zyte_sessions[host]
    session_id = str(uuid.uuid4())
    payload = {'url': init_url, 'browserHtml': True, 'session': {'id': session_id}}  # Zyte's own browser identity
    with _zyte_lock:
        _zyte_counter['requests'] += 1
    api_response = requests.post(ZYTE_API_URL, auth=(os.environ["ZYTE_API_KEY"], ''), json=payload, timeout=ZYTE_TIMEOUT)
    if api_response.status_code != 200:
        raise requests.exceptions.ConnectionError(f"Zyte session open {api_response.status_code} for {init_url}: "
                                                  f"{api_response.text[:300]}")
    with _zyte_lock:
        _zyte_sessions[host] = session_id
    LOGGER.info(f"Opened a Zyte browser session for {host}")
    return session_id


def _zyte_plain(url: str, headers: dict, session_id: Optional[str] = None) -> requests.Response:
    api_key = os.environ["ZYTE_API_KEY"]
    payload = {
        'url': url,
        'httpResponseBody': True,
        'httpResponseHeaders': True,
        # Accept */* as the direct path (python-requests) sends: Zyte's own default is a browser's Accept, and DSpace
        # servers that negotiate the OAI feed answer that with an HTML page of it ('Invalid XML response'; oxjob #2306).
        'customHttpRequestHeaders': [{'name': k, 'value': v} for k, v in {'Accept': '*/*', **headers}.items()],
    }
    if session_id:
        payload['session'] = {'id': session_id}
    with _zyte_lock:
        _zyte_counter['requests'] += 1
    api_response = requests.post(ZYTE_API_URL, auth=(api_key, ''), json=payload, timeout=ZYTE_TIMEOUT)
    if api_response.status_code == 520:
        # Zyte could not get a ban-free response either: the site is blocked for us, full stop.
        # No retries (each attempt is a minute or more of Zyte's own effort); classifies 'blocked'.
        raise ZyteBan(f"Zyte website ban (blocked) for {url}: {api_response.text[:200]}")
    if session_id and api_response.status_code == 422 and 'expired' in api_response.text.lower():
        raise ZyteSessionExpired(f"Zyte API 422 for {url}: {api_response.text[:300]}")
    if api_response.status_code != 200:
        detail = api_response.text[:300]
        raise requests.exceptions.ConnectionError(f"Zyte API {api_response.status_code} for {url}: {detail}")
    data = api_response.json()
    response = requests.Response()
    response.status_code = int(data.get('statusCode') or 500)
    response.reason = ''
    response.url = data.get('url') or url
    # the body comes back already decoded; drop the transfer headers that would say otherwise
    response.headers = CaseInsensitiveDict({h['name']: h['value'] for h in data.get('httpResponseHeaders', [])
                                            if h['name'].lower() not in ('content-encoding', 'content-length', 'transfer-encoding')})
    response._content = base64.b64decode(data['httpResponseBody']) if data.get('httpResponseBody') else b''
    response.encoding = None  # let requests sniff it from the XML declaration / content-type
    response.request = requests.Request('GET', url, headers=headers).prepare()
    return response


def oai_get_url(endpoint, params):
    """The GET URL for one OAI-PMH request. A base URL that already carries a query string (a WordPress plugin's
    https://ijlsss.com/?ijlsss_oai=1, oxjob #954) takes the verb after '&': a second '?' folds the verb into that
    parameter's value, and the site answers its homepage instead of the feed."""
    sep = "" if endpoint.endswith(("?", "&")) else "&" if "?" in endpoint else "?"
    return endpoint + sep + "&".join(f"{k}={v}" for k, v in params.items())


class MySickle(Sickle):
    """Custom Sickle client with retry logic and special handling."""

    DEFAULT_RETRY_SECONDS = 5

    def __init__(self, *args, **kwargs):
        self.metrics_logger = None
        self.deadline = None  # epoch seconds; set by call_pmh_endpoint for first harvests
        self.http_method = kwargs.get('http_method', 'GET')
        # oxjob #1425: fetch through the Zyte API instead of directly (Cloudflare challenge on the
        # direct path). zyte_adopted turns True when a challenge was met mid-run and Zyte took over;
        # on_zyte_adopted lets the harvester persist that on the endpoint row.
        self.fetch_via_zyte = bool(kwargs.pop('fetch_via_zyte', False))
        self.on_zyte_adopted = kwargs.pop('on_zyte_adopted', None)
        self.zyte_adopted = False
        self.zyte_session_init_url = None  # set when a bot-challenge page is met (see zyte_get)
        # Ask for an uncompressed body (see IDENTITY_ENCODING_HOSTS); turned on for the rest of the run by a cut-short body.
        self.identity_encoding = urlparse(args[0]).hostname in IDENTITY_ENCODING_HOSTS
        kwargs['max_retries'] = kwargs.get('max_retries', 3)
        for url_part, timeout in TIMEOUT_BY_URL_PART.items():
            if url_part in args[0]:
                kwargs['timeout'] = timeout
        self.logger = get_thread_logger()
        super(MySickle, self).__init__(*args, **kwargs)

    def _switch_to_zyte(self, message):
        """Fetch the rest of this harvest through Zyte; a new adoption is persisted on the endpoint row."""
        if not self.fetch_via_zyte:
            self.fetch_via_zyte = True
            self.zyte_adopted = True
            if self.on_zyte_adopted:
                self.on_zyte_adopted()
        self.logger.warning(message)

    def request_headers(self):
        page_check_name = urlparse(self.endpoint).hostname in PAGE_CHECK_UA_HOSTS
        headers = {'User-Agent': PAGE_CHECK_USER_AGENT if page_check_name else USER_AGENT}
        if self.identity_encoding:
            headers['Accept-Encoding'] = 'identity'
        return headers

    def set_metrics_logger(self, metrics_logger):
        self.metrics_logger = metrics_logger

    def _check_deadline(self, wait=0):
        """Stop instead of starting a request or a sleep that would end past the deadline."""
        if self.deadline is not None and time() + wait > self.deadline:
            raise FirstHarvestDeadline("deadline reached during OAI request retries")

    @staticmethod
    def _retry_after(value, fallback):
        try:
            return min(max(int(value), 0), MAX_RETRY_AFTER_SECONDS)
        except (TypeError, ValueError):
            return fallback

    # oxjob #1418: some OJS installs print PHP notices as HTML *before* the XML declaration, e.g. Maestro y
    # Sociedad (OJS 3.3.0.15): "Array to string conversion in PKPString.inc.php" once per array-valued subtitle,
    # 381 records. The document after them is intact. Drop the prefix, but only when it consists entirely of
    # PHP's display_errors blocks and the XML declaration follows; any other junk still fails as before.
    _PHP_NOTICE_BLOCK = re.compile(
        rb'\s*<br\s*/?>\s*<b>(?:Notice|Warning|Deprecated|Strict Standards)</b>:[^<]{0,1000}'
        rb'(?:<b>[^<]{0,500}</b>[^<]{0,100}){0,2}<br\s*/?>',
        re.IGNORECASE)

    # XML 1.0 forbids these control characters anywhere in a document (#x9, #xA, #xD and #x20+ are
    # the only ones allowed below #xD7FF). OJS installs pass them through from pasted abstracts and
    # titles, and every strict parser then rejects the whole page: 1,323 OJS feeds (208K records)
    # on 2026-10-04, plus most "malformed" repository feeds (oxjob #1417). A clean document never
    # contains them, so the search finds nothing and the bytes are left exactly as received.
    _XML_BAD_CTRL = re.compile(rb'[\x00-\x08\x0B\x0C\x0E-\x1F]')

    def _strip_invalid_xml_chars(self, http_response):
        content = http_response.content
        if content[:2] in (b'\xff\xfe', b'\xfe\xff') or b'utf-16' in content[:120].lower():
            return  # NUL bytes are data in UTF-16; OAI-PMH mandates UTF-8, so this never fires in practice
        if not self._XML_BAD_CTRL.search(content):
            return
        cleaned, n = self._XML_BAD_CTRL.subn(b'', content)
        http_response._content = cleaned
        LOGGER.warning(f"Stripped {n} invalid XML control character(s) from {self.endpoint}")

    # A closing tag typed with '?' for '/' (`<?em>` for `</em>`) opens a processing instruction that never ends: lxml's
    # recovering parser drops everything after it, the page's resumption token too, so the walk ends there and calls
    # itself complete. Project MUSE's article/731919 (2019-08-14) cut every daily MUSE walk to 487 records from 10 Dec
    # 2026 (oxjob #3127). A PI must end in '?>', so `<?name>` is never well-formed: a clean page is left as received.
    _XML_STRAY_PI = re.compile(rb'<\?([A-Za-z_][\w.-]*)>')

    def _repair_stray_pis(self, http_response):
        content = http_response.content
        if not self._XML_STRAY_PI.search(content):
            return
        repaired, n = self._XML_STRAY_PI.subn(rb'</\1>', content)
        http_response._content = repaired
        LOGGER.warning(f"Read {n} '<?name>' as a closing tag from {self.endpoint}")

    # A closing tag for an element the page never opens (HTML's `</br>` for a line break, or a typo like `</bk>`) is a
    # mismatch: lxml's recovering parser drops the rest of the page and its resumption token, as with `<?name>` above.
    # Project MUSE's Leonardo book reviews (article/761624 of 2020-07-25 has "Cinematic Medium</br> by ...", others
    # `</bk>`) cut its walk to 67,436 of 569,411 records on 18 Dec 2026 (oxjob #3127). Such a closer becomes the space
    # it stands for. Only names with no opening tag anywhere on the page are touched, so a well-formed page (where every
    # closer has its opener) is always left as received.
    # shortcut: a name that opens somewhere on the page is never repaired, even where one of its closers is stray;
    # pair closers to openers with a stack if a feed ever breaks that way. A literal closer inside CDATA would be
    # rewritten too: no OAI feed seen so far puts markup in CDATA.
    _XML_CLOSER = re.compile(rb'</([A-Za-z_][\w.:-]*)\s*>')

    def _repair_unopened_closers(self, http_response):
        content = http_response.content
        stray = {name for name in set(self._XML_CLOSER.findall(content))
                 if not re.search(rb'<' + re.escape(name) + rb'[\s/>]', content)}
        if not stray:
            return
        n = 0

        def fix(m):
            nonlocal n
            if m.group(1) not in stray:
                return m.group(0)
            n += 1
            return b' '

        http_response._content = self._XML_CLOSER.sub(fix, content)
        names = ", ".join(sorted(f"</{x.decode(errors='replace')}>" for x in stray))
        LOGGER.warning(f"Read {n} closing tag(s) the page never opens ({names}) as a space from {self.endpoint}")

    def _strip_php_notice_prefix(self, http_response):
        content = http_response.content
        start = content.find(b'<?xml')
        if start <= 0 or not content[:20].lstrip().lower().startswith(b'<br'):
            return
        prefix = content[:start]
        pos, blocks = 0, 0
        while pos < len(prefix):
            m = self._PHP_NOTICE_BLOCK.match(prefix, pos)
            if not m:
                break
            pos, blocks = m.end(), blocks + 1
        if blocks == 0 or prefix[pos:].strip():
            return
        http_response._content = content[start:]
        LOGGER.warning(f"Stripped {blocks} PHP notice(s) before the XML declaration from {self.endpoint}")

    def harvest(self, **kwargs):
        if urlparse(self.endpoint).hostname in DAY_WINDOW_HOSTS:
            kwargs = day_window(kwargs)
        # verb goes first: Greenstone 3 answers badVerb "Illegal OAI verb" to any query that doesn't start with it, resumption
        # pages too, and Sickle puts it last (IB Digital, ibdigital.uib.es, 24 Dec 2026, oxjob #1287). OAI-PMH gives order no meaning.
        if 'verb' in kwargs:
            kwargs = {'verb': kwargs.pop('verb'), **kwargs}
        headers = self.request_headers()
        retry_wait = self.DEFAULT_RETRY_SECONDS
        attempt = 0
        blocked_attempts = 0

        while attempt < self.max_retries:
            attempt += 1
            self._check_deadline()
            try:
                host_rate_limiter.pace(self.endpoint)
                if self.http_method == 'GET':
                    url = oai_get_url(self.endpoint, kwargs)
                    if "doaj.org" in self.endpoint:
                        doaj_api_key = os.getenv("DOAJ_API_KEY")
                        if doaj_api_key:
                            url += f"&api_key={doaj_api_key}"
                    if self.fetch_via_zyte and zyte_available():
                        # Zyte gets only our User-Agent: it forwards every header, and Accept-Encoding is its own business
                        http_response = zyte_get(url, {'User-Agent': USER_AGENT}, session_init_url=self.zyte_session_init_url)
                    else:
                        http_response = _tls_tolerant_request('get', url, headers=headers, **self.request_args)
                else:
                    http_response = _tls_tolerant_request('post', self.endpoint, headers=headers, data=kwargs, **self.request_args)

                if (http_response.status_code == 403 and not self.fetch_via_zyte and zyte_available()
                        and is_cloudflare_challenge(http_response)):
                    # Cloudflare managed challenge on the direct path (oxjob #1425): it keys on our
                    # datacenter IP + TLS fingerprint, so waiting does not help; switch this endpoint
                    # to Zyte for the rest of the harvest and persist the flag for the next run.
                    self._switch_to_zyte(f"Cloudflare challenge from {self.endpoint}: switching to Zyte")
                    attempt -= 1
                    continue

                if (zyte_available() and self.http_method == 'GET' and not self.zyte_session_init_url
                        and is_bot_challenge(http_response)):
                    # Anubis-style wall (direct, or through Zyte's plain mode, which gets the same page):
                    # fetch through a Zyte session opened by one browser visit (oxjob #1588). If the
                    # session still gets the wall, the check below raises and it classifies 'blocked'.
                    self.zyte_session_init_url = url
                    self._switch_to_zyte(f"bot challenge page from {self.endpoint}: switching to a Zyte browser session")
                    attempt -= 1
                    continue

                if (http_response.status_code == 403 and blocked_attempts >= len(BLOCKED_RETRY_WAITS)
                        and not self.fetch_via_zyte and zyte_available()
                        and urlparse(self.endpoint).hostname in ZYTE_AFTER_403_HOSTS):
                    # Still 403 after the paced retries on a host we'd rather pay to reach than wait on
                    # (HAL, Jason 2026-10-08, oxjob #1588): go through Zyte's IPs.
                    self._switch_to_zyte(f"HTTP 403 persists from {self.endpoint}: switching to Zyte")
                    attempt -= 1
                    continue

                if self.metrics_logger:
                    self.metrics_logger.update_url(http_response.url)

                if http_response.status_code == 422 and 'zenodo.org' in self.endpoint:
                    self.logger.info("Zenodo returned 422 - treating as no records available")
                    empty_response = '<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><responseDate>2024-11-11T14:30:00Z</responseDate><request verb="ListRecords">' + self.endpoint + '</request><error code="noRecordsMatch">No matching records found</error></OAI-PMH>'
                    http_response._content = empty_response.encode('utf-8')
                    http_response.status_code = 200
                elif http_response.status_code == 404 and re.search(
                        rb'<error\s+code="(noRecordsMatch|idDoesNotExist)"', (http_response.content or b'')[:4000]):
                    # PMC answers an empty window (noRecordsMatch) and an unknown identifier (idDoesNotExist) with
                    # HTTP 404 and a valid OAI body (oxjob #2111): hand the body to Sickle, which raises the OAI
                    # exception, instead of failing the harvest.
                    http_response.status_code = 200
                elif (http_response.status_code == 404 and urlparse(self.endpoint).hostname in EMPTY_404_HOSTS
                        and EMPTY_OAI_LIST_RE.search((http_response.content or b'')[:4000])):
                    http_response.status_code = 200  # an empty page: LostTokenItemIterator decides what it means
                elif http_response.status_code == 503:
                    retry_after = http_response.headers.get('Retry-After')
                    if retry_after:
                        retry_wait = self._retry_after(retry_after, self.DEFAULT_RETRY_SECONDS)
                    else:
                        retry_wait = min(retry_wait * 2, 60)
                    self.logger.info(f"HTTP 503! Retrying after {retry_wait} seconds...")
                    self._check_deadline(retry_wait)
                    sleep(retry_wait)
                    continue
                elif http_response.status_code == 403 and blocked_attempts < len(BLOCKED_RETRY_WAITS):
                    # Cloudflare-style bot/rate action: slow this host down for the rest of the run
                    # and try again after a real pause (oxjob #1425). A 403 on every retry still
                    # raises below and classifies as 'blocked'.
                    wait = self._retry_after(http_response.headers.get('Retry-After'),
                                             BLOCKED_RETRY_WAITS[blocked_attempts])
                    interval = host_rate_limiter.mark_slow(self.endpoint)
                    blocked_attempts += 1
                    attempt -= 1  # 403 retries do not consume the generic retries
                    self.logger.warning(f"HTTP 403 from {self.endpoint}: pacing host at {interval:.0f} s/request, "
                                        f"retry {blocked_attempts}/{len(BLOCKED_RETRY_WAITS)} after {wait} s")
                    self._check_deadline(wait)
                    sleep(wait)
                    continue
                elif http_response.status_code == 429:
                    retry_after = http_response.headers.get('Retry-After')
                    if retry_after:
                        retry_wait = self._retry_after(retry_after, self.DEFAULT_RETRY_SECONDS)
                    else:
                        retry_wait = min(retry_wait * 2, 60)

                    self.logger.warning(f"HTTP 429 Too Many Requests. Retrying after {retry_wait} seconds...")
                    self._check_deadline(retry_wait)
                    sleep(retry_wait)
                    continue

                http_response.raise_for_status()

                if not http_response.text.strip():
                    raise Exception("Empty response received from server")
                self._strip_php_notice_prefix(http_response)
                self._strip_invalid_xml_chars(http_response)
                self._repair_stray_pis(http_response)
                self._repair_unopened_closers(http_response)
                response_start = http_response.text.strip()[:100].lower()
                if not (response_start.startswith('<?xml') or response_start.startswith('<oai-pmh')):
                    # A bot wall answers 200 with an HTML challenge page (HAL puts Anubis in front of
                    # hal.science, oxjob #1402). Call it blocked, not malformed, so it shows as a block.
                    if is_bot_challenge(http_response):
                        raise Exception(f"Blocked by a bot challenge page: {http_response.text[:100]}")
                    raise Exception(f"Invalid XML response: {http_response.text[:100]}")

                if self.encoding:
                    http_response.encoding = self.encoding

                return OAIResponse(http_response, params=kwargs)

            except (FirstHarvestDeadline, ZyteBan):
                raise
            except Exception as e:
                if (isinstance(e, requests.exceptions.ChunkedEncodingError) and CUT_SHORT_BODY_RE.search(str(e))
                        and not self.identity_encoding and not (self.fetch_via_zyte and zyte_available())):
                    # A body shorter than its Content-Length, as from a host that gzips but declares the uncompressed
                    # size (IDENTITY_ENCODING_HOSTS). Ask for identity from here on; this retry is not counted.
                    self.identity_encoding = True
                    headers = self.request_headers()
                    self.logger.warning(f"Body cut short from {self.endpoint} ({str(e)[:120]}): "
                                        f"asking for uncompressed responses for the rest of the run")
                    attempt -= 1
                    continue
                LOGGER.error(f"Error harvesting from {self.endpoint}: {str(e)}")
                still_403 = getattr(getattr(e, 'response', None), 'status_code', None) == 403
                if attempt >= self.max_retries or (still_403 and blocked_attempts >= len(BLOCKED_RETRY_WAITS)):
                    raise
                self.logger.info(f"Retrying after {retry_wait} seconds due to error...")
                self._check_deadline(retry_wait)
                sleep(retry_wait)

        raise Exception(f"Failed to harvest after {self.max_retries} retries")


# =============================================================================
# TLS COMPATIBILITY FALLBACK (oxjob #1425 H3)
# =============================================================================
# Two failures the dyno's OpenSSL 3 rejects while browsers (and macOS) connect fine:
#   1. the server sends only its leaf certificate, without the intermediate
#      ("unable to get local issuer certificate"; e.g. ojs.unesp.br, polilog.pl,
#      www.journals.ufrpe.br): browsers fetch the intermediate from the leaf's AIA
#      caIssuers URL, so we do the same;
#   2. the server only speaks legacy TLS options (SSLV3_ALERT_HANDSHAKE_FAILURE /
#      UNSAFE_LEGACY_RENEGOTIATION; e.g. cendie.abc.gob.ar): allow legacy renegotiation and
#      SECLEVEL=1 ciphers.
# The fallback runs only after a normal verified request raised SSLError, verification stays
# on (only the chain is completed), and one context per host is cached.

_OP_LEGACY_SERVER_CONNECT = getattr(ssl, 'OP_LEGACY_SERVER_CONNECT', 0x4)
_tls_fallback_sessions = {}
_tls_fallback_lock = threading.Lock()


class _ProxyVerifyingAdapter(HTTPAdapter):
    """requests verifies an https:// proxy's certificate only for https:// targets; for http://
    targets it connects to the proxy with CERT_NONE, so a man in the middle could read the proxy
    password. Verify the proxy for those too (oxjob #1604)."""

    def cert_verify(self, conn, url, verify, cert):
        super().cert_verify(conn, url, verify, cert)
        if not url.lower().startswith('https') and getattr(conn, 'scheme', None) == 'https':
            conn.cert_reqs = 'CERT_REQUIRED'
            conn.ca_certs = certifi.where()


def _proxy_verifying_session():
    session = requests.Session()
    session.mount('http://', _ProxyVerifyingAdapter())
    session.mount('https://', _ProxyVerifyingAdapter())
    return session


class _ContextAdapter(_ProxyVerifyingAdapter):
    def __init__(self, ssl_context, **kwargs):
        self._ssl_context = ssl_context
        super().__init__(**kwargs)

    def init_poolmanager(self, *args, **kwargs):
        kwargs['ssl_context'] = self._ssl_context
        return super().init_poolmanager(*args, **kwargs)

    def proxy_manager_for(self, proxy, **proxy_kwargs):
        proxy_kwargs['ssl_context'] = self._ssl_context
        return super().proxy_manager_for(proxy, **proxy_kwargs)


def _aia_intermediates_pem(host, port=443, max_depth=3):
    """Follow AIA caIssuers from the server's leaf certificate; return PEM intermediates."""
    pems = []
    try:
        der = ssl.PEM_cert_to_DER_cert(ssl.get_server_certificate((host, port), timeout=15))
    except Exception as e:
        LOGGER.info(f"TLS fallback: could not read leaf certificate of {host}: {e}")
        return pems
    for _ in range(max_depth):
        cert = x509.load_der_x509_certificate(der)
        if cert.issuer == cert.subject:
            break
        try:
            aia = cert.extensions.get_extension_for_oid(ExtensionOID.AUTHORITY_INFORMATION_ACCESS).value
        except x509.ExtensionNotFound:
            break
        urls = [d.access_location.value for d in aia
                if d.access_method == AuthorityInformationAccessOID.CA_ISSUERS]
        if not urls:
            break
        try:
            der = requests.get(urls[0], timeout=15).content
            issuer = x509.load_der_x509_certificate(der)
        except Exception as e:
            LOGGER.info(f"TLS fallback: could not fetch issuer {urls[0]} for {host}: {e}")
            break
        if issuer.issuer == issuer.subject:
            break  # reached a root; roots come from certifi, never from AIA
        pems.append(ssl.DER_cert_to_PEM_cert(der))
    return pems


def _tls_fallback_session(url):
    host = urlparse(url).hostname
    with _tls_fallback_lock:
        if host in _tls_fallback_sessions:
            return _tls_fallback_sessions[host]
    ctx = ssl.create_default_context(cafile=certifi.where())
    ctx.options |= _OP_LEGACY_SERVER_CONNECT
    ctx.set_ciphers('DEFAULT:@SECLEVEL=1')
    for pem in _aia_intermediates_pem(host):
        ctx.load_verify_locations(cadata=pem)
    session = _proxy_verifying_session()
    adapter = _ContextAdapter(ctx)
    session.mount('https://', adapter)
    with _tls_fallback_lock:
        _tls_fallback_sessions.setdefault(host, session)
        return _tls_fallback_sessions[host]


def _tls_tolerant_request(method, url, **kwargs):
    """requests.get/post; on SSLError retry once through a per-host compatibility session."""
    try:
        # a fresh session per call, like requests.get/post, so no cookies carry across hosts
        with _proxy_verifying_session() as session:
            return getattr(session, method)(url, **kwargs)
    except requests.exceptions.SSLError as e:
        # also covers an http URL redirected to an https host with a broken chain: the
        # fallback session follows the redirect with its https adapter
        LOGGER.info(f"TLS fallback for {urlparse(url).hostname}: {str(e)[:160]}")
        return getattr(_tls_fallback_session(url), method)(url, **kwargs)


def _get_my_sickle(repo_pmh_url, metrics_logger=None, timeout=(REQUEST_TIMEOUT, READ_TIMEOUT),
                   fetch_via_zyte=False, on_zyte_adopted=None):
    """Create a customized Sickle client for the given URL."""
    if not repo_pmh_url:
        return None

    # Route all harvests through our static egress IP (44.208.99.237, oxjob #1604) so
    # repositories see the address they allowlisted.
    proxy_url = os.getenv("STATIC_IP_PROXY")
    if not proxy_url:
        LOGGER.error("No STATIC_IP_PROXY: harvesting from the dyno's own IP, "
                     "so IP allowlists will not match")
    proxies = {"https": proxy_url, "http": proxy_url} if proxy_url else {}
    iterator = (OSTIItemIterator if 'osti.gov/oai' in repo_pmh_url
                else LostTokenItemIterator if urlparse(repo_pmh_url).hostname in EMPTY_404_HOSTS else MyOAIItemIterator)
    sickle = MySickle(repo_pmh_url, proxies=proxies, timeout=timeout, iterator=iterator,
                      fetch_via_zyte=fetch_via_zyte, on_zyte_adopted=on_zyte_adopted)

    if metrics_logger:
        sickle.set_metrics_logger(metrics_logger)

    return sickle


# =============================================================================
# UTILITY FUNCTIONS
# =============================================================================

def parse_date(date_str: str):
    """Parse a date string from command line argument."""
    try:
        return datetime.strptime(date_str, '%Y-%m-%d').date()
    except ValueError:
        raise argparse.ArgumentTypeError(f"Invalid date format: {date_str}. Use YYYY-MM-DD")


def harvest_end_date(explicit_end=None, now=None):
    """The last day a run asks for ('until'): --end-date when given, else today (UTC).

    It was yesterday, which cost every feed a day (oxjob #2747). arXiv announces at 01:00 UTC and stamps that
    announcement's records with the same UTC date (2611.23085: announced 18 Nov 01:00 UTC, datestamp 2026-11-18), so
    each day's new papers waited for the next day's run: 91 of 120 sampled reached S3 exactly a day late. A feed with
    seconds granularity got 'until' = yesterday T00:00:00Z and so missed all of yesterday as well. Nothing is skipped:
    the next run starts from the checkpoint minus a day, so a record stamped today after this run is read tomorrow."""
    return explicit_end or (now or datetime.now(timezone.utc)).date()


def run_start(checkpoint, in_pieces=False, pmh_url=''):
    """Where a run without --start-date starts: a day before the checkpoint's date, so records stamped late or indexed
    late are read again; exactly at the checkpoint while a walk is under way in pieces (the day before can hold more
    than a run can walk again: LA Referencia's 24 Nov 2026 held 2.87M records), except at a WHOLE_LIST_FLOOR host, whose
    runs stop inside that day when the host rebuilds (a day there holds at most ~30K). None: a first harvest."""
    if checkpoint is None:
        return None
    in_pieces = in_pieces and urlparse(pmh_url).hostname not in WHOLE_LIST_FLOOR
    return checkpoint if in_pieces else checkpoint.date() - timedelta(days=1)


def format_oai_datestamp(d, date_format):
    """Format a from/until value. strftime('%Y') is not zero-padded on Linux for
    years < 1000, and DSpace 7 endpoints advertise earliestDatestamp years like
    0002; an unpadded 'from' fails their granularity check (oxjob #953)."""
    ymd = f"{d.year:04d}-{d.month:02d}-{d.day:02d}"
    if 'T' not in date_format:
        return ymd
    hms = d.strftime('%H:%M:%S') if isinstance(d, datetime) else '00:00:00'
    return f"{ymd}T{hms}Z"


def parse_datestamp(datestamp_str):
    """Parse an OAI-PMH datestamp."""
    try:
        if 'T' in datestamp_str:
            return datetime.strptime(datestamp_str, '%Y-%m-%dT%H:%M:%SZ')
        else:
            return datetime.strptime(datestamp_str, '%Y-%m-%d')
    except ValueError:
        LOGGER.warning(f"Could not parse datestamp: {datestamp_str}")
        return datetime(2000, 1, 1)


def classify_error(error: Exception) -> str:
    """
    Classify an exception into a health status category.

    Returns one of: 'first_harvest_timeout', 'timeout', 'connection_error', 'blocked',
    'malformed', 'oai_error'
    """
    if isinstance(error, tenacity.RetryError) and error.last_attempt.failed:
        error = error.last_attempt.exception()
    error_str = str(error).lower()
    error_type = type(error).__name__
    status_code = getattr(getattr(error, 'response', None), 'status_code', None)

    if isinstance(error, FirstHarvestDeadline):
        return 'first_harvest_timeout'
    elif isinstance(error, requests.exceptions.Timeout):
        return 'timeout'
    elif isinstance(error, requests.exceptions.ConnectionError):
        return 'connection_error'
    elif isinstance(error, requests.exceptions.HTTPError):
        if status_code in (401, 403, 429) or '403' in error_str or '401' in error_str:
            return 'blocked'
        return 'connection_error'
    elif 'timeout' in error_str:
        return 'timeout'
    elif 'connection' in error_str or 'refused' in error_str:
        return 'connection_error'
    elif 'blocked' in error_str or 'forbidden' in error_str:
        return 'blocked'
    elif 'xml' in error_str or 'parse' in error_str:
        return 'malformed'
    elif isinstance(error, oaiexceptions.OAIError):
        return 'oai_error'
    else:
        return 'connection_error'  # Default fallback


# =============================================================================
# MAIN HARVESTING LOGIC
# =============================================================================

def harvest_single_endpoint(
    endpoint_id: str,
    pmh_url: str,
    s3_bucket: str,
    start_date,
    end_date
) -> Tuple[str, str, float, Optional[str]]:
    """
    Harvest a single endpoint with rate limiting and health tracking.

    Args:
        endpoint_id: The endpoint ID to harvest
        pmh_url: The PMH URL for rate limiting (avoids loading endpoint before acquiring lock)
        s3_bucket: S3 bucket for storing records
        start_date: Start date for harvesting
        end_date: End date for harvesting

    Returns:
        Tuple of (endpoint_id, status, response_time, error_message)
    """
    logger = get_thread_logger()
    start_time = time()

    try:
        # Apply per-host rate limiting
        with host_rate_limiter.limit(pmh_url):
            logger.info(f"Starting harvest for endpoint: {pmh_url}")

            # Use context manager to ensure session is always closed
            with Session() as session:
                try:
                    # Load endpoint fresh within this thread's session
                    endpoint = StateManager.get_endpoint(endpoint_id, session)
                    if not endpoint:
                        logger.error(f"Endpoint not found: {endpoint_id}")
                        return (endpoint_id, 'connection_error', 0.0, "Endpoint not found")

                    harvester = EndpointHarvester(endpoint, session)
                    harvester.harvest(s3_bucket=s3_bucket, first=start_date, last=end_date)

                    response_time = time() - start_time
                    logger.info(f"Completed {'first ' if start_date is None else ''}harvest for endpoint: {pmh_url}: "
                                f"{harvester.metrics.record_count} records in {response_time:.2f}s")

                    # A first harvest (no checkpoint, no from) that finds nothing is
                    # not a success: the feed is empty or broken for us, and 'success'
                    # hid it. call_pmh_endpoint swallows NoRecordsMatch, so check the count.
                    status, error_message = 'success', None
                    if start_date is None and harvester.metrics.record_count == 0:
                        status = 'empty'
                        error_message = EMPTY_FIRST_HARVEST_MSG

                    # Update health status (using same session)
                    StateManager.update_health_status(
                        endpoint, session,
                        status=status,
                        response_time=response_time,
                        error_message=error_message,
                        record_count=harvester.metrics.record_count
                    )

                    return (endpoint_id, status, response_time, error_message)

                except NoRecordsMatch:
                    # No records is still a successful connection (unless first harvest)
                    response_time = time() - start_time
                    status = 'empty' if start_date is None else 'success'
                    error_message = EMPTY_FIRST_HARVEST_MSG if status == 'empty' else None
                    # Re-fetch endpoint if needed (in case it wasn't loaded due to early exception)
                    if 'endpoint' not in locals():
                        endpoint = StateManager.get_endpoint(endpoint_id, session)
                    if endpoint:
                        StateManager.update_health_status(
                            endpoint, session,
                            status=status,
                            response_time=response_time,
                            error_message=error_message,
                            record_count=0
                        )
                    return (endpoint_id, status, response_time, error_message)

                except Exception as e:
                    response_time = time() - start_time
                    error_message = str(e)
                    status = classify_error(e)

                    logger.error(f"Error harvesting endpoint {pmh_url}: {error_message}")

                    try:
                        # Re-fetch endpoint if needed
                        if 'endpoint' not in locals():
                            endpoint = StateManager.get_endpoint(endpoint_id, session)
                        if endpoint:
                            StateManager.update_health_status(
                                endpoint, session,
                                status=status,
                                response_time=response_time,
                                error_message=error_message[:1000],  # Truncate long errors
                                # Partial count retrieved before the error; None if
                                # we failed before the harvester was constructed.
                                record_count=(harvester.metrics.record_count
                                              if 'harvester' in locals() else None)
                            )
                    except Exception as db_error:
                        logger.error(f"Failed to update health status: {db_error}")

                    return (endpoint_id, status, response_time, error_message)
    finally:
        # Force cycle collection. lxml/ElementTree objects from the OAI parsing
        # path have parent/child cycles that depend on Python's cycle collector;
        # under heavy threading the collector lags and memory accumulates.
        gc.collect()


def harvest_single_endpoint_with_date_detection(
    endpoint_id: str,
    pmh_url: str,
    s3_bucket: str,
    start_date,
    end_date
) -> Tuple[str, str, float, Optional[str]]:
    """
    Harvest a single endpoint. start_date is None when --start-date is not provided
    and the endpoint has never been checkpointed; it is passed through as None so
    the first harvest sends no 'from' (see call_pmh_endpoint).

    Args:
        endpoint_id: The endpoint ID to harvest
        pmh_url: The PMH URL for rate limiting
        s3_bucket: S3 bucket for storing records
        start_date: Start date for harvesting, or None for a first harvest (no 'from')
        end_date: End date for harvesting

    Returns:
        Tuple of (endpoint_id, status, response_time, error_message)
    """
    return harvest_single_endpoint(endpoint_id, pmh_url, s3_bucket, start_date, end_date)


def retry_blocked_endpoints(blocked, s3_bucket, end_date, max_workers=RETRY_BLOCKED_WORKERS) -> dict:
    """
    Second, quiet pass over endpoints that ended the run 'blocked' on a 403: few threads, every
    host paced at the maximum interval. Hosts that only 403 under load pass here (oxjob #1425).
    blocked: list of (endpoint_id, pmh_url, start_date). Returns {status: count}.
    """
    logger = logging.getLogger("harvester.main")
    stats = {}
    if not blocked or max_workers <= 0:
        return stats
    logger.info(f"Retrying {len(blocked)} blocked endpoints with {max_workers} workers, hosts paced")
    for _, pmh_url, _ in blocked:
        host_rate_limiter.mark_slow(pmh_url, SLOW_HOST_MAX_INTERVAL)
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {executor.submit(harvest_single_endpoint, eid, url, s3_bucket, start, end_date): url
                   for eid, url, start in blocked}
        for future in as_completed(futures):
            try:
                _, status, _, _ = future.result()
            except Exception as e:
                logger.error(f"Blocked retry failed for {futures[future]}: {e}")
                status = 'connection_error'
            stats[status] = stats.get(status, 0) + 1
    logger.info(f"Blocked retry pass: {stats}")
    return stats


def _is_403(error_msg) -> bool:
    return bool(error_msg) and '403' in str(error_msg)


def harvest_all_endpoints(
    endpoint_data: List[Tuple[str, str]],
    s3_bucket: str,
    start_date,
    end_date,
    max_workers: int = MAX_WORKERS,
    retry_blocked_workers: int = RETRY_BLOCKED_WORKERS
) -> dict:
    """
    Harvest all endpoints in parallel with rate limiting.

    Args:
        endpoint_data: List of (endpoint_id, pmh_url) tuples
        s3_bucket: S3 bucket for storing records
        start_date: Start date for harvesting
        end_date: End date for harvesting
        max_workers: Maximum concurrent threads

    Returns:
        Dict with harvest statistics
    """
    logger = logging.getLogger("harvester.main")
    logger.info(f"Starting parallel harvest of {len(endpoint_data)} endpoints with {max_workers} workers")

    stats = {
        'total': len(endpoint_data),
        'success': 0,
        'blocked': 0,
        'timeout': 0,
        'connection_error': 0,
        'malformed': 0,
        'oai_error': 0,
        'total_time': 0
    }

    start_time = time()

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {
            executor.submit(
                harvest_single_endpoint,
                endpoint_id,
                pmh_url,
                s3_bucket,
                start_date,
                end_date
            ): (endpoint_id, pmh_url)
            for endpoint_id, pmh_url in endpoint_data
        }

        blocked = []
        for future in as_completed(futures):
            endpoint_id, pmh_url = futures[future]
            try:
                result_id, status, response_time, error_msg = future.result()
                stats[status] = stats.get(status, 0) + 1
                if status == 'blocked' and _is_403(error_msg):
                    blocked.append((endpoint_id, pmh_url, start_date))
            except Exception as e:
                logger.error(f"Unexpected error for endpoint {pmh_url}: {e}")
                stats['connection_error'] += 1

    retry_stats = retry_blocked_endpoints(blocked, s3_bucket, end_date, retry_blocked_workers)
    stats['blocked_recovered'] = retry_stats.get('success', 0) + retry_stats.get('empty', 0)
    stats['zyte_requests'] = zyte_requests_made()
    stats['blocked'] -= stats['blocked_recovered']

    stats['total_time'] = time() - start_time

    logger.info(f"Harvest complete in {stats['total_time']:.2f}s")
    logger.info(f"Results: {stats['success']} success, {stats['blocked']} blocked, "
                f"{stats['timeout']} timeout, {stats['connection_error']} connection errors, "
                f"{stats['malformed']} malformed, {stats['oai_error']} OAI errors")

    return stats


# =============================================================================
# CLI ENTRY POINT
# =============================================================================

def main():
    parser = argparse.ArgumentParser(
        description='OAI-PMH Repository Harvester',
        epilog="""
Examples:
  # Harvest all endpoints (daily job)
  python repositories.py --all-endpoints --n_threads 100

  # Harvest a specific endpoint
  python repositories.py --endpoint-id abc123

  # Harvest with custom date range
  python repositories.py --all-endpoints --start-date 2026-01-01 --end-date 2026-01-15
        """
    )

    parser.add_argument('--endpoint-id', help='Specific endpoint ID to harvest')
    parser.add_argument('--start-date', type=parse_date,
                        help='Start date in YYYY-MM-DD format.')
    parser.add_argument('--end-date', type=parse_date,
                        help='End date in YYYY-MM-DD format.')
    parser.add_argument('--all-endpoints', action='store_true',
                        help='Harvest all harvestable endpoints (recommended for daily job)')
    parser.add_argument('--n_threads', type=int, default=MAX_WORKERS,
                        help=f'Number of concurrent harvesting threads (default: {MAX_WORKERS})')
    parser.add_argument('--health-status',
                        help='With --all-endpoints: only endpoints whose last_health_status is in this '
                             'comma-separated list (e.g. blocked,timeout) for a targeted re-run')
    parser.add_argument('--retry-blocked-threads', type=int, default=RETRY_BLOCKED_WORKERS,
                        help=f'Threads for the end-of-run retry of 403-blocked endpoints, hosts paced '
                             f'(default: {RETRY_BLOCKED_WORKERS}; 0 disables)')

    # Legacy flags (kept for backwards compatibility but deprecated)
    parser.add_argument('--core-endpoints', action='store_true',
                        help='DEPRECATED: Use --all-endpoints instead. All endpoints are now treated equally.')
    parser.add_argument('--reliable-endpoints', action='store_true',
                        help='DEPRECATED: Use --all-endpoints instead. All endpoints are now treated equally.')
    parser.add_argument('--other-endpoints', action='store_true',
                        help='DEPRECATED: Use --all-endpoints instead. All endpoints are now treated equally.')
    parser.add_argument('--abandoned-endpoints', action='store_true',
                        help='DEPRECATED: Use --all-endpoints instead. All endpoints are now treated equally.')

    args = parser.parse_args()

    # Configure root logger
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    logger = logging.getLogger("harvester.main")

    # Handle deprecated flags
    if any([args.core_endpoints, args.reliable_endpoints, args.other_endpoints, args.abandoned_endpoints]):
        logger.warning("DEPRECATED: Tier-based flags are deprecated. The harvester now treats all endpoints equally.")
        logger.warning("Using --all-endpoints behavior instead.")
        args.all_endpoints = True

    # Load endpoints and extract IDs + URLs (don't pass ORM objects to threads)
    if args.endpoint_id:
        endpoint = StateManager.get_endpoint(args.endpoint_id, db)
        if not endpoint:
            logger.error(f"No endpoint found with ID: {args.endpoint_id}")
            return
        # Extract data we need, then let the ORM object go
        endpoint_data = [(endpoint.id, endpoint.pmh_url, endpoint.most_recent_date_harvested, endpoint.harvest_in_pieces)]
        logger.info(f"Harvesting single endpoint: {endpoint.pmh_url}")
    elif args.all_endpoints:
        statuses = [x.strip() for x in args.health_status.split(',')] if args.health_status else None
        endpoints = StateManager.get_all_harvestable_endpoints(db, statuses)
        endpoint_data = [(e.id, e.pmh_url, e.most_recent_date_harvested, e.harvest_in_pieces) for e in endpoints]
        logger.info(f"Found {len(endpoint_data)} harvestable endpoints" + (f" with status in {statuses}" if statuses else ""))
    else:
        # Default to all endpoints
        endpoints = StateManager.get_all_harvestable_endpoints(db)
        endpoint_data = [(e.id, e.pmh_url, e.most_recent_date_harvested, e.harvest_in_pieces) for e in endpoints]
        logger.info(f"Found {len(endpoint_data)} harvestable endpoints (use --all-endpoints to suppress this message)")

    if not endpoint_data:
        logger.warning("No endpoints to harvest")
        return

    # Determine date range
    end_date = harvest_end_date(args.end_date)

    if args.start_date:
        # Use specified start date for all endpoints
        start_date = args.start_date

        # Extract just (id, url) for harvest_all_endpoints
        harvest_data = [(eid, url) for eid, url, *_ in endpoint_data]

        # Harvest all endpoints in parallel
        stats = harvest_all_endpoints(
            endpoint_data=harvest_data,
            s3_bucket=S3_BUCKET,
            start_date=start_date,
            end_date=end_date,
            max_workers=args.n_threads,
            retry_blocked_workers=args.retry_blocked_threads
        )
    else:
        # Compute per-endpoint start dates based on most_recent_date_harvested
        # Start date computation now happens inside each thread for new endpoints
        logger.info("Harvesting with per-endpoint date ranges...")

        with ThreadPoolExecutor(max_workers=args.n_threads) as executor:
            futures = {}
            first_dates = {}

            for endpoint_id, pmh_url, most_recent, in_pieces in endpoint_data:
                # None when never checkpointed: a first harvest, no 'from' (see call_pmh_endpoint)
                first_date = run_start(most_recent, in_pieces, pmh_url)
                first_dates[endpoint_id] = first_date

                future = executor.submit(
                    harvest_single_endpoint_with_date_detection,
                    endpoint_id,
                    pmh_url,
                    S3_BUCKET,
                    first_date,
                    end_date
                )
                futures[future] = (endpoint_id, pmh_url)

            stats = {
                'total': len(endpoint_data),
                'success': 0,
                'empty': 0,
                'first_harvest_timeout': 0,
                'blocked': 0,
                'timeout': 0,
                'connection_error': 0,
                'malformed': 0,
                'oai_error': 0
            }

            blocked = []
            for future in as_completed(futures):
                endpoint_id, pmh_url = futures[future]
                try:
                    result_id, status, response_time, error_msg = future.result()
                    stats[status] = stats.get(status, 0) + 1
                    if status == 'blocked' and _is_403(error_msg):
                        blocked.append((endpoint_id, pmh_url, first_dates[endpoint_id]))
                except Exception as e:
                    logger.error(f"Harvesting task failed for {pmh_url}: {str(e)}")
                    stats['connection_error'] += 1

        if not args.endpoint_id:
            retry_stats = retry_blocked_endpoints(blocked, S3_BUCKET, end_date, args.retry_blocked_threads)
            stats['blocked_recovered'] = retry_stats.get('success', 0) + retry_stats.get('empty', 0)
            stats['zyte_requests'] = zyte_requests_made()
            stats['blocked'] -= stats['blocked_recovered']

        logger.info(f"Harvest complete: {stats}")


if __name__ == "__main__":
    main()
