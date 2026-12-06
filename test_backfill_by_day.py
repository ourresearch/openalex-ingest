"""backfill_by_day refuses feeds that date records to the second (oxjob #1287)."""
import os
from unittest import mock

import requests

os.environ.setdefault("SOURCES_DATABASE_URL", "postgresql://test:test@127.0.0.1:1/test")

import backfill_by_day as B  # noqa: E402


def identify(earliest):
    r = mock.Mock()
    r.text = f"<OAI-PMH><Identify><earliestDatestamp>{earliest}</earliestDatestamp></Identify></OAI-PMH>"
    return r


def test_seconds_feed_is_flagged():
    with mock.patch.object(B.requests, "get", return_value=identify("2016-03-29T13:54:54Z")):
        assert B.dates_to_the_second("https://example.org/oai") is True


def test_day_feed_passes():
    with mock.patch.object(B.requests, "get", return_value=identify("2002-09-23")):
        assert B.dates_to_the_second("https://example.org/oai") is False


def test_unreadable_identify_passes():
    with mock.patch.object(B.requests, "get", side_effect=requests.Timeout()):
        assert B.dates_to_the_second("https://example.org/oai") is None
    page = mock.Mock(text="O servico nao esta disponivel.")
    with mock.patch.object(B.requests, "get", return_value=page):
        assert B.dates_to_the_second("https://example.org/oai") is None
