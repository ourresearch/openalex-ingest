"""repec.py: RePEc's AMF files become the oai_dc records Repo.py reads (oxjob #2571). Offline; records trimmed from the
files served on 26 Dec 2026."""
from datetime import date
import os
import pathlib

import defusedxml.ElementTree as DefusedET
import pytest
from sickle.oaiexceptions import NoRecordsMatch

import repec

OAI = f"{{{repec.OAI_NS}}}"
DC = f"{{{repec.DC_NS}}}"
AMF = '<amf xmlns="http://amf.openlib.org"><text id="{}">{}</text></amf>'

PAPER = AMF.format("RePEc:bis:biswps:793", """
  <type>preprint</type><ispartof><collection ref="RePEc:bis:biswps"/></ispartof>
  <title>Global real rates: a secular approach</title><abstract>The current environment.</abstract>
  <keywords>real interest rates, financial boom-bust cycle</keywords>
  <date event="modified">2019-08</date><date event="created">2019-07</date>
  <file><url>https://www.bis.org/publ/work793.pdf</url><format>application/pdf</format></file>
  <hasauthor><person><name>Pierre-Olivier Gourinchas</name><email>a@b.org</email></person></hasauthor>
  <hasauthor><person><name>Hélène Rey</name><familyname>Rey</familyname><givenname>Hélène</givenname></person></hasauthor>""")
CHAPTER = AMF.format("RePEc:nbr:nberch:15415", """
  <title>The Missing Value of Data</title><displaypage>http://www.nber.org/chapters/c15415</displaypage>
  <file><url>http://www.nber.org/chapters/c15415.pdf</url></file>
  <hasauthor><person><name>Laura Veldkamp</name></person></hasauthor>
  <haseditor><person><name>An Editor</name></person></haseditor>
  <ispartof><text ref="RePEc:nbr:nberbk:rame-1"><title>NBER Macroeconomics Annual 2026, volume 41</title>
  <type>book</type></text></ispartof>""")
ARTICLE = AMF.format("RePEc:cvp:jogedi:v:2:y:2024:i:1:id:76", """
  <type>article</type><title>Public management</title>
  <serial><issuedate>2024</issuedate><volume>2</volume><journaltitle>JoGEDIS</journaltitle></serial>""")


def parse(xml):
    record = repec.to_oai_record(xml.encode(), "2026-12-24")
    root = DefusedET.fromstring(record.raw)  # what save_batch does with every record
    dc = root.find(f"{OAI}metadata/{{{repec.OAI_DC_NS}}}dc")
    return record, {t: [e.text for e in dc.findall(f"{DC}{t}")] for t in
                    ("identifier", "type", "title", "description", "subject", "date", "creator")}


def test_working_paper():
    record, f = parse(PAPER)
    assert record.header.identifier == "oai:RePEc:bis:biswps:793"  # the id the OAI server gave it
    assert record.header.datestamp == "2026-12-24"
    assert f == {"identifier": ["RePEc:bis:biswps:793", "https://www.bis.org/publ/work793.pdf"], "type": ["preprint"],
                 "title": ["Global real rates: a secular approach"], "description": ["The current environment."],
                 "subject": ["real interest rates", "financial boom-bust cycle"], "date": ["2019-07"],
                 "creator": ["Pierre-Olivier Gourinchas", "Rey, Hélène"]}


def test_chapter_keeps_its_own_title_and_type_not_its_books():
    _, f = parse(CHAPTER)
    assert f["title"] == ["The Missing Value of Data"]
    assert f["type"] == ["info:eu-repo/semantics/bookPart"]
    assert f["creator"] == ["Laura Veldkamp"]
    assert f["identifier"][1:] == ["http://www.nber.org/chapters/c15415", "http://www.nber.org/chapters/c15415.pdf"]


def test_article_takes_its_issues_date_and_a_record_with_no_link_its_repec_page():
    _, f = parse(ARTICLE)
    assert f["date"] == ["2024"]
    assert f["identifier"] == ["RePEc:cvp:jogedi:v:2:y:2024:i:1:id:76",
                               "https://econpapers.repec.org/RePEc:cvp:jogedi:v:2:y:2024:i:1:id:76"]


def test_a_file_with_no_paper_is_refused():
    with pytest.raises(ValueError):
        repec.to_oai_record(b'<amf xmlns="http://amf.openlib.org"><collection id="RePEc:bis:biswps"/></amf>', "2026-12-24")


def test_listing_keeps_papers_written_in_the_window():
    lines = ["drwxr-xr-x          4,096 2026/12/24 16:27:14 bis/biswps\n",
             "-rw-r--r--          1,040 2026/12/24 22:45:19 bis/biswps/793.amf.xml\n",  # rsync 3 writes commas
             "-rw-r--r--            718 2026/12/23 22:45:19 for/ijafaa/y%3A2025%3Ai%3A78.amf.xml\n",
             "-rw-r--r--            718 2026/12/22 22:45:19 bis/biswps/1.amf.xml\n",
             "-rw-r--r--            718 2026/12/24 22:45:19 bis/biswps.amf.xml\n"]  # a series, not a paper
    assert list(repec.parse_listing(lines, date(2026, 12, 23), date(2026, 12, 24))) == [
        (date(2026, 12, 24), "bis/biswps/793.amf.xml"), (date(2026, 12, 23), "for/ijafaa/y%3A2025%3Ai%3A78.amf.xml")]


def serve(monkeypatch, files):
    """repec.fetch copies these {path: xml} files instead of RePEc's."""
    def fetch(paths, folder):
        for p in (p for p in paths if p in files):
            pathlib.Path(folder, p).parent.mkdir(parents=True, exist_ok=True)
            pathlib.Path(folder, p).write_text(files[p])
    monkeypatch.setattr(repec, "fetch", fetch)


def test_window_reads_its_files_and_skips_one_that_is_gone(monkeypatch):
    serve(monkeypatch, {"bis/biswps/793.amf.xml": PAPER, "nbr/nberch/15415.amf.xml": CHAPTER})
    day = date(2026, 12, 24)
    monkeypatch.setattr(repec, "list_files", lambda first, last: [
        (day, "bis/biswps/793.amf.xml"), (day, "bis/biswps/gone.amf.xml"), (day, "nbr/nberch/15415.amf.xml")])
    records = repec.RepecRecords(date(2026, 12, 23), day)
    assert records.total == 3
    assert [r.header.identifier for r in records] == ["oai:RePEc:bis:biswps:793", "oai:RePEc:nbr:nberch:15415"]


def test_many_unreadable_files_fail_the_run(monkeypatch):
    serve(monkeypatch, {})
    with pytest.raises(ConnectionError):
        list(repec.read_files([(date(2026, 12, 24), f"a/b/{i}.amf.xml") for i in range(20)]))


def test_an_empty_window_and_a_missing_checkpoint(monkeypatch):
    monkeypatch.setattr(repec, "list_files", lambda first, last: [])
    with pytest.raises(NoRecordsMatch):
        repec.RepecRecords(date(2026, 12, 23), date(2026, 12, 24))
    with pytest.raises(ValueError):
        repec.RepecRecords(None)


def test_a_failed_rsync_raises(monkeypatch, tmp_path):
    fake = tmp_path / "rsync"
    fake.write_text("#!/bin/sh\necho 'connection refused' >&2\nexit 10\n")
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    with pytest.raises(ConnectionError, match="connection refused"):
        repec.list_files(date(2026, 12, 23), date(2026, 12, 24))
