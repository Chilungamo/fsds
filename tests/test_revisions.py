"""M5 step 2: 10-Ks whose cover says an error was corrected become (or join) cases."""

from datetime import date

import pytest

from radar.db import repo
from radar.explain.causes import classify
from radar.extract.ixbrl import extract, load_document, normalize_flag
from radar.models import FilingRef
from radar.parse.revision_note import revision_note
from radar.pipeline import Pipeline

from .conftest import FIXTURES
from .fake_edgar import FakeEdgar, FakeFiling
from .test_pipeline_db import conn  # noqa: F401  (fixture)

MOHAWK = FakeFiling(851968, "0000851968-26-000011", "10-K", "2026-02-24", "mhk-20251231.htm")
DOC = FIXTURES / "filings" / f"{MOHAWK.accession}_{MOHAWK.doc}.gz"


def test_wingdings_check_boxes():
    # Mohawk tags its ticked cover boxes on the Wingdings glyph "ý"
    assert normalize_flag("ý") == "true" and normalize_flag("¨") == "false"
    assert extract(load_document(DOC)).cover["DocumentFinStmtErrorCorrectionFlag"] == "true"


def test_revision_note_is_the_company_s_own_note():
    note = revision_note(load_document(DOC))
    assert note.startswith("Immaterial Correction of Prior Period Financial Statements")
    assert "intercompany activity impacting accounts receivable" in note
    assert "Indicate by check mark" not in note  # cover boilerplate is skipped
    assert revision_note(b"<html><body>Nothing was corrected.</body></html>") == ""


def queue(conn, flagged: bool | None = True):  # noqa: F811
    conn.execute(
        "INSERT INTO company (cik, name) VALUES (%s, 'Mohawk Industries') ON CONFLICT DO NOTHING",
        (MOHAWK.cik,),
    )
    if flagged is not None:
        conn.execute(
            """INSERT INTO cover_scan (accession, cik, form, filed_date, error_correction,
                 recovery_analysis, source) VALUES (%s, %s, '10-K', %s, %s, true, 'R1.htm')""",
            (MOHAWK.accession, MOHAWK.cik, MOHAWK.filed, flagged),
        )
    repo.insert_filing(
        conn,
        FilingRef(
            MOHAWK.accession,
            MOHAWK.cik,
            "10-K",
            "Mohawk Industries",
            date.fromisoformat(MOHAWK.filed),
            "cover_scan",
        ),
    )
    return FakeEdgar(extra=[MOHAWK]).client()


def test_flagged_10k_opens_a_little_r_case(conn):  # noqa: F811
    (out,) = Pipeline(conn, queue(conn)).drain()
    assert out.state == "DONE" and out.detail.startswith("case.created")
    case = conn.execute("SELECT * FROM restatement_case").fetchone()
    assert (case["type"], case["status"]) == ("LITTLE_R", "CONFIRMED")
    (link,) = conn.execute("SELECT role FROM case_filing").fetchall()
    assert link["role"] == "revision"
    meta = conn.execute("SELECT meta FROM filing").fetchone()["meta"]
    assert meta["recovery_analysis"] is True and meta["deltas"]["source"] == "xbrl"
    assert "intercompany" in meta["revision_note"]
    # net income for 2024 lowered by $3.0 million, as the note says
    ni = conn.execute(
        """SELECT adjustment FROM case_delta WHERE case_id = %s AND canonical_item = 'net_income'
             AND period_end = '2024-12-31' AND period_start = '2024-01-01'""",
        (case["id"],),
    ).fetchone()
    assert ni and float(ni["adjustment"]) == pytest.approx(-3.0e6)
    e = conn.execute("SELECT * FROM case_explanation").fetchone()
    assert e["sentences"][0] == (
        "In its annual report (10-K) filed on February 24, 2026, Mohawk Industries corrected "
        "an error in figures it had previously reported."
    )
    assert "(a “little r” revision)" in " ".join(e["sentences"])
    assert e["validation"]["template_problems_dropped"] == []


def test_flagged_10k_confirms_an_open_warning_case(conn):  # noqa: F811
    edgar = queue(conn)
    warning = FilingRef(
        "0000851968-25-000099",
        MOHAWK.cik,
        "8-K",
        "Mohawk",
        date(2025, 11, 3),
        "manual",
        items=["4.02"],
    )
    repo.insert_filing(conn, warning)
    conn.execute("UPDATE filing SET state = 'DONE' WHERE accession = %s", (warning.accession,))
    case_id = repo.create_case(conn, MOHAWK.cik, "BIG_R", "PENDING", sub_item="a")
    repo.link_filing(conn, case_id, warning.accession, "warning")
    (out,) = Pipeline(conn, edgar).drain()
    assert out.case_id == case_id and out.detail.startswith("case.confirmed")
    case = conn.execute("SELECT * FROM restatement_case").fetchone()
    assert (case["type"], case["status"]) == ("BIG_R", "CONFIRMED")  # corrected, not amended
    roles = {r["role"] for r in conn.execute("SELECT role FROM case_filing")}
    assert roles == {"warning", "revision"}


def test_10k_without_a_ticked_box_is_ignored(conn):  # noqa: F811
    (out,) = Pipeline(conn, queue(conn, flagged=False)).drain()
    assert out.state == "IGNORED"
    assert conn.execute("SELECT count(*) AS n FROM restatement_case").fetchone()["n"] == 0


def test_cause_from_the_note_uses_the_classifier():
    # the classifier reads the company's own note (tuning for revision wording is separate)
    assert isinstance(classify(revision_note(load_document(DOC))), list)
