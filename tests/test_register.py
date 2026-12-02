import hashlib
import json
import re
from datetime import datetime, timedelta, timezone

from tests.test_worker import make_pdf
from worker import register, run

REGISTER_PAGE = "Twenty Largest Shareholders as at 30 June 2019"


def test_pages_to_keep_register_page_and_next():
    texts = {1: "Statement of financial position", 2: "Notes", 3: REGISTER_PAGE, 4: "1 ABC Holdings 1,000,000 50.0",
             5: "Segment information", 6: "Corporate information"}
    assert register.pages_to_keep(texts) == [2, 3, 4]     # page 2 too: its next page opens with the heading


def test_pages_to_keep_heading_at_top_of_next_page():
    # the private parser also reads page i when page i+1 opens with the heading
    texts = {1: "cover", 2: "explanatory notes", 3: "TOP 20 SHAREHOLDERS\n1 A 100,000 10.0", 4: "end"}
    assert register.pages_to_keep(texts) == [2, 3, 4]


def test_pages_to_keep_public_holding_pages():
    texts = {1: "cover", 2: "Public shareholding (%) 45.2", 3: "other", 4: "Number of public shareholders 2,614",
             5: "x"}
    assert register.pages_to_keep(texts) == [2, 4]


def test_pages_to_keep_match_spanning_pages():
    texts = {1: "a", 2: "public shareholding", 3: "percentage of holding 33.1%", 4: "b"}
    assert register.pages_to_keep(texts) == [2, 3]


def test_window_is_first_60_pages_of_long_documents():
    texts = {i: "filler" for i in range(1, 100)}
    texts[60] = REGISTER_PAGE
    texts[61] = "Top 20 shareholders"         # outside the window: the private stage reads it as empty
    texts[70] = "Public shareholding (%) 40.0"
    assert register.pages_to_keep(texts) == [59, 60]
    short = {i: "filler" for i in range(1, 61)}
    short[60] = "Public shareholding (%) 40.0"
    assert register.pages_to_keep(short) == [60]


def test_process_writes_only_kept_pages(tmp_path):
    pdf = make_pdf(["Statement of profit or loss", REGISTER_PAGE, "1 ABC Holdings 1,000,000 50.0", "Segments"])
    meta = register.process({"filing_id": 77, "symbol": "ABC", "pdf_url": "https://x/y.pdf"}, pdf, str(tmp_path))
    d = tmp_path / "77"
    assert meta["status"] == "ok" and meta["kind"] == "register" and meta["kept"] == [1, 2, 3]
    assert sorted(p.name for p in d.iterdir()) == ["meta.json", "p0001.txt", "p0002.txt", "p0003.txt"]
    assert json.loads((d / "meta.json").read_text())["pages_total"] == 4
    assert register.process({"filing_id": 78}, b"not a pdf", str(tmp_path))["status"] == "bad_pdf"


def test_patterns_match_private_parser_copy():
    # The page finder is a copy of the private parser's patterns; the private repo's tests pin the same sha256
    # (tests/test_register_backfill.py PATTERN_FINGERPRINT). Change both together.
    fp = hashlib.sha256(repr((tuple(register.SH_KEYS), [(r.pattern, r.flags) for r in register.PUB_PCT],
                              (register.PUB_N.pattern, register.PUB_N.flags))).encode()).hexdigest()[:16]
    assert fp == "db5f6526f5f8c116"


def test_register_worklist_validates_and_skips_done(tmp_path):
    t = tmp_path / "t.json"
    t.write_text(json.dumps({"generated_at": "2026-11-30", "items": [
        [3, "AAA", "upload_report_file/a (1).pdf", "2020-01-01"],
        [2, "BBB", "cmt/upload_report_file/b.pdf", "2019-01-01"],
        [1, "CCC", "../../etc/passwd", "2018-01-01"],
        [4, "DDD", "https://evil.example/x.pdf", "2018-01-01"],
        ["5", "EEE", "e.pdf", "2018-01-01"],
        [6, "fff;rm", "f.pdf", "2018-01-01"],
        [3, "AAA", "upload_report_file/a (1).pdf", "2020-01-01"],
        [7, "GGG", "g.pdf"]]}))
    done = tmp_path / "d.json"
    done.write_text(json.dumps({"2": "ok"}))
    wl, st = run.register_worklist(t, done, 100)
    assert [w["filing_id"] for w in wl] == [3, 7]
    assert wl[0]["pdf_url"] == "https://cdn.cse.lk/upload_report_file/a (1).pdf"
    assert wl[0]["alt_urls"] == ["https://cdn.cse.lk/cmt/upload_report_file/a (1).pdf"]
    assert st["invalid"] == 4 and st["remaining"] == 2
    assert run.register_worklist(t, tmp_path / "missing.json", 1)[0][0]["filing_id"] == 3


def test_register_targets_file_is_ids_and_paths_only():
    p = run.REG_TARGETS
    if not p.exists():
        return
    t = json.loads(p.read_text())
    assert set(t) <= {"generated_at", "source", "since", "columns", "count", "items"}
    for row in t["items"]:
        assert len(row) == 4 and isinstance(row[0], int) and re.fullmatch(r"[A-Z0-9.]{1,20}", row[1])
        assert run.safe_path(row[2]) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", row[3])


def test_release_expiry_by_kind():
    now = datetime(2026, 12, 31, tzinfo=timezone.utc)
    assert run.expired("b123", now - timedelta(days=22), now)
    assert not run.expired("b123", now - timedelta(days=20), now)
    assert not run.expired("reg123", now - timedelta(days=8), now)
    assert run.expired("reg123", now - timedelta(days=31), now)
    assert not run.expired("v1.0", now - timedelta(days=400), now)


def test_publish_register_mode_records_its_own_done_list(tmp_path, monkeypatch):
    dist = tmp_path / "dist"
    dist.mkdir()
    (dist / "manifest-reg9-s0.json").write_text(json.dumps({
        "summary": {"attempted": 2, "ok": 1, "ocr_filings": 0, "seconds": 10, "circuit_open": False,
                    "http": {"requests": 2, "errors": 1, "slowdowns": 0, "by_kind": {"http_404": 1}}},
        "filings": {"11": {"status": "ok"}, "12": {"status": "gone"}}}))
    monkeypatch.setattr(run, "REG_DONE", tmp_path / "rd.json")
    monkeypatch.setattr(run, "DONE", tmp_path / "d.json")
    monkeypatch.setattr(run, "RUNS", tmp_path / "runs.jsonl")
    monkeypatch.setitem(run.MODES["register"], "done", tmp_path / "rd.json")
    calls = []
    monkeypatch.setattr(run, "_gh", lambda *a, **k: calls.append(a) or "[]")
    run.main(["publish", "--mode", "register", "--dist", str(dist), "--run-id", "9", "--no-prune"])
    assert json.loads((tmp_path / "rd.json").read_text()) == {"11": "ok", "12": "gone"}
    assert not (tmp_path / "d.json").exists() and calls == []      # no assets -> no release
    rec = json.loads((tmp_path / "runs.jsonl").read_text())
    assert rec["mode"] == "register" and rec["done_total"] == 2
