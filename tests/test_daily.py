import json
import time
from datetime import date

from worker import daily, run


class FakeProber:
    """exists() answers from a fixed set of (id, date) pairs."""
    def __init__(self, real):
        self.real = {daily.url(i, date.fromisoformat(d)) for d, i in real.items()}
        self.deadline = time.time() + 60
        self.calls = 0

        class T:
            open = False
        self.th = T()

    def exists(self, u):
        self.calls += 1
        return u in self.real

    def first(self, ids, d):
        for i in ids:
            if self.exists(daily.url(i, d)):
                return i
        return None


def test_url_format():
    assert daily.url(734, date(2019, 9, 24)) == \
        "https://cdn.cse.lk/cmt/upload_cse_report_file/daily_report_734_24-09-2019.pdf"


def test_valid_index_drops_junk():
    j = {"found": {"2019-09-24": 734, "2019-13-01": 5, "x": 1, "2019-09-25": "736", "2019-09-26": True,
                   "2019-09-27": -1}}
    assert daily.valid_index(j) == {"2019-09-24": 734}


def test_walk_forward_skips_holiday_and_stops():
    real = {"2019-09-24": 734, "2019-09-25": 737, "2019-09-26": 741, "2019-09-30": 750}   # 27th: holiday
    found = {"2019-09-24": 734}
    p = FakeProber(real)
    why = daily.walk(p, found, 1, date(2019, 12, 31), [])
    assert found == real
    assert why.startswith(f"{daily.STOP_MISSES}_misses")


def test_walk_backward_and_gap_fill():
    real = {"2019-09-20": 720, "2019-09-23": 726, "2019-09-24": 734}
    found = {"2019-09-24": 734}
    daily.walk(FakeProber(real), found, -1, date(2019, 9, 20), [])
    assert found == real
    found = {"2019-09-20": 720, "2019-09-24": 734}
    assert daily.fill_gaps(FakeProber(real), found, []) == 1 and found["2019-09-23"] == 726


def test_worklist_newest_first_minus_done(tmp_path):
    (tmp_path / "i.json").write_text(json.dumps({"found": {"2019-09-24": 734, "2019-09-26": 741}}))
    (tmp_path / "d.json").write_text(json.dumps({"20190926": "ok"}))
    wl, st = daily.worklist(tmp_path / "i.json", tmp_path / "d.json", 10)
    assert [w["filing_id"] for w in wl] == [20190924] and st["remaining"] == 1
    assert wl[0]["pdf_url"].endswith("daily_report_734_24-09-2019.pdf")


def test_daily_release_expiry():
    from datetime import datetime, timedelta, timezone
    now = datetime.now(timezone.utc)
    assert run.expired("dr123", now - timedelta(days=31), now)
    assert not run.expired("dr123", now - timedelta(days=29), now)
