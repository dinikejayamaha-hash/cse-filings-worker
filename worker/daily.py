"""CSE Daily Report archive (public market data: per-security prices, volume, turnover by board and sector).

The exchange posts each session's Daily Report PDF on its CDN as
    https://cdn.cse.lk/cmt/upload_cse_report_file/daily_report_<id>_<DD-MM-YYYY>.pdf
where <id> is a counter shared with the exchange's other report uploads, so it rises with the date but not by a
fixed step. There is no archive listing, so `scan` walks the calendar: for each weekday it tries the ids just after
(forward) or just before (backward) the nearest session already found, one HEAD request each, until the file
answers 200. Holidays simply miss; a long run of misses ends the walk. Found (date, id) pairs are kept in
state/daily_index.json, so each run resumes where the last stopped.

`process` turns one report into text with `pdftotext -layout` (poppler-utils): the column layout of the
"Share Prices and Trends" and "Daily Movements Equity" tables survives, which the private parser needs.
Output per session (packed as plain tar.gz: public market data, no personal data):
    <yyyymmdd>/meta.json    date, id, url, sha256, bytes, pages, chars, status
    <yyyymmdd>/report.txt   pdftotext -layout output
"""
from __future__ import annotations

import hashlib
import json
import re
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from pathlib import Path

from . import fetch

ROOT = Path(__file__).resolve().parents[1]
INDEX = ROOT / "state/daily_index.json"
DONE = ROOT / "state/daily_done.json"
BASE = "https://cdn.cse.lk/cmt/upload_cse_report_file/"
API = "https://www.cse.lk/api/"
SEEDS = {"2019-09-24": 734, "2019-09-26": 741}     # two reports known to exist (given by the owner)
WINDOW = 40                 # ids tried per weekday; widened after misses
MAX_WINDOW = 160
STOP_MISSES = 25            # consecutive weekday misses that end a walk
NAME_RX = re.compile(r"daily_report_(\d{1,7})_(\d{2})-(\d{2})-(\d{4})\.pdf")
MAX_ID = 10_000_000


def name(i: int, d: date) -> str:
    return f"daily_report_{i}_{d:%d-%m-%Y}.pdf"


def url(i: int, d: date) -> str:
    return BASE + name(i, d)


def valid_index(j) -> dict[str, int]:
    """Only {ISO date: positive int id} survives; anything else in the file is dropped."""
    out = {}
    for k, v in ((j or {}).get("found") or {}).items():
        if (isinstance(k, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", k) and isinstance(v, int)
                and not isinstance(v, bool) and 0 < v < MAX_ID):
            try:
                date.fromisoformat(k)
            except ValueError:
                continue
            out[k] = v
    return dict(sorted(out.items()))


def load_index(path=INDEX) -> dict:
    try:
        j = json.loads(Path(path).read_text())
    except (OSError, ValueError):
        j = {}
    return {"found": valid_index(j), "walk": j.get("walk") if isinstance(j.get("walk"), dict) else {}}


def _weekdays(d: date, step: int):
    while True:
        d += timedelta(days=step)
        if d.weekday() < 5:
            yield d


class Prober:
    def __init__(self, deadline: float):
        self.s = fetch.session()
        self.th = fetch.Throttle()
        self.deadline = deadline
        self.codes: dict[int, int] = {}

    def exists(self, u: str) -> bool | None:
        for attempt in range(4):
            self.th.acquire()
            ok, kind = False, None
            try:
                r = self.s.head(u, timeout=(15, 60), allow_redirects=True)
                c = r.status_code
                self.codes[c] = self.codes.get(c, 0) + 1
                if c == 200:
                    ok = True
                    return True
                if c in (403, 404, 410):
                    ok = True
                    return False
                kind = f"http_{c}"
            except fetch.requests.RequestException as e:
                kind = type(e).__name__
            finally:
                self.th.release(ok, kind)
            time.sleep(min(30, 2 ** attempt))
        return None

    def first(self, ids: list[int], d: date) -> int | None:
        """First id (in the order given) whose report for date d exists; two requests in flight."""
        with ThreadPoolExecutor(2) as ex:
            for k in range(0, len(ids), 2):
                part = ids[k:k + 2]
                res = list(ex.map(lambda i: self.exists(url(i, d)), part))
                for i, r in zip(part, res):
                    if r:
                        return i
        return None


def walk(p: Prober, found: dict[str, int], step: int, until: date, log: list) -> str:
    """Walk weekdays from the newest (step=+1) or oldest (step=-1) found session. Returns why it stopped."""
    if not found:
        return "no_anchor"
    k = max(found) if step > 0 else min(found)
    last_id, misses = found[k], 0
    for d in _weekdays(date.fromisoformat(k), step):
        if (step > 0 and d > until) or (step < 0 and d < until):
            return "reached_limit"
        if time.time() > p.deadline:
            return "budget"
        if p.th.open:
            return "circuit_open"
        if d.isoformat() in found:
            last_id, misses = found[d.isoformat()], 0
            continue
        w = min(MAX_WINDOW, WINDOW * (1 + misses // 3))
        ids = (list(range(last_id + 1, last_id + w + 1)) if step > 0
               else list(range(last_id - 1, max(0, last_id - w - 1), -1)))
        if not ids:
            return "id_floor"
        hit = p.first(ids, d)
        if hit:
            found[d.isoformat()] = hit
            last_id, misses = hit, 0
        else:
            misses += 1
            log.append([d.isoformat(), ids[0], ids[-1]])
            if misses >= STOP_MISSES:
                return f"{STOP_MISSES}_misses_to_{d.isoformat()}"
    return "end"


def fill_gaps(p: Prober, found: dict[str, int], log: list) -> int:
    """Weekdays between two found sessions: try every id strictly between their ids (exact, cheap)."""
    n = 0
    keys = sorted(found)
    for a, b in zip(keys, keys[1:]):
        lo, hi = found[a], found[b]
        if hi - lo <= 1 or hi - lo > MAX_WINDOW:
            continue
        for d in _weekdays(date.fromisoformat(a), 1):
            if d.isoformat() >= b or time.time() > p.deadline:
                break
            hit = p.first(list(range(lo + 1, hi)), d)
            if hit:
                found[d.isoformat()] = hit
                lo = hit
                n += 1
    return n


def listings() -> tuple[dict, dict[str, int]]:
    """What the report-listing endpoints return (paths and dates only) and any daily_report anchors in them."""
    s = fetch.session()
    out, anchors = {}, {}
    for ep in ("cseDaily", "cseDailyNew", "cseWeekly", "cseMonthly"):
        for method in ("post", "get"):
            try:
                r = getattr(s, method)(API + ep, timeout=30)
            except fetch.requests.RequestException as e:
                out[f"{ep}:{method}"] = type(e).__name__
                continue
            txt = r.text[:2_000_000]
            paths = sorted(set(re.findall(r"[A-Za-z0-9_/\-.]+\.pdf", txt)))[:40]
            out[f"{ep}:{method}"] = {"status": r.status_code, "paths": paths}
            for m in NAME_RX.finditer(txt):
                try:
                    d = date(int(m.group(4)), int(m.group(3)), int(m.group(2)))
                except ValueError:
                    continue
                anchors[d.isoformat()] = int(m.group(1))
            if r.status_code == 200:
                break
            time.sleep(1)
    return out, anchors


def scan(budget_minutes: float, out_path: str, today: date | None = None) -> dict:
    t0 = time.time()
    today = today or date.today()
    idx = load_index()
    found = idx["found"]
    lst, anchors = listings()
    p = Prober(t0 + budget_minutes * 60)
    for k, v in {**SEEDS, **anchors}.items():
        if k not in found and p.exists(url(v, date.fromisoformat(k))):
            found[k] = v
    log_f, log_b = [], []
    half = t0 + budget_minutes * 60 * 0.5
    p.deadline = half
    why_f = idx["walk"].get("forward_stop") if idx["walk"].get("forward_done") else walk(p, found, 1, today, log_f)
    p.deadline = t0 + budget_minutes * 60 * 0.95
    why_b = (idx["walk"].get("backward_stop") if idx["walk"].get("backward_done")
             else walk(p, found, -1, date(2000, 1, 1), log_b))
    gaps = fill_gaps(p, found, []) if time.time() < p.deadline else 0
    final = lambda w: w is not None and w not in ("budget", "circuit_open")      # noqa: E731
    walk_state = {"forward_stop": why_f, "forward_done": final(why_f) and why_f != "reached_limit",
                  "backward_stop": why_b, "backward_done": final(why_b)}
    years: dict[str, int] = {}
    for k in found:
        years[k[:4]] = years.get(k[:4], 0) + 1
    res = {"found": len(found), "first": min(found) if found else None, "last": max(found) if found else None,
           "by_year": years, "forward": why_f, "backward": why_b, "gap_fills": gaps,
           "misses_forward_tail": log_f[-5:], "misses_backward_tail": log_b[-5:], "http": p.th.stats,
           "codes": p.codes, "seconds": round(time.time() - t0), "listings": lst, "listing_anchors": anchors}
    Path(out_path).write_text(json.dumps({"found": found, "walk": walk_state}, indent=0, sort_keys=True))
    return res


def worklist(index_path, done_path, max_items: int) -> tuple[list[dict], dict]:
    found = valid_index(json.loads(Path(index_path).read_text()))
    try:
        done = json.loads(Path(done_path).read_text())
    except (OSError, ValueError):
        done = {}
    items = []
    for k in sorted(found, reverse=True):          # newest first: the chart-overlap sessions validate first
        fid = int(k.replace("-", ""))
        if str(fid) in done:
            continue
        items.append({"filing_id": fid, "symbol": "", "kind": "daily", "date": k, "report_id": found[k],
                      "pdf_url": url(found[k], date.fromisoformat(k)), "alt_urls": []})
    return items[:max_items], {"sessions": len(found), "done": len(done), "remaining": len(items)}


def to_text(pdf: bytes, timeout: int = 300) -> tuple[str, int]:
    with tempfile.TemporaryDirectory() as td:
        f = Path(td) / "r.pdf"
        f.write_bytes(pdf)
        r = subprocess.run(["pdftotext", "-layout", "-enc", "UTF-8", str(f), "-"], capture_output=True,
                           timeout=timeout)
        if r.returncode != 0:
            raise ValueError(f"pdftotext exit {r.returncode}: {r.stderr[:200]!r}")
        txt = r.stdout.decode("utf-8", "replace")
    return txt, txt.count("\f") + (0 if txt.endswith("\f") or not txt else 1)


def process(item: dict, pdf: bytes, outdir: str, _ocr_seconds: float = 0) -> dict:
    t0 = time.time()
    fid = item["filing_id"]
    d = Path(outdir) / str(fid)
    d.mkdir(parents=True, exist_ok=True)
    meta = {"filing_id": fid, "kind": "daily", "date": item.get("date"), "report_id": item.get("report_id"),
            "pdf_url": item.get("url_used") or item.get("pdf_url"), "sha256": hashlib.sha256(pdf).hexdigest(),
            "bytes": len(pdf), "status": "ok", "errors": []}
    try:
        txt, pages = to_text(pdf)
        (d / "report.txt").write_text(txt, encoding="utf-8")
        meta.update(pages_total=pages, chars=len(txt))
        if len(txt.strip()) < 200:
            meta["status"] = "bad_pdf"
    except Exception as e:  # noqa: BLE001
        meta.update(status="bad_pdf", errors=[f"{type(e).__name__}: {e}"[:300]], pages_total=0)
    meta["seconds"] = round(time.time() - t0, 2)
    (d / "meta.json").write_text(json.dumps(meta))
    return meta


VARIANTS = {
    "base": lambda i, d: f"daily_report_{i}_{d:%d-%m-%Y}.pdf",
    "nopad": lambda i, d: f"daily_report_{i}_{d.day}-{d.month}-{d.year}.pdf",
    "iso": lambda i, d: f"daily_report_{i}_{d:%Y-%m-%d}.pdf",
    "under": lambda i, d: f"daily_report_{i}_{d:%d_%m_%Y}.pdf",
    "cap": lambda i, d: f"Daily_Report_{i}_{d:%d-%m-%Y}.pdf",
    "yy": lambda i, d: f"daily_report_{i}_{d:%d-%m-%y}.pdf",
    "compact": lambda i, d: f"daily_report_{i}_{d:%d%m%Y}.pdf",
}


def probe(spec: list[dict], budget_minutes: float = 60) -> dict:
    """Read-only probe: for each {date, lo, hi, variants, dates_span} try every id in [lo, hi] under each name
    variant for the date (and, with dates_span, under the base name for the following weekdays too). Also prints
    the first entries of the cseDaily listing in full (public metadata) to find a numeric id field."""
    t0 = time.time()
    s = fetch.session()
    out: dict = {"listing": {}}
    for ep in ("cseDaily", "cseDailyNew"):
        try:
            j = s.post(API + ep, timeout=30).json()
            out["listing"][ep] = json.dumps(j)[:3000]
        except Exception as e:  # noqa: BLE001
            out["listing"][ep] = type(e).__name__
    p = Prober(t0 + budget_minutes * 60)
    hits = []
    for sp in spec:
        d0 = date.fromisoformat(sp["date"])
        dates = [d0] + [d for _, d in zip(range(sp.get("dates_span", 0)), _weekdays(d0, 1))]
        for i in range(sp["lo"], sp["hi"] + 1):
            if time.time() > p.deadline:
                break
            for v in sp.get("variants", ["base"]):
                for d in (dates if v == "base" else [d0]):
                    for folder in sp.get("folders", ["upload_cse_report_file/"]):
                        u = "https://cdn.cse.lk/cmt/" + folder + VARIANTS[v](i, d)
                        if p.exists(u):
                            hits.append([i, d.isoformat(), v, folder])
    out.update(hits=hits, codes=p.codes, http=p.th.stats, seconds=round(time.time() - t0))
    return out
