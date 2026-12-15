"""Command line for the three workflow jobs.

    python -m worker plan    --out worklist.json --max-items 3000
    python -m worker shard   --worklist worklist.json --index 0 --of 8 --budget-minutes 140 --dist dist
    python -m worker publish --dist dist --run-id 123

Every command takes `--mode register` for the shareholder-register back-fill (worker/register.py): the worklist is
`state/register_targets.json` (published by the private repo) minus `state/register_done.json`, shards keep only the
register pages, batches are named `reg<run id>-s<shard>-c<k>.tar.gz.age` and released as `reg<run id>`.

`shard` writes only encrypted batches (`*.tar.gz.age`, age recipient in AGE_RECIPIENT) and a manifest of
statuses (no text) to --dist; the plaintext working copy stays on the runner and is deleted.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import threading
import time
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

from . import daily, extract, fetch, listing, register

ROOT = Path(__file__).resolve().parents[1]
DONE = ROOT / "state/done.json"
RUNS = ROOT / "state/runs.jsonl"
RECIPIENT = ROOT / "AGE_RECIPIENT"
FINAL = {"ok", "bad_pdf", "gone", "too_large"}      # never retried; "error"/"forbidden"/"skipped" are retried
CHUNK_FILES = 250
CHUNK_BYTES = 400_000_000
KEEP_DAYS = 21               # 7 lost data risk: the private ingest was quota-paused 25 Nov-1 Dec with 90 batches unread
REG_TARGETS = ROOT / "state/register_targets.json"
REG_DONE = ROOT / "state/register_done.json"
REG_KEEP_DAYS = 30          # back-fill batches stay longer: the private ingest can be paused by its Actions quota
MODES = {"text": {"done": DONE, "prefix": "b", "process": extract.process},
         "register": {"done": REG_DONE, "prefix": "reg", "process": register.process},
         # CSE Daily Report text: public market data (no personal data), published as plain tar.gz
         "daily": {"done": daily.DONE, "prefix": "dr", "process": daily.process, "encrypt": False}}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def recipient() -> str:
    r = RECIPIENT.read_text().strip()
    if not r.startswith("age1") or len(r) < 50:
        raise SystemExit("AGE_RECIPIENT is not an age X25519 public key")
    return r


def safe_path(p: str) -> bool:
    """A relative path on cdn.cse.lk: printable, no scheme, no parent-directory segment."""
    return (0 < len(p) <= 300 and p.isprintable() and "://" not in p and "\\" not in p and "?" not in p
            and "#" not in p and ".." not in p.split("/"))


def register_worklist(targets_path, done_path, max_items: int) -> tuple[list[dict], dict]:
    """Targets in the published order (newest first) that are not finished. Rows are validated: anything that
    is not [int id, ticker, cdn path, date] is dropped and counted."""
    t = json.loads(Path(targets_path).read_text())
    try:
        done = json.loads(Path(done_path).read_text())
    except (OSError, ValueError):
        done = {}
    out, bad, seen = [], 0, set()
    for row in t.get("items", []):
        ok = (isinstance(row, list) and len(row) >= 3 and isinstance(row[0], int) and isinstance(row[1], str)
              and isinstance(row[2], str) and safe_path(row[2]) and re.fullmatch(r"[A-Z0-9.]{1,20}", row[1] or ""))
        if not ok:
            bad += 1
            continue
        if row[0] in seen or str(row[0]) in done:
            continue
        seen.add(row[0])
        url, alt = listing.urls(row[2])
        out.append({"filing_id": row[0], "symbol": row[1], "kind": "register", "pdf_url": url, "alt_urls": alt,
                    "upload_date": row[3] if len(row) > 3 and isinstance(row[3], str) else None})
    stats = {"targets": len(t.get("items", [])), "done": len(done), "remaining": len(out), "invalid": bad,
             "targets_generated_at": t.get("generated_at")}
    return out[:max_items], stats


def plan(a) -> int:
    if a.mode == "daily":
        wl, res = daily.worklist(a.index_file or daily.INDEX, daily.DONE, a.max_items)
        json.dump(wl, open(a.out, "w"))
        res["this_run"] = len(wl)
        print(json.dumps(res))
        return 0
    if a.mode == "register":
        wl, res = register_worklist(REG_TARGETS, REG_DONE, a.max_items)
        json.dump(wl, open(a.out, "w"))
        res["this_run"] = len(wl)
        print(json.dumps(res))
        return 0
    res = listing.main_plan(fetch.session(), str(DONE), a.out, a.max_items)
    print(json.dumps(res))
    return 0


def _pack(work: Path, fids: list[int], dist: Path, stem: str, rcpt: str | None) -> list[str]:
    """tar.gz chunks of finished filings, each encrypted with age (plaintext removed as soon as it is packed);
    rcpt None (public market data only): the plain tar.gz is the asset."""
    names, chunk, size, k = [], [], 0, 0

    def flush():
        nonlocal chunk, size, k
        if not chunk:
            return
        plain = (work if rcpt else dist) / f"{stem}-c{k}.tar.gz"
        with tarfile.open(plain, "w:gz") as t:
            for fid in chunk:
                t.add(str(work / str(fid)), arcname=str(fid))
        enc = plain
        if rcpt:
            enc = dist / f"{stem}-c{k}.tar.gz.age"
            subprocess.run(["age", "-r", rcpt, "-o", str(enc), str(plain)], check=True)
            plain.unlink()
        for fid in chunk:
            shutil.rmtree(work / str(fid), ignore_errors=True)
        names.append(enc.name)
        chunk, size, k = [], 0, k + 1

    for fid in fids:
        d = work / str(fid)
        if not d.exists():
            continue
        chunk.append(fid)
        size += sum(p.stat().st_size for p in d.rglob("*") if p.is_file())
        if len(chunk) >= CHUNK_FILES or size >= CHUNK_BYTES:
            flush()
    flush()
    return names


def shard(a) -> int:
    t0 = time.time()
    deadline = t0 + a.budget_minutes * 60
    rcpt = recipient() if MODES[a.mode].get("encrypt", True) else None
    items = json.load(open(a.worklist))[a.index::a.of]
    dist, work = Path(a.dist), Path(a.work)
    dist.mkdir(parents=True, exist_ok=True)
    work.mkdir(parents=True, exist_ok=True)
    th = fetch.Throttle(a.concurrency)
    s = fetch.session()
    manifest: dict[str, dict] = {}
    lock = threading.Lock()
    it = iter(items)
    cpus = os.cpu_count() or 2
    pool = ProcessPoolExecutor(cpus)
    process = MODES[a.mode]["process"]
    stop = threading.Event()

    def worker():
        while not stop.is_set():
            with lock:
                item = next(it, None)
            if item is None or time.time() > deadline:
                return
            fid = item["filing_id"]
            try:
                pdf, used, status = fetch.get_pdf(s, th, [item["pdf_url"], *item.get("alt_urls", [])])
            except fetch.CircuitOpen:
                stop.set()
                return
            if pdf is None:
                with lock:
                    manifest[str(fid)] = {"status": status, "url": used}
                continue
            try:
                left = max(60, deadline - time.time() + 600)
                meta = pool.submit(process, {**item, "url_used": used}, pdf, str(work),
                                   min(900, left)).result()
                rec = {k: meta.get(k) for k in ("status", "pages_total", "blank_pages", "seconds", "bytes")}
                rec["ocr_pages"] = len(meta.get("ocr_pages") or [])
                rec["errors"] = (meta.get("errors") or [])[:3]
            except Exception as e:  # noqa: BLE001
                rec = {"status": "error", "errors": [f"{type(e).__name__}: {e}"[:200]]}
                shutil.rmtree(work / str(fid), ignore_errors=True)
            with lock:
                manifest[str(fid)] = rec

    threads = [threading.Thread(target=worker) for _ in range(cpus + a.concurrency)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    pool.shutdown()
    order = [it_["filing_id"] for it_ in items if manifest.get(str(it_["filing_id"]), {}).get("status") == "ok"]
    stem = f"{MODES[a.mode]['prefix']}{a.run_id}-s{a.index}"
    assets = _pack(work, order, dist, stem, rcpt)
    shutil.rmtree(work, ignore_errors=True)
    secs = time.time() - t0
    summary = {"shard": a.index, "assigned": len(items), "attempted": len(manifest),
               "ok": sum(1 for r in manifest.values() if r["status"] == "ok"),
               "ocr_filings": sum(1 for r in manifest.values() if r.get("ocr_pages")),
               "seconds": round(secs), "circuit_open": th.open, "http": th.stats, "assets": assets}
    json.dump({"summary": summary, "filings": manifest}, open(dist / f"manifest-{stem}.json", "w"))
    print(json.dumps(summary))
    return 0


def _gh(*args, check=True) -> str:
    return subprocess.run(["gh", *args], check=check, capture_output=True, text=True).stdout


def publish(a) -> int:
    dist = Path(a.dist)
    mans = sorted(dist.rglob("manifest-*.json"))
    assets = sorted(dist.rglob("*.tar.gz.age" if MODES[a.mode].get("encrypt", True) else "dr*.tar.gz"))
    done_path = MODES[a.mode]["done"]
    done = json.loads(done_path.read_text()) if done_path.exists() else {}
    tot = {"attempted": 0, "ok": 0, "final": 0, "retry": 0, "ocr_filings": 0, "requests": 0, "http_errors": 0,
           "by_kind": {}, "circuit_open": 0, "slowdowns": 0, "shard_seconds": 0}
    for m in mans:
        j = json.load(open(m))
        s = j["summary"]
        tot["attempted"] += s["attempted"]
        tot["ok"] += s["ok"]
        tot["ocr_filings"] += s["ocr_filings"]
        tot["requests"] += s["http"]["requests"]
        tot["http_errors"] += s["http"]["errors"]
        tot["slowdowns"] += s["http"]["slowdowns"]
        tot["circuit_open"] += int(s["circuit_open"])
        tot["shard_seconds"] = max(tot["shard_seconds"], s["seconds"])
        for k, v in s["http"]["by_kind"].items():
            tot["by_kind"][k] = tot["by_kind"].get(k, 0) + v
        for fid, r in j["filings"].items():
            if r["status"] in FINAL:
                done[fid] = r["status"]
                tot["final"] += 1
            else:
                tot["retry"] += 1
    tot["error_rate"] = round(tot["http_errors"] / tot["requests"], 4) if tot["requests"] else None
    tot["filings_per_hour"] = round(tot["attempted"] / tot["shard_seconds"] * 3600) if tot["shard_seconds"] else None
    tag = f"{MODES[a.mode]['prefix']}{a.run_id}"
    if assets:
        title, days, what = {"text": (f"Batch {a.run_id}", KEEP_DAYS, "Encrypted page-text batches (age)"),
                             "register": (f"Register batch {a.run_id}", REG_KEEP_DAYS,
                                          "Encrypted page-text batches (age)"),
                             "daily": (f"Daily report batch {a.run_id}", REG_KEEP_DAYS,
                                       "CSE Daily Report text (pdftotext -layout), public market data")}[a.mode]
        _gh("release", "create", tag, *map(str, assets), "--title", title,
            "--notes", f"{what}. Removed after {days} days.", "--latest=false")
    pruned = prune() if not a.no_prune else 0
    if a.mode == "daily" and a.index_file and Path(a.index_file).exists():
        j = json.loads(Path(a.index_file).read_text())       # validated: only {date: int id} and walk flags kept
        w = j.get("walk") if isinstance(j.get("walk"), dict) else {}
        w = {k: (v if isinstance(v, bool) else str(v)[:60]) for k, v in w.items()
             if k in ("forward_stop", "forward_done", "backward_stop", "backward_done")}
        daily.INDEX.write_text(json.dumps({"found": daily.valid_index(j), "walk": w}, indent=0, sort_keys=True))
    done_path.parent.mkdir(exist_ok=True)
    done_path.write_text(json.dumps(dict(sorted(done.items(), key=lambda kv: int(kv[0]))), separators=(",", ":")))
    rec = {"at": _now(), "run_id": a.run_id, "mode": a.mode, "release": tag if assets else None, "assets": len(assets),
           "done_total": len(done), "pruned_releases": pruned, **tot}
    with open(RUNS, "a") as fh:
        fh.write(json.dumps(rec) + "\n")
    print(json.dumps(rec))
    return 0


def expired(tag: str, created: datetime, now: datetime, days: int = KEEP_DAYS, reg_days: int = REG_KEEP_DAYS) -> bool:
    if re.fullmatch(r"(?:reg|dr)\d+", tag):
        return created < now - timedelta(days=reg_days)
    return bool(re.fullmatch(r"b\d+", tag)) and created < now - timedelta(days=days)


def prune(days: int = KEEP_DAYS) -> int:
    rels = json.loads(_gh("release", "list", "--limit", "500", "--json", "tagName,createdAt") or "[]")
    now = datetime.now(timezone.utc)
    n = 0
    for r in rels:
        if expired(r["tagName"], datetime.fromisoformat(r["createdAt"].replace("Z", "+00:00")), now, days):
            _gh("release", "delete", r["tagName"], "--yes", "--cleanup-tag", check=False)
            n += 1
    return n


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="worker")
    sub = p.add_subparsers(dest="cmd", required=True)
    a1 = sub.add_parser("plan")
    a1.add_argument("--out", default="worklist.json")
    a1.add_argument("--max-items", type=int, default=3000)
    a2 = sub.add_parser("shard")
    a2.add_argument("--worklist", default="worklist.json")
    a2.add_argument("--index", type=int, required=True)
    a2.add_argument("--of", type=int, default=8)
    a2.add_argument("--budget-minutes", type=float, default=140)
    a2.add_argument("--concurrency", type=int, default=fetch.MAX_CONCURRENCY)
    a2.add_argument("--dist", default="dist")
    a2.add_argument("--work", default="work")
    a2.add_argument("--run-id", default="local")
    a4 = sub.add_parser("scan")
    a4.add_argument("--budget-minutes", type=float, default=60)
    a4.add_argument("--out", default="daily_index.json")
    a5 = sub.add_parser("probe")
    a5.add_argument("--spec", required=True, help="JSON list of {date, lo, hi, variants, dates_span, folders}")
    a5.add_argument("--budget-minutes", type=float, default=60)
    a3 = sub.add_parser("publish")
    a3.add_argument("--dist", default="dist")
    a3.add_argument("--run-id", required=True)
    a3.add_argument("--no-prune", action="store_true")
    a3.add_argument("--index-file", help="daily mode: scanned index to validate and store in state/")
    a1.add_argument("--index-file", help="daily mode: scanned index (default state/daily_index.json)")
    for sp in (a1, a2, a3):
        sp.add_argument("--mode", choices=sorted(MODES), default="text")
    a = p.parse_args(argv)
    if a.cmd == "shard" and not 1 <= a.concurrency <= fetch.MAX_CONCURRENCY:
        p.error(f"--concurrency must be 1..{fetch.MAX_CONCURRENCY}")
    if a.cmd == "probe":
        print(json.dumps(daily.probe(json.loads(a.spec), a.budget_minutes)))
        return 0
    if a.cmd == "scan":
        print(json.dumps(daily.scan(a.budget_minutes, a.out)))
        return 0
    return {"plan": plan, "shard": shard, "publish": publish}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
