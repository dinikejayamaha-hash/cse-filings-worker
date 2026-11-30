"""Shareholder-register pages of interim statements (the historical register back-fill).

For each target interim statement the worker downloads the PDF, reads the text layer of the pages the private
side would read (all pages of a document of <= 60 pages, else the first 60), and keeps only:
  * every page that names a shareholder table, or whose next page does (first 600 characters), plus the page
    after it: the private parser reads each such page together with its next page;
  * the page(s) spanned by the first match of each public-holding pattern and by every match of the
    public-shareholder-count pattern.
The private parser (cse_alpha/microstructure.parse_register) then sees exactly the pages it would use on the full
text, with the other pages empty. No OCR: the private stage reads the text layer only, so this matches it.

Output for one filing (packed and encrypted with age like the page-text batches; holder names are personal data
and are never written anywhere in plain text outside the runner's scratch directory):
    <filing_id>/meta.json     filing id, symbol, url, sha256, pages_total, considered, kept, status, errors
    <filing_id>/pNNNN.txt     text layer of each kept page

The patterns below are copies of the private repo's page finder (SH_KEYS, PUB_PCT, PUB_N); keep them in step.
"""
from __future__ import annotations

import bisect
import hashlib
import json
import re
import time
from pathlib import Path

from .extract import _w, texts_raw

MAX_PAGES = 60              # the private stage reads the first 60 pages of longer documents
NEXT_HEAD = 600             # characters of the next page checked for a register heading

SH_KEYS = ("largestshareholders", "twentyshareholders", "20shareholders", "majorshareholders", "top20", "toptwenty",
           "twentylargest", "20largest", "twentymajor", "20major", "shareholdersinformation", "shareholderinformation",
           "investorinformation", "shareinformation", "topshareholders", "principalshareholders")
PUB_PCT = [
    re.compile(r"public\s+share\s*holding\s*\(\s*%\s*\)\s*(\d{1,3}(?:\.\d+)?)", re.I),
    re.compile(r"public\s+holding\s+as\s+a\s+%\s+of[^\n]{0,60}?(\d{1,3}\.\d+)\s*%", re.I),
    re.compile(r"(?:public\s+share\s*holdings?|public\s+holding|held\s+by\s+(?:the\s+)?public)[^%\n]{0,120}?(\d{1,3}\.\d+)\s*%", re.I),
    re.compile(r"public\s+share\s*holding[\s\S]{0,200}?percentage(?:\s+of)?\s+holding\s+(\d{1,3}\.\d+)\s*%", re.I),
]
PUB_N = re.compile(r"(?:number|no\.?)\s+of\s+(?:the\s+)?(?:public\s+)?share\s*holders([^\n]{0,70})|"
                   r"comprising\s+of\s+([\d,]+)\s+shareholders", re.I)


def relevant(t: str) -> bool:
    k = re.sub(r"[^a-z0-9]", "", (t or "").lower())
    return any(x in k for x in SH_KEYS)


def considered(n: int) -> list[int]:
    return list(range(1, (n if n <= MAX_PAGES else MAX_PAGES) + 1))


def pages_to_keep(texts: dict[int, str]) -> list[int]:
    """Page numbers (1-based) the register parser needs, given every page's text."""
    pages = considered(len(texts))
    keep: set[int] = set()
    for i in pages:
        t = texts.get(i) or ""
        nxt = (texts.get(i + 1) or "") if i + 1 in pages else ""    # pages past the window read as empty
        if relevant(t) or relevant(nxt[:NEXT_HEAD]):
            keep.add(i)
            if i + 1 in pages:
                keep.add(i + 1)
    # the private parser searches the pages joined with "\n": map each match back to the pages it spans
    starts, pos = [], 0
    for i in pages:
        starts.append(pos)
        pos += len(texts.get(i) or "") + 1
    full = "\n".join(texts.get(i) or "" for i in pages)

    def span(m):
        a = bisect.bisect_right(starts, m.start()) - 1
        b = bisect.bisect_right(starts, max(m.start(), m.end() - 1)) - 1
        keep.update(pages[a:b + 1])

    for rx in PUB_PCT:
        m = rx.search(full)
        if m:
            span(m)
    for m in PUB_N.finditer(full):
        span(m)
    return sorted(keep)


def process(item: dict, pdf: bytes, outdir: str, _ocr_seconds: float = 0) -> dict:
    """Write outdir/<filing_id>/ with the kept pages; returns the meta (also written as meta.json)."""
    t0 = time.time()
    fid = item["filing_id"]
    d = Path(outdir) / str(fid)
    meta = {"filing_id": fid, "symbol": item.get("symbol"), "kind": "register",
            "pdf_url": item.get("url_used") or item.get("pdf_url"),
            "sha256": hashlib.sha256(pdf).hexdigest(), "bytes": len(pdf), "status": "ok", "errors": []}
    try:
        raw, engine = texts_raw(pdf)
    except Exception as e:  # noqa: BLE001
        meta.update(status="bad_pdf", errors=[f"{type(e).__name__}: {e}"[:300]], pages_total=0)
        _w(d / "meta.json", json.dumps(meta))
        return meta
    keep = pages_to_keep(raw)
    for i in keep:
        _w(d / f"p{i:04d}.txt", raw[i])
    meta.update(pages_total=len(raw), engine=engine, considered=len(considered(len(raw))), kept=keep,
                seconds=round(time.time() - t0, 2))
    if not raw:
        meta["status"] = "bad_pdf"
    _w(d / "meta.json", json.dumps(meta))
    return meta
