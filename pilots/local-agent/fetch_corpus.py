"""Fetch a corpus of openly licensed papers from arXiv for the pilot.

    python fetch_corpus.py <output folder> [--per-set 40] [--long 15]

Paper metadata comes from arXiv's OAI-PMH interface (metadataPrefix=arXiv), which carries
each paper's license; only CC BY, CC BY-SA and CC0 papers are kept. PDFs come from
export.arxiv.org, the host arXiv asks scripts to use, at most one request every 3 seconds.

Writes <output>/docs/<arxiv id>.pdf and <output>/manifest.json (id, title, abstract, set,
license, comment, pages claimed by the comment, file). Running it again keeps what is
already downloaded. Nothing it fetches belongs in git.
"""

import argparse
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

OAI = "https://export.arxiv.org/oai2"
PDF = "https://export.arxiv.org/pdf/{}"
AGENT = "driply-pilot-corpus/0.1 (research test; low volume)"
NS = {"oai": "http://www.openarchives.org/OAI/2.0/", "a": "http://arxiv.org/OAI/arXiv/"}
OPEN = re.compile(r"creativecommons\.org/(licenses/by/|licenses/by-sa/|publicdomain/zero/)")
PAGES = re.compile(r"(\d+)\s*pages", re.I)
SETS = ["cs", "stat", "q-bio", "econ", "eess", "q-fin", "physics"]

_last = 0.0


def fetch(url: str, tries: int = 5, max_bytes: int = 30 * 1024 * 1024) -> bytes:
    """GET `url`, at most one request every 3 s, retrying 503 (arXiv's "come back later")."""
    global _last
    for attempt in range(tries):
        wait = 3.0 - (time.monotonic() - _last)
        if wait > 0:
            time.sleep(wait)
        _last = time.monotonic()
        try:
            req = urllib.request.Request(url, headers={"User-Agent": AGENT})
            with urllib.request.urlopen(req, timeout=120) as r:
                data = r.read(max_bytes + 1)
                if len(data) > max_bytes:
                    raise ValueError("too large")
                return data
        except urllib.error.HTTPError as e:
            if e.code == 503 and attempt + 1 < tries:
                time.sleep(int(e.headers.get("Retry-After", "10") or 10))
                continue
            raise
    raise RuntimeError(f"gave up on {url}")


def records(set_name: str, start: str, until: str):
    """Every record of `set_name` stamped between `start` and `until`, page by page."""
    params = {"verb": "ListRecords", "metadataPrefix": "arXiv", "set": set_name, "from": start, "until": until}
    url = OAI + "?" + urllib.parse.urlencode(params)
    while url:
        root = ET.fromstring(fetch(url))
        for rec in root.iterfind(".//oai:record", NS):
            meta = rec.find(".//a:arXiv", NS)
            if meta is None:
                continue
            text = lambda tag, meta=meta: " ".join((meta.findtext(f"a:{tag}", "", NS) or "").split())  # noqa: E731
            yield {
                "id": text("id"),
                "title": text("title"),
                "abstract": text("abstract"),
                "license": text("license"),
                "comment": text("comments"),
                "set": set_name,
            }
        token = root.findtext(".//oai:resumptionToken", "", NS).strip()
        url = OAI + "?" + urllib.parse.urlencode({"verb": "ListRecords", "resumptionToken": token}) if token else ""


def claimed_pages(comment: str) -> int:
    m = PAGES.search(comment)
    return int(m.group(1)) if m else 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("out", type=Path)
    ap.add_argument("--per-set", type=int, default=40)
    ap.add_argument("--long", type=int, default=15, help="papers of 100 to 200 pages, over all sets")
    ap.add_argument("--from", dest="start", default="2025-03-03")
    ap.add_argument("--until", default="2025-03-07")
    ap.add_argument("--max-pdf-mb", type=float, default=30)
    ap.add_argument("--budget-mb", type=float, default=1000, help="stop once docs/ holds this much")
    args = ap.parse_args()
    docs = args.out / "docs"
    docs.mkdir(parents=True, exist_ok=True)
    manifest_path = args.out / "manifest.json"
    manifest = json.loads(manifest_path.read_text("utf-8")) if manifest_path.is_file() else []
    have = {m["id"] for m in manifest}

    picked, long = [], []
    for s in SETS:
        n = 0
        for r in records(s, args.start, args.until):
            if not OPEN.search(r["license"]) or not r["abstract"] or r["id"] in have:
                continue
            have.add(r["id"])  # a paper listed in two sets is taken once
            pages = claimed_pages(r["comment"])
            r["pages_claimed"] = pages
            if 100 <= pages <= 200 and len(long) < args.long:
                long.append(r)
            elif n < args.per_set and pages <= 40:
                picked.append(r)
                n += 1
        print(f"{s}: {n} papers, {len(long)} long so far", flush=True)

    for r in picked + long:
        name = r["id"].replace("/", "_") + ".pdf"
        path = docs / name
        used = sum(f.stat().st_size for f in docs.iterdir())
        if used >= args.budget_mb * 1024 * 1024:
            print(f"  stopped: docs/ holds {used / 2**20:.0f} MB", flush=True)
            break
        if not path.is_file():
            try:
                data = fetch(PDF.format(r["id"]), max_bytes=int(args.max_pdf_mb * 1024 * 1024))
            except Exception as e:  # noqa: BLE001 - one failed paper does not stop the corpus
                print(f"  skipped {r['id']}: {e}", flush=True)
                continue
            if not data.startswith(b"%PDF"):
                print(f"  skipped {r['id']}: not a PDF", flush=True)
                continue
            path.write_bytes(data)
        r["file"] = name
        manifest.append(r)
        manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=1), "utf-8")
        print(f"  {len(manifest)}: {r['id']} ({r['set']}, {r['pages_claimed'] or '?'} pages)", flush=True)
    print(f"{len(manifest)} papers in {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
