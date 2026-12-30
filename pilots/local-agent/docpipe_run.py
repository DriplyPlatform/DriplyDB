"""Run DocPipe's own extraction and chunking on a folder of files, without its services.

    cd <docpipe checkout>
    uv run python <this file> <input folder> <output folder> [--pageread <PageRead folder>]

For each file this calls what DocPipe's workers call (`extraction.engine.extract`, then the
block chunker) and writes what DocPipe stores per document (README, "Contracts"):

    <output>/<document id>/extraction.json  document.md  chunks.json  raw/  images/
    <output>/<document id>/source.json      the file's name, size, SHA-256, OCR reader
    <output>/<document id>/embedding.json   each chunk's text as DocPipe embeds it (headings first)

No Postgres, object storage, queue or Milvus: those only move these files around. Scanned pages
are read with PageRead (ocr/pageread_provider.py). The document id is the first 16 bytes of the
file's SHA-256, so running again skips files already done and redoes changed ones.
"""

import argparse
import asyncio
import hashlib
import json
import logging
import os
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent

# DocPipe's settings demand these even though nothing here connects to them.
os.environ.setdefault("DOCPIPE_DATABASE_URL", "postgresql://unused/unused")
os.environ.setdefault("DOCPIPE_MILVUS_URI", "http://unused:19530")
for name in ("S3_ACCESS_KEY_ID", "S3_SECRET_ACCESS_KEY", "S3_BUCKET", "ADMIN_USERNAME", "ADMIN_PASSWORD", "SESSION_SECRET"):
    os.environ.setdefault(f"DOCPIPE_{name}", "unused-by-this-runner-" + "x" * 32)
os.environ.setdefault("DOCPIPE_MAX_PAGES", "200")
os.environ.setdefault("DOCPIPE_MAX_FILE_BYTES", str(50 * 1024 * 1024))

from docpipe.chunking.block import BlockChunker  # noqa: E402
from docpipe.chunking.contract import with_headings  # noqa: E402
from docpipe.config import Settings  # noqa: E402
from docpipe.extraction import wiring  # noqa: E402
from docpipe.extraction.engine import extract  # noqa: E402
from docpipe.extraction.ports import ExtractionError  # noqa: E402
from docpipe.extraction.providers.docling import DoclingProvider  # noqa: E402

sys.path.insert(0, str(HERE / "ocr"))
from pageread_provider import PageReadProvider  # noqa: E402

SUFFIXES = {".pdf", ".png", ".jpg", ".jpeg", ".tif", ".tiff", ".webp", ".docx", ".pptx", ".xlsx", ".html", ".htm", ".md", ".txt", ".csv"}


def write(path: Path, data: bytes | str) -> None:
    """Write through a temporary name, so a killed run never leaves half a file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".partial")
    tmp.write_bytes(data.encode() if isinstance(data, str) else data)
    tmp.replace(path)


async def run(inputs: Path, output: Path, pageread: Path, shard: tuple[int, int] = (0, 1)) -> int:
    settings = Settings()
    docling = DoclingProvider(wiring.docling_config(settings), slots=1)
    ocr = PageReadProvider(pageread)
    chunker = BlockChunker()
    limits = wiring.limits(settings)
    failed = 0
    files = sorted(p for p in inputs.rglob("*") if p.is_file() and p.suffix.lower() in SUFFIXES)
    part, parts = shard
    files = files[part::parts]
    print(f"{len(files)} files in {inputs}" + (f" (part {part + 1} of {parts})" if parts > 1 else ""))
    try:
        for path in files:
            data = path.read_bytes()
            digest = hashlib.sha256(data).hexdigest()
            doc_id = digest[:32]
            folder = output / doc_id
            done = folder / "source.json"
            if done.is_file() and json.loads(done.read_text("utf-8")).get("sha256") == digest:
                print(f"  {path.name}: already done ({doc_id})")
                continue
            started = time.monotonic()
            try:
                result = await extract(
                    data,
                    path.name,
                    limits=limits,
                    docling=docling,
                    ocr=ocr,
                    render_dpi=settings.typhoon_render_dpi,
                    images="files",
                )
            except ExtractionError as exc:
                failed += 1
                print(f"  {path.name}: FAILED: {exc}")
                continue
            except Exception as exc:  # noqa: BLE001 - one bad file does not stop a corpus
                failed += 1
                print(f"  {path.name}: FAILED ({type(exc).__name__}): {exc}")
                continue
            chunk_set = await chunker.chunk(result.document, result.markdown)
            chunks = chunk_set.chunks
            write(folder / "extraction.json", result.document.model_dump_json())
            write(folder / "document.md", result.markdown)
            write(folder / "chunks.json", chunk_set.model_dump_json())
            for name, raw in result.raw.items():
                write(folder / "raw" / name, raw.data)
            for name, image in result.images.items():
                write(folder / "images" / name, image.data)
            write(
                folder / "embedding.json",
                json.dumps([with_headings(c.headings, c.text) for c in chunks], ensure_ascii=False),
            )
            ocr_pages = [p.number for p in result.document.pages if p.ocr]
            source = {
                "filename": path.name,
                "path": str(path.relative_to(inputs)).replace("\\", "/"),
                "size": len(data),
                "sha256": digest,
                "title": result.document.title,
                "pages": len(result.document.pages),
                "ocr_pages": ocr_pages,
                "ocr_reader": "pageread/openthai" if ocr_pages else None,
                "chunks": len(chunks),
                "extracted_s": round(time.monotonic() - started, 1),
            }
            write(done, json.dumps(source, ensure_ascii=False, indent=2))  # last: marks the folder complete
            print(
                f"  {path.name}: {source['pages']} pages ({len(ocr_pages)} by OCR), "
                f"{len(chunks)} chunks, {source['extracted_s']} s -> {doc_id}"
            )
    finally:
        await ocr.close()
        await docling.close()
    return 1 if failed else 0


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("inputs", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--pageread", type=Path, default=Path(os.environ.get("PAGEREAD_DIR", "C:/Claude/PageRead")))
    parser.add_argument("--shard", default="1/1", help="run part i of n (i/n): n processes share a folder")
    args = parser.parse_args()
    part, parts = (int(x) for x in args.shard.split("/"))
    if not 1 <= part <= parts:
        parser.error("--shard is i/n with 1 <= i <= n")
    logging.basicConfig(level=os.environ.get("DOCPIPE_LOG_LEVEL", "WARNING"))
    sys.exit(asyncio.run(run(args.inputs, args.output, args.pageread, (part - 1, parts))))


if __name__ == "__main__":
    main()
