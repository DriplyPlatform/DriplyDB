"""Load DocPipe's output (docpipe_run.py) into a Driply database as search documents.

    uv run --project sdk/python python pilots/local-agent/bridge.py <docpipe output> <db file>
        [--embed <embed-corpus.exe>] [--model bge-m3-int8]

Each DocPipe chunk becomes one search document in the collection "pilot_docs", id
"<document id>:<seq>", whose text is what DocPipe embeds (the chunk led by its headings), so a hit
is a passage with its pages, not a whole report. With --embed, each chunk also gets a bge-m3
vector, computed by Driply's embed-corpus tool and kept next to DocPipe's files
(vectors-<model>-<hash>.f32), so a second run embeds nothing it embedded before.

Per document the bridge also keeps a record in "pilot_sources" (file, hash, pages, chunk count),
deletes chunks a re-extracted document no longer has, and appends one event to the stream
"pilot_ingest" (its event id is the content hash, so a rerun appends nothing new).
"""

import argparse
import array
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import driply

DOCS = "pilot_docs"
SOURCES = "pilot_sources"
STREAM = "pilot_ingest"
DIMENSIONS = {"bge-m3": 1024, "bge-m3-int8": 1024, "multilingual-e5-small": 384}


def open_db(path: Path) -> driply.Database:
    """The pilot database; encrypted at rest with DRIPLY_PILOT_PASSPHRASE when it is set."""
    return driply.open(path, passphrase=os.environ.get("DRIPLY_PILOT_PASSPHRASE") or None)


def vector_prefix(folder: Path, model: str, texts: list[str]) -> Path:
    digest = hashlib.sha256("\x00".join(texts).encode()).hexdigest()[:16]
    return folder / f"vectors-{model}-{digest}"


def embed_all(folders: list[Path], exe: Path, model: str, processes: int = 2) -> None:
    """Embed every document's missing vectors in one run, so the model loads once (6 to 11 s)
    rather than once per document, then split them into each document's file.

    The run is `processes` embed-corpus processes, each on its share of the cores, one text
    at a time. Measured on 240 of the pilot's chunks (12 cores): 2 processes at batch size 1
    embed 2.3 chunks/s, one process at batch 8 0.85. Batch size 1 also keeps each vector
    independent of its neighbours: the int8 model quantizes a batch as a whole, so the same
    chunk in another batch came out at a cosine of 0.976 to 1.0 to itself."""
    dims = DIMENSIONS[model]
    pending: list[tuple[Path, list[str]]] = []
    for folder in folders:
        texts: list[str] = json.loads((folder / "embedding.json").read_text("utf-8"))
        out = vector_prefix(folder, model, texts).with_suffix(".f32")
        if texts and (not out.exists() or out.stat().st_size < len(texts) * dims * 4):
            pending.append((out, texts))
    if not pending:
        return
    every = [t for _, texts in pending for t in texts]
    print(f"embedding {len(every)} chunks of {len(pending)} documents in one run")
    # Named by what it holds, so a run that stops resumes where it was.
    digest = hashlib.sha256("\x00\x01".join("\x00".join(t) for _, t in pending).encode()).hexdigest()[:16]
    processes = max(1, min(processes, len(every)))
    threads = max(1, (os.cpu_count() or 1) // processes)
    step = -(-len(every) // processes)
    runs = []
    for i in range(processes):
        work = folders[0].parent / f"_embedding-{model}-{digest}-{i}"
        jsonl = work.with_suffix(".jsonl")
        if not jsonl.exists():
            part = every[i * step : (i + 1) * step]
            jsonl.write_text("".join(json.dumps({"text": t}, ensure_ascii=False) + "\n" for t in part), "utf-8")
        env = {**os.environ, "EMBED_THREADS": str(threads)}
        runs.append((work, subprocess.Popen([str(exe), model, str(jsonl), str(work), "8192", "1"], env=env)))
    if any(process.wait() != 0 for _, process in runs):
        raise RuntimeError("embed-corpus failed; run again to resume")
    combined = b"".join(work.with_suffix(".f32").read_bytes() for work, _ in runs)
    if len(combined) != len(every) * dims * 4:
        raise RuntimeError("embed-corpus wrote the wrong number of vectors")
    at = 0
    for out, texts in pending:
        size = len(texts) * dims * 4
        out.with_suffix(".part").write_bytes(combined[at : at + size])
        out.with_suffix(".part").replace(out)
        at += size
    for work, _ in runs:
        work.with_suffix(".f32").unlink()
        work.with_suffix(".jsonl").unlink()


def embed(exe: Path, model: str, texts: list[str], prefix: Path) -> list[list[float]]:
    """Vectors for texts, through embed-corpus (which resumes from what prefix.f32 already holds)."""
    dims = DIMENSIONS[model]
    out = prefix.with_name(prefix.name + ".f32")
    have = out.stat().st_size // (4 * dims) if out.exists() else 0
    if have < len(texts):
        with tempfile.TemporaryDirectory() as tmp:
            jsonl = Path(tmp) / "texts.jsonl"
            jsonl.write_text("".join(json.dumps({"text": t}, ensure_ascii=False) + "\n" for t in texts), "utf-8")
            subprocess.run([str(exe), model, str(jsonl), str(prefix), "8192", "1"], check=True)
    values = array.array("f")
    values.frombytes(out.read_bytes()[: len(texts) * dims * 4])
    if sys.byteorder != "little":
        values.byteswap()
    return [list(values[i * dims : (i + 1) * dims]) for i in range(len(texts))]


class ResidentEmbedder:
    """embed-corpus --serve: the model loaded once, one vector per call."""

    def __init__(self, exe: Path, model: str) -> None:
        self.dims = DIMENSIONS[model]
        self.process = subprocess.Popen([str(exe), model, "--serve", "8192"], stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    def __call__(self, text: str) -> list[float]:
        assert self.process.stdin is not None and self.process.stdout is not None
        self.process.stdin.write((json.dumps({"text": text}, ensure_ascii=False) + "\n").encode())
        self.process.stdin.flush()
        data = self.process.stdout.read(4 * self.dims)
        if len(data) != 4 * self.dims:
            raise RuntimeError("embed-corpus --serve stopped")
        values = array.array("f")
        values.frombytes(data)
        if sys.byteorder != "little":
            values.byteswap()
        return list(values)

    def close(self) -> None:
        if self.process.poll() is None:
            assert self.process.stdin is not None
            self.process.stdin.close()
            self.process.wait(timeout=30)


def byte_len(text: str) -> int:
    return len(text.encode("utf-8"))


def load(folder: Path, db: driply.Database, exe: Path | None, model: str) -> tuple[str, int, bool]:
    source = json.loads((folder / "source.json").read_text("utf-8"))
    chunk_set = json.loads((folder / "chunks.json").read_text("utf-8"))
    texts: list[str] = json.loads((folder / "embedding.json").read_text("utf-8"))
    doc_id = folder.name
    vectors: list[list[float]] | None = None
    if exe is not None and texts:
        vectors = embed(exe, model, texts, vector_prefix(folder, model, texts))

    previous = db.get(SOURCES, doc_id)
    old_count = int(previous.value.get("chunks", 0)) if previous else 0
    now = int(time.time() * 1000)
    with db.transaction() as tx:
        for i, (chunk, text) in enumerate(zip(chunk_set["chunks"], texts, strict=True)):
            document = {
                "id": f"{doc_id}:{chunk['seq']:04d}",
                "text": text,
                "acl": ["*"],
                "uri": f"file:{source['path']}#page={chunk.get('page_start') or 1}",
                "hash": source["sha256"],
                "fetched_at": now,
                "meta": {
                    "document": doc_id,
                    "file": source["filename"],
                    "title": source.get("title"),
                    "seq": chunk["seq"],
                    "pages": [chunk.get("page_start"), chunk.get("page_end")],
                    "headings": chunk.get("headings", []),
                    "chars": [chunk["char_start"], chunk["char_end"]],
                    "ocr": bool(source.get("ocr_pages")),
                },
            }
            if vectors is not None:
                document["model"] = model
                document["chunks"] = [{"start": 0, "end": byte_len(text), "vector": vectors[i]}]
            tx.put_document(DOCS, document)
        for seq in range(len(texts), old_count):  # chunks the document no longer has
            tx.delete_document(DOCS, f"{doc_id}:{seq:04d}")
        tx.put(SOURCES, doc_id, {**source, "chunks": len(texts), "model": model if vectors is not None else None})
    appended = db.append(STREAM, f"{source['sha256']}:{model if vectors is not None else 'keyword'}", {
        "document": doc_id, "file": source["filename"], "chunks": len(texts), "at": now,
    })
    return source["filename"], len(texts), not appended.duplicate


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("docpipe_output", type=Path)
    parser.add_argument("db", type=Path)
    parser.add_argument("--embed", type=Path, help="embed-corpus executable; without it chunks are keyword-only")
    parser.add_argument("--model", default="bge-m3-int8", choices=sorted(DIMENSIONS))
    parser.add_argument("--processes", type=int, default=2, help="embed-corpus processes sharing the cores")
    args = parser.parse_args()
    folders = sorted(p.parent for p in args.docpipe_output.glob("*/source.json"))
    if args.embed is not None:
        embed_all(folders, args.embed, args.model, args.processes)
    with open_db(args.db) as db:
        for folder in folders:
            name, count, new = load(folder, db, args.embed, args.model)
            print(f"  {name}: {count} chunks" + ("" if new else " (unchanged since the last load)"))
        print(f"{len(folders)} documents; {sum(1 for _ in db.records(DOCS))} chunks in {DOCS}")


if __name__ == "__main__":
    main()
