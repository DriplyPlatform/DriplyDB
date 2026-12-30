"""DocPipe with Driply as its vector store: the pilot's chunks through docpipe.driply_service.

    cd <docpipe checkout, on the driply-index branch>
    uv run python <this file> <docpipe output> --embed <embed-corpus.exe> [--store <folder>]

Starts `python -m docpipe.driply_service` as its own process (a random bearer token, a new
encrypted file), loads every chunk of the pilot's DocPipe output as the ChunkRows DocPipe's index
worker writes (the bge-m3 vectors bridge.py cached), with the scans in a second namespace, and
asks questions.json through DocPipe's own retrievers' calls and its rank fusion (`search.fuse`).
Reports the right file first and in the top 5, and the time each search took over HTTP.
"""

import argparse
import asyncio
import json
import os
import secrets
import shutil
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import httpx

from docpipe.chunking.contract import HEADING_SEPARATOR
from docpipe.driply_service import RemoteDriplyIndex
from docpipe.search import fuse
from docpipe.vectors import ChunkRow, Scope, row_id

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from bridge import ResidentEmbedder  # noqa: E402

COLLECTION = "client_pilot"
SCANS = {"th-notice.png", "en-notice.png", "en-notice-sideways.png", "mix-memo.png"}


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def cached_vectors(folder: Path) -> list[list[float]]:
    import array

    [path] = folder.glob("vectors-bge-m3-int8-*.f32")
    values = array.array("f")
    values.frombytes(path.read_bytes())
    return [list(values[i : i + 1024]) for i in range(0, len(values), 1024)]


def rows(output: Path, namespaces: dict[str, uuid.UUID]) -> list[ChunkRow]:
    out = []
    for source_file in sorted(output.glob("*/source.json")):
        folder = source_file.parent
        source = json.loads(source_file.read_text("utf-8"))
        if "scanned" in source["filename"]:
            continue  # the round-2 copy of the Thai report: keep one copy of it
        if not (folder / "chunks.json").exists() or not any(folder.glob("vectors-bge-m3-int8-*.f32")):
            print(f"skipped {source['filename']}: no chunks or no vectors")
            continue
        chunks = json.loads((folder / "chunks.json").read_text("utf-8"))["chunks"]
        vectors = cached_vectors(folder)
        document = uuid.uuid5(uuid.NAMESPACE_URL, source["sha256"])
        ns = namespaces["scans" if source["filename"] in SCANS else "reports"]
        for chunk, vector in zip(chunks, vectors, strict=True):
            out.append(
                ChunkRow(
                    id=row_id(document, 1, chunk["seq"]),
                    namespace_id=str(ns),
                    document_id=str(document),
                    generation=1,
                    seq=chunk["seq"],
                    folder_id="",
                    folder_lineage=[],
                    page_start=chunk.get("page_start") or 1,
                    page_end=chunk.get("page_end") or 1,
                    char_start=chunk["char_start"],
                    char_end=chunk["char_end"],
                    headings=HEADING_SEPARATOR.join(chunk.get("headings", [])),
                    text=chunk["text"],
                    vector=vector,
                )
            )
    return out


async def run(output: Path, exe: Path, store: Path, pilot_node: Path | None, questions: list[dict]) -> None:
    if pilot_node is not None:
        await run_on_server(output, exe, store, pilot_node, questions)
        return
    store.mkdir(parents=True, exist_ok=True)
    token, port = secrets.token_urlsafe(24), free_port()
    env = {
        **os.environ,
        "DOCPIPE_DRIPLY_PATH": str(store / "vectors.drip"),
        "DOCPIPE_DRIPLY_PASSPHRASE": secrets.token_urlsafe(24),
        "DOCPIPE_DRIPLY_TOKEN": token,
        "DOCPIPE_DRIPLY_PORT": str(port),
    }
    service = subprocess.Popen([sys.executable, "-m", "docpipe.driply_service"], env=env)
    url = f"http://127.0.0.1:{port}"
    try:
        for _ in range(100):
            try:
                httpx.post(f"{url}/v1/ensure_collection", json={"collection": "_ping"}, timeout=1)
                break
            except httpx.TransportError:
                time.sleep(0.1)
        refused = httpx.post(f"{url}/v1/ensure_collection", json={"collection": "x"}).status_code
        print(f"service up on {url}; a request without the token: HTTP {refused}")

        index = RemoteDriplyIndex(url, token)
        await evaluate(index, output, exe, "over HTTP", questions)
    finally:
        service.terminate()
        service.wait(timeout=30)


async def run_on_server(output: Path, exe: Path, store: Path, pilot_node: Path, questions: list[dict]) -> None:
    """The same, with DocPipe on driply-server (a one-node pilot group, throwaway certificates)."""
    from docpipe.vectors_driply_server import ServerDriplyIndex

    folder = store / "server"
    if folder.exists():
        shutil.rmtree(folder)
    node = subprocess.Popen([str(pilot_node), str(folder)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    assert node.stdin is not None and node.stdout is not None
    try:
        ready = json.loads(node.stdout.readline())
        print(f"driply-server up on {ready['address']} (TLS 1.3, a writer token for workspace {ready['workspace']})")
        index = ServerDriplyIndex(
            ready["address"], ready["writer"], 1024, ca_file=ready["ca_file"], server_name=ready["server_name"]
        )
        await evaluate(index, output, exe, "over gRPC", questions)
    finally:
        node.stdin.close()
        node.wait(timeout=60)
        node.stdout.close()


async def evaluate(index: Any, output: Path, exe: Path, how: str, questions: list[dict]) -> None:
    if True:  # the body below was the service run; kept as it was
        namespaces = {"reports": uuid.uuid4(), "scans": uuid.uuid4()}
        all_rows = rows(output, namespaces)
        await index.ensure_collection(COLLECTION)
        started = time.perf_counter()
        for i in range(0, len(all_rows), 64):  # the index worker's batches
            await index.insert(COLLECTION, all_rows[i : i + 64])
        print(f"inserted {len(all_rows)} rows in {time.perf_counter() - started:.1f} s")

        # Which file each document id is, for scoring.
        files = {}
        for source_file in output.glob("*/source.json"):
            source = json.loads(source_file.read_text("utf-8"))
            files[str(uuid.uuid5(uuid.NAMESPACE_URL, source["sha256"]))] = source["filename"]

        embed = ResidentEmbedder(exe, "bge-m3-int8")
        first = top5 = 0
        alone = {"dense": [0, 0], "bm25": [0, 0]}  # right file first, in the top 5
        times: list[float] = []
        for q in questions:
            wanted = q["expect"]["file"].split()
            ns = namespaces["scans" if set(wanted) <= SCANS else "reports"]
            vector = embed(q["q"])
            t = time.perf_counter()
            dense, bm25 = await asyncio.gather(
                index.search_dense(COLLECTION, Scope(ns), vector, 50),
                index.search_bm25(COLLECTION, Scope(ns), q["q"], 50),
            )
            times.append((time.perf_counter() - t) * 1000)
            ranked = [files[str(c.chunk.document_id)] for c in fuse({"dense": dense, "bm25": bm25})[:5]]
            first += bool(ranked) and ranked[0] in wanted
            top5 += any(f in wanted for f in ranked)
            for name, hits in (("dense", dense), ("bm25", bm25)):
                one = [files[str(c.chunk.document_id)] for c in fuse({name: hits})[:5]]
                alone[name][0] += bool(one) and one[0] in wanted
                alone[name][1] += any(f in wanted for f in one)
        embed.close()
        # A namespace sees only itself.
        crossed = await index.search_bm25(COLLECTION, Scope(namespaces["scans"]), "household debt", 5)
        print(f"{len(questions)} questions, DocPipe's fusion over Driply: right file first {first}, in top 5 {top5}")
        for name, (f1, f5) in alone.items():
            print(f"  {name} alone: right file first {f1}, in top 5 {f5}")
        times.sort()
        median, p95 = times[len(times) // 2], times[int(len(times) * 0.95)]
        print(f"dense + BM25 {how}: median {median:.1f} ms, p95 {p95:.1f} ms, max {times[-1]:.1f} ms")
        print(f"report words searched in the scans' namespace: {len(crossed)} hits")
        await index.close()


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[attr-defined]
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("output", type=Path)
    parser.add_argument("--embed", type=Path, required=True)
    parser.add_argument("--store", type=Path, default=Path("C:/Claude/pilot-docpipe-store"))
    parser.add_argument("--server", type=Path, metavar="PILOT_NODE", help="use driply-server: the built pilot_node example")
    parser.add_argument("--questions", type=Path, default=HERE / "questions.json")
    parser.add_argument("--titles", type=Path, metavar="MANIFEST", help="ask each paper's title (fetch_corpus.py manifest)")
    args = parser.parse_args()
    if args.titles:
        manifest = json.loads(args.titles.read_text("utf-8"))
        questions = [{"q": r["title"], "expect": {"file": r["file"]}} for r in manifest if r.get("file")]
    else:
        questions = json.loads(args.questions.read_text("utf-8"))
    asyncio.run(run(args.output, args.embed, args.store, args.server, questions))


if __name__ == "__main__":
    main()
