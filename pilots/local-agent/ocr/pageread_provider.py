"""A DocPipe OCR provider that reads scanned pages with PageRead (akarapolb/PageRead, the reader
Center Work uses: OpenThai 2.0 for Thai and English, PaddleOCR for Latin-only lines).

It runs PageRead's engine in one Node process (pageread-ocr.mjs) and turns its lines into a
DoclingDocument with DocPipe's own OpenThai mapping (`openthai.to_document`): PageRead's lines
have the shape that mapping reads ({text, box, words: [{text, box}]}, boxes in the picture's
pixels). DocPipe's code is not changed; this file is imported by the pilot's runner only.
"""

import asyncio
import json
import struct
import subprocess
import threading
from pathlib import Path
from typing import Any, ClassVar

from docpipe.extraction.ports import RawOutput
from docpipe.extraction.providers.base import OcrError, OcrPage, OcrProvider, PageImage
from docpipe.extraction.providers.ocr.openthai import png_size, to_document

HERE = Path(__file__).resolve().parent


class PageReadProvider(OcrProvider):
    name: ClassVar[str] = "pageread"
    positions: ClassVar[bool] = True

    def __init__(self, pageread_dir: Path, engine: str = "openthai", node: str = "node") -> None:
        if not (pageread_dir / "dist" / "node" / "index.js").is_file():
            raise FileNotFoundError(f"no built PageRead in {pageread_dir} (run npm install && npm run build there)")
        self.command = [node, str(HERE / "pageread-ocr.mjs"), str(pageread_dir), engine]
        self.concurrency = 1  # one Node process, one page at a time
        self._process: subprocess.Popen[bytes] | None = None
        self._lock = threading.Lock()
        self._next_id = 0

    async def read_page(self, page: PageImage) -> OcrPage:
        result = await asyncio.to_thread(self._read, page.png)
        width, height = png_size(page.png)
        scale = (page.size.width / width, page.size.height / height)
        document = to_document(result.get("lines", []), scale)
        raw = json.dumps(result, ensure_ascii=False).encode()
        return OcrPage(document, RawOutput(raw, "application/json"))

    def _start(self) -> subprocess.Popen[bytes]:
        process = subprocess.Popen(self.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        assert process.stdout is not None
        line = process.stdout.readline()
        if line.strip() != b"ready":
            raise OcrError(f"PageRead did not start: {line[:200]!r}")
        return process

    def _read(self, png: bytes) -> dict[str, Any]:
        with self._lock:
            if self._process is None or self._process.poll() is not None:
                self._process = self._start()
            process = self._process
            assert process.stdin is not None and process.stdout is not None
            self._next_id += 1
            header = json.dumps({"id": self._next_id}).encode()
            process.stdin.write(struct.pack("<I", len(header)) + header + struct.pack("<I", len(png)) + png)
            process.stdin.flush()
            answer = json.loads(process.stdout.readline())
        if "error" in answer:
            raise OcrError(f"PageRead: {answer['error']}")
        page: dict[str, Any] = answer["page"]
        return page

    async def close(self) -> None:
        with self._lock:
            if self._process is not None and self._process.poll() is None:
                assert self._process.stdin is not None
                self._process.stdin.close()
                self._process.wait(timeout=30)
            self._process = None
