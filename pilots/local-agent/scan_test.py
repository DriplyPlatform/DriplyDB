"""Thai scans with a known answer: turn a text PDF into a "scanned" one, then score the OCR.

    cd <docpipe checkout>
    uv run python <this file> make <text.pdf> <scanned.pdf>      # pages as images, tilted, noisy
    uv run python <this file> score <text.pdf> <docpipe output folder> <scanned file name>

`make` renders each page at 200 dpi in grey, tilts it by a small angle that changes from page to
page, adds noise and saves it as JPEG at quality 60. The PDF that results has no text layer, so
DocPipe sends every page to OCR. `score` compares what PageRead read on each page (DocPipe keeps it
in raw/pageread-pNNNN.json) with the original PDF's text layer: the character error rate (edit
distance over the reference length) with all whitespace removed, since line breaks and spaces are
not what is being measured. Reading order counts against that rate (a chart page read label by
label), so it also gives the share of the reference's characters found anywhere on the page.
"""

import io
import json
import random
import sys
import unicodedata
from collections import Counter
from pathlib import Path

import pymupdf as fitz  # a DocPipe dependency
from PIL import Image, ImageFilter


def make(src: Path, dest: Path) -> None:
    rng = random.Random(7)
    out = fitz.open()
    with fitz.open(src) as pdf:
        for page in pdf:
            pix = page.get_pixmap(dpi=200, colorspace=fitz.csGRAY)
            image = Image.frombytes("L", (pix.width, pix.height), pix.samples)
            angle = rng.uniform(-1.2, 1.2)
            image = image.rotate(angle, resample=Image.BICUBIC, expand=False, fillcolor=255)
            noise = Image.effect_noise(image.size, 18)
            image = Image.blend(image, noise, 0.08).filter(ImageFilter.GaussianBlur(0.4))
            buffer = io.BytesIO()
            image.save(buffer, format="JPEG", quality=60)
            sheet = out.new_page(width=page.rect.width, height=page.rect.height)
            sheet.insert_image(sheet.rect, stream=buffer.getvalue())
            print(f"page {page.number + 1}: tilted {angle:+.2f} degrees")
    out.save(dest)
    print(f"{dest}: {len(out)} pages, {dest.stat().st_size / 1e6:.1f} MB")


def normal(text: str) -> str:
    return "".join(unicodedata.normalize("NFC", text).split())


def distance(a: str, b: str) -> int:
    """Levenshtein distance, two rows."""
    if len(a) < len(b):
        a, b = b, a
    previous = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        current = [i]
        for j, cb in enumerate(b, 1):
            current.append(min(previous[j] + 1, current[j - 1] + 1, previous[j - 1] + (ca != cb)))
        previous = current
    return previous[-1]


def score(src: Path, output: Path, name: str) -> None:
    sys.stdout.reconfigure(encoding="utf-8")
    folder = next(p.parent for p in output.glob("*/source.json") if json.loads(p.read_text("utf-8"))["filename"] == name)
    total_ref = total_err = total_found = 0
    rows = []
    with fitz.open(src) as pdf:
        for page in pdf:
            ref = normal(page.get_text())
            raw = folder / "raw" / f"pageread-p{page.number + 1:04d}.json"
            got = normal(json.loads(raw.read_text("utf-8")).get("text", "")) if raw.exists() else ""
            if not ref:
                continue
            err = distance(ref, got)
            thai = sum("฀" <= c <= "๿" for c in ref) / len(ref)
            found = sum((Counter(ref) & Counter(got)).values())
            rows.append((page.number + 1, len(ref), thai, err / len(ref), found / len(ref)))
            total_found += found
            total_ref += len(ref)
            total_err += err
    print(f"{'page':>4} {'chars':>6} {'Thai':>5} {'CER':>6} {'found':>6}")
    for number, chars, thai, cer, found in rows:
        print(f"{number:>4} {chars:>6} {thai:>5.0%} {cer:>6.1%} {found:>6.1%}")
    print(f"all  {total_ref:>6}       {total_err / total_ref:>6.1%} {total_found / total_ref:>6.1%}  (CER: character error rate; found: characters present in any order)")


if __name__ == "__main__":
    command, *rest = sys.argv[1:]
    if command == "make":
        make(Path(rest[0]), Path(rest[1]))
    else:
        score(Path(rest[0]), Path(rest[1]), rest[2])
