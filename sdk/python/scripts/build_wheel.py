"""Build the native library and a wheel of the ``driply`` package that bundles it.

    python sdk/python/scripts/build_wheel.py                    # this machine
    python sdk/python/scripts/build_wheel.py --target x86_64-apple-darwin --plat macosx_10_12_x86_64

Steps: ``cargo build -p driply-ffi --profile ffi --features sqlite`` (panics unwind,
so the C ABI can catch them; SQLite as an import source and storage backend),
then ``uv build --wheel`` with the hook in ``hatch_build.py`` copying the library
into ``driply/_lib/``. The wheel is written to ``dist/`` under the repository root
(``--out`` to change it). Needs cargo, a C compiler (for SQLite) and uv.

On Windows the library is linked with the C runtime built in (``+crt-static``), so
it does not depend on the Visual C++ runtime DLLs being installed. On Linux, run
``auditwheel repair`` on the result to check it and give it a manylinux tag.
Nothing is uploaded anywhere.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SDK = ROOT / "sdk" / "python"


def library_name(target: str) -> str:
    if "windows" in target or (not target and sys.platform == "win32"):
        return "driply_ffi.dll"
    if "apple" in target or (not target and sys.platform == "darwin"):
        return "libdriply_ffi.dylib"
    return "libdriply_ffi.so"


def target_dir() -> Path:
    """Cargo's build folder for the workspace: ``target/`` unless CARGO_TARGET_DIR
    or a ``build.target-dir`` setting in a .cargo/config.toml moves it."""
    try:
        out = subprocess.run(
            ["cargo", "metadata", "--format-version", "1", "--no-deps"],
            check=True, capture_output=True, cwd=ROOT,
        ).stdout
        return Path(json.loads(out)["target_directory"])
    except (OSError, subprocess.CalledProcessError, ValueError, KeyError):
        return ROOT / "target"


def run(command: list, env: dict) -> None:
    print("+", " ".join(command), flush=True)
    subprocess.run(command, check=True, env=env, cwd=ROOT)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--target", default="", help="Rust target triple (default: this machine)")
    parser.add_argument("--plat", default="", help="wheel platform tag (default: this machine's)")
    parser.add_argument("--features", default="sqlite", help='cargo features of driply-ffi (default "sqlite"; "" for none)')
    parser.add_argument("--out", default=str(ROOT / "dist"), help="folder for the wheel")
    parser.add_argument("--skip-cargo", action="store_true", help="use the library already built")
    args = parser.parse_args()

    env = dict(os.environ)
    if "windows" in args.target or (not args.target and sys.platform == "win32"):
        env["RUSTFLAGS"] = (env.get("RUSTFLAGS", "") + " -C target-feature=+crt-static").strip()
    cargo = ["cargo", "build", "--locked", "-p", "driply-ffi", "--profile", "ffi"]
    if args.features:
        cargo += ["--features", args.features]
    if args.target:
        cargo += ["--target", args.target]
    if not args.skip_cargo:
        run(cargo, env)

    built = target_dir() / (args.target or "") / "ffi" / library_name(args.target)
    if not built.is_file():
        print(f"error: {built} was not built", file=sys.stderr)
        return 1
    env["DRIPLY_WHEEL_LIBRARY"] = str(built)
    if args.plat:
        env["DRIPLY_WHEEL_PLAT"] = args.plat
    uv = shutil.which("uv")
    if uv is None:
        print("error: uv is needed to build the wheel (https://docs.astral.sh/uv/)", file=sys.stderr)
        return 1
    run([uv, "build", "--wheel", "--out-dir", args.out, str(SDK)], env)
    return 0


if __name__ == "__main__":
    sys.exit(main())
