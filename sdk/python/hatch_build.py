"""Build hooks for the ``driply`` package (hatchling; see pyproject.toml).

1. The version comes from the Rust workspace (``[workspace.package] version`` in
   the repository's Cargo.toml), turned into a Python version: 0.2.0-alpha -> 0.2.0a0.
2. A wheel carries the native library: ``driply/_lib/driply_ffi.dll`` (Windows),
   ``libdriply_ffi.so`` (Linux) or ``libdriply_ffi.dylib`` (macOS). The library is
   loaded with ctypes, not imported as a Python extension, so one wheel serves
   every Python 3 version: it is tagged ``py3-none-<platform>``.

The library is NOT built here: build it first (``scripts/build_wheel.py`` does both
steps), then this hook copies it. Which file and which platform tag:

* ``DRIPLY_WHEEL_LIBRARY``: path of the library to bundle. Default: the ``ffi``
  build in the repository, ``<cargo target dir>/ffi/<name>`` (``target/`` unless
  CARGO_TARGET_DIR or a .cargo/config.toml moves it).
* ``DRIPLY_WHEEL_PLAT``: the platform tag, for example ``win_amd64``,
  ``manylinux_2_28_x86_64``, ``macosx_11_0_arm64``. Default: this machine's
  (``linux_x86_64`` on Linux, which ``auditwheel repair`` then turns into a
  manylinux tag after checking the library).

An editable install (``uv sync``, ``pip install -e``) bundles nothing: in a source
checkout the package finds the library under ``target/`` by itself.
"""

from __future__ import annotations

import importlib.util
import json
import os
import platform
import re
import subprocess
import sys
import sysconfig
from pathlib import Path
from typing import Any, Dict

from hatchling.builders.hooks.plugin.interface import BuildHookInterface
from hatchling.metadata.plugin.interface import MetadataHookInterface

HERE = Path(__file__).resolve().parent


def _pep440(cargo_version: str) -> str:
    # One implementation, shared with the package: load src/driply/_version.py on its own.
    spec = importlib.util.spec_from_file_location("_driply_version", HERE / "src" / "driply" / "_version.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return str(module.pep440(cargo_version))


def _workspace_version(root: Path) -> str:
    for folder in [root, *root.parents]:
        cargo = folder / "Cargo.toml"
        if cargo.is_file() and (folder / "crates" / "driply-ffi").is_dir():
            text = cargo.read_text(encoding="utf-8")
            section = re.search(r"^\[workspace\.package\]\s*$(.*?)(?=^\[|\Z)", text, re.M | re.S)
            found = section and re.search(r'^version\s*=\s*"([^"]+)"', section.group(1), re.M)
            if not found:
                raise RuntimeError(f"{cargo} has no [workspace.package] version")
            return found.group(1)
    # Building from an unpacked source distribution: its PKG-INFO has the version.
    info = root / "PKG-INFO"
    if info.is_file():
        found = re.search(r"^Version:\s*(\S+)", info.read_text(encoding="utf-8"), re.M)
        if found:
            return found.group(1)
    raise RuntimeError("cannot find the DriplyDB Cargo.toml (or a PKG-INFO) to take the version from")


class CargoVersionHook(MetadataHookInterface):
    PLUGIN_NAME = "custom"

    def update(self, metadata: Dict[str, Any]) -> None:
        version = _workspace_version(Path(self.root))
        metadata["version"] = version if (Path(self.root) / "PKG-INFO").is_file() else _pep440(version)


def _library_name() -> str:
    if sys.platform == "win32":
        return "driply_ffi.dll"
    if sys.platform == "darwin":
        return "libdriply_ffi.dylib"
    return "libdriply_ffi.so"


def _target_dir(root: Path) -> Path:
    """Cargo's build folder for the workspace at ``root``: ``target/`` unless
    CARGO_TARGET_DIR or a ``build.target-dir`` setting moves it."""
    try:
        out = subprocess.run(
            ["cargo", "metadata", "--format-version", "1", "--no-deps"],
            check=True, capture_output=True, cwd=root,
        ).stdout
        return Path(json.loads(out)["target_directory"])
    except (OSError, subprocess.CalledProcessError, ValueError, KeyError):
        return root / "target"


def _default_platform_tag() -> str:
    if sys.platform == "darwin":
        # sysconfig reports the Python build's target (often universal2), not this library's.
        return "macosx_11_0_arm64" if platform.machine() == "arm64" else "macosx_10_12_x86_64"
    return sysconfig.get_platform().replace("-", "_").replace(".", "_")


class BundleNativeLibraryHook(BuildHookInterface):
    PLUGIN_NAME = "custom"

    def initialize(self, version: str, build_data: Dict[str, Any]) -> None:
        if self.target_name != "wheel" or version == "editable":
            return
        from_env = os.environ.get("DRIPLY_WHEEL_LIBRARY")
        if from_env:
            library = Path(from_env).resolve()
        else:
            root = HERE.parent.parent
            library = _target_dir(root) / "ffi" / _library_name()
        if not library.is_file():
            raise RuntimeError(
                f"the native library {library} does not exist. Build it first "
                "(`python sdk/python/scripts/build_wheel.py` builds it and the wheel), "
                "or set DRIPLY_WHEEL_LIBRARY to its path."
            )
        suffix = {".dll": "win", ".so": "linux", ".dylib": "macosx"}.get(library.suffix)
        tag = os.environ.get("DRIPLY_WHEEL_PLAT") or _default_platform_tag()
        if suffix is None or not tag.startswith(suffix if suffix != "linux" else ("linux", "manylinux", "musllinux")):
            raise RuntimeError(f"{library.name} does not belong in a wheel for platform {tag!r}")
        build_data["force_include"][str(library)] = f"driply/_lib/{library.name}"
        build_data["pure_python"] = False
        build_data["tag"] = f"py3-none-{tag}"
