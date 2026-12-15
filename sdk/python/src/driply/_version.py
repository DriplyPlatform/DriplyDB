"""The package version is the DriplyDB workspace version, written the Python way.

Cargo writes pre-releases as ``0.2.0-alpha``; Python packages (PEP 440) as
``0.2.0a0``. This file is also loaded on its own by ``hatch_build.py`` when a
wheel is built, so it must not import anything from the package.
"""

from __future__ import annotations

import re

_PRE = {"alpha": "a", "beta": "b", "rc": "rc"}


def pep440(cargo_version: str) -> str:
    """``0.2.0`` -> ``0.2.0``; ``0.2.0-alpha`` -> ``0.2.0a0``; ``1.0.0-rc.2`` -> ``1.0.0rc2``.

    Anything else after a dash is refused rather than guessed.
    """
    m = re.fullmatch(r"(\d+\.\d+\.\d+)(?:-(alpha|beta|rc)(?:\.(\d+))?)?", cargo_version.strip())
    if not m:
        raise ValueError(f"cannot turn the Cargo version {cargo_version!r} into a Python version")
    release, pre, number = m.groups()
    return release if pre is None else f"{release}{_PRE[pre]}{number or 0}"
