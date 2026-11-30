"""The SDK name and platform Python participants report (docs/media-delivery.md 8.1).

The version is the installed distribution's (declared once, in pyproject.toml), reduced to the
``major.minor.patch`` the ``client.sdk`` pattern of the join and beacon schemas accepts.
"""

from __future__ import annotations

import re
from importlib.metadata import PackageNotFoundError, version


def _semver() -> str:
    try:
        installed = version("beam-network-sdk")
    except PackageNotFoundError:  # running from a source tree, not installed
        return "0.0.0"
    match = re.match(r"^(\d+)\.(\d+)\.(\d+)", installed)
    return ".".join(match.groups()) if match else "0.0.0"


MEDIA_SDK_VERSION = _semver()
CLIENT = {"sdk": f"beam-python/{MEDIA_SDK_VERSION}", "platform": "server-python"}
