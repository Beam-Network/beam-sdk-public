"""Imported first by the bot kit tests: skips them where the kit cannot be installed.

aiortc 1.16 (the release the participant's SFrame hooks are checked against) needs Python 3.11+,
so on Python 3.10 the dev extra leaves it out and these modules are skipped. Elsewhere a missing
dependency is a failure in CI.
"""

from __future__ import annotations

import os
import sys
import unittest

try:
    import aiortc  # noqa: F401
    import av  # noqa: F401
    import numpy  # noqa: F401
except ImportError:
    if os.environ.get("CI") and sys.version_info >= (3, 11):
        raise
    raise unittest.SkipTest("the bot kit needs aiortc, PyAV and numpy (Python 3.11+)") from None
