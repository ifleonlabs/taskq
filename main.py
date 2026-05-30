"""Convenience entry point so you can run the CLI without installing.

    python main.py worker example_tasks:app --burst
    python main.py status example_tasks:app
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "src"))

from taskq.cli import app  # noqa: E402

if __name__ == "__main__":
    app()
