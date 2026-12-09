"""Allow invoking the CLI via ``python -m gooigi``."""

from __future__ import annotations

import sys

from gooigi.cli import main

if __name__ == "__main__":
    sys.exit(main())
