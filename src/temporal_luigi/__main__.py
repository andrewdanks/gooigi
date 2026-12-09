"""Allow invoking the CLI via ``python -m temporal_luigi``."""

from __future__ import annotations

import sys

from temporal_luigi.cli import main

if __name__ == "__main__":
    sys.exit(main())
