#!/usr/bin/env python3
"""Print the package version from src/readonly_db_mcp/__init__.py (the single source of truth)."""

import re
from pathlib import Path

text = (Path(__file__).resolve().parent.parent / "src" / "readonly_db_mcp" / "__init__.py").read_text()
match = re.search(r'^__version__\s*=\s*"([^"]+)"', text, re.MULTILINE)
if not match:
    raise SystemExit("__version__ not found")
print(match.group(1))
