#!/usr/bin/env python3
"""Prepare the accepted, source-bound Phase 13 local fixture bundle."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from scripts.phase13.reproduction_fixtures import main

if __name__ == "__main__":
    raise SystemExit(main())
