#!/usr/bin/env python3
"""Convenience entry point: ``python3 validate.py acceptance --strict``."""

from cri_stream_handoff_validator.cli import main


if __name__ == "__main__":
    raise SystemExit(main())
