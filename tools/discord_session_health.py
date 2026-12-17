#!/usr/bin/env python3
"""Discord session health check without Portal login.

Thin entry point only: the Discord REST call lives in the single
connection boundary (edge.discord_live.check_bot_session), so this
tool holds no network capability of its own. Uses the Bot token from
env AI_RESIDENT_DISCORD_TOKEN only and never prints it.
Exit 0=healthy, 2=no token, 3=api/network error.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

if __package__ in (None, ""):  # direct script execution
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from edge.discord_live import check_bot_session


def main() -> int:
    result = check_bot_session()
    print(json.dumps(result.payload))
    return result.exit_code


if __name__ == "__main__":
    sys.exit(main())
