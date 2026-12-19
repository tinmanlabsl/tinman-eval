import argparse
import asyncio
import json
from pathlib import Path

from . import Case, evaluate, local, record

parser = argparse.ArgumentParser(
    description="Evaluate the offline booking or recorded handoff"
)
parser.add_argument("--recording", type=Path)
args = parser.parse_args()
try:
    result = asyncio.run(
        record(json.loads(args.recording.read_bytes()))
        if args.recording
        else evaluate(
            [Case("booking.confirmation", "confirmation", {"slot": "Ω-17"})], local
        )
    )
except (OSError, ValueError, TypeError, KeyError, AttributeError):
    parser.error("Invalid or incompatible recording")
print(json.dumps(result))
raise SystemExit(result["summary"]["exit_code"])
