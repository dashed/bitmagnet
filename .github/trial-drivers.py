"""Runs `campaigns.py drivers` for a few models only."""
import json
import sys
from pathlib import Path

sys.path.insert(0, "docs/dev/rust-rewrite/spec")
import campaigns

models, real = set(sys.argv[1:]), campaigns.run


def run(*command, **options):
    said = real(*command, **options)
    if "--list" not in command:
        return said
    return json.dumps([test for test in json.loads(said) if Path(test["spec"]).stem in models])


campaigns.run = run
sys.argv = ["campaigns.py", "drivers"]
sys.exit(campaigns.main())
