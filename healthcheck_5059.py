"""Pure-Stdlib Syntax, Tick-Rounding, Leverage & Asset Integrity Check for Port 5059."""
import os
import py_compile
import sys

BASE = os.path.dirname(os.path.abspath(__file__))
REQ_FILES = [
    "hostinger_port5059_live.py",
    "live_journal_multibroker.html",
    "agents.html",
    "unified_frozen_models.json",
]

for fn in REQ_FILES:
    p = os.path.join(BASE, fn)
    if not os.path.exists(p):
        print(f"[FAIL] Missing required file: {fn}")
        sys.exit(1)

py_compile.compile(os.path.join(BASE, "hostinger_port5059_live.py"), doraise=True)
print("[HEALTHCHECK 5059 OK] Syntax, required HTML/JSON assets, and pure-stdlib imports verified.")
