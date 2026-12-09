#!/usr/bin/env python3
"""One short live check of the optional traffic-flow feed (single connection attempt, no retries).
Prints counts and program types only: no message bodies, call signs or flight references. Exit 0 only if the
connection came up and messages were parsed without errors."""
import os, sys, time, json, collections
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "collector"))
import flow
from collect import load_blocklist
secs = int(sys.argv[1]) if len(sys.argv) > 1 else 240
block = load_blocklist(os.path.join(HERE, "..", "collector", "ladd_blocklist.txt"))
fs = flow.FlowState(block)
stop = flow.start(fs, log=lambda m: print(m, flush=True))
print("status after connect:", fs.status, "| LADD entries loaded:", len(block), flush=True)
if fs.status != "live":
    sys.exit(2)
t0, total, dropped_total = time.time(), collections.Counter(), 0
try:
    while time.time() - t0 < secs:
        time.sleep(30)
        ctrl, census, dropped = fs.take_window()
        total.update(census); dropped_total += dropped
        n = sum(v for k, v in census.items() if k in ("flow", "flight", "other", "unparsed"))
        print(f"t+{int(time.time()-t0)}s bodies={n} ladd_dropped={dropped} errors={fs.errors} controlled_hubs={len(ctrl)}", flush=True)
finally:
    stop()
airports = json.load(open(os.path.join(HERE, "..", "collector", "airports.json")))
s = flow.section(fs, time.time(), airports)
print("CENSUS:", json.dumps(dict(total.most_common(50))))
print("SECTION status:", s["status"], "| national:", json.dumps(s["national"]))
print("HUBS:", json.dumps({c: [p["type"] + "/" + p["state"] + "/" + str(p["cause"]) for p in h["programs"]] for c, h in s["hubs"].items()}))
print("AIRSPACE programs:", len(s["airspace"]), "| LADD dropped total:", dropped_total)
bodies = sum(v for k, v in total.items() if k in ("flow", "flight", "other", "unparsed"))
ok = bodies > 0 and fs.errors == 0
print("LIVE CHECK", "PASSED" if ok else "FAILED")
sys.exit(0 if ok else 3)
