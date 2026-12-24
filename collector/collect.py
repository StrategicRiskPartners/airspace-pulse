#!/usr/bin/env python3
"""SRP airspace collector.

Connects to the SCDS Flight FIXM (FDPS) queue and samples it in back-to-back windows on one connection, builds AGGREGATE-ONLY
metrics, and writes:
  <data>/snapshot.json   public snapshot for /airspace (no callsigns, registrations, GUFIs)
  <data>/points.json     rolling 7-day run points (for sparklines)
  <data>/daily.json      per-day rollups (kept indefinitely; feeds monthly insights/PDFs)
  <data>/hourly.json     per-hour rollups, rolling 45 days
Secrets come only from env: SWIM_SCDS_PASSWORD (+ optional SWIM_HOST/SWIM_VPN/SWIM_USER/SWIM_QUEUE).
Optional second feed (traffic-flow programs, see flow.py): SWIM_TFMS_PASSWORD + SWIM_TFMS_USER + SWIM_TFMS_QUEUE.
If it is missing or fails, collection continues and snapshot.flow_programs reports the feed status honestly.
Never logs the password. One connection attempt per run, no retries (avoid account lockout).
"""
import os, sys, json, hashlib, time, math, argparse, threading, statistics, collections, datetime as dt

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from fixm_parse import parse_message  # noqa: E402
import analysis  # noqa: E402
import swim_compression  # noqa: E402  SCDS Guideline v1.1 3.1.3: compression must stay enabled
import brief  # noqa: E402
try:      # optional traffic-flow layer; a problem here must never stop the main collector
    import flow  # noqa: E402
except Exception as _e:  # pragma: no cover
    flow = None
    print(f"flow layer disabled: {type(_e).__name__}", flush=True)
FLOW = {"state": None, "stop": lambda: None}
try:
    import stdds
except Exception:
    stdds = None
STDDS = {"state": None, "stop": lambda: None}

DEF = {
    "SWIM_HOST": "tcps://ems1.swim.faa.gov:55443",
    "SWIM_VPN": "FDPS",
    # SWIM_USER and SWIM_QUEUE have no defaults on purpose: they come only from env / repo secrets,
    # so the public repo never names the account or queue.
    "SWIM_USER": "",
    "SWIM_QUEUE": "",
}
UTC = dt.timezone.utc
MIN_BIN = 3            # heat-grid cells with fewer aircraft are suppressed (k-anonymity)
GRID = 1.0             # degrees (unique aircraft per cell over the window)
TOP_HUBS = 30
FLOW_HOURS = 6         # rolling corridor window


def iso(t):
    return dt.datetime.fromtimestamp(t, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def ptime(s):
    try:
        return dt.datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC).timestamp()
    except Exception:
        return None


def normalize_id(value):
    """Uppercase and strip dashes/spaces so C-GZZZ, CGZZZ and 'C GZZZ' are treated as the same ID."""
    if value is None:
        return ""
    return "".join(ch for ch in str(value).upper() if not ch.isspace() and ch != "-")


def _ids_from_text(text):
    s = set()
    for line in text.splitlines():
        line = line.split("#", 1)[0]
        for part in line.split(","):
            n = normalize_id(part)
            if n:
                s.add(n)
    return s


def load_blocklist(path):
    """Load LADD registrations and call signs.

    Sources, all optional and unioned:
      - collector/ladd_blocklist.txt (comment-only in the public repo)
      - LADD_BLOCKLIST_FILE: path to a decrypted or private plaintext list
      - LADD_BLOCKLIST: newline- or comma-separated IDs (small lists / tests)

    The full Industry LADD list is too large for a GitHub Actions secret, so the
    public repo keeps an AES256-encrypted copy (collector/ladd.gpg). The workflow
    decrypts it into LADD_BLOCKLIST_FILE at runtime. Never commit plaintext.
    """
    s = set()
    if path and os.path.exists(path):
        s |= _ids_from_text(open(path, encoding="utf-8", errors="replace").read())
    extra = os.environ.get("LADD_BLOCKLIST_FILE") or ""
    if extra and os.path.exists(extra):
        s |= _ids_from_text(open(extra, encoding="utf-8", errors="replace").read())
    env = os.environ.get("LADD_BLOCKLIST") or ""
    if env:
        s |= _ids_from_text(env)
    return s


class Collector:
    def __init__(self, blocklist):
        self.lock = threading.Lock()
        self.flights = {}
        self.blocked_gufis = set()
        self.block = blocklist
        self.msgs = 0
        self.bytes = 0
        self.errors = 0
        self.receiver = None
        self.t_start = time.time()

    def ingest(self, payload):
        recs = parse_message(payload)
        with self.lock:
            self.msgs += 1
            self.bytes += len(payload)
            for r in recs:
                g = r.get("gufi")
                if not g or g in self.blocked_gufis:
                    continue
                ids = {normalize_id(r.get("acid")), normalize_id(r.get("registration"))}
                ids.discard("")
                if ids & self.block:
                    self.blocked_gufis.add(g)
                    self.flights.pop(g, None)
                    continue
                f = self.flights.setdefault(g, {"etas": []})
                for k in ("operator", "origin", "destination", "flight_status", "centre", "atd", "ata", "etd", "flight_type"):
                    if r.get(k):
                        f[k] = r[k]
                if "lat" in r and r.get("lon") is not None:
                    f["pos"] = (r["lat"], r["lon"], r.get("altitude_ft"), r.get("speed_kt"))
                    f.setdefault("cells", set()).add((math.floor(r["lat"] / GRID) * GRID, math.floor(r["lon"] / GRID) * GRID))
                if r.get("eta"):
                    if not f["etas"] or f["etas"][-1] != r["eta"]:
                        f["etas"].append(r["eta"])
                        del f["etas"][1:-1]  # keep first and last only

    def merge_state(self, state, now):
        """Private, non-published state across runs (GUFI -> first ETA, filed ETD). Lets us measure ETA
        drift and departure delay over ~24 h instead of a single short window. Never published."""
        with self.lock:
            for gufi, f in self.flights.items():
                g = hashlib.sha256(gufi.encode()).hexdigest()[:16]   # no raw identifiers stored
                s = state.get(g, {})
                if f.get("etas"):
                    s.setdefault("eta0", f["etas"][0])
                    if len(f["etas"]) == 1 and s["eta0"] != f["etas"][0]:
                        f["etas"] = [s["eta0"], f["etas"][0]]
                    elif len(f["etas"]) == 2:
                        f["etas"][0] = s["eta0"]
                if f.get("etd"):
                    s.setdefault("etd", f["etd"])
                elif s.get("etd"):
                    f["etd"] = s["etd"]
                s["seen"] = now
                if f.get("origin") and f.get("destination"):
                    s["o"], s["d"] = f["origin"], f["destination"]
                if f.get("pos"):
                    s["air"] = 1
                state[g] = s
        cutoff = now - 30 * 3600
        for g in [g for g, s in state.items() if s.get("seen", 0) < cutoff]:
            del state[g]
        return state

    # ---------- aggregation (no identifiers leave this function) ----------
    def aggregate(self, t_start, t_end, airports, window_s):
        with self.lock:
            fl = list(self.flights.values())
        horizon = t_end - 30 * 60
        hubs = collections.defaultdict(lambda: collections.Counter())
        slips = collections.defaultdict(list)
        dep_delay = collections.defaultdict(list)
        artcc = collections.Counter()
        ops = collections.Counter()
        grid = collections.Counter()
        flows = collections.Counter()
        alt_bands = collections.Counter()
        airborne = 0
        for f in fl:
            st = f.get("flight_status")
            o, d = f.get("origin"), f.get("destination")
            pos = f.get("pos")
            if st == "ACTIVE" and pos:
                airborne += 1
                if f.get("centre"):
                    artcc[f["centre"]] += 1
                if f.get("operator"):
                    ops[f["operator"]] += 1
                for cell in f.get("cells", ()):
                    grid[cell] += 1   # unique aircraft per cell over the window
                if o and d and o != d and o in airports and d in airports:
                    flows[(o, d)] += 1
                alt = pos[2]
                if alt:
                    alt_bands["FL300+" if alt >= 30000 else "FL180-300" if alt >= 18000 else "10-18k ft" if alt >= 10000 else "<10k ft"] += 1
                if d: hubs[d]["inbound_airborne"] += 1
                if o: hubs[o]["outbound_airborne"] += 1
            if st == "CANCELLED":
                if o: hubs[o]["cancelled"] += 1
            atd, ata = ptime(f.get("atd", "")), ptime(f.get("ata", ""))
            if atd and atd >= horizon and o:
                hubs[o]["departures_30m"] += 1
                etd = ptime(f.get("etd", ""))
                if etd and -60 * 60 <= atd - etd <= 6 * 3600:
                    dep_delay[o].append((atd - etd) / 60)
            if ata and ata >= horizon and d:
                hubs[d]["arrivals_30m"] += 1
            if len(f["etas"]) == 2 and d:
                a, b = ptime(f["etas"][0]), ptime(f["etas"][1])
                if a and b and -60 * 60 <= b - a <= 180 * 60:   # larger jumps are feed artifacts (date rollovers, re-files)
                    slips[d].append((b - a) / 60)
        hub_rows = []
        for code, c in hubs.items():
            ap = airports.get(code)
            if not ap:
                continue
            traffic = c["inbound_airborne"] + c["outbound_airborne"]
            s = slips.get(code, [])
            dd = dep_delay.get(code, [])
            row = {"icao": code, "name": ap["name"], "city": ap["city"], "state": ap["state"],
                   "lat": ap["lat"], "lon": ap["lon"], "traffic": traffic,
                   "inbound_airborne": c["inbound_airborne"], "outbound_airborne": c["outbound_airborne"],
                   "departures_30m": c["departures_30m"], "arrivals_30m": c["arrivals_30m"],
                   "cancelled_seen": c["cancelled"],
                   "eta_revisions": len(s),
                   "eta_slip_avg_min": round(statistics.mean(s), 1) if s else None,
                   "inbound_slip_share": round(sum(1 for x in s if x > 5) / len(s), 3) if s else None,
                   "dep_delay_median_min": round(statistics.median(dd), 1) if len(dd) >= 3 else None}
            row["disruption_index"] = disruption_index(row)
            hub_rows.append(row)
        hub_rows.sort(key=lambda r: -r["traffic"])
        top = hub_rows[:TOP_HUBS]
        heat = [[round(k[0] + GRID / 2, 2), round(k[1] + GRID / 2, 2), v] for k, v in grid.items() if v >= MIN_BIN]
        delays = sorted([r for r in hub_rows if r["traffic"] >= 10 and r["disruption_index"] is not None],
                        key=lambda r: -r["disruption_index"])[:10]
        flow_rows = [[o, d, n] for (o, d), n in flows.most_common(220) if n >= MIN_BIN]
        return {
            "flows": flow_rows,
            "altitude_bands": dict(alt_bands),
            "airborne": airborne,
            "flights_observed": len(fl),
            "hubs": top,
            "top_disruption": [{k: r[k] for k in ("icao", "city", "state", "disruption_index", "eta_slip_avg_min",
                                                    "inbound_slip_share", "dep_delay_median_min", "traffic")} for r in delays],
            "artcc": [{"id": k, "airborne": v} for k, v in artcc.most_common()],
            "operators": [{"code": k, "airborne": v} for k, v in ops.most_common(12)],
            "heat": heat,
        }


def disruption_index(r):
    """SRP Disruption Index (experimental, 0-100). Weighted blend of available signals:
    inbound ETA slippage share, mean ETA slip, departure delay vs filed time, cancellations."""
    parts = []
    if r["inbound_slip_share"] is not None and r["eta_revisions"] >= 3:
        parts.append((0.45, min(1.0, r["inbound_slip_share"] / 0.5)))
    if r["eta_slip_avg_min"] is not None and r["eta_revisions"] >= 3:
        parts.append((0.25, max(0.0, min(1.0, r["eta_slip_avg_min"] / 30))))
    if r["dep_delay_median_min"] is not None:
        parts.append((0.20, max(0.0, min(1.0, r["dep_delay_median_min"] / 60))))
    if r["traffic"] >= 10:
        parts.append((0.10, min(1.0, r["cancelled_seen"] / max(1, r["traffic"]) * 10)))
    if not parts or sum(w for w, _ in parts) < 0.4:
        return None
    return round(100 * sum(w * v for w, v in parts) / sum(w for w, _ in parts))


def update_trends(data_dir, snap):
    def load(name, default):
        p = os.path.join(data_dir, name)
        try:
            return json.load(open(p))
        except Exception:
            return default
    t = snap["generated_at"]
    top_codes = [h["icao"] for h in snap["hubs"][:15]]
    point = {"t": t, "airborne": snap["national"]["airborne"],
             "hubs": {h["icao"]: [h["traffic"], h["disruption_index"]] for h in snap["hubs"]}}
    points = [p for p in load("points.json", []) if p["t"] >= iso(time.time() - 7 * 86400)]
    points.append(point)
    hourly = load("hourly.json", {})
    hk = t[:13]
    h = hourly.setdefault(hk, {"runs": 0, "airborne_sum": 0, "airborne_max": 0, "hubs": {}})
    h["runs"] += 1; h["airborne_sum"] += point["airborne"]; h["airborne_max"] = max(h["airborne_max"], point["airborne"])
    for code, (tr, di) in point["hubs"].items():
        e = h["hubs"].setdefault(code, [0, 0, 0, 0])  # traffic_sum, n, di_sum, di_n
        e[0] += tr; e[1] += 1
        if di is not None: e[2] += di; e[3] += 1
    cutoff = (dt.datetime.now(UTC) - dt.timedelta(days=45)).strftime("%Y-%m-%dT%H")
    hourly = {k: v for k, v in hourly.items() if k >= cutoff}
    daily = load("daily.json", {})
    dk = t[:10]
    d = daily.setdefault(dk, {"runs": 0, "airborne_sum": 0, "airborne_max": 0, "hubs": {}})
    d["runs"] += 1; d["airborne_sum"] += point["airborne"]; d["airborne_max"] = max(d["airborne_max"], point["airborne"])
    for code, (tr, di) in point["hubs"].items():
        e = d["hubs"].setdefault(code, [0, 0, 0, 0])
        e[0] += tr; e[1] += 1
        if di is not None: e[2] += di; e[3] += 1
    for name, obj in (("points.json", points), ("hourly.json", hourly), ("daily.json", daily)):
        json.dump(obj, open(os.path.join(data_dir, name), "w"), separators=(",", ":"))
    # sparklines (last 24 h) embedded into the snapshot
    day_ago = iso(time.time() - 86400)
    recent, last_t = [], 0.0
    for p in points:      # thin the 24 h sparkline to ~one point per 25 min so snapshot.json stays small at a fast cadence
        if p["t"] >= day_ago:
            pt = ptime(p["t"])
            if pt - last_t >= 25 * 60 or p is points[-1]:
                recent.append(p); last_t = pt
    snap["trends"] = {
        "national_airborne": [[p["t"], p["airborne"]] for p in recent],
        "hubs": {c: [[p["t"], p["hubs"].get(c, [None])[0]] for p in recent] for c in top_codes},
    }


def build_snapshot(col, airports, state, t0, t1, args):
    """Aggregate one sampling window (a Collector) into the public snapshot dict. Aggregates only."""
    window_s = max(1, round(t1 - t0))
    agg = col.aggregate(t0, t1, airports, window_s)
    # Corridors: unique flights per origin->destination pair over a rolling window (private state),
    # published only where >= MIN_BIN flights. Aggregate volume, never individual paths.
    od = collections.Counter()
    for v in state.values():
        if v.get("air") and v.get("o") and v.get("d") and v["o"] != v["d"] and v.get("seen", 0) >= t1 - FLOW_HOURS * 3600 \
                and v["o"] in airports and v["d"] in airports:
            od[(v["o"], v["d"])] += 1
    agg["flows"] = [[o, d, n] for (o, d), n in od.most_common(240) if n >= MIN_BIN]
    snap = {
        "schema": "srp-airspace/1",
        "generated_at": iso(t1),
        "window": {"start": iso(t0), "end": iso(t1), "seconds": round(t1 - t0)},
        "cadence": "Updated periodically; timing varies",
        "national": {"airborne": agg["airborne"], "flights_observed": agg["flights_observed"],
                     "messages": col.msgs, "msgs_per_s": round(col.msgs / max(1, t1 - t0), 1),
                     "artcc_count": len(agg["artcc"])},
        "hubs": agg["hubs"], "top_disruption": agg["top_disruption"],
        "artcc": agg["artcc"], "operators": agg["operators"], "heat": agg["heat"],
        "flows": agg["flows"], "altitude_bands": agg["altitude_bands"],
        "airports": {c: [airports[c]["lat"], airports[c]["lon"]] for c in sorted({x for f in agg["flows"] for x in f[:2]} | {h["icao"] for h in agg["hubs"]})},
        "method": {"heat_grid_deg": GRID, "heat_min_aircraft": MIN_BIN, "flow_min_flights": MIN_BIN, "flow_window_hours": FLOW_HOURS,
                   "privacy": "Aggregates only. No call signs, registrations or flight identifiers. LADD-listed aircraft are removed before aggregation.",
                   "disruption_index": "SRP Disruption Index (0-100): percentile of the current strain signal within the trailing 28 days of the same hub (or the nation). Strain signal = weighted blend of inbound ETA slippage share (>5 min), mean ETA slip, departure delay versus filed time, and cancellations. Published only after 7 days of history and enough scored snapshots; until then it is reported as not yet published. Method: https://sriskpartners.com/airspace/#method"},
        "attribution": "Analysis by StrategicRisk Partners. Derived from licensed flight-position sources. Not for safety, law enforcement, judicial, or operational use. Not affiliated with or endorsed by any government agency.",
        "ladd_blocklist_entries": len(col.block),
        "errors": col.errors,
    }
    snap["flow_programs"] = flow_section(t1, airports)
    try:
        snap["terminal_data"] = stdds.section(STDDS["state"], t1) if stdds else {"schema": "srp-terminal/1", "status": "unavailable"}
    except Exception:
        snap["terminal_data"] = {"schema": "srp-terminal/1", "status": "unavailable"}
    return snap


def flow_section(t1, airports):
    """Traffic-flow programs per hub (aggregate). Isolated: any failure yields an honest 'unavailable' section."""
    if flow is None:
        return {"schema": "srp-flow/1", "status": "unavailable", "hubs": {}, "airspace": [], "national": None}
    try:
        fs = FLOW["state"]
        ctrl, census, dropped = fs.take_window() if fs else ({}, {}, 0)
        if census:
            top = ", ".join(f"{k}={v}" for k, v in sorted(census.items(), key=lambda kv: -kv[1])[:12])
            print(f"  tfms window: {top} ladd_dropped={dropped} errors={fs.errors}", flush=True)
        return flow.section(fs, t1, airports, ctrl)
    except Exception as e:
        print(f"flow section failed: {type(e).__name__}", flush=True)
        return {"schema": "srp-flow/1", "status": "unavailable", "hubs": {}, "airspace": [], "national": None}


def finish_cycle(col, airports, t0, t1, args, with_brief):
    """Merge private cross-run state, score the window, append history/trends, write the data files."""
    state_path = args.state_file
    try:
        state = json.load(open(state_path))
    except Exception:
        state = {}
    state = col.merge_state(state, t1)
    os.makedirs(os.path.dirname(os.path.abspath(state_path)), exist_ok=True)
    json.dump(state, open(state_path, "w"), separators=(",", ":"))
    snap = build_snapshot(col, airports, state, t0, t1, args)
    os.makedirs(args.data_dir, exist_ok=True)
    analysis.apply(snap, args.data_dir)          # strain signals, capped history.json, index, today-vs-typical, takeaways
    update_trends(args.data_dir, snap)
    if flow is not None:
        try:   # declared-disruption component: its OWN history file and gates (never touches history.json)
            flow.update_history(args.data_dir, snap)
            if FLOW["state"] is not None and FLOW["state"].status != "not_configured":
                FLOW["state"].save(args.flow_state_file)
        except Exception as e:
            print(f"flow history skipped: {type(e).__name__}", flush=True)
    json.dump(snap, open(os.path.join(args.data_dir, "snapshot.json"), "w"), separators=(",", ":"), allow_nan=False)
    brief_path = os.path.join(args.data_dir, "brief.pdf")
    if with_brief and not args.no_brief:
        tmp_brief = brief_path + ".tmp"
        try:   # one-page SRP Airspace Brief PDF (headless Chrome); never leave a stale PDF mismatched to snapshot_utc
            brief.build(snap, tmp_brief)
            os.replace(tmp_brief, brief_path)
        except Exception as e:
            for p in (tmp_brief, brief_path):
                if os.path.exists(p):
                    try:
                        os.remove(p)
                    except OSError:
                        pass
            print(f"brief skipped (stale brief removed): {type(e).__name__}: {e}", flush=True)
    elif args.no_brief and os.path.exists(brief_path):
        try:
            os.remove(brief_path)
        except OSError:
            pass
    ni = (snap.get("analysis", {}).get("index", {}) or {}).get("national", {}) or {}
    print(f"snapshot written: airborne={snap['national']['airborne']} hubs={len(snap['hubs'])} heat_cells={len(snap['heat'])} "
          f"msgs={col.msgs} ladd={len(col.block)} blocked={len(col.blocked_gufis)} window={snap['window']['seconds']}s "
          f"index_status={ni.get('status')} scored={ni.get('obs_have')}/{ni.get('obs_needed')}", flush=True)
    return snap


def publish(args):
    """Optional publish hook (the workflow supplies a script that pushes the data branch). Never fatal."""
    if not args.publish_cmd:
        return
    import subprocess
    try:
        r = subprocess.run(args.publish_cmd, shell=True, timeout=300)
        print(f"publish exit={r.returncode}", flush=True)
    except Exception as e:
        print(f"publish failed: {type(e).__name__}", flush=True)


def run(args):
    from solace.messaging.messaging_service import MessagingService
    from solace.messaging.config.transport_security_strategy import TLS
    from solace.messaging.config.retry_strategy import RetryStrategy
    from solace.messaging.resources.queue import Queue
    from solace.messaging.receiver.message_receiver import MessageHandler

    cfg = {k: os.environ.get(k, v) for k, v in DEF.items()}
    missing = [k for k in ("SWIM_USER", "SWIM_QUEUE") if not cfg[k]]
    if missing:
        sys.exit("missing env: " + ", ".join(missing))
    pw = os.environ.get("SWIM_SCDS_PASSWORD")
    if not pw:
        sys.exit("SWIM_SCDS_PASSWORD not set")
    airports = json.load(open(os.path.join(HERE, "airports.json")))
    block = load_blocklist(os.path.join(HERE, "ladd_blocklist.txt"))
    ctx = {"col": Collector(block), "recv": None}

    class H(MessageHandler):
        def on_message(self, msg):
            col = ctx["col"]     # the current sampling window; swapped atomically between cycles
            try:
                p = msg.get_payload_as_string()
                if p is None:
                    b = msg.get_payload_as_bytes()
                    p = b.decode("utf-8", "replace") if b else ""
                col.ingest(p)
            except Exception:
                col.errors += 1
            finally:
                try:
                    ctx["recv"].ack(msg)
                except Exception:
                    col.errors += 1

    ca = args.ca_path or ("/etc/ssl/certs" if os.path.isdir("/etc/ssl/certs") else None)
    tls = TLS.create().with_certificate_validation(True, validate_server_name=True, trust_store_file_path=ca)
    svc = swim_compression.apply(MessagingService.builder().from_properties({
        "solace.messaging.transport.host": cfg["SWIM_HOST"],
        "solace.messaging.service.vpn-name": cfg["SWIM_VPN"],
        "solace.messaging.authentication.basic.username": cfg["SWIM_USER"],
        "solace.messaging.authentication.basic.password": pw,
    }).with_transport_security_strategy(tls).with_connection_retry_strategy(RetryStrategy.never_retry())).build()
    del pw
    try:
        svc.connect()
    except Exception as e:
        msg = str(e).replace(os.environ["SWIM_SCDS_PASSWORD"], "***")
        print("CONNECT FAILED:", type(e).__name__, msg, flush=True)
        sys.exit(2)
    print("sfdps: connected", flush=True)
    swim_compression.log_connected("sfdps", lambda m: print(m, flush=True))
    recv = svc.create_persistent_message_receiver_builder().build(Queue.durable_exclusive_queue(cfg["SWIM_QUEUE"]))
    ctx["recv"] = recv
    ctx["col"].receiver = recv
    recv.start()
    ctx["col"].t_start = time.time()
    recv.receive_async(H())
    if flow is not None:      # optional TFMS feed on its own single connection (never retried, never fatal)
        try:
            fs = flow.FlowState(block)
            fs.load(args.flow_state_file)
            FLOW["state"] = fs
            FLOW["stop"] = flow.start(fs, ca_path=args.ca_path, log=lambda m: print(m, flush=True))
        except Exception as e:
            print(f"tfms: start skipped: {type(e).__name__}", flush=True)
    if stdds is not None:
        try:
            STDDS["state"] = stdds.TerminalState()
            STDDS["stop"] = stdds.start(STDDS["state"], ca_path=args.ca_path)
        except Exception:
            print("stdds: start skipped", flush=True)
    # ONE connection for the whole job. Each cycle is a back-to-back sampling window of --window seconds:
    # the window is closed, a fresh one opens immediately (no gap, nothing is dropped), and the closed one is scored.
    cycles = max(1, args.cycles)
    deadline = time.time() + args.max_runtime if args.max_runtime else None
    fails = 0
    print(f"connected; {cycles} cycle(s) x {args.window}s, publish every {args.publish_every} cycle(s)", flush=True)
    for i in range(1, cycles + 1):
        t0 = ctx["col"].t_start
        while time.time() - t0 < args.window:
            time.sleep(min(30, max(1, args.window - (time.time() - t0))))
            c = ctx["col"]
            print(f"  cycle {i} t+{int(time.time()-t0)}s msgs={c.msgs} flights={len(c.flights)}", flush=True)
        t1 = time.time()
        done = ctx["col"]
        last = i == cycles or (deadline is not None and t1 + args.window > deadline)
        if not last:
            nxt = Collector(block)
            nxt.receiver = recv
            nxt.t_start = t1
            ctx["col"] = nxt                        # new window opens before the closed one is scored
        else:
            try:
                STDDS["stop"]()
            except Exception:
                pass
            try:
                FLOW["stop"]()
            except Exception:
                pass
            swim_compression.log_stats("sfdps", svc, lambda m: print(m, flush=True))
            try:
                recv.terminate(grace_period=5000)
                svc.disconnect()
            except Exception:
                pass
        do_pub = bool(args.publish_cmd) and (last or i % max(1, args.publish_every) == 0)
        try:
            finish_cycle(done, airports, t0, t1, args, with_brief=do_pub)
            fails = 0
        except Exception as e:
            fails += 1
            print(f"cycle {i} failed: {type(e).__name__}: {e}", flush=True)
            if fails >= 3:
                try:
                    STDDS["stop"]()
                except Exception:
                    pass
                try:
                    FLOW["stop"]()
                    recv.terminate(grace_period=5000); svc.disconnect()
                except Exception:
                    pass
                sys.exit(3)
        else:
            if do_pub:
                publish(args)
        if last:
            break


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", type=int, default=int(os.environ.get("SWIM_WINDOW", "240")))
    ap.add_argument("--data-dir", default=os.environ.get("SRP_DATA_DIR", os.path.join(HERE, "..", "data")))
    ap.add_argument("--ca-path", default=None)
    ap.add_argument("--state-file", default=os.environ.get("SRP_STATE_FILE", os.path.join(HERE, "..", "state", "flights_state.json")),
                    help="PRIVATE cross-run state; never commit or publish")
    ap.add_argument("--flow-state-file", default=os.environ.get("SRP_FLOW_STATE_FILE", os.path.join(HERE, "..", "state", "flow_state.json")),
                    help="PRIVATE cross-run traffic-flow program state (aggregate; Actions cache only)")
    ap.add_argument("--no-brief", action="store_true", help="skip the PDF brief")
    ap.add_argument("--cycles", type=int, default=1, help="back-to-back sampling windows on ONE connection (default 1 = legacy single window)")
    ap.add_argument("--max-runtime", type=int, default=0, help="stop opening new windows after this many seconds (0 = no limit)")
    ap.add_argument("--publish-every", type=int, default=1, help="run --publish-cmd every N cycles (and after the last)")
    ap.add_argument("--publish-cmd", default=os.environ.get("SRP_PUBLISH_CMD", ""), help="shell command that publishes the data dir")
    run(ap.parse_args())
