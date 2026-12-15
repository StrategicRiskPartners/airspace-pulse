"""SRP Airspace Pulse: traffic-flow program layer (TFMS Flow Information + Flight Data).

Builds AGGREGATE per-hub state of declared traffic management programs (ground stops, ground delay programs,
airspace flow programs, CTOPs, reroutes and airport delay advisories) from the TFMS feed of the SWIM subscription.
Message schema notes are kept with the internal runbook (not in this repo).

What is published (snapshot.json -> "flow_programs"): per hub, the active programs with type, start/end, cause
category and the program's own average/maximum delay figures; national counts. Nothing else.
What is never published: raw messages, advisory free text, call signs, flight references or any flight-level record.
Flight Data messages are reduced in memory to per-hub counts of flow-controlled flights after LADD suppression; those
counts stay unpublished until FLIGHT_CONTROL_PUBLISH is switched on after the message types are verified live.

The consumer is optional and isolated: if SWIM_TFMS_PASSWORD is missing or the TFMS connection fails, the collector
keeps running on its main feed and the section says so ("not_configured" / "unavailable"), never "no programs".
One connection attempt per job, never retried (account-lockout safety).
"""
import os, re, json, gzip, zlib, time, hashlib, threading, collections, datetime as dt
import swim_compression  # SCDS Guideline v1.1 3.1.3: compression must stay enabled

UTC = dt.timezone.utc
STATE_VERSION = 1
FLIGHT_CONTROL_PUBLISH = False      # flip only after the live census confirms flight-control message types
# Live check 2026-12-09 (4 min): flight bodies carried trackInformation, FlightSectors, FlightTimes, FlightModify,
# flightPlan*, departure/arrivalInformation, FlightScheduleActivate, FlightRoute, FlightCreate, oceanicReport; no
# *Control* type was seen yet, so controlled-flight counts stay unpublished.
STALE_REFRESH_S = 50 * 60           # structured TMIs are refreshed about every 15 min; drop ones not refreshed in 50 min
WARMUP_S = 20 * 60                  # first 20 min after connect with no carried-over state: "warming_up"
QUIET_S = 45 * 60                   # connected but no flow message for 45 min: treat the feed as not live
MAX_PROGRAM_HOURS = 30              # safety cap: a program with no usable end time expires 30 h after its last update
ADVISORY_DEFAULT_H = 4              # airport delay advisories with an open-ended event time expire after 4 h
MIN_BIN = 3                         # flight-control counts below this are never shown (same k-floor as the heat grid)

TYPE_LABEL = {"GS": "Ground stop", "GDP": "Ground delay program", "AFP": "Airspace flow program",
              "CTOP": "Collaborative trajectory options program", "ADV": "Airport delay advisory"}
CAUSES = ("WEATHER", "VOLUME", "EQUIPMENT", "RUNWAY", "STAFFING", "OTHER")


def iso(t):
    return None if t is None else dt.datetime.fromtimestamp(t, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def pts(s):
    """ISO-8601 (with or without Z / fraction) -> epoch seconds, or None."""
    if not s:
        return None
    s = str(s).strip()
    try:
        return dt.datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC).timestamp()
    except Exception:
        return None


def norm_id(v):
    return "".join(ch for ch in str(v or "").upper() if not ch.isspace() and ch != "-")


def cause_of(text):
    """'WEATHER / THUNDERSTORMS' -> ('WEATHER', 'THUNDERSTORMS'). Category is from a fixed list; detail is a short
    uppercase token (no free text)."""
    if not text:
        return None, None
    parts = [p.strip().upper() for p in str(text).split("/")]
    head = parts[0]
    cat = next((c for c in CAUSES if head.startswith(c)), None)
    if head.startswith("RWY") or "RUNWAY" in head or "TAXIWAY" in head:
        cat = "RUNWAY"
    if cat is None:
        cat = "OTHER"
    detail = re.sub(r"[^A-Z0-9 ]", "", parts[1])[:32].strip() if len(parts) > 1 else None
    if detail and (detail == cat or detail == head):
        detail = None
    return cat, detail or None


def payload_text(raw):
    """Message body as text. TFMS bodies are plain XML; gzip/zlib bodies are tolerated."""
    if raw is None:
        return ""
    if isinstance(raw, str):
        return raw
    b = bytes(raw)
    if b[:2] == b"\x1f\x8b":
        try:
            b = gzip.decompress(b)
        except Exception:
            pass
    elif b[:1] == b"\x78":
        try:
            b = zlib.decompress(b)
        except Exception:
            pass
    return b.decode("utf-8", "replace")


# ------------------------------------------------------------------ advisory text (General Advisory, GADV)
_DAYTIME = re.compile(r"(\d{1,2})/(\d{2})(\d{2})Z?")


def _resolve(day, hh, mm, ref):
    """DD/HHMM relative to a reference epoch: pick the month that puts the day closest to the reference."""
    r = dt.datetime.fromtimestamp(ref, UTC)
    best = None
    for dm in (-1, 0, 1):
        y, m = r.year, r.month + dm
        if m == 0:
            y, m = y - 1, 12
        elif m == 13:
            y, m = y + 1, 1
        try:
            c = dt.datetime(y, m, int(day), int(hh) % 24, int(mm), tzinfo=UTC)
        except ValueError:
            continue
        if best is None or abs((c - r).total_seconds()) < abs((best - r).total_seconds()):
            best = c
    return best.timestamp() if best else None


def _period(line, ref):
    """'26/2253Z - 27/0130Z' -> (start, end) epochs; open-ended end -> None."""
    m = list(_DAYTIME.finditer(line or ""))
    s = _resolve(*m[0].groups(), ref) if m else None
    e = _resolve(*m[1].groups(), ref) if len(m) > 1 else None
    return s, e


def _fields(text):
    """'KEY: value' lines (continuations appended) -> dict of uppercase keys."""
    out, key = {}, None
    for line in (text or "").splitlines():
        m = re.match(r"^([A-Z][A-Z0-9 ,/()\-]{1,60}?):\s?(.*)$", line.strip())
        if m:
            key = m.group(1).strip()
            out[key] = m.group(2).strip()
        elif key and line.startswith(" "):
            out[key] += " " + line.strip()
    return out


_TITLE = re.compile(r"ADVZY\s+(\d+)\s+([A-Z0-9]{3,4})(?:/([A-Z0-9]{3}))?\s+(\d\d)/(\d\d)/(\d{4})\s+(.*)$")


def parse_advisory(title, text, sent=None, eff=(None, None)):
    """One ATCSCC advisory (title + text) -> list of program events. Pure function; no identifiers kept."""
    t = (title or "").upper().strip()
    m = _TITLE.search(t)
    if not m:
        return []
    num, elem, center, mo, dd, yyyy, kind = m.groups()
    kind = kind.strip()
    try:
        ref = sent or dt.datetime(int(yyyy), int(mo), int(dd), 12, tzinfo=UTC).timestamp()
    except ValueError:
        return []
    f = _fields(text)
    elem = (f.get("CTL ELEMENT") or elem).split()[0] if (f.get("CTL ELEMENT") or elem) else elem
    base = {"element": elem, "center": center, "updated": sent or ref, "adv": int(num), "source": "advisory"}
    cnx = bool(re.search(r"\bCNX\b|CANCEL", kind))
    is_gs = "GROUND STOP" in kind or re.search(r"\bGS\b", kind)
    is_gdp = "DELAY PROGRAM" in kind or re.search(r"\bGDP\b", kind)
    is_afp = "AIRSPACE FLOW PROGRAM" in kind or re.search(r"\bAFP\b", kind)
    is_ctop = re.search(r"\bCTOP\b", kind)
    ev = []
    if cnx:
        for typ, hit in (("GS", is_gs), ("GDP", is_gdp), ("AFP", is_afp), ("CTOP", is_ctop)):
            if hit:
                ev.append(dict(base, action="cancel", type=typ))
        return ev
    if "PROPOSED" in kind:
        status = "PROPOSED"
    else:
        status = "ACTUAL"
    cat, detail = cause_of(f.get("IMPACTING CONDITION"))
    if is_gs:
        s, e = _period(f.get("GROUND STOP PERIOD"), ref)
        tot = re.findall(r"\d+", f.get("NEW TOTAL, MAXIMUM, AVERAGE DELAYS", ""))
        ev.append(dict(base, action="set", type="GS", status=status, start=s or eff[0], end=e or eff[1],
                       cause=cat, cause_detail=detail,
                       max_delay_min=int(tot[1]) if len(tot) >= 3 else None,
                       avg_delay_min=float(tot[2]) if len(tot) >= 3 else None))
    elif is_gdp or is_afp or is_ctop:
        typ = "GDP" if is_gdp else ("AFP" if is_afp else "CTOP")
        per = f.get("ARRIVALS ESTIMATED FOR") or f.get("ENTRY ESTIMATED FOR") or f.get("CUMULATIVE PROGRAM PERIOD") \
            or f.get("ANTICIPATED CUMULATIVE PROGRAM PERIOD") or f.get("EVENT TIME")
        s, e = _period(per, ref)
        cum = f.get("CUMULATIVE PROGRAM PERIOD") or f.get("ANTICIPATED CUMULATIVE PROGRAM PERIOD")
        if cum:     # the program is in effect over its cumulative period (arrivals window can start later)
            cs, ce = _period(cum, ref)
            s = min(x for x in (s, cs) if x) if (s or cs) else None
            e = max(x for x in (e, ce) if x) if (e or ce) else None
        mx = f.get("MAXIMUM DELAY") or f.get("ANTICIPATED MAXIMUM DELAY")
        av = f.get("AVERAGE DELAY") or f.get("ANTICIPATED AVERAGE DELAY")
        ev.append(dict(base, action="set", type=typ, status=status, start=s or eff[0], end=e or eff[1],
                       cause=cat, cause_detail=detail,
                       max_delay_min=int(re.findall(r"\d+", mx)[0]) if mx and re.findall(r"\d+", mx) else None,
                       avg_delay_min=float(re.findall(r"\d+(?:\.\d+)?", av)[0]) if av and re.findall(r"\d", av) else None))
    elif re.search(r"AIRPORT (ARRIVAL|DEPARTURE|SCHEDULING) DELAYS|ARRIVAL DELAYS|DEPARTURE DELAYS", kind):
        s, e = _period(f.get("EVENT TIME"), ref)
        ev.append(dict(base, action="set", type="ADV", status="ACTUAL", start=s or eff[0],
                       end=e or eff[1] or ((s or ref) + ADVISORY_DEFAULT_H * 3600), cause=None, cause_detail=None,
                       max_delay_min=None, avg_delay_min=None, key_suffix=num))
    return ev


# ------------------------------------------------------------------ structured XML (fiMessage / fltdMessage)
def _ln(el):
    tag = el.tag if isinstance(el.tag, str) else ""
    return tag.rsplit("}", 1)[-1]


def _find(el, name):
    for x in el.iter():
        if _ln(x) == name:
            return x
    return None


def _txt(el, name):
    x = _find(el, name) if el is not None else None
    return (x.text or "").strip() if x is not None and x.text else None


def _period_el(el, name):
    p = _find(el, name)
    if p is None:
        return None, None
    return pts(_txt(p, "startTime")), pts(_txt(p, "endTime"))


def _num(s, cast=float):
    try:
        return cast(float(s))
    except Exception:
        return None


STRUCT = {"gsAdvisory": ("GS", "set"), "gsCancel": ("GS", "cancel"),
          "gdpAdvisory": ("GDP", "set"), "gdpCancel": ("GDP", "cancel"), "gdpBlanket": ("GDP", "update"),
          "gdpCompression": ("GDP", "update"),
          "afpAdvisory": ("AFP", "set"), "afpCancel": ("AFP", "cancel"), "afpCompression": ("AFP", "update"),
          "ctopDefinition": ("CTOP", "set"), "ctopCancel": ("CTOP", "cancel")}


def parse_fi(fm):
    """One fiMessage element -> list of events."""
    ts = pts(fm.get("sourceTimeStamp"))
    refresh = (fm.get("refresh") or "").upper() == "RFRS"
    ev = []
    for child in fm:
        name = _ln(child)
        if name in STRUCT:
            typ, action = STRUCT[name]
            elem = _txt(child, "airportId") or _txt(child, "afpName") or _txt(child, "ctopName") or _txt(child, "ctlElement")
            if not elem:
                continue
            status = (_txt(child, "tmiStatus") or ("PURGED" if action == "cancel" else "ACTUAL")).upper()
            if status == "PURGED":
                action = "cancel"
            e = {"type": typ, "action": action, "element": elem.upper(), "center": _txt(child, "center"),
                 "updated": pts(_txt(child, "updateTime")) or ts, "refresh": refresh, "source": "structured",
                 "status": status, "element_type": _txt(child, "elementType")}
            if action != "cancel":
                per = {"GS": "groundStopPeriod", "GDP": "arrivalsEstimatedFor", "AFP": "entryEstimatedFor"}.get(typ)
                s, en = _period_el(child, per) if per else (None, None)
                cs, ce = _period_el(child, "cumulativeProgramPeriod")
                if ce is None:   # one published example spells it fendTime
                    p = _find(child, "cumulativeProgramPeriod")
                    ce = pts(_txt(p, "fendTime")) if p is not None else None
                vs, ve = _period_el(child, "advisoryValidPeriod")
                s = min([x for x in (s, cs) if x], default=None) or vs
                en = max([x for x in (en, ce if typ != "GS" else None) if x], default=None) or ve or pts(_txt(child, "pgmExpTime"))
                cat, detail = cause_of(_txt(child, "impactingCondition"))
                cur, ant = _find(child, "currentDelays"), _find(child, "anticipatedDelays")
                avg = _num(_txt(child, "avgDelay"))
                mx = _num(_txt(child, "maxDelay"), int)
                for blk in (cur, ant):
                    if blk is not None and (_num(_txt(blk, "avgDelay")) or 0) > 0:
                        avg, mx = _num(_txt(blk, "avgDelay")), _num(_txt(blk, "maxDelay"), int)
                        break
                e.update(start=s, end=en, cause=cat, cause_detail=detail, avg_delay_min=avg, max_delay_min=mx)
            ev.append(e)
        elif name == "generalAdvisory":
            title, text = _txt(child, "advisoryTitle"), _txt(child, "advisoryText")
            es, ee = _period_el(child, "effectivePeriod")
            ev += parse_advisory(title, text, sent=pts(_txt(child, "dateSent")) or ts, eff=(es, ee))
        elif name == "reroute":
            vs, ve = _period_el(child, "advisoryValidPeriod")
            rid = _txt(child, "rerouteId") or _txt(child, "advisoryNumber") or ""
            act = "cancel" if re.search(r"cancel", " ".join(_ln(x) for x in child.iter()), re.I) and ve is None else "set"
            cat, _ = cause_of(_txt(child, "reason"))
            ev.append({"type": "REROUTE", "action": act, "element": "RR" + hashlib.sha256(rid.encode()).hexdigest()[:8],
                       "updated": ts, "refresh": refresh, "source": "structured", "status": "ACTUAL",
                       "start": vs, "end": ve, "cause": cat})
    return ev


_FLTD = re.compile(r"<(?:[A-Za-z0-9_]+:)?fltdMessage\b([^>]*)>")
_ATTR = re.compile(r'([A-Za-z]+)="([^"]*)"')


def parse_payload(text):
    """Classify one TFMS body. Returns (flow_events, flight_records, kind). Flight records hold only what the
    aggregate needs (msg type, arrival airport, a salted hash of the flight reference, and the call sign for the
    in-memory LADD check). Flight bodies are never XML-parsed in full (volume)."""
    if "fltdMessage" in text[:4000] or ("fltdOutput" in text[:4000]):
        flights = []
        for m in _FLTD.finditer(text):
            a = dict(_ATTR.findall(m.group(1)))
            flights.append({"msg_type": a.get("msgType", ""), "acid": a.get("acid", ""), "arr": a.get("arrArpt", ""),
                            "dep": a.get("depArpt", ""), "ref": a.get("flightRef", "")})
        return [], flights, "flight"
    if "fiMessage" in text[:4000] or "fiOutput" in text[:4000]:
        from lxml import etree
        try:
            root = etree.fromstring(text.encode("utf-8"), parser=etree.XMLParser(recover=True, huge_tree=True,
                                                                                 resolve_entities=False, no_network=True))
        except Exception:
            return [], [], "unparsed"
        if root is None:
            return [], [], "unparsed"
        ev = []
        for fm in root.iter():
            if _ln(fm) == "fiMessage":
                mt = (fm.get("msgType") or "").upper()
                if mt in ("TMI_FLIGHT_LIST",):      # flight-level lists: not needed, never stored
                    continue
                ev += parse_fi(fm)
        return ev, [], "flow"
    return [], [], "other"


# ------------------------------------------------------------------ state
class FlowState:
    """Thread-safe active-program state. Keys: TYPE|ELEMENT (ADV also gets the advisory number)."""

    def __init__(self, blocklist=frozenset(), salt=None):
        self.lock = threading.Lock()
        self.programs = {}
        self.block = blocklist
        self.salt = salt or os.urandom(16).hex()
        self.status = "not_configured"
        self.connected_at = None
        self.last_flow_msg = None
        self.last_msg = None
        self.carried = False
        self.census = collections.Counter()       # message kinds/types seen (counts only; logged, never published)
        self.ctrl = collections.defaultdict(set)  # arrival hub -> hashed flight refs under flow control (window)
        self.ladd_dropped = 0
        self.errors = 0

    # persistence (private Actions cache; contains no identifiers)
    def load(self, path):
        try:
            d = json.load(open(path))
            if d.get("v") == STATE_VERSION:
                self.programs = d.get("programs", {})
                self.carried = bool(self.programs) or bool(d.get("last_flow_msg"))
                self.last_flow_msg = d.get("last_flow_msg")
        except Exception:
            pass

    def save(self, path):
        with self.lock:
            d = {"v": STATE_VERSION, "programs": self.programs, "last_flow_msg": self.last_flow_msg}
        os.makedirs(os.path.dirname(os.path.abspath(path)) or ".", exist_ok=True)
        tmp = path + ".tmp"
        json.dump(d, open(tmp, "w"), separators=(",", ":"))
        os.replace(tmp, path)

    def ingest(self, raw, now=None):
        now = now or time.time()
        try:
            text = payload_text(raw)
            events, flights, kind = parse_payload(text)
        except Exception:
            with self.lock:
                self.errors += 1
            return
        with self.lock:
            self.last_msg = now
            self.census[kind] += 1
            if kind == "flow":
                self.last_flow_msg = now
            for f in flights:
                self.census["fltd:" + (f["msg_type"] or "?")[:40]] += 1
                if norm_id(f["acid"]) in self.block:
                    self.ladd_dropped += 1
                    continue
                if re.search(r"control", f["msg_type"], re.I) and f["arr"]:
                    h = hashlib.sha256((self.salt + f["ref"] + f["acid"]).encode()).hexdigest()[:12]
                    self.ctrl[f["arr"].upper()].add(h)
            for e in events:
                self.census["ev:" + e["type"] + ":" + e["action"]] += 1
                self._apply(e, now)

    def _apply(self, e, now):
        typ, el = e["type"], e["element"]
        key = f"{typ}|{el}" + (f"|{e['key_suffix']}" if e.get("key_suffix") else "")
        if e["action"] == "cancel":
            for k in [k for k in self.programs if k == key or (k.startswith(key + "|"))]:
                if (self.programs[k].get("updated") or 0) <= (e.get("updated") or now) + 60:
                    del self.programs[k]
            return
        old = self.programs.get(key)
        if old and (old.get("updated") or 0) > (e.get("updated") or 0) + 60 and not e.get("refresh"):
            return                                       # out-of-order older message
        rec = dict(old or {}) if e["action"] == "update" else {}
        for k in ("type", "element", "center", "status", "start", "end", "cause", "cause_detail", "avg_delay_min",
                  "max_delay_min", "source", "element_type"):
            if e.get(k) is not None:
                rec[k] = e[k]
        rec["updated"] = e.get("updated") or now
        rec["seen"] = now
        if e.get("refresh"):
            rec["refreshed"] = now
        self.programs[key] = rec
        # documented rule: an issued GDP for an airport cancels an earlier GS at that airport
        if typ == "GDP" and rec.get("status") == "ACTUAL":
            gs = self.programs.get(f"GS|{el}")
            if gs and (gs.get("updated") or 0) < rec["updated"] and (gs.get("start") or 0) <= rec["updated"]:
                del self.programs[f"GS|{el}"]

    def take_window(self):
        with self.lock:
            c, self.ctrl = self.ctrl, collections.defaultdict(set)
            census, self.census = self.census, collections.Counter()
            dropped, self.ladd_dropped = self.ladd_dropped, 0
        return {k: len(v) for k, v in c.items()}, census, dropped


def icao_for(code, airports):
    c = (code or "").upper()
    for cand in (c, "K" + c, "P" + c, "T" + c):
        if cand in airports:
            return cand
    return None


def section(fs, now, airports, ctrl_counts=None):
    """Public flow_programs section. Aggregates only."""
    base = {"schema": "srp-flow/1", "as_of": iso(now),
            "method": "Declared traffic management programs (ground stops, ground delay programs, airspace flow "
                      "programs, CTOPs and airport delay advisories) summarized per hub by StrategicRisk Partners. "
                      "Shown only while active. Not for operational use.",
            "attribution": "Analysis by StrategicRisk Partners."}
    if fs is None or fs.status in ("not_configured", "unavailable"):
        return dict(base, status=(fs.status if fs else "not_configured"), hubs={}, airspace=[], national=None)
    with fs.lock:
        progs = {k: dict(v) for k, v in fs.programs.items()}
        connected_at, last_flow, last_any = fs.connected_at, fs.last_flow_msg, fs.last_msg
        carried = fs.carried
    # expire
    keep = {}
    for k, p in progs.items():
        end = p.get("end")
        if end is not None and end < now:
            continue
        if end is None and (p.get("updated") or 0) < now - MAX_PROGRAM_HOURS * 3600:
            continue
        if p.get("refreshed") and p["refreshed"] < now - STALE_REFRESH_S and connected_at and connected_at < now - STALE_REFRESH_S:
            continue
        keep[k] = p
    with fs.lock:   # prune expired from live state too
        for k in [k for k in fs.programs if k not in keep]:
            fs.programs.pop(k, None)
    status = "live"
    if connected_at and now - connected_at < WARMUP_S and not carried and last_flow is None:
        status = "warming_up"
    elif connected_at and now - connected_at >= QUIET_S and (last_any is None or now - last_any > QUIET_S):
        status = "quiet"            # connection up but nothing arriving: we cannot vouch for "no programs"
    hubs, airspace = collections.defaultdict(list), []
    nat = collections.Counter()
    for k, p in sorted(keep.items(), key=lambda kv: (kv[1].get("start") or 0)):
        if p.get("status") != "ACTUAL":
            nat["proposed"] += 1
            continue
        started = p.get("start") is None or p["start"] <= now + 60
        item = {"type": p["type"], "label": TYPE_LABEL.get(p["type"], p["type"]),
                "state": "active" if started else "scheduled",
                "start": iso(p.get("start")), "end": iso(p.get("end")),
                "cause": p.get("cause"), "cause_detail": p.get("cause_detail"),
                "avg_delay_min": None if p.get("avg_delay_min") is None else round(float(p["avg_delay_min"])),
                "max_delay_min": p.get("max_delay_min"), "updated": iso(p.get("updated"))}
        if p["type"] == "REROUTE":
            nat["reroutes"] += 1
            continue
        code = icao_for(p.get("element"), airports) if p["type"] in ("GS", "GDP", "ADV") else None
        if code:
            item.update(icao=code, city=airports[code].get("city"))
            hubs[code].append(item)
        elif p["type"] in ("AFP", "CTOP"):
            item["name"] = re.sub(r"[^A-Z0-9_]", "", str(p.get("element", "")))[:16]
            airspace.append(item)
        else:
            continue
        if started:
            nat[p["type"]] += 1
    out_hubs = {}
    for code, items in hubs.items():
        rank = {"GS": 0, "GDP": 1, "CTOP": 2, "AFP": 3, "ADV": 4}
        items.sort(key=lambda x: (x["state"] != "active", rank.get(x["type"], 9)))
        h = {"city": airports[code].get("city"), "lat": airports[code]["lat"], "lon": airports[code]["lon"],
             "programs": items, "top": items[0]["type"],
             "declared_raw": declared_raw(items)}
        if FLIGHT_CONTROL_PUBLISH and ctrl_counts:
            n = ctrl_counts.get(code) or ctrl_counts.get(code[1:] if code.startswith("K") else code)
            h["controlled_flights"] = n if n and n >= MIN_BIN else None
        out_hubs[code] = h
    national = {"active_programs": sum(nat[t] for t in ("GS", "GDP", "AFP", "CTOP")),
                "ground_stops": nat["GS"], "ground_delay_programs": nat["GDP"],
                "airspace_flow_programs": nat["AFP"], "ctops": nat["CTOP"], "delay_advisories": nat["ADV"],
                "reroutes": nat["reroutes"], "proposed": nat["proposed"],
                "hubs_affected": sum(1 for h in out_hubs.values() if any(i["state"] == "active" and i["type"] in ("GS", "GDP") for i in h["programs"]))}
    return dict(base, status=status, feed_since=iso(connected_at), hubs=out_hubs, airspace=airspace, national=national)


# ------------------------------------------------------------------ declared-disruption component (own accumulation)
def declared_raw(items):
    """Per-hub declared-disruption signal 0-100 from active programs (input to a future index component; NOT blended
    into the published Disruption Index yet). Ground stop = 100; GDP = 50 + average program delay (min), capped 95;
    airport delay advisory = 30."""
    best = 0.0
    for i in items:
        if i["state"] != "active":
            continue
        if i["type"] == "GS":
            best = max(best, 100.0)
        elif i["type"] == "GDP":
            best = max(best, min(95.0, 50.0 + float(i.get("avg_delay_min") or 0) / 2))
        elif i["type"] == "CTOP":
            best = max(best, 50.0)
        elif i["type"] == "ADV":
            best = max(best, 30.0)
    return round(best, 1)


FLOW_HIST_DAYS, FLOW_MIN_DAYS, FLOW_MIN_OBS_NATIONAL, FLOW_MIN_OBS_HUB = 30, 7, 150, 60


def update_history(data_dir, snap):
    """Append the declared component to its OWN capped history (flow_history.json). Independent of history.json, so the
    existing index accumulation and gates are untouched. Only 'live' snapshots count."""
    fp = snap.get("flow_programs") or {}
    p = os.path.join(data_dir, "flow_history.json")
    try:
        hist = json.load(open(p))
    except Exception:
        hist = []
    if fp.get("status") == "live":
        hubs = {c: h.get("declared_raw", 0) for c, h in (fp.get("hubs") or {}).items()}
        nat = fp.get("national") or {}
        hist.append({"t": snap["generated_at"], "n": nat.get("active_programs", 0), "gs": nat.get("ground_stops", 0),
                     "gdp": nat.get("ground_delay_programs", 0), "h": hubs})
    cutoff = iso(time.time() - FLOW_HIST_DAYS * 86400)
    hist = [h for h in hist if h["t"] >= cutoff][-FLOW_HIST_DAYS * 160:]
    json.dump(hist, open(p, "w"), separators=(",", ":"))
    days = len({h["t"][:10] for h in hist})
    have = len(hist)
    ready = days >= FLOW_MIN_DAYS and have >= FLOW_MIN_OBS_NATIONAL
    fp["declared_component"] = {
        "status": "calibrated_not_blended" if ready else "accumulating",
        "obs_have": have, "obs_needed": FLOW_MIN_OBS_NATIONAL, "days_have": days, "days_needed": FLOW_MIN_DAYS,
        "hub_obs_needed": FLOW_MIN_OBS_HUB,
        "blended_into_index": False,
        "note": "Declared-disruption component accumulates separately and is not part of the published SRP Disruption "
                "Index until calibrated and announced. See method."}
    return fp["declared_component"]


# ------------------------------------------------------------------ connection (optional second feed)
def start(fs, ca_path=None, log=print):
    """Open ONE TFMS connection if configured. Never raises; never retries. Returns a stop() callable."""
    pw = os.environ.get("SWIM_TFMS_PASSWORD") or ""
    host = os.environ.get("SWIM_TFMS_HOST", "tcps://ems2.swim.faa.gov:55443")
    vpn = os.environ.get("SWIM_TFMS_VPN", "TFMS")
    user = os.environ.get("SWIM_TFMS_USER") or ""
    queue = os.environ.get("SWIM_TFMS_QUEUE") or ""
    if not (pw and user and queue):
        fs.status = "not_configured"
        log("tfms: not configured (missing " + ", ".join(k for k, v in (("SWIM_TFMS_PASSWORD", pw), ("SWIM_TFMS_USER", user),
                                                                       ("SWIM_TFMS_QUEUE", queue)) if not v) + ")")
        return lambda: None
    try:
        from solace.messaging.messaging_service import MessagingService
        from solace.messaging.config.transport_security_strategy import TLS
        from solace.messaging.config.retry_strategy import RetryStrategy
        from solace.messaging.resources.queue import Queue
        from solace.messaging.receiver.message_receiver import MessageHandler
    except Exception as e:
        fs.status = "unavailable"
        log(f"tfms: client library unavailable ({type(e).__name__})")
        return lambda: None
    holder = {}

    class H(MessageHandler):
        def on_message(self, msg):
            try:
                p = msg.get_payload_as_bytes()
                if p is None:
                    p = msg.get_payload_as_string()
                fs.ingest(p)
            except Exception:
                fs.errors += 1
            finally:
                try:
                    holder["recv"].ack(msg)
                except Exception:
                    fs.errors += 1

    try:
        ca = ca_path or ("/etc/ssl/certs" if os.path.isdir("/etc/ssl/certs") else None)
        tls = TLS.create().with_certificate_validation(True, validate_server_name=True, trust_store_file_path=ca)
        svc = swim_compression.apply(MessagingService.builder().from_properties({
            "solace.messaging.transport.host": host,
            "solace.messaging.service.vpn-name": vpn,
            "solace.messaging.authentication.basic.username": user,
            "solace.messaging.authentication.basic.password": pw,
        }).with_transport_security_strategy(tls).with_connection_retry_strategy(RetryStrategy.never_retry())).build()
        svc.connect()
        recv = svc.create_persistent_message_receiver_builder().build(Queue.durable_exclusive_queue(queue))
        holder["recv"] = recv
        recv.start()
        recv.receive_async(H())
    except Exception as e:
        fs.status = "unavailable"
        log("tfms: CONNECT FAILED: " + type(e).__name__ + " " + str(e).replace(pw, "***").replace(user, "<user>").replace(queue, "<queue>")[:300])
        return lambda: None
    finally:
        del pw
    fs.status = "live"
    fs.connected_at = time.time()
    log("tfms: connected")
    swim_compression.log_connected("tfms", log)

    def stop():
        swim_compression.log_stats("tfms", svc, log)
        try:
            holder["recv"].terminate(grace_period=5000)
        except Exception:
            pass
        try:
            svc.disconnect()
        except Exception:
            pass
    return stop
