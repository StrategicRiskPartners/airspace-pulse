"""Namespace-agnostic FIXM (FDPS) parser -> flat flight records."""
from lxml import etree

def ln(el):
    return etree.QName(el).localname if isinstance(el.tag, str) else ""

def child(el, name):
    if el is None: return None
    for c in el:
        if ln(c) == name: return c
    return None

def path(el, *names):
    for n in names:
        el = child(el, n)
        if el is None: return None
    return el

def find(el, name):
    if el is None: return None
    for d in el.iter():
        if ln(d) == name: return d
    return None

def txt(el):
    return el.text.strip() if el is not None and el.text else None

def attr(el, key):
    return el.get(key) if el is not None else None

def num(s):
    try: return float(s)
    except (TypeError, ValueError): return None

def parse_flight(f, msg_ts=None):
    r = {"msg_type": f.get("source"), "centre": f.get("centre"), "timestamp": f.get("timestamp") or msg_ts,
         "flight_type": f.get("flightType"), "status_ex": None}
    fi = child(f, "flightIdentification")
    r["acid"] = attr(fi, "aircraftIdentification")
    r["cid"] = attr(fi, "computerId")
    r["gufi"] = txt(child(f, "gufi"))
    org = find(child(f, "operator"), "organization")
    r["operator"] = attr(org, "name")
    if not r["operator"] and r["acid"] and len(r["acid"]) > 3 and r["acid"][:3].isalpha() and r["acid"][3:4].isdigit():
        r["operator"] = r["acid"][:3]
    dep = child(f, "departure"); arr = child(f, "arrival")
    r["origin"] = attr(dep, "departurePoint")
    r["destination"] = attr(arr, "arrivalPoint")
    # times: FDPS nests them as departure|arrival/runwayPositionAndTime/runwayTime/{actual|estimated}@time
    for el, pre in ((dep, "d"), (arr, "a")):
        rt = find(el, "runwayTime")
        for tag in ("actual", "estimated"):
            e = child(rt, tag)
            if e is not None and e.get("time"):
                r[{("d","actual"):"atd",("d","estimated"):"etd",("a","actual"):"ata",("a","estimated"):"eta"}[(pre, tag)]] = e.get("time")
    # position
    er = child(f, "enRoute")
    pos = find(er, "position") if er is not None else None
    if pos is not None:
        p = find(pos, "pos")
        if p is not None and p.text:
            parts = p.text.split()
            if len(parts) >= 2:
                r["lat"], r["lon"] = num(parts[0]), num(parts[1])
        r["pos_time"] = pos.get("positionTime") or attr(find(pos, "position"), "positionTime")
        alt = find(pos, "altitude")
        r["altitude_ft"] = num(txt(alt))
        spd = find(find(pos, "actualSpeed"), "surveillance")
        if spd is None: spd = find(pos, "actualSpeed")
        r["speed_kt"] = num(txt(spd))
    if r.get("altitude_ft") is None:
        a = find(f, "assignedAltitude")
        if a is not None:
            v = find(a, "simple")
            r["assigned_alt_ft"] = num(txt(v))
    st = child(f, "flightStatus")
    r["flight_status"] = attr(st, "fdpsFlightStatus")
    ad = child(f, "aircraftDescription")
    if ad is not None:
        r["registration"] = ad.get("registration")
        r["icao24"] = ad.get("aircraftAddress")
        r["wake"] = ad.get("wakeTurbulence")
        r["special_qualifier"] = ad.get("tfmsSpecialAircraftQualifier")
    ac = find(ad, "aircraftType")
    r["aircraft_type"] = txt(find(ac, "icaoModelIdentifier")) if ac is not None else None
    return {k: v for k, v in r.items() if v is not None}

def parse_message(payload):
    if not payload: return []
    try:
        root = etree.fromstring(payload.encode("utf-8") if isinstance(payload, str) else payload,
                                parser=etree.XMLParser(huge_tree=True, resolve_entities=False, no_network=True))
    except etree.XMLSyntaxError:
        return []
    out = []
    for m in root.iter():
        if ln(m) == "flight":
            out.append(parse_flight(m))
    return out
