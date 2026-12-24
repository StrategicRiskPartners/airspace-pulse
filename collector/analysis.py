"""SRP analysis layer for Airspace Pulse (method version srp-asx-analysis/1). See METHOD.md.

Everything here works on published aggregates only (hub counts, corridor counts, national totals).
No identifiers enter or leave this module.

  history.json   compact rolling history of every snapshot (capped: 30 days and 2 MB)
  index          SRP Disruption Index per hub and nationally = percentile of today's strain signal
                 within the trailing 28 days of that hub's (or the nation's) own history.
                 Shown only after MIN_DAYS distinct days of history AND enough scored snapshots. The two gates are
                 reported separately: "calibrating" = history shorter than MIN_DAYS; "insufficient_signal" = history is
                 long enough but too few snapshots carried delay signal.
  typical        today vs typical: current value vs the median of the same Central-time hour (+/-1 h)
                 on prior days. Shown only after MIN_BASE_DAYS prior days ("building" before).
  takeaways      short supply-chain lines chosen by fixed rules (rule ids published), never free text.
"""
import json, os, statistics, datetime as dt
from zoneinfo import ZoneInfo

METHOD = "srp-asx-analysis/1"
CT = ZoneInfo("America/Chicago")
HIST_DAYS, HIST_MAX_BYTES, HIST_MAX_RUNS = 30, 8_000_000, 30 * 370   # 4-min cadence: ~360 snapshots a day
LOOKBACK_DAYS = 28
MIN_DAYS = 7                 # distinct days of history before any index value is published
MIN_OBS_NATIONAL = 150       # runs with a national strain value
MIN_OBS_HUB = 60             # runs with a strain value for that hub
MIN_BASE_DAYS = 3            # prior days at this hour before a "typical" is published
HUBS_IN_HISTORY = 25
BANDS = [(90, "Strained"), (70, "Watch"), (0, "Calm")]
CARGO_GATEWAYS = {"KMEM": "Memphis", "KSDF": "Louisville", "KCVG": "Cincinnati", "PANC": "Anchorage", "KIND": "Indianapolis",
                  "KONT": "Ontario", "KRFD": "Rockford", "KILN": "Wilmington OH", "KMIA": "Miami", "KORD": "Chicago O'Hare",
                  "KLAX": "Los Angeles", "KJFK": "New York JFK", "KDFW": "Dallas/Fort Worth", "KATL": "Atlanta"}


def ptime(s):
    return dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)


def strain_raw(r):
    """Per-run strain signal for one hub, 0-100 (the input to the index, not the index itself).
    Weighted blend of: inbound ETA slippage share (>5 min) 45%, mean ETA slip 25%, median departure delay
    versus filed time 20%, cancellations seen 10%. Needs >= 40% of the weight to be observable."""
    parts = []
    if r.get("inbound_slip_share") is not None and r.get("eta_revisions", 0) >= 3:
        parts.append((0.45, min(1.0, r["inbound_slip_share"] / 0.5)))
    if r.get("eta_slip_avg_min") is not None and r.get("eta_revisions", 0) >= 3:
        parts.append((0.25, max(0.0, min(1.0, r["eta_slip_avg_min"] / 30))))
    if r.get("dep_delay_median_min") is not None:
        parts.append((0.20, max(0.0, min(1.0, r["dep_delay_median_min"] / 60))))
    if r.get("traffic", 0) >= 10:
        parts.append((0.10, min(1.0, r.get("cancelled_seen", 0) / max(1, r["traffic"]) * 10)))
    if not parts or sum(w for w, _ in parts) < 0.4:
        return None
    return round(100 * sum(w * v for w, v in parts) / sum(w for w, _ in parts), 1)


def national_strain(hubs):
    vals = [(h["traffic"], h["strain_raw"]) for h in hubs if h.get("strain_raw") is not None and h["traffic"] > 0]
    if len(vals) < 5:
        return None
    return round(sum(t * s for t, s in vals) / sum(t for t, _ in vals), 1)


# ---------------------------------------------------------------- history
def history_entry(snap):
    hubs = snap["hubs"][:HUBS_IN_HISTORY]
    return {"t": snap["generated_at"], "f": snap["national"]["flights_observed"], "a": snap["national"]["airborne"],
            "c": len(snap.get("flows", [])), "n": snap.get("_national_strain"),
            "h": {h["icao"]: [h["traffic"], None if h.get("strain_raw") is None else round(h["strain_raw"])] for h in hubs}}


def load_history(data_dir):
    try:
        h = json.load(open(os.path.join(data_dir, "history.json")))
        return h.get("runs", []) if isinstance(h, dict) else []
    except Exception:
        return []


def save_history(data_dir, runs, now):
    cutoff = (now - dt.timedelta(days=HIST_DAYS)).strftime("%Y-%m-%dT%H:%M:%SZ")
    runs = sorted([r for r in runs if r["t"] >= cutoff], key=lambda r: r["t"])[-HIST_MAX_RUNS:]
    doc = lambda rs: {"schema": "srp-airspace-history/1", "method": METHOD,
                      "cap": {"days": HIST_DAYS, "max_bytes": HIST_MAX_BYTES, "max_runs": HIST_MAX_RUNS},
                      "fields": {"t": "snapshot time UTC", "f": "flights observed", "a": "airborne", "c": "corridors shown",
                                 "n": "national strain signal", "h": "hub -> [airborne in/out, strain signal]"}, "runs": rs}
    out = json.dumps(doc(runs), separators=(",", ":"))
    while len(out) > HIST_MAX_BYTES and len(runs) > 1:
        runs = runs[max(1, len(runs) // 20):]
        out = json.dumps(doc(runs), separators=(",", ":"))
    open(os.path.join(data_dir, "history.json"), "w").write(out)
    return runs


# ---------------------------------------------------------------- index
def percentile(v, series):
    lo = sum(1 for x in series if x < v); eq = sum(1 for x in series if x == v)
    return round(100 * (lo + 0.5 * eq) / len(series))


def band(v):
    for cut, name in BANDS:
        if v >= cut:
            return name


def index_for(value, obs, min_obs, days_any):
    """obs: list of (iso time, strain) in the lookback, including the current run; days_any: distinct Central-time
    days that have any snapshot in the lookback (history coverage).

    Two independent gates, reported separately so the page can say which one is missing:
      history  days_any >= MIN_DAYS                  -> else status "calibrating" (history is genuinely short)
      signal   len(obs) >= min_obs scored snapshots  -> else status "insufficient_signal"
    Before this fix days_have silently mixed the two (days with a scored snapshot, then overwritten with days
    with any snapshot) and the page capped it at "7 of 7", so a gate that was already met kept saying "calibrating"."""
    scored_days = len({ptime(t).astimezone(CT).date() for t, _ in obs})
    status = {"days_have": days_any, "days_needed": MIN_DAYS, "obs_have": len(obs), "obs_needed": min_obs, "scored_days": scored_days}
    if days_any < MIN_DAYS:
        return dict(status, status="calibrating", value=None)
    if len(obs) < min_obs:
        return dict(status, status="insufficient_signal", value=None)
    if value is None:
        return dict(status, status="no_signal", value=None)   # gates met, but too little signal this run
    v = percentile(value, [s for _, s in obs])
    return dict(status, status="live", value=v, band=band(v))


# ---------------------------------------------------------------- typical
def typical_for(now_ct, runs, getter):
    """Median of per-day medians at the same Central hour (+/-1 h) on prior days."""
    today = now_ct.date(); per_day = {}
    for r in runs:
        tc = ptime(r["t"]).astimezone(CT)
        if tc.date() >= today or (today - tc.date()).days > LOOKBACK_DAYS:
            continue
        dh = min((tc.hour - now_ct.hour) % 24, (now_ct.hour - tc.hour) % 24)
        if dh > 1:
            continue
        v = getter(r)
        if v is not None:
            per_day.setdefault(tc.date(), []).append(v)
    if len(per_day) < MIN_BASE_DAYS:
        return {"status": "building", "typical": None, "days_have": len(per_day), "days_needed": MIN_BASE_DAYS}
    return {"status": "live", "typical": round(statistics.median(statistics.median(v) for v in per_day.values())),
            "days_have": len(per_day), "days_needed": MIN_BASE_DAYS}


def readout(now_val, base):
    d = dict(base, now=now_val, delta_pct=None)
    if base["status"] == "live" and base["typical"]:
        d["delta_pct"] = round(100 * (now_val - base["typical"]) / base["typical"], 1)
    return d


# ---------------------------------------------------------------- takeaways (fixed rules)
def takeaways(snap, a):
    out = []
    nat = a["index"]["national"]
    if nat["status"] == "live":
        txt = {"Calm": "Network strain is within its normal range for the trailing 28 days. No broad air-network signal for time-definite shipments right now.",
               "Watch": "Network strain is above its usual range (index %d). Build slack into time-definite air shipments routed through the hubs flagged below." % nat["value"],
               "Strained": "Network strain is in the top 10%% of the trailing 28 days (index %d). Expect knock-on effects for next-flight-out and express freight; confirm cut-off times with carriers." % nat["value"]}[nat["band"]]
        out.append({"rule": "R1-" + nat["band"].lower(), "text": txt})
    elif nat["status"] == "no_signal":
        out.append({"rule": "R1-nosignal", "text": "Too few hubs reported delay signals in this window to score national strain; no judgment is made for this snapshot."})
    elif nat["status"] == "insufficient_signal":
        out.append({"rule": "R1-pending", "text": "The SRP Disruption Index is not published yet. History is long enough (%d days), but only %d of the %d snapshots it needs have carried delay signal. No strain judgment is made until they do." % (nat["days_have"], nat["obs_have"], nat["obs_needed"])})
    else:
        out.append({"rule": "R1-calibrating", "text": "The SRP Disruption Index is still building its history (%d of %d days). No strain judgment is made until the baseline exists." % (nat["days_have"], MIN_DAYS)})
    air = a["typical"]["airborne"]
    if air["status"] == "live" and air["delta_pct"] is not None:
        d = air["delta_pct"]
        if d <= -15:
            out.append({"rule": "R2-below", "text": "Airborne traffic is %d%% below typical for this hour. Lower passenger volume usually means less belly-hold cargo capacity in the period." % round(-d)})
        elif d >= 10:
            out.append({"rule": "R2-above", "text": "Airborne traffic is %d%% above typical for this hour. A busier network has less slack to absorb weather or ground delays." % round(d)})
        else:
            out.append({"rule": "R2-normal", "text": "Airborne traffic is in line with typical for this hour (%+d%%)." % round(d)})
    else:
        out.append({"rule": "R2-building", "text": "Today-vs-typical needs %d prior days at this hour (have %d); volume is reported without a comparison until then." % (MIN_BASE_DAYS, air["days_have"])})
    hubs = snap["hubs"]
    if hubs:
        top5 = hubs[:5]; tot = sum(h["traffic"] for h in hubs) or 1
        out.append({"rule": "R3-concentration", "text": "The five busiest hubs (%s) carry %d%% of tracked hub activity; a slowdown at any of them reaches the most connections." % (", ".join(h["icao"][1:] if h["icao"].startswith("K") else h["icao"] for h in top5), round(100 * sum(h["traffic"] for h in top5) / tot))})
        cg = [h["icao"] for h in hubs[:15] if h["icao"] in CARGO_GATEWAYS]
        if cg:
            out.append({"rule": "R4-gateways", "text": "Major air-cargo gateways among the 15 busiest hubs now: %s." % ", ".join(CARGO_GATEWAYS[c] for c in cg[:6])})
    if snap.get("flows"):
        o, d, n = snap["flows"][0]
        s = lambda c: c[1:] if c.startswith("K") and len(c) == 4 else c
        out.append({"rule": "R5-corridor", "text": "Busiest corridor over the last 6 hours: %s to %s (%d flights). Corridor counts are aggregates, not schedules." % (s(o), s(d), n)})
    return out[:5]


# ---------------------------------------------------------------- entry point
def apply(snap, data_dir):
    """Mutates snap: adds strain signals, appends history, adds snap['analysis'], and sets the published
    hub index (None until live). Returns the analysis dict."""
    now = ptime(snap["generated_at"]); now_ct = now.astimezone(CT)
    for h in snap["hubs"]:
        h["strain_raw"] = strain_raw(h)
    snap["_national_strain"] = national_strain(snap["hubs"])
    runs = load_history(data_dir)
    runs = [r for r in runs if r["t"] != snap["generated_at"]] + [history_entry(snap)]
    runs = save_history(data_dir, runs, now)
    lb = (now - dt.timedelta(days=LOOKBACK_DAYS)).strftime("%Y-%m-%dT%H:%M:%SZ")
    recent = [r for r in runs if r["t"] >= lb]
    nat_obs = [(r["t"], r["n"]) for r in recent if r.get("n") is not None]
    days_any = sorted({ptime(r["t"]).astimezone(CT).date() for r in recent})
    national = index_for(snap["_national_strain"], nat_obs, MIN_OBS_NATIONAL, len(days_any))
    hub_idx = {}
    for h in snap["hubs"]:
        obs = [(r["t"], r["h"][h["icao"]][1]) for r in recent if h["icao"] in r.get("h", {}) and r["h"][h["icao"]][1] is not None]
        hi = index_for(h["strain_raw"], obs, MIN_OBS_HUB, len(days_any))
        hub_idx[h["icao"]] = hi
        h["disruption_index"] = hi["value"]          # published index: None until live
    top_codes = [h["icao"] for h in snap["hubs"][:10]]
    hub_load_now = sum(h["traffic"] for h in snap["hubs"][:10])
    typ = {
        "flights": readout(snap["national"]["flights_observed"], typical_for(now_ct, runs, lambda r: r.get("f"))),
        "airborne": readout(snap["national"]["airborne"], typical_for(now_ct, runs, lambda r: r.get("a"))),
        "corridors": readout(len(snap.get("flows", [])), typical_for(now_ct, runs, lambda r: r.get("c"))),
        "hub_load": readout(hub_load_now, typical_for(now_ct, runs, lambda r: sum(r["h"][c][0] for c in top_codes if c in r.get("h", {})) if all(c in r.get("h", {}) for c in top_codes[:5]) else None)),
    }
    typ["hub_load"]["hubs"] = top_codes
    hubs_typ = []
    for h in snap["hubs"][:8]:
        b = typical_for(now_ct, runs, lambda r, c=h["icao"]: r.get("h", {}).get(c, [None])[0])
        hubs_typ.append(dict(readout(h["traffic"], b), icao=h["icao"], city=h.get("city")))
    live_hubs = sorted([h for h in snap["hubs"] if h["disruption_index"] is not None], key=lambda h: -h["disruption_index"])
    snap["top_disruption"] = [{k: h.get(k) for k in ("icao", "city", "state", "disruption_index", "eta_slip_avg_min",
                                                      "inbound_slip_share", "dep_delay_median_min", "traffic")} for h in live_hubs[:10]]
    a = {"method": METHOD, "method_url": "https://sriskpartners.com/airspace/#method",
         "history": {"runs": len(runs), "days": len(days_any), "first": runs[0]["t"] if runs else None, "last": snap["generated_at"],
                     "lookback_days": LOOKBACK_DAYS},
         "index": {"national": dict(national, strain=snap["_national_strain"]), "hubs": hub_idx,
                   "min_days": MIN_DAYS, "bands": {"Calm": "0-69", "Watch": "70-89", "Strained": "90-100"}},
         "typical": typ, "typical_hubs": hubs_typ,
         "local_time_ct": now_ct.strftime("%b %-d, %Y, %-I:%M %p CT")}
    a["takeaways"] = takeaways(snap, a)
    snap.pop("_national_strain", None)
    snap["analysis"] = a
    return a
