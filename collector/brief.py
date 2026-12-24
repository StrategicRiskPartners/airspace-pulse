"""One-page SRP Airspace Brief (US Letter PDF) from an aggregate snapshot, in SRP's PDF style:
white page, small navy SRP mark + name upper left, cyan rule, mono kicker, Montserrat headings.
Rendered with headless Chrome (preinstalled on GitHub's ubuntu-latest runners). Aggregates only."""
import os, sys, html, json, shutil, subprocess, tempfile, base64, datetime as dt
from zoneinfo import ZoneInfo

HERE = os.path.dirname(os.path.abspath(__file__))
A = os.path.join(HERE, "assets")
CT = ZoneInfo("America/Chicago")
E = lambda s: html.escape(str(s if s is not None else ""))
fmt = lambda n: "–" if n is None else f"{n:,}"


def short(c):
    return c[1:] if len(c) == 4 and c.startswith("K") else c


def ct(iso):
    t = dt.datetime.strptime(iso, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc).astimezone(CT)
    return t.strftime("%b %-d, %Y, %-I:%M %p CT")


def delta_cell(r):
    if r["status"] != "live" or r.get("delta_pct") is None:
        return '<td class="mut">baseline building</td><td class="mut">%d of %d days</td>' % (r["days_have"], r["days_needed"])
    d = r["delta_pct"]; cls = "up" if d >= 10 else "dn" if d <= -15 else ""
    return '<td>%s</td><td class="%s">%+.0f%%</td>' % (fmt(r["typical"]), cls, d)


def spark(points, w=250, h=46):
    pts = [p for p in points if p[1] is not None]
    if len(pts) < 2:
        return ""
    vs = [p[1] for p in pts]; lo, hi = min(vs), max(vs); rng = (hi - lo) or 1
    xy = ["%.1f,%.1f" % (i * w / (len(pts) - 1), h - 4 - (v - lo) / rng * (h - 10)) for i, v in enumerate(vs)]
    return ('<svg viewBox="0 0 %d %d" width="100%%" height="%d" preserveAspectRatio="none"><polyline points="%s" fill="none" stroke="#0072FF" stroke-width="1.6"/>'
            '</svg>' % (w, h, h, " ".join(xy)))


def html_doc(s):
    a = s["analysis"]; nat = s["national"]; idx = a["index"]; ni = idx["national"]; ty = a["typical"]
    mark = "data:image/png;base64," + base64.b64encode(open(os.path.join(A, "srp-mark-navy.png"), "rb").read()).decode()
    if ni["status"] == "live":
        nat_box = '<div class="idx"><b>%d</b><span>%s</span></div><p class="note">Percentile of the national strain signal within the trailing %d days.</p>' % (ni["value"], E(ni["band"]), a["history"]["lookback_days"])
    elif ni["status"] == "no_signal":
        nat_box = '<div class="cal"><b>No score this window</b><span>too few hubs reported delay signals</span></div>'
    elif ni["status"] == "insufficient_signal":
        nat_box = ('<div class="cal"><b>Not published yet</b><span>history is long enough (%d days) · waiting on delay signal: %d of %d scored snapshots</span></div>'
                   '<p class="note">No index value is shown until enough snapshots carry delay signal. Values are never estimated or back-filled.</p>' % (ni["days_have"], ni["obs_have"], ni["obs_needed"]))
    else:
        dh = min(ni["days_have"], ni["days_needed"])
        nat_box = ('<div class="cal"><b>Building history</b><span>%d of %d days collected</span>'
                   '<i><em style="width:%d%%"></em></i></div><p class="note">No index value is shown until the baseline exists. '
                   'Values are never estimated or back-filled.</p>' % (dh, ni["days_needed"], round(100 * dh / ni["days_needed"])))
    hub_rows = ""
    tmap = {t["icao"]: t for t in a["typical_hubs"]}
    for h in s["hubs"][:6]:
        hi = idx["hubs"].get(h["icao"], {}); t = tmap.get(h["icao"])
        typ = (fmt(t["typical"]) if t and t["status"] == "live" else '<span class="mut">building</span>') if t else '<span class="mut">–</span>'
        iv = ("%d <small>%s</small>" % (hi["value"], E(hi["band"]))) if hi.get("status") == "live" else '<span class="mut">not scored</span>'
        hub_rows += "<tr><td><b>%s</b> <small>%s · %s</small></td><td class='num'>%s</td><td class='num'>%s</td><td class='num'>%s</td></tr>" % (E(h["icao"]), E(short(h["icao"])), E(h.get("city") or ""), fmt(h["traffic"]), typ, iv)
    cor = "".join('<li><b>%s → %s</b><span>%d</span></li>' % (E(o), E(d), n) for o, d, n in s.get("flows", [])[:6]) or '<li class="mut">No corridor met the 3-flight minimum.</li>'
    alt = s.get("altitude_bands", {}); at = sum(alt.values()) or 1
    alt_html = "".join('<li><span>%s</span><b>%d%%</b></li>' % (E(k), round(100 * alt.get(k, 0) / at)) for k in ("FL300+", "FL180-300", "10-18k ft", "<10k ft"))
    tk = "".join('<li>%s <small>%s</small></li>' % (E(t["text"]), E(t["rule"])) for t in a["takeaways"])
    sp = spark(s.get("trends", {}).get("national_airborne", []))
    rows = [("Flights tracked", ty["flights"]), ("Airborne (latest sample)", ty["airborne"]), ("Corridors shown", ty["corridors"]), ("Top-10 hub load", ty["hub_load"])]
    trows = "".join("<tr><td>%s</td><td><b>%s</b></td>%s</tr>" % (n, fmt(r["now"]), delta_cell(r)) for n, r in rows)
    busiest = s["hubs"][0] if s["hubs"] else None
    f = "file://" + os.path.join(A, "fonts")
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><title>SRP Airspace Brief | {E(s["generated_at"])} | StrategicRisk Partners</title><style>
@font-face{{font-family:'Montserrat';src:url('{f}/Montserrat-VariableFont_wght.ttf');font-weight:100 900}}
@font-face{{font-family:'JetBrains Mono';src:url('{f}/JetBrainsMono-VariableFont_wght.ttf');font-weight:100 800}}
@page{{size:Letter;margin:0}}*{{box-sizing:border-box}}
body{{margin:0;font-family:Montserrat,Arial,sans-serif;color:#0B1A2E;-webkit-print-color-adjust:exact;print-color-adjust:exact}}
.pg{{width:8.5in;height:11in;padding:.42in .6in .4in;position:relative;overflow:hidden}}
.hdr{{display:flex;align-items:center;gap:6pt;padding-bottom:5pt;border-bottom:1.6pt solid #00D4F0}}
.hdr img{{width:13pt;height:14.5pt;object-fit:contain}}.hdr b{{font-size:8.6pt;font-weight:800;color:#020A18;letter-spacing:.02em}}
.hdr span{{margin-left:auto;font:500 6.4pt 'JetBrains Mono',monospace;letter-spacing:.16em;color:#4A5A70;text-transform:uppercase}}
.kick{{font:600 6.8pt 'JetBrains Mono',monospace;letter-spacing:.16em;color:#0072FF;text-transform:uppercase;margin:16pt 0 4pt}}
h1{{font-size:25pt;font-weight:800;margin:0;letter-spacing:-.01em;color:#020A18}}
.sub{{font-size:9.6pt;color:#3A4A60;margin:3pt 0 7pt}}.bar{{width:64pt;height:3.4pt;background:linear-gradient(90deg,#00D4F0,#0072FF);border-radius:2pt}}
.kpis{{display:grid;grid-template-columns:repeat(4,1fr);gap:7pt;margin:10pt 0 4pt}}
.kpi{{border:1px solid #D5DEE8;border-top:2.4pt solid #00B8D9;border-radius:4pt;padding:6pt 8pt}}
.kpi small{{display:block;font:600 5.9pt 'JetBrains Mono',monospace;letter-spacing:.13em;color:#4A5A70;text-transform:uppercase}}
.kpi b{{display:block;font-size:17pt;font-weight:800;color:#020A18;margin-top:2pt}}.kpi i{{font-style:normal;font-size:6.8pt;color:#4A5A70}}
.cols{{display:grid;grid-template-columns:1fr 2.15in;gap:13pt}}
h2{{font-size:10.6pt;font-weight:800;margin:8pt 0 4pt;padding-left:6pt;border-left:3pt solid #00D4F0;color:#020A18}}
table{{width:100%;border-collapse:collapse;font-size:7.8pt}}th{{text-align:left;font:600 5.9pt 'JetBrains Mono',monospace;letter-spacing:.1em;text-transform:uppercase;color:#4A5A70;border-bottom:1px solid #C9D4E0;padding:3pt 4pt}}
td{{padding:3pt 4pt;border-bottom:1px solid #E6EBF1}}td.num,th.num{{white-space:nowrap}}td small{{color:#5A6A80;font-size:6.6pt}}.mut{{color:#7A889A;font-size:7pt}}.up{{color:#B26A00;font-weight:700}}.dn{{color:#0058C4;font-weight:700}}
.idx{{display:flex;align-items:baseline;gap:6pt}}.idx b{{font-size:22pt;font-weight:800}}.idx span{{font:700 8pt 'JetBrains Mono',monospace}}
.cal{{border:1px dashed #9FB3C8;border-radius:4pt;padding:6pt 8pt;background:#F6F9FC}}.cal b{{display:block;font-size:10.5pt;font-weight:800;color:#020A18}}
.cal span{{font:500 6.8pt 'JetBrains Mono',monospace;color:#4A5A70;letter-spacing:.04em}}.cal i{{display:block;height:3pt;background:#E1E8F0;border-radius:2pt;margin-top:5pt}}.cal em{{display:block;height:100%;background:linear-gradient(90deg,#00D4F0,#0072FF);border-radius:2pt}}
.note{{font-size:6.8pt;color:#5A6A80;margin:3pt 0 0}}
.side{{background:#F1F6FB;border:1px solid #D5E2EE;border-radius:4pt;padding:7pt 9pt;font-size:7.6pt}}
.side h3{{font:600 6pt 'JetBrains Mono',monospace;letter-spacing:.13em;text-transform:uppercase;color:#4A5A70;margin:7pt 0 3pt}}.side h3:first-child{{margin-top:0}}
.side ul{{list-style:none;margin:0;padding:0}}.side li{{display:flex;justify-content:space-between;padding:1.8pt 0;border-bottom:1px solid #E1E8F0}}
.tk{{margin:2pt 0 0;padding-left:13pt;font-size:7.9pt;line-height:1.4;columns:2;column-gap:16pt}}.tk li{{break-inside:avoid}}.tk li{{margin-bottom:3pt}}.tk small{{font:500 5.6pt 'JetBrains Mono',monospace;color:#7A889A;letter-spacing:.06em}}
.foot{{position:absolute;left:.6in;right:.6in;bottom:.36in;font-size:6.2pt;color:#4A5A70;line-height:1.45;border-top:1px solid #D5DEE8;padding-top:5pt}}
.foot .ln{{display:flex;justify-content:space-between;font:500 5.8pt 'JetBrains Mono',monospace;letter-spacing:.08em;text-transform:uppercase;margin-top:4pt}}
</style></head><body><div class="pg">
<div class="hdr"><img src="{mark}" alt="SRP mark"><b>StrategicRisk Partners</b><span>SRP Airspace Brief</span></div>
<p class="kick">SRP analysis · Airspace Brief</p>
<h1>Airspace Brief</h1>
<p class="sub">Snapshot {E(ct(s["generated_at"]))} ({E(s["generated_at"])}) · collection window {round(s["window"]["seconds"] / 60)} min · updated periodically; timing varies</p>
<div class="bar"></div>
<div class="kpis">
<div class="kpi"><small>Flights tracked</small><b>{fmt(nat["flights_observed"])}</b><i>in the latest window</i></div>
<div class="kpi"><small>Airborne in latest sample</small><b>{fmt(nat["airborne"])}</b><i>with a reported position</i></div>
<div class="kpi"><small>Corridors</small><b>{len(s.get("flows", []))}</b><i>≥3 flights, last 6 h</i></div>
<div class="kpi"><small>Busiest hub</small><b>{E(busiest["icao"]) if busiest else "–"}</b><i>{E(short(busiest["icao"])) + " · " if busiest else ""}{E(busiest["city"]) if busiest else ""} · {fmt(busiest["traffic"]) if busiest else ""} in/out</i></div>
</div>
<div class="cols"><div>
<h2>Today vs. typical</h2>
<table><tr><th>Measure</th><th>Now</th><th>Typical, same hour</th><th>Change</th></tr>{trows}</table>
<p class="note">Typical = median of the same Central-time hour (±1 h) on prior days, from the snapshot history. Shown after 3 prior days.</p>
<h2>SRP Disruption Index · national</h2>{nat_box}
<h2>Busiest hubs</h2>
<table><tr><th>Hub</th><th class="num">Airborne in/out</th><th class="num">Typical</th><th class="num">Index</th></tr>{hub_rows}</table>
<p class="note">Airborne in/out = inbound airborne + outbound airborne in this snapshot. 4-letter ICAO codes paired with 3-letter IATA codes.</p>
</div><div class="side">
<h3>Airborne, last 24 h</h3>{sp or '<p class="mut">Trend builds as snapshots accumulate.</p>'}
<h3>Busiest corridors, 6 h</h3><ul>{cor}</ul>
<h3>Altitude mix</h3><ul>{alt_html}</ul>
<h3>History behind this brief</h3><ul><li><span>Snapshots</span><b>{a["history"]["runs"]}</b></li><li><span>Days</span><b>{a["history"]["days"]}</b></li><li><span>Index live after</span><b>{idx["min_days"]} days</b></li></ul>
<h3>Index bands</h3><ul><li><span>Calm</span><b>0–69</b></li><li><span>Watch</span><b>70–89</b></li><li><span>Strained</span><b>90–100</b></li></ul>
</div></div>
<h2>What this means for supply chains</h2>
<ul class="tk">{tk}</ul>
<div class="foot"><b>Analysis by StrategicRisk Partners.</b> Derived from licensed flight-position sources. Not for safety, law enforcement, judicial, or operational use. Aggregates only: no call signs, registrations or flight identifiers; corridors and cells under 3 aircraft are withheld; LADD-listed aircraft are removed before counting. Takeaways are selected by fixed published rules (rule ids shown), not written by hand or by a model. Provided as-is, without warranty of accuracy, completeness or timeliness. Not a substitute for official sources. Not endorsed by, affiliated with, or approved by the FAA or any other government agency. Method: sriskpartners.com/airspace/#method ({E(a["method"])}).
<div class="ln"><span>SRP Airspace Brief · {E(ct(s["generated_at"]))} · {E(s["generated_at"])}</span><span>sriskpartners.com/airspace</span></div></div>
</div></body></html>"""


def chrome():
    for c in (os.environ.get("CHROME_BIN"), "google-chrome", "google-chrome-stable", "chromium", "chromium-browser"):
        if c and shutil.which(c):
            return shutil.which(c)
    raise RuntimeError("no headless Chrome found")


def build(snap, out_pdf):
    with tempfile.TemporaryDirectory() as td:
        hp = os.path.join(td, "brief.html"); open(hp, "w").write(html_doc(snap))
        subprocess.run([chrome(), "--headless=new", "--no-sandbox", "--disable-gpu", "--no-pdf-header-footer",
                        "--print-to-pdf=" + os.path.abspath(out_pdf), "file://" + hp],
                       check=True, timeout=90, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return out_pdf


if __name__ == "__main__":
    build(json.load(open(sys.argv[1])), sys.argv[2])
