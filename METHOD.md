# SRP Disruption Index and analysis layer: method (srp-asx-analysis/1)

Public version: https://sriskpartners.com/airspace/#method. Code: `collector/analysis.py`.
Everything is computed from published aggregates only. No call signs, registrations or flight identifiers.

1. **Strain signal (every snapshot).** For each hub, a weighted blend of: share of inbound flights whose
   arrival estimate slipped more than 5 min (45%), mean arrival-estimate slip, capped at 30 min (25%),
   median departure delay against filed time, capped at 60 min (20%), and cancellations seen (10%).
   At least 40% of the weight must be observable or the hub has no signal for that snapshot.
   National signal = traffic-weighted mean over hubs with a signal (minimum 5 hubs).
2. **Index = percentile against its own history.** The current signal is ranked against all signals for
   the same hub (or the nation) in the trailing 28 days. Bands: Calm 0-69, Watch 70-89, Strained 90-100.
3. **When a value is published.** Two separate gates: 7 distinct days of history, and enough snapshots that carried delay
   signal (at least 60 scored snapshots for a hub, 150 nationally). The page and brief report which gate is still open:
   "building history (N of 7 days)" or "not published yet" with the scored-snapshot count. Values are never estimated or
   back-filled.
4. **Today vs. typical.** Flights tracked, airborne aircraft, corridors shown and top-10 hub load are compared
   with the median of per-day medians at the same Central-time hour (+/-1 h) on prior days within the last
   28 days. Shown after 3 prior days; "baseline building" before.
5. **History file.** `history.json` on the data branch: one compact aggregate row per snapshot
   (totals plus the top 25 hubs: airborne in/out and strain signal). Capped at 30 days, 2,400 rows and 2 MB.
6. **Takeaways (fixed rules, ids published).** R1 national index band, or building history / not yet published / no signal.
   R2 airborne vs. typical (<= -15% below, >= +10% above, otherwise in line), or building.
   R3 share of hub activity at the five busiest hubs. R4 major air-cargo gateways among the 15 busiest hubs
   (static list in code). R5 busiest corridor over 6 h. Descriptive, not forecasts or advice.
7. **Brief.** `brief.pdf` (one page, US Letter) is rebuilt at each publish (about every 20 minutes) from the same snapshot with headless Chrome.

Attribution: Analysis by StrategicRisk Partners. Derived from licensed flight-position sources. Not for safety, law enforcement, judicial, or operational use. Provided as-is. Not endorsed by, affiliated with, or approved by the FAA or any other government agency.

## Collection cadence
One long GitHub Actions job (about 5.5 hours) holds a single connection to the source queue and scores it in
back-to-back 10-minute windows, so every window becomes a history snapshot (about 144 a day). The public data branch
is refreshed about every 20 minutes (two windows per commit). When a job ends it starts the next one; a 3-hourly
schedule is only a backstop. The index thresholds are unchanged (7 days of history, 150 national and 60 per-hub
scored snapshots).
