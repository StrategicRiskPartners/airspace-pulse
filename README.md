# Airspace Pulse

The data feed behind [sriskpartners.com/airspace](https://www.sriskpartners.com/airspace/): a periodically updated,
aggregate view of US air traffic corridors, hub activity and the SRP Disruption Index.

- A scheduled GitHub Actions job (GitHub may delay or skip scheduled runs, so timing varies) connects briefly to a licensed
  flight-position source, aggregates what it sees, and publishes `snapshot.json`, `history.json` and a one-page `brief.pdf`
  to the `data` branch. The site reads those files.
- **Aggregates only.** No call signs, registrations or flight identifiers are published. Corridors and density
  cells under 3 aircraft are withheld. Aircraft on the FAA LADD list are removed before anything is counted.
- Optional second feed: declared traffic-flow programs (ground stops, delay programs) summarized per hub as
  `flow_programs` in `snapshot.json` (`srp-flow/1`, experimental). Per-hub program state only; no advisory text or
  flight records. Offline tests: `python -m unittest discover -s tests`.
- Method: [METHOD.md](METHOD.md) (`srp-asx-analysis/1`).

Analysis by StrategicRisk Partners. Derived from licensed flight-position sources. Not for safety, law enforcement, judicial, or operational use. Provided as-is, without warranty of accuracy, completeness or timeliness.
Not affiliated with, endorsed by, or approved by the FAA or any
other government agency.

Copyright © 2026 StrategicRisk Partners. All rights reserved. Patent pending.
No license is granted to use, copy or modify the code or method. Fonts in `collector/assets/fonts/` are
under the SIL Open Font License 1.1 (see the OFL files there).
