"""Offline tests for the traffic-flow layer (collector/flow.py). Run: python -m unittest discover -s tests

Fixtures in tests/fixtures/tfms are TEST-ONLY: public ATCSCC advisory texts wrapped in the documented General Advisory
envelope, and structured messages built from the documented TFMData R14 examples. Nothing here is loaded by the
collector or published.
"""
import os, sys, json, copy, shutil, tempfile, unittest
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "collector"))
import flow  # noqa: E402

FX = os.path.join(HERE, "fixtures", "tfms")
AIRPORTS = json.load(open(os.path.join(HERE, "..", "collector", "airports.json")))


def fresh(block=frozenset()):
    fs = flow.FlowState(block)
    fs.status, fs.connected_at = "live", 0
    return fs


def replay_until(fs, iso_t):
    t_stop = flow.pts(iso_t)
    for line in open(os.path.join(FX, "gadv_stream.xml.jsonl")):
        r = json.loads(line)
        t = flow.pts(r["t"])
        if t > t_stop:
            break
        fs.last_msg = t
        fs.ingest(r["body"], now=t)
    fs.last_msg = t_stop
    return flow.section(fs, t_stop, AIRPORTS)


class AdvisoryText(unittest.TestCase):
    def test_ground_stop_fields(self):
        ev = flow.parse_advisory("ATCSCC ADVZY 001 LGA/ZNY 11/27/2026 CDM GROUND STOP",
                                 "CTL ELEMENT: LGA\nELEMENT TYPE: APT\nGROUND STOP PERIOD: 26/2253Z - 27/0130Z\n"
                                 "NEW TOTAL, MAXIMUM, AVERAGE DELAYS: 664 / 140 / 60\nIMPACTING CONDITION: OTHER / OTHER",
                                 sent=flow.pts("2026-11-27T00:04:00Z"))
        self.assertEqual(len(ev), 1)
        e = ev[0]
        self.assertEqual((e["type"], e["action"], e["element"]), ("GS", "set", "LGA"))
        self.assertEqual(flow.iso(e["start"]), "2026-11-26T22:53:00Z")
        self.assertEqual(flow.iso(e["end"]), "2026-11-27T01:30:00Z")
        self.assertEqual((e["max_delay_min"], e["avg_delay_min"], e["cause"]), (140, 60.0, "OTHER"))

    def test_month_rollover(self):
        ev = flow.parse_advisory("ATCSCC ADVZY 090 ORD/ZAU 12/31/2026 CDM GROUND STOP",
                                 "CTL ELEMENT: ORD\nGROUND STOP PERIOD: 31/2330Z - 01/0130Z", sent=flow.pts("2026-12-31T23:31:00Z"))
        self.assertEqual(flow.iso(ev[0]["end"]), "2027-01-01T01:30:00Z")

    def test_cancel_and_proposed(self):
        self.assertEqual(flow.parse_advisory("ATCSCC ADVZY 018 LGA/ZNY 11/27/2026 CDM GS CNX", "CTL ELEMENT: LGA")[0]["action"], "cancel")
        p = flow.parse_advisory("ATCSCC ADVZY 073 LGA/ZNY 12/07/2026 CDM PROPOSED GROUND DELAY PROGRAM",
                                "CTL ELEMENT: LGA\nARRIVALS ESTIMATED FOR: 07/1926Z - 08/0559Z")[0]
        self.assertEqual((p["type"], p["status"]), ("GDP", "PROPOSED"))

    def test_unrelated_advisory_ignored(self):
        self.assertEqual(flow.parse_advisory("ATCSCC ADVZY 018 DCC 12/09/2026 VOLCANIC ACTIVITY BULLETIN - PURACE", "VA ADVISORY"), [])

    def test_cause_normalised(self):
        self.assertEqual(flow.cause_of("WEATHER / THUNDERSTORMS"), ("WEATHER", "THUNDERSTORMS"))
        self.assertEqual(flow.cause_of("RWY-TAXI / CONSTRUCTION"), ("RUNWAY", "CONSTRUCTION"))
        self.assertEqual(flow.cause_of("VOLUME / VOLUME"), ("VOLUME", None))


class Replay(unittest.TestCase):
    def test_lga_thanksgiving_stop(self):
        s = replay_until(fresh(), "2026-11-27T00:30:00Z")
        self.assertEqual(s["status"], "live")
        self.assertIn("KLGA", s["hubs"])
        self.assertEqual(s["hubs"]["KLGA"]["programs"][0]["type"], "GS")
        self.assertEqual(s["national"]["ground_stops"], 1)

    def test_after_cancel_and_expiry(self):
        s = replay_until(fresh(), "2026-11-27T03:00:00Z")   # GS cancelled 01:45, ended 02:00
        self.assertNotIn("KLGA", s["hubs"])
        self.assertEqual(s["national"]["active_programs"], 0)

    def test_busy_afternoon(self):
        s = replay_until(fresh(), "2026-12-07T20:30:00Z")
        self.assertEqual(s["national"]["ground_delay_programs"], 4)
        self.assertEqual(s["national"]["ground_stops"], 1)
        self.assertEqual({p["type"] for p in s["hubs"]["KIAD"]["programs"]}, {"GS"})
        lga = s["hubs"]["KLGA"]["programs"][0]
        self.assertEqual((lga["type"], lga["cause"], lga["avg_delay_min"]), ("GDP", "WEATHER", 131))
        self.assertEqual(flow.iso(flow.pts(lga["start"])), "2026-12-07T18:00:00Z")   # cumulative period start

    def test_gdp_supersedes_ground_stop(self):
        s = replay_until(fresh(), "2026-12-08T00:30:00Z")
        types = [p["type"] for p in s["hubs"]["KLGA"]["programs"]]
        self.assertEqual(types, ["GDP"])

    def test_no_identifiers_or_free_text(self):
        s = replay_until(fresh(), "2026-12-07T23:30:00Z")
        blob = json.dumps(s)
        for bad in ("COMMENTS", "DAL AND SUBS", "ADVZY", "acid", "flightRef", "DEP FACILITIES"):
            self.assertNotIn(bad, blob)


class Structured(unittest.TestCase):
    def test_gs_gdp_cancel(self):
        fs = fresh()
        fs.ingest(open(os.path.join(FX, "structured_gs.xml")).read(), now=flow.pts("2016-08-24T19:16:00Z"))
        s = flow.section(fs, flow.pts("2016-08-24T19:30:00Z"), AIRPORTS)
        p = s["hubs"]["KORD"]["programs"][0]
        self.assertEqual((p["type"], p["cause"], p["cause_detail"], p["avg_delay_min"], p["max_delay_min"]),
                         ("GS", "EQUIPMENT", "OUTAGE", 40, 52))
        self.assertNotIn("TST901", json.dumps(s))
        fs2 = fresh()
        fs2.ingest(open(os.path.join(FX, "structured_gdp.xml")).read(), now=flow.pts("2019-08-08T11:28:00Z"))
        s2 = flow.section(fs2, flow.pts("2019-08-08T12:30:00Z"), AIRPORTS)
        self.assertEqual(s2["hubs"]["KDAY"]["programs"][0]["avg_delay_min"], 8)
        fs2.ingest(open(os.path.join(FX, "structured_gdp_cancel.xml")).read(), now=flow.pts("2019-08-08T13:29:00Z"))
        s3 = flow.section(fs2, flow.pts("2019-08-08T13:30:00Z"), AIRPORTS)
        self.assertEqual(s3["hubs"], {})

    def test_flight_data_ladd_and_threshold(self):
        fs = fresh(block=frozenset({"LDD777"}))
        fs.ingest(open(os.path.join(FX, "fltd_batch.xml")).read(), now=1.0)
        ctrl, census, dropped = fs.take_window()
        self.assertEqual(dropped, 1)                    # LADD-listed flight never counted
        self.assertEqual(ctrl, {"KORD": 3})
        self.assertEqual(census["fltd:FlightControl"], 4)
        self.assertFalse(flow.FLIGHT_CONTROL_PUBLISH)  # stays unpublished until verified live


class Honesty(unittest.TestCase):
    def test_not_configured_and_unavailable(self):
        self.assertEqual(flow.section(None, 0, AIRPORTS)["status"], "not_configured")
        fs = flow.FlowState()
        fs.status = "unavailable"
        s = flow.section(fs, 0, AIRPORTS)
        self.assertEqual(s["status"], "unavailable")
        self.assertIsNone(s["national"])               # never "0 programs" when we cannot see the feed

    def test_warmup_and_quiet(self):
        fs = flow.FlowState()
        fs.status, fs.connected_at = "live", 1000.0
        self.assertEqual(flow.section(fs, 1000.0 + 60, AIRPORTS)["status"], "warming_up")
        fs.last_msg = 1000.0 + 60
        self.assertEqual(flow.section(fs, 1000.0 + 3 * 3600, AIRPORTS)["status"], "quiet")

    def test_state_roundtrip_has_no_identifiers(self):
        fs = fresh(block=frozenset({"LDD777"}))
        fs.ingest(open(os.path.join(FX, "fltd_batch.xml")).read(), now=1.0)
        fs.ingest(open(os.path.join(FX, "structured_gs.xml")).read(), now=flow.pts("2016-08-24T19:16:00Z"))
        d = tempfile.mkdtemp()
        p = os.path.join(d, "flow_state.json")
        fs.save(p)
        blob = open(p).read()
        for bad in ("TST", "LDD777", "900001"):
            self.assertNotIn(bad, blob)
        fs2 = flow.FlowState()
        fs2.load(p)
        self.assertIn("GS|ORD", fs2.programs)
        shutil.rmtree(d)


class IndexIsolation(unittest.TestCase):
    """The declared component must not change the existing Disruption Index or its history."""

    def test_existing_index_unchanged(self):
        src = os.environ.get("SRP_TEST_DATA")      # optional: a copy of the data branch
        if not src or not os.path.exists(os.path.join(src, "snapshot.json")):
            self.skipTest("set SRP_TEST_DATA to a data-branch copy")
        import analysis
        outs = []
        for with_flow in (False, True):
            d = tempfile.mkdtemp()
            for f in os.listdir(src):
                shutil.copy(os.path.join(src, f), d)
            snap = json.load(open(os.path.join(d, "snapshot.json")))
            for k in ("analysis", "top_disruption", "flow_programs"):
                snap.pop(k, None)
            if with_flow:
                snap["flow_programs"] = replay_until(fresh(), "2026-12-07T20:30:00Z")
            a = analysis.apply(snap, d)
            if with_flow:
                flow.update_history(d, snap)
                self.assertEqual(snap["flow_programs"]["declared_component"]["blended_into_index"], False)
            outs.append((json.dumps(a["index"], sort_keys=True), open(os.path.join(d, "history.json")).read()))
            shutil.rmtree(d)
        self.assertEqual(outs[0], outs[1])


if __name__ == "__main__":
    unittest.main()
