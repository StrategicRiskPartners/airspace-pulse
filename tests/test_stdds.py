import sys, unittest, json
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"collector"))
import stdds
NORMAL=b'<ns:TAStatus xmlns:ns="urn:us:gov:dot:faa:atm:terminal:entities:v4-0:tais:terminalautomationinformation"><src>TEST</src><mode>normal</mode><errCode>0</errCode></ns:TAStatus>'
class TerminalTests(unittest.TestCase):
    def test_parser(self):
        self.assertEqual(stdds.parse_status(NORMAL),"normal")
        self.assertEqual(stdds.parse_status(NORMAL.replace(b">0<",b">1<")),"other")
        self.assertIsNone(stdds.parse_status(b"<flight>PRIVATE</flight>"))
        self.assertIsNone(stdds.parse_status(b"<!DOCTYPE x [<!ENTITY e SYSTEM 'file:///etc/passwd'>]><x>&e;</x>"))
        self.assertIsNone(stdds.parse_status(NORMAL.replace(b"v4-0",b"v9-0")))
    def test_public_section(self):
        s=stdds.TerminalState()
        s.status="connected"
        s.window_start=90
        s.ingest(NORMAL,100)
        s.ingest(b"<flight>SECRETID</flight>",101)
        out=stdds.section(s,102)
        self.assertEqual(out["status"],"receiving")
        self.assertEqual(out["terminal_status_reports"]["normal"],1)
        self.assertNotIn("TEST",json.dumps(out))
        self.assertNotIn("SECRETID",json.dumps(out))
        self.assertIsNone(stdds.section(s,103)["terminal_status_reports"])
        self.assertEqual(stdds.section(s,400)["status"],"no_recent_messages")
    def test_unconfigured(self):
        self.assertEqual(stdds.section(None,100)["status"],"not_configured")
