import os, sys, unittest
from pathlib import Path
from unittest import mock
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "collector"))
import swim_compression  # noqa: E402

class FakeBuilder:
    def __init__(self): self.level = None
    def with_message_compression(self, n): self.level = n; return self

class CompressionTests(unittest.TestCase):
    def lvl(self, v):
        env = {} if v is None else {"SWIM_COMPRESSION_LEVEL": v}
        with mock.patch.dict(os.environ, env, clear=False):
            if v is None: os.environ.pop("SWIM_COMPRESSION_LEVEL", None)
            return swim_compression.apply(FakeBuilder()).level
    def test_default_on_level_1(self):
        self.assertEqual(self.lvl(None), 1)
        self.assertEqual(self.lvl(""), 1)
    def test_explicit_levels(self):
        self.assertEqual(self.lvl("3"), 3)
        self.assertEqual(self.lvl("0"), 0)   # emergency fallback only
    def test_invalid_falls_back_to_1(self):
        for v in ("x", "-1", "10"):
            self.assertEqual(self.lvl(v), 1)
    def test_all_three_consumers_apply_compression(self):
        base = Path(__file__).resolve().parents[1] / "collector"
        for name in ("collect.py", "flow.py", "stdds.py"):
            src = (base / name).read_text()
            self.assertIn("swim_compression.apply(", src, name)
            self.assertNotIn("never_retry()).build())", src, name)
    def test_stats_never_raise(self):
        out = []
        swim_compression.log_stats("x", object(), out.append)
        self.assertEqual(len(out), 1)
        self.assertIn("unavailable", out[0])
