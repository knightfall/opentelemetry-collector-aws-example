"""Exercise the installer preflight against temporary systemd unit trees only."""
import json
from pathlib import Path
import runpy
import sys
import tempfile
import unittest


check_policy = runpy.run_path("scripts/ubuntu/install.py")["check_slice_policy"]
UNITS = json.loads(sys.argv.pop(1))


class SlicePolicy(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.roots = [Path(directory.name)/name for name in (
            "system", "system.control", "transient", "generator.early")]
        self.owned = self.roots[0]
        for root in self.roots:
            root.mkdir()

    def preflight(self, threshold=1024):
        check_policy(UNITS, self.roots, self.owned, threshold)

    def test_threshold(self):
        self.preflight()
        for threshold in (0, 1, 8890, 65535):
            with self.subTest(threshold=threshold), self.assertRaises(RuntimeError):
                self.preflight(threshold)

    def test_conflicting_policy(self):
        for root in self.roots:
            for name in ("system.slice", "user-.slice.d/99-existing.conf",
                         "-.slice.d/10-parent.conf", "slice.d/88-common.conf",
                         "otelcol.slice.d/50-vendor.conf", "otelforwarder.slice"):
                path = root/name
                path.parent.mkdir(exist_ok=True)
                for directive in ("SocketBindDeny=any", "SocketBindDeny=ipv4:udp:1",
                                  "SocketBindAllow=ipv4:tcp:14318"):
                    path.write_text("[Slice]\n"+directive+"\n")
                    with self.subTest(path=path, directive=directive), self.assertRaises(RuntimeError):
                        self.preflight()
                path.unlink()

    def test_repeat_install_checks_reviewed_bytes(self):
        for name, body in UNITS.items():
            if ".slice" in name or name.startswith("slice.d/"):
                path = self.owned/name
                path.parent.mkdir(exist_ok=True)
                path.write_text(body)
        self.preflight()
        common = self.owned/"slice.d/91-otel.conf"
        common.write_text("[Slice]\nSocketBindDeny=ipv4:udp:1\n")
        with self.assertRaises(RuntimeError):
            self.preflight()
        common.unlink()
        common.symlink_to("/dev/null")
        with self.assertRaises(RuntimeError):
            self.preflight()


if __name__ == "__main__":
    unittest.main()
