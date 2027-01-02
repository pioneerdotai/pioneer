"""The OS archive is independently built and cannot carry owned services."""
from pathlib import Path
import runpy
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import zipfile


PACKAGE = runpy.run_path(str(Path(__file__).with_name("package-gateway.py")))
RUNTIME = PACKAGE["RUNTIME"]


class GatewayOsTests(unittest.TestCase):
    def test_inventory(self):
        names = set()
        for target in RUNTIME["PLATFORMS"]:
            for variant in ("default", "computer-use"):
                names.add(RUNTIME["asset_name"](target, variant))
            if target.endswith("-linux-gnu"):
                name = RUNTIME["asset_name"](target, "os")
                self.assertEqual(name, f"pioneer-gateway-linux-{target.split('-')[0]}-os.zip")
                names.add(name)
            else:
                with self.assertRaises(ValueError):
                    RUNTIME["asset_name"](target, "os")
        self.assertEqual(len(names), 14)

    def test_variant_cannot_be_relabelled(self):
        variants = {"os": ["OS"], "computer-use": ["COMPUTER_USE"], "default": []}
        for variant, features in variants.items():
            metadata = dict(variant=variant, target="x86_64-unknown-linux-gnu", commit="abc")
            for actual in [*variants.values(), ["COMPUTER_USE", "OS"]]:
                manifest = dict(features=actual, revision="abc", profile="release",
                                target=metadata["target"],
                                dependency_revision=RUNTIME["digest"](RUNTIME["ROOT"] / "Cargo.lock"))
                with patch.dict(RUNTIME["NATIVE"], build_manifest=lambda _: manifest):
                    if actual == features:
                        RUNTIME["check_build"](Path("pioneer"), b"", metadata)
                    else:
                        with self.assertRaises(ValueError):
                            RUNTIME["check_build"](Path("pioneer"), b"", metadata)

    def test_os_zip_and_sidecar_exclusion(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "pioneer").write_bytes(b"fixture")
            (root / "inputs.json").write_text("{}")
            target = "aarch64-unknown-linux-gnu"
            args = SimpleNamespace(target=target, variant="os", inputs=root, out=root / "out",
                                   asset=RUNTIME["asset_name"](target, "os"),
                                   prepared=None, postgres=None, kividb=None, livekit=None)
            with patch.dict(RUNTIME, read=lambda *_: {}, check_build=lambda *_: None), patch("subprocess.run"):
                PACKAGE["package"](args)
            with zipfile.ZipFile(args.out / "assets" / args.asset) as archive:
                self.assertEqual(sorted(archive.namelist()), ["pioneer", "pioneer-gateway.service"])
                self.assertTrue((archive.getinfo("pioneer").external_attr >> 16) & 0o111)
                unit = archive.read("pioneer-gateway.service").decode()
                self.assertIn("User=pioneer", unit)
                self.assertIn("StateDirectory=pioneer pioneer-home pioneer-workdir", unit)
                self.assertIn("Environment=HOME=/var/lib/pioneer-home", unit)
                self.assertIn("WorkingDirectory=/var/lib/pioneer-workdir", unit)
                self.assertIn("Requires=pioneer-storage.service", unit)
                self.assertIn("TemporaryFileSystem=/tmp:rw,nosuid,nodev,mode=1777,size=10%", unit)
                self.assertIn("Delegate=cpu memory io pids", unit)
                self.assertIn("DelegateSubgroup=gateway", unit)
                self.assertIn("OOMPolicy=continue", unit)
                for setting in ("StartLimitIntervalSec=0", "Restart=on-failure", "RestartSec=5s",
                                "RestartSteps=5", "RestartMaxDelaySec=5min",
                                "RuntimeDirectory=pioneer-gateway", "RuntimeDirectoryMode=0700",
                                "RuntimeDirectoryPreserve=restart"):
                    self.assertIn(setting, unit.splitlines())
                self.assertIn("ReadOnlyPaths=/sys/fs/cgroup", unit)
                self.assertIn("ReadWritePaths=/sys/fs/cgroup/system.slice/pioneer-gateway.service", unit)
                self.assertIn("ExecStart=/usr/lib/pioneer/pioneer gateway-service", unit)
            for field in ("postgres", "kividb", "livekit", "prepared"):
                setattr(args, field, root)
                with self.assertRaises(ValueError):
                    PACKAGE["stage_services"](args, root / "runtime")
                setattr(args, field, None)
            for args.variant in ("default", "computer-use"):
                with self.assertRaises(ValueError):
                    PACKAGE["stage_services"](args, root / "runtime")
