"""KiviDB release boundary checks using synthetic files and no build tools."""
import hashlib
from pathlib import Path
import runpy
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from test_cua_payload import native_header

KIVIDB = runpy.run_path(str(Path(__file__).with_name("kividb-runtime.py")))


class KiviRuntimeTests(unittest.TestCase):
    def test_independent_input_and_archive(self):
        for target in ("aarch64-apple-darwin", "x86_64-unknown-linux-gnu", "aarch64-pc-windows-msvc"):
            with self.subTest(target=target), tempfile.TemporaryDirectory() as directory:
                root = Path(directory) / "runtime/kividb"
                root.mkdir(parents=True)
                program = root / ("kividb.exe" if "windows" in target else "kividb")
                native = "x86_64-pc-windows-msvc" if "windows" in target else target
                program.write_bytes(native_header(native))
                program.chmod(0o755)
                for name in ("NOTICE", "LICENSE", "kividb-source.tar.gz"):
                    (root / name).write_bytes(b"fixture")
                checksum = hashlib.sha256(b"fixture").hexdigest()
                with patch.dict(KIVIDB["validate"].__globals__, SHA256=checksum):
                    KIVIDB["validate"](target, root)
                    archive = Path(directory) / "gateway.zip"
                    with zipfile.ZipFile(archive, "w") as output:
                        for item in root.iterdir():
                            info = zipfile.ZipInfo("runtime/kividb/" + item.name)
                            info.create_system = 3
                            info.external_attr = (0o100755 if item == program else 0o100644) << 16
                            output.writestr(info, item.read_bytes())
                    with zipfile.ZipFile(archive) as payload:
                        KIVIDB["validate_archive"](target, payload)
                    (root / "kividb-source.tar.gz").write_bytes(b"changed")
                    with self.assertRaisesRegex(ValueError, "checksum"):
                        KIVIDB["validate"](target, root)
                    (root / "NOTICE").unlink()
                    with self.assertRaisesRegex(ValueError, "inventory"):
                        KIVIDB["validate"](target, root)
