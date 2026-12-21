"""Shared build utilities for pinned Gateway runtime inputs."""
import hashlib
import os
import shutil
import tarfile
import urllib.request


def server_target(target):
    # Windows 11 ARM64 runs the bundled x64 server as a separate emulated process.
    if target == "aarch64-pc-windows-msvc":
        return "x86_64-pc-windows-msvc"
    return target


def source(work, name, url, expected, *, retain=None):
    archive = work / f"{name}.tar"
    with urllib.request.urlopen(url, timeout=60) as response, archive.open("wb") as output:
        shutil.copyfileobj(response, output)
    with archive.open("rb") as handle:
        if hashlib.file_digest(handle, "sha256").hexdigest() != expected:
            raise ValueError(f"Source checksum mismatch for {name}")
    with tarfile.open(archive) as tar:
        tar.extractall(work, filter="data")
    if retain is not None:
        archive.rename(retain)
    else:
        archive.unlink()
    return work / name


def architecture(path, target):
    """Read native headers without launching upstream or project binaries."""
    with path.open("rb") as source:
        data = source.read(4096)
    arm = target.startswith("aarch64-")
    if "linux" in target:
        good = (data[:6] == b"\x7fELF\x02\x01" and len(data) >= 20
                and int.from_bytes(data[18:20], "little") == (183 if arm else 62))
    elif "windows" in target:
        good = False
        if data[:2] == b"MZ" and len(data) >= 64:
            offset = int.from_bytes(data[60:64], "little")
            with path.open("rb") as source:
                source.seek(offset)
                header = source.read(6)
            good = header[:4] == b"PE\0\0" and int.from_bytes(header[4:6], "little") == (0xAA64 if arm else 0x8664)
    else:
        cpu = 0x100000C if arm else 0x1000007
        good = False
        if data[:4] in (b"\xcf\xfa\xed\xfe", b"\xfe\xed\xfa\xcf") and len(data) >= 8:
            order = "little" if data[:4] == b"\xcf\xfa\xed\xfe" else "big"
            good = int.from_bytes(data[4:8], order) == cpu
        elif data[:4] in (b"\xca\xfe\xba\xbe", b"\xca\xfe\xba\xbf") and len(data) >= 8:
            count = int.from_bytes(data[4:8], "big")
            width = 32 if data[:4] == b"\xca\xfe\xba\xbf" else 20
            with path.open("rb") as source:
                if 8 + count * width <= os.fstat(source.fileno()).st_size:
                    source.seek(8)
                    for _ in range(count):
                        entry = source.read(width)
                        if len(entry) != width:
                            break
                        if int.from_bytes(entry[:4], "big") == cpu:
                            good = True
                            break
    if not good:
        raise ValueError(f"Native architecture mismatch for {target}: {path}")
