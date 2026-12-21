#!/usr/bin/env python3
"""Build a standalone KiviDB server with Lua and retain its exact source archive."""
import argparse
import hashlib
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import tempfile

BUILD = runpy.run_path(str(Path(__file__).with_name("runtime-build.py")))
VERSION = "1.2.2"
NAME = f"kividb-{VERSION}"
URL = f"https://static.crates.io/crates/kividb/{NAME}.crate"
SHA256 = "ec4510eb6e35d0da19bec099100cdba40e77ac761e544dfe43d31d2cf1c6a35f"
SOURCE = "kividb-source.tar.gz"
NOTICES = ("LICENSE", "NOTICE")


def executable(target):
    return "kividb.exe" if "windows" in target else "kividb"


def members(target):
    return {executable(target), SOURCE, *NOTICES}


def validate(target, root):
    if root.is_symlink() or {path.name for path in root.iterdir()} != members(target):
        raise ValueError("Unexpected KiviDB runtime inventory")
    for path in root.iterdir():
        if path.is_symlink() or not path.is_file() or not path.stat().st_size:
            raise ValueError(f"Invalid KiviDB runtime file: {path.name}")
    with (root / SOURCE).open("rb") as source:
        if hashlib.file_digest(source, "sha256").hexdigest() != SHA256:
            raise ValueError("KiviDB source checksum mismatch")
    BUILD["architecture"](root / executable(target), BUILD["server_target"](target))


def validate_archive(target, archive):
    prefix = "runtime/kividb/"
    expected = {prefix + item for item in members(target)}
    files = [entry for entry in archive.infolist() if entry.filename.startswith(prefix)]
    if len(files) != len(expected) or {entry.filename for entry in files} != expected:
        raise ValueError(f"Unexpected KiviDB runtime inventory in {archive.filename}")
    if any(not entry.file_size for entry in files):
        raise ValueError(f"Empty KiviDB runtime member in {archive.filename}")
    program = archive.getinfo(prefix + executable(target))
    if "windows" not in target and not (program.external_attr >> 16) & 0o111:
        raise ValueError(f"KiviDB is not executable in {archive.filename}")
    with archive.open(prefix + SOURCE) as source:
        if hashlib.file_digest(source, "sha256").hexdigest() != SHA256:
            raise ValueError(f"KiviDB source mismatch in {archive.filename}")


def prepare(target, destination, jobs):
    destination = destination.resolve()
    if destination.exists():
        raise ValueError("KiviDB runtime output already exists")
    native = BUILD["server_target"](target)
    with tempfile.TemporaryDirectory(prefix="pioneer-kividb-build-") as tmp:
        work = Path(tmp)
        staged = work / "runtime"
        staged.mkdir()
        src = BUILD["source"](work, NAME, URL, SHA256, retain=staged / SOURCE)
        env = dict(os.environ, CARGO_TARGET_DIR=str(work / "target"))
        if "apple-darwin" in target:
            env["MACOSX_DEPLOYMENT_TARGET"] = "13.0"
        subprocess.run(
            ["cargo", "build", "--release", "--locked", "--bin", "kividb",
             "--features", "lua", "--target", native, "-j", str(jobs)],
            cwd=src, env=env, check=True,
        )
        program = executable(target)
        shutil.copyfile(work / "target" / native / "release" / program, staged / program)
        (staged / program).chmod(0o755)
        for notice in NOTICES:
            shutil.copyfile(src / notice, staged / notice)
        validate(target, staged)
        shutil.copytree(staged, destination)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--jobs", type=int, default=4)
    args = parser.parse_args()
    prepare(args.target, args.out, args.jobs)
