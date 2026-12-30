#!/usr/bin/env python3
"""Refresh Pioneer Cua Driver pins and native schemas without building or running the driver."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tomllib
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
RELEASE = ROOT / "scripts/packaging/cua-release.json"
CONTRACT = ROOT / "crates/tools/src/handlers/computer_use/native-contract.json"
REPO = "trycua/cua"


def fetch(url):
    with urllib.request.urlopen(url, timeout=60) as response:
        return response.read()


def update(version):
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        raise ValueError("Expected a Cua Driver version, e.g. 0.90.0")
    tag = f"cua-driver-rs-v{version}"
    api = f"https://api.github.com/repos/{REPO}"
    release = json.loads(fetch(f"{api}/releases/tags/{tag}"))
    if release["draft"] or release["tag_name"] != tag:
        raise ValueError("Expected a published Cua Driver release")
    revision = json.loads(fetch(f"{api}/commits/{tag}"))["sha"]
    raw = f"https://raw.githubusercontent.com/{REPO}/{revision}"
    declaration = json.loads(RELEASE.read_text())
    declaration.update(version=version, tag=tag, revision=revision)
    assets = {asset["name"]: asset["digest"] for asset in release["assets"]}
    for platform, entry in declaration["assets"].items():
        extension = "zip" if platform.startswith("windows-") else "tar.gz"
        name = f"cua-driver-rs-{version}-{platform}-binary.{extension}"
        digest = assets.get(name)
        if not digest or not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
            raise ValueError(f"Missing archive or SHA256 for {name}")
        entry.update(name=name, sha256=digest.removeprefix("sha256:"))
    for entry in declaration["resources"].values():
        entry["sha256"] = hashlib.sha256(fetch(f"{raw}/{entry['path']}")).hexdigest()

    # Keep the explicitly reviewed subset. A removed tool requires a migration,
    # and upstream additions must never grant new operations automatically.
    contract = json.loads(CONTRACT.read_text())
    upstream = json.loads(fetch(f"{raw}/{contract['source']}"))
    by_name = {tool["name"]: tool for tool in upstream["tools"]}
    contract["tools"] = [
        {key: by_name[row["name"]][key] for key in ("name", "description", "input_schema")}
        for row in contract["tools"]
    ]
    contract["revision"] = revision

    manifest = ROOT / "Cargo.toml"
    lock = ROOT / "Cargo.lock"
    original = manifest.read_text()
    sdk = tomllib.loads(original)["workspace"]["dependencies"]["cua-driver-sdk"]
    if sdk["git"] != f"https://github.com/{REPO}" or original.count(f'tag = "{sdk["tag"]}"') != 1:
        raise ValueError("Expected one pinned Cua Driver SDK tag")
    updated = original.replace(f'tag = "{sdk["tag"]}"', f'tag = "{tag}"')
    source = f"git+{sdk['git']}?tag={tag}#{revision}"

    def sdk_locked():
        packages = tomllib.loads(lock.read_text())["package"]
        return any(p["name"] == "cua-driver-sdk" and p["version"] == version
                   and p.get("source") == source for p in packages)

    originals = {path: path.read_bytes() for path in (manifest, lock, RELEASE, CONTRACT)}
    try:
        if updated != original:
            manifest.write_text(updated)
        if not sdk_locked():
            subprocess.run(["cargo", "update", "-p", "cua-driver-sdk"], cwd=ROOT, check=True)
        if not sdk_locked():
            raise ValueError("Cargo.lock does not match the published Cua Driver tag")
        for path, data in ((RELEASE, declaration), (CONTRACT, contract)):
            path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
    except BaseException:
        for path, content in originals.items():
            if not path.exists() or path.read_bytes() != content:
                path.write_bytes(content)
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version")
    update(parser.parse_args().version)
