"""Compare the release snapshot with a local pioneer-docs checkout. Python 3.11+."""
import argparse
import hashlib
import json
from pathlib import Path
import tomllib

ROOT = Path(__file__).resolve().parents[1]
SKILL = ROOT / "resources/skills/pioneer/apps"
REF = SKILL / "references/v1"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("docs", type=Path)
    parser.add_argument("--write", action="store_true", help="refresh reviewed pages and hashes")
    args = parser.parse_args()
    manifest = REF / "contract.json"
    spec = json.loads(manifest.read_text())
    gateway = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]["package"]["version"]
    version = (SKILL / "SKILL.md").read_text().split('\nversion: "')[1].split('"')[0]
    guide = (args.docs / "develop-apps/agent-development.mdx").read_text()
    if (gateway, version) != (spec["gateway"], spec["skill"]) or (
        f"Gateway `{gateway}` and `pioneer-system-apps` `{version}`" not in guide
    ):
        raise SystemExit("Review the Gateway, skill, contract and public guide versions together.")
    stale = []
    for source, expected in spec["guides"].items():
        page = (args.docs / source).read_text()
        title = page.split('title: "')[1].split('"')[0]
        body = page.split("---\n", 2)[2].replace("](/", "](https://docs.getpioneer.dev/")
        data = (f"# {title}\n" + body).encode()
        dest = REF / "guides" / (Path(source).stem + ".md")
        digest = hashlib.sha256(data).hexdigest()
        if args.write:
            dest.write_bytes(data)
            spec["guides"][source] = digest
        elif digest != expected or not dest.exists() or dest.read_bytes() != data:
            stale.append(source)
    if stale:
        raise SystemExit("Review changed Apps guides\n" + "\n".join(stale))
    if args.write:
        manifest.write_text(json.dumps(spec, indent=2) + "\n")


if __name__ == "__main__":
    main()
