"""Refresh the reviewed ACP Registry snapshot. Never install or run an agent."""

import json
from pathlib import Path
from urllib.request import urlopen


REGISTRY = "https://cdn.agentclientprotocol.com/registry/v1/latest/registry.json"
CATALOG = Path(__file__).resolve().parents[2] / "crates/protocol/src/acp_registry/agents.json"


def refresh():
    with urlopen(REGISTRY, timeout=30) as response:
        registry = json.load(response)
    if registry["version"].split(".")[0] != "1":
        raise ValueError("Unsupported ACP Registry schema")
    upstream = {agent["id"]: agent for agent in registry["agents"]}
    entries = json.loads(CATALOG.read_text())
    for entry in entries:
        if "registry" not in entry:
            continue
        agent = upstream[entry["registry"]["id"]]
        distribution = agent["distribution"]
        # Import only the arguments of the agent itself. The executable always
        # comes from the local allowlist, never an installer, URL, or shell.
        variants = list(distribution.get("binary", {}).values())
        if not variants:
            variants = [distribution.get("npx") or distribution["uvx"]]
        arguments = variants[0].get("args", [])
        if any(v.get("args", []) != arguments for v in variants):
            raise ValueError(f"{agent['id']} needs platform-specific launch arguments")
        entry["registry"] = {
            "id": agent["id"],
            "version": agent["version"],
            "name": agent["name"],
            "args": arguments,
        }
    rows = [json.dumps(row, ensure_ascii=False, separators=(",", ":")) for row in entries]
    CATALOG.write_text("[\n  " + ",\n  ".join(rows) + "\n]\n")


if __name__ == "__main__":
    refresh()
