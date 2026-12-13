# ACP agents in Pioneer

[agents.json](agents.json) drives the existing CLI provider list, the add-provider
menu, executable discovery, and the ACP v1 launcher. The Gateway looks for
installed commands on its own machine. It never runs a package manager or
downloads an executable to discover an agent.

The nested `registry` record is a snapshot from the
[official ACP Registry](https://cdn.agentclientprotocol.com/registry/v1/latest/registry.json).
Its version identifies the source of the launch recipe. The installed version
and capabilities come from each agent's `initialize` response.

## Maintaining the list

- Keep each Pioneer `id` stable. It also supplies the default nickname.
- Set `binary` to the installed command. Only add aliases that have the same
  launch syntax. Avoid ambiguous names such as the Windows shell `cmd.exe`.
- For a published agent, set `registry.id` and refresh the snapshot with
  `python3 scripts/protocol/refresh-acp-registry.py` from the repository root.
  Review the diff before shipping it. A top-level `name` or `args` overrides
  the published value. For example, local Droid uses stdio mode, and Qwen
  doesn't need the optional experimental skills flag.
- For an agent outside the registry, supply `name` and literal `args` on
  the same row. An empty array starts a standalone ACP executable.
- Use `profile` and `home` together for a dedicated profile variable.
  Otherwise the agent uses its normal OS home. An explicit alternate home
  applies only to the launched process. Optional `profile_files` are relative
  paths whose file metadata marks cached model choices as stale.
- Give each batch of new agents the next `introduced_in` number, one above
  the largest value in the file. Keep it unchanged when updating an existing
  agent's launch recipe, icon or upstream version.
- Gateway saves the latest Pioneer catalog version with the provider list.
  On upgrade, it offers only profiles introduced since that version, preserving
  existing profiles and earlier removals. Version zero predates this history,
  so nonempty lists get all missing ACP profiles once. An explicitly empty
  list keeps all providers disabled.
- Refresh the protocol and client schema snapshots when defaults change.

## Avatars

The editable masters live in the Pioneer Design document `Providers icons`.
Export each transparent 512 × 512 frame as PNG at 2×. Keep the file within
the 512 KiB system avatar limit (`SYSTEM_AGENT_AVATAR_MAX_BYTES`) and the mark inside
a circle of radius 246 centered on the frame so round avatars have clearance.

Put each export in `crates/gateway/assets/` as `<id>-avatar-light.png` and
`<id>-avatar-dark.png`. Record the lowercase SHA-256 digests in
`avatar.light` and `avatar.dark`. If both exports match, keep a single
`<id>-avatar.png` and omit `avatar.dark`. The first three agents keep their
existing public revision constants. Gateway embeds the files at build time.

## Compatibility

Model and mode selectors come from `configOptions` or the older `models`
and `modes` session fields. A text-only agent can run on its own default
model. Pioneer reads optional reasoning controls for the selected model
and falls back to prompt text when a system instruction channel is missing.

The Gateway offers its own MCP server for each applicable turn. If an
agent ignores it, a session with only implicit tools can proceed after
the Gateway retires the unused grant. Explicit tool selections, authorization
errors, and failures after a peer connects still require a successful
handshake. The agent's own MCP configuration stays in its native profile.
