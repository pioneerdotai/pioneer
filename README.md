<p align="center">
  <img src="assets/pioneer.png" alt="Pioneer" width="50">
</p>

<h1 align="center">Pioneer — Spaces for humans & AI agents</h1>

<p align="center">
    <a href="https://github.com/pioneerdotai/pioneer/commits/main/"><img src="https://img.shields.io/github/last-commit/pioneerdotai/pioneer/main" alt="Last commit on main"></a>
    <a href="https://github.com/pioneerdotai/pioneer/graphs/commit-activity"><img src="https://img.shields.io/github/commit-activity/m/pioneerdotai/pioneer" alt="Commits per month"></a>
    <a href="https://github.com/pioneerdotai/pioneer/pulls?q=is%3Apr+is%3Amerged"><img src="https://img.shields.io/github/issues-search/pioneerdotai/pioneer?query=is%3Apr%20is%3Amerged&amp;label=merged%20PRs" alt="Merged pull requests"></a>
    <a href="./LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="MIT License"></a>
</p>

<p align="center">
  <a href="README.md">English</a> · <a href="README.de.md">Deutsch</a> · <a href="README.es.md">Español</a> · <a href="README.fr.md">Français</a> · <a href="README.ru.md">Русский</a> · <a href="README.hi.md">हिन्दी</a> · <a href="README.ja.md">日本語</a> · <a href="README.zh-CN.md">简体中文</a>
</p>

<h2 align="center">Multiplayer harness where people and agents work together and build on shared context.</h2>

<p align="center">
Pioneer runs agents where you discuss the work. Talk in a thread, give an agent a task, and review its output in the same conversation. Use it on your own, with a team, or with your family.
</p>
<p align="center">
Use Pioneer's built-in agents or connect Claude Code, Codex, OpenCode and other supported agents. Pioneer coordinates their tasks and gives them the context and tools they need. Run it on your computer or a server you control.
</p>

<p align="center">
  <a href="https://github.com/pioneerdotai/pioneer/releases">Download</a>
  ·
  <a href="https://docs.getpioneer.dev/getting-started/installation">Installation</a>
  ·
  <a href="https://docs.getpioneer.dev/getting-started/quickstart">Quick Start</a>
  ·
  <a href="https://docs.getpioneer.dev">Docs</a>
</p>

## What you can do

- **Investigate a bug together.** When Sentry or another monitoring service sends an alert via webhook, Pioneer starts an agent to investigate. The agent checks the logs and code, then posts its findings and a proposed fix in the team thread. Discuss the report together, agree on the fix, and ask the agent to implement it.
- **Work on a launch.** Discuss who the launch is for and what you can ship. Ask agents to research competitors and draft copy, then give feedback in the thread. Work with your team and agents in the Pioneer apps you’ve installed. Map the launch on a whiteboard in Spaces or put together a deck in Slides so everyone can see the plan and weigh in.
- **Revisit a decision.** Ask why you chose an approach. An agent can search earlier discussions and use the relevant messages and linked files in its answer.
- **Plan a family trip.** Discuss dates and destinations in a family thread. Ask an agent to compare flights and hotels using your saved preferences, then go over the options together. Once you’ve decided, ask the agent to buy the tickets and reserve a hotel. It can use its tools, including computer use, to work through booking sites.

## Features

<table>
<tr>
<td width="100%" valign="middle">

### Work together with agents

Invite your teammates or family to a shared workspace. Discuss the work in **Chat**, use **Ask** for a quick answer, or switch to **Agent** for a task that needs tools. Everyone can keep talking while the agent works in the background. The result comes back to the same thread for you to review together.

[User Guide](https://docs.getpioneer.dev/desktop/account-and-collaboration) · [Conversation modes](https://docs.getpioneer.dev/desktop/threads) · [Architecture](https://docs.getpioneer.dev/architecture/identity-and-authorization)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Calls, dictation, text

Write or dictate messages in threads. When there’s something worth discussing as a group, start or join a group audio or video call in the same thread.

[User Guide](https://docs.getpioneer.dev/desktop/voice-and-calls) · [Architecture](https://docs.getpioneer.dev/architecture/calls)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Apps

Make Pioneer yours. Install the apps you need and open them in Pioneer. Work on your own or with an agent. If you’re working with your team or family, you can bring agents into that work too. Plan a trip together in Sheets and ask an agent to compare costs, or build a deck in Slides with your team and have an agent draft a few slides for everyone to review.

[User Guide](https://docs.getpioneer.dev/apps/overview) · [Architecture](https://docs.getpioneer.dev/architecture/apps/capabilities) · [Build your own Pioneer App](https://docs.getpioneer.dev/apps/developing)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Workflows

Describe a process in a thread and ask an agent to save it as a workflow. For example, have one agent pull action items from meeting notes and another draft a follow-up email. If an action item has no owner, the workflow can pause and ask you who’s responsible before drafting the email. After each meeting, run the same workflow with fresh notes and review each step in the thread.

[User Guide](https://docs.getpioneer.dev/workflows/overview) · [Try your first workflow](https://docs.getpioneer.dev/workflows/first-workflow) · [Architecture](https://docs.getpioneer.dev/architecture/workflows/overview)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Agents and delegation

Give a recurring assignment to a named agent. For a bigger job, the agent can hand off parts to subagents. Open their task cards to see how the work is going. When a result needs review, accept it or ask the same subagent for a revision.

[User Guide](https://docs.getpioneer.dev/tasks/automation) · [Architecture](https://docs.getpioneer.dev/architecture/tasks)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Scheduled tasks and triggers

Get a research digest every Monday or have a task start when another finishes. Use a webhook to start a task when another service sends an event. Send the result to a thread or your task inbox.

[User Guide](https://docs.getpioneer.dev/tasks/scheduling) · [Architecture](https://docs.getpioneer.dev/architecture/tasks)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Build on shared context

Ask why you made a decision and let the agent find the original discussion and related files. Save project rules or preferences in memory so later tasks can use them. Agents pull in relevant material from the threads they’re allowed to access. Your history and memory stay in Pioneer when you switch model providers.

[User Guide](https://docs.getpioneer.dev/desktop/memory) · [Architecture](https://docs.getpioneer.dev/architecture/thread-episodic-context) · [Memory architecture](https://docs.getpioneer.dev/architecture/memory)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Models and agent runtimes

For API access, connect a provider such as Anthropic, OpenAI, Gemini, or OpenRouter, or run a model through Ollama. You can also use Claude Code, Codex, or OpenCode installed on the gateway host.

[User Guide](https://docs.getpioneer.dev/providers/overview) · [Architecture](https://docs.getpioneer.dev/architecture/cli-runtime) · [Provider architecture](https://docs.getpioneer.dev/architecture/providers)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Local and remote gateways

Start a gateway on your computer to work with local files, or run it on a server to keep scheduled tasks going while your laptop is closed. Each host has its own files and settings. Switch between gateways from the same desktop app.

[User Guide](https://docs.getpioneer.dev/desktop/remote-access) · [Architecture](https://docs.getpioneer.dev/architecture/gateway)

</td>
</tr>
</table>

### Also in the box

- **[Files and attachments](https://docs.getpioneer.dev/desktop/artifacts)**: attach a file or image from your computer, or reuse a report from an earlier task. Preview supported files and download the originals.
- **[Interactive HTML](https://docs.getpioneer.dev/desktop/tools)**: ask an agent for a calculator or a filterable list you can use right in the conversation. Reopen or download the saved result later.
- **[Accounts and devices](https://docs.getpioneer.dev/desktop/account-and-collaboration)**: use the same gateway account on multiple devices. Review active sessions and revoke access for a device you no longer use.
- **[Computer use](https://docs.getpioneer.dev/desktop/tools)**: ask an agent to work in a graphical app on the gateway machine when the gateway has computer use and a compatible desktop session.
- **[Permissions](https://docs.getpioneer.dev/getting-started/permissions)**: use Supervised when you want to review actions, or choose Auto-accept edits or Full access when the job calls for it.
- **[Credentials](https://docs.getpioneer.dev/providers/overview)**: set up model and MCP access in their connection settings. The gateway keeps API keys and MCP secrets in its keystore.
- **[MCP integrations](https://docs.getpioneer.dev/mcp/connecting)**: set up an integration once in Pioneer. Codex, Claude Code, OpenCode, and other supported agents can then use it automatically when needed.
- **[Skills](https://docs.getpioneer.dev/skills/installing)**: install a skill once in Pioneer. When you use it in a task, Pioneer sets it up automatically for the supported agent you’re working with, including Codex, Claude Code, and OpenCode.
- **[Plugins](https://docs.getpioneer.dev/plugins/overview)**: use community plugins built to the [Agent Plugins specification](https://github.com/agentplugins/agent-plugins-spec). Install a plugin once in Pioneer and choose it when you need it. Pioneer makes its skills and tools available to the supported agent handling the task.
- **And more**: we ship regularly. Follow the [changelog](https://github.com/pioneerdotai/pioneer/releases) to see what’s new.

## Install

### Desktop — macOS, Windows, Linux

Download Pioneer for your computer.

<table>
  <tr><th>Platform</th><th>Intel / AMD (x64)</th><th>ARM64</th></tr>
  <tr><td><strong>macOS</strong></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-x86_64.dmg">DMG</a></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-aarch64.dmg">DMG</a></td></tr>
  <tr><td><strong>Windows</strong></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-x86_64.msi">MSI</a> · <a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-x86_64.exe">EXE</a></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-aarch64.msi">MSI</a> · <a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-aarch64.exe">EXE</a></td></tr>
  <tr><td><strong>Linux</strong></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/pioneer-linux-x86_64.AppImage">AppImage</a></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/pioneer-linux-aarch64.AppImage">AppImage</a></td></tr>
</table>

You can also download from [getpioneer.dev](https://getpioneer.dev/download) or browse [GitHub Releases](https://github.com/pioneerdotai/pioneer/releases).

#### After download

1. Open Pioneer and choose **Start local gateway**, or connect to a Gateway you already have access to.
2. Choose a workspace and connect a model provider or supported agent runtime.
3. Start a thread. Invite other people when you want to work together.

[Desktop installation](https://docs.getpioneer.dev/getting-started/installation#local-desktop-install) · [Quick start](https://docs.getpioneer.dev/getting-started/quickstart)

### Remote gateway

If you chose **Start local gateway** in Pioneer Desktop, the Gateway is already installed on that computer. Skip this section.

Run the installer on the computer that will host your Gateway. It installs the `pioneer` command and sets up the Gateway as a service for the current user.

**macOS and Linux**

```bash
curl -fsSL https://getpioneer.dev/install.sh | bash
```

**Windows PowerShell**

```powershell
iwr -useb https://getpioneer.dev/install.ps1 | iex
```

Run `pioneer status` on the host to check the service. In Pioneer Desktop, choose **Connect remote** and enter the Gateway address and a device activation code. If someone already runs a Gateway for you, ask them for an invitation.

[Remote gateway installation](https://docs.getpioneer.dev/getting-started/installation#remote-gateway-install) · [Remote access](https://docs.getpioneer.dev/desktop/remote-access)

## Community & Support

- Follow [@usepioneerai](https://x.com/usepioneerai) for project updates.
- Report bugs in [GitHub Issues](https://github.com/pioneerdotai/pioneer/issues), propose features in [Ideas](https://github.com/pioneerdotai/pioneer/discussions/categories/ideas), or ask for help in [Q&A](https://github.com/pioneerdotai/pioneer/discussions/categories/q-a).
- If you use Pioneer, [star the repository](https://github.com/pioneerdotai/pioneer).

## Documentation

- [Installation](https://docs.getpioneer.dev/getting-started/installation) and [first run](https://docs.getpioneer.dev/getting-started/quickstart)
- [Remote access](https://docs.getpioneer.dev/desktop/remote-access) and [mobile setup](https://docs.getpioneer.dev/mobile/overview)
- [Permission modes](https://docs.getpioneer.dev/getting-started/permissions)
- [Connect models and external agents](https://docs.getpioneer.dev/providers/overview)
- [Install Pioneer Apps](https://docs.getpioneer.dev/apps/installing), [connect MCP tools](https://docs.getpioneer.dev/mcp/connecting), and [install skills](https://docs.getpioneer.dev/skills/installing)

[Browse all documentation](https://docs.getpioneer.dev)

## Contributing

We have limited resources to review and maintain contributions. Keep bug-fix pull requests focused on one problem. For a new feature, open a discussion in the [Ideas category of GitHub Discussions](https://github.com/pioneerdotai/pioneer/discussions/categories/ideas) and agree on the approach with the maintainers before opening a pull request.

- Read [CONTRIBUTING.md](./CONTRIBUTING.md) before reporting a bug or opening a pull request.
- Propose features in [Ideas](https://github.com/pioneerdotai/pioneer/discussions/categories/ideas).
- Run Pioneer from source with the [development setup guide](https://docs.getpioneer.dev/contributing#run-pioneer-locally). See the [architecture overview](https://docs.getpioneer.dev/architecture/overview) for how Gateway and the clients fit together.

## Security

Report vulnerabilities privately to [security@getpioneer.dev](mailto:security@getpioneer.dev). See the [security policy](./SECURITY.md) for what to include.

## Privacy
See [Privacy and Telemetry](https://docs.getpioneer.dev/getting-started/privacy-and-telemetry) for what Pioneer sends and how to turn telemetry off before installation or in Desktop settings.

## License

The source code in this repository is licensed under the [MIT License](./LICENSE)
