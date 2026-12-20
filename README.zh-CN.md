<p align="center">
  <img src="assets/pioneer.png" alt="Pioneer" width="50">
</p>

<h1 align="center">Pioneer — 人与 AI 智能体的协作空间</h1>

<p align="center">
    <a href="https://github.com/pioneerdotai/pioneer/commits/main/"><img src="https://img.shields.io/github/last-commit/pioneerdotai/pioneer/main" alt="main 分支的最新提交"></a>
    <a href="https://github.com/pioneerdotai/pioneer/graphs/commit-activity"><img src="https://img.shields.io/github/commit-activity/m/pioneerdotai/pioneer" alt="每月提交数"></a>
    <a href="https://github.com/pioneerdotai/pioneer/pulls?q=is%3Apr+is%3Amerged"><img src="https://img.shields.io/github/issues-search/pioneerdotai/pioneer?query=is%3Apr%20is%3Amerged&amp;label=merged%20PRs" alt="已合并的拉取请求"></a>
    <a href="./LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="MIT 许可证"></a>
</p>

<p align="center">
  <a href="README.md">English</a> · <a href="README.de.md">Deutsch</a> · <a href="README.es.md">Español</a> · <a href="README.fr.md">Français</a> · <a href="README.ru.md">Русский</a> · <a href="README.hi.md">हिन्दी</a> · <a href="README.ja.md">日本語</a> · <a href="README.zh-CN.md">简体中文</a>
</p>

<h2 align="center">人和智能体在同一个环境里协作，共享上下文，接着已有的工作往下做。</h2>

<p align="center">
在 Pioneer，你们在哪儿讨论工作，智能体就在哪儿参与。开个会话聊一聊，把任务交给智能体，再回到同一个会话查看结果。你可以独自使用，也可以和团队或家人一起用。
</p>
<p align="center">
你可以使用 Pioneer 内置的智能体，也可以接入 Claude Code、Codex、OpenCode 等受支持的智能体。Pioneer 会协调它们的任务，并提供所需的上下文和工具。你可以在自己的电脑或自己管理的服务器上运行 Pioneer。
</p>

<p align="center">
  <a href="https://github.com/pioneerdotai/pioneer/releases">下载</a>
  ·
  <a href="https://docs.getpioneer.dev/getting-started/installation">安装</a>
  ·
  <a href="https://docs.getpioneer.dev/getting-started/quickstart">快速开始</a>
  ·
  <a href="https://docs.getpioneer.dev">文档</a>
</p>

## 你可以做什么

- **一起排查故障。** Sentry 等监控服务通过 Webhook 发出告警后，Pioneer 会启动智能体进行排查。智能体会查看日志和代码，在团队会话中发出调查结果和修复建议。大家一起看报告、商定修复方案，再请智能体落实。
- **准备产品发布。** 先讨论这次面向哪些用户、能发布什么。请智能体做竞品调研、起草文案，再在会话里给反馈。你可以在已经安装的 Pioneer 应用中和团队、智能体一起工作，比如用 Spaces 的白板梳理发布计划，或者在 Slides 里做演示文稿，让大家都能看到计划、提出意见。
- **回顾之前的决定。** 问问当时为什么选了某个方案。智能体可以搜索过去的讨论，根据相关消息和关联文件回答。
- **计划家庭旅行。** 先在家庭会话里商量日期和目的地，请智能体按保存的偏好比较航班和酒店，再一起挑选。定下来后，可以让智能体买票、订酒店。它可以使用电脑操作等工具，在预订网站上完成这些手续。

## 功能

<table>
<tr>
<td width="100%" valign="middle">

### 和智能体一起工作

邀请同事或家人加入共享工作区。在 **Chat** 里讨论工作，用 **Ask** 快速提问，要让智能体调用工具完成任务时就切到 **Agent**。智能体在后台工作时，大家可以继续聊。结果会发回同一个会话，方便一起查看。

[用户指南](https://docs.getpioneer.dev/desktop/account-and-collaboration) · [会话模式](https://docs.getpioneer.dev/desktop/threads) · [架构](https://docs.getpioneer.dev/architecture/identity-and-authorization)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### 通话、语音输入、文字

在会话里打字或用语音输入消息。遇到值得大家一起讨论的事，就在同一个会话里发起或加入多人语音或视频通话。

[用户指南](https://docs.getpioneer.dev/desktop/voice-and-calls) · [架构](https://docs.getpioneer.dev/architecture/calls)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### 应用

按自己的需要配置 Pioneer。安装用得上的应用，就能在 Pioneer 里打开。你可以自己用，也可以和智能体一起用。跟团队或家人协作时，也能让智能体参与。比如在 Sheets 里一起规划旅行时，请智能体比较费用。也可以和团队在 Slides 里准备演示，请智能体先做几页，大家再一起看。

[用户指南](https://docs.getpioneer.dev/apps/overview) · [架构](https://docs.getpioneer.dev/architecture/apps/capabilities) · [开发自己的 Pioneer 应用](https://docs.getpioneer.dev/apps/developing)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### 工作流

在会话里说明一项工作要怎么做，请智能体把这些步骤保存为工作流。比如，让一个智能体从会议记录里整理出待办事项，再让另一个智能体起草会后跟进邮件。如果有事项还没指定负责人，工作流可以在起草邮件前暂停，先问你由谁负责。每次开完会，用新的会议记录运行同一个工作流，就能在会话里查看每一步的结果。

[用户指南](https://docs.getpioneer.dev/workflows/overview) · [试用你的第一个工作流](https://docs.getpioneer.dev/workflows/first-workflow) · [架构](https://docs.getpioneer.dev/architecture/workflows/overview)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### 智能体与任务委派

把需要反复做的工作交给一个有名字的智能体。工作量较大时，它可以把一部分交给子智能体。打开它们的任务卡片就能查看进度。需要审核结果时，你可以接受结果，也可以请原来的子智能体修改。

[用户指南](https://docs.getpioneer.dev/tasks/automation) · [架构](https://docs.getpioneer.dev/architecture/tasks)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### 定时任务与触发器

你可以每周一收到一份调研摘要，也可以让一项任务在另一项任务结束后启动。还可以通过 Webhook 接收其他服务的事件来触发任务。结果可以发到会话或任务收件箱。

[用户指南](https://docs.getpioneer.dev/tasks/scheduling) · [架构](https://docs.getpioneer.dev/architecture/tasks)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### 接着已有的上下文工作

想知道当时为什么这么决定，可以让智能体找出原来的讨论和相关文件。把项目规则或偏好存到记忆里，之后的任务也能用上。智能体只从有权访问的会话里查找相关资料。即使更换模型提供商，历史记录和记忆也会留在 Pioneer。

[用户指南](https://docs.getpioneer.dev/desktop/memory) · [架构](https://docs.getpioneer.dev/architecture/thread-episodic-context) · [记忆架构](https://docs.getpioneer.dev/architecture/memory)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### 模型与智能体运行环境

如果要通过 API 使用模型，可以接入 Anthropic、OpenAI、Gemini、OpenRouter 等提供商，也可以通过 Ollama 运行模型。网关所在的电脑上如果装了 Claude Code、Codex 或 OpenCode，也可以直接使用。

[用户指南](https://docs.getpioneer.dev/providers/overview) · [架构](https://docs.getpioneer.dev/architecture/cli-runtime) · [模型提供商架构](https://docs.getpioneer.dev/architecture/providers)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### 本地网关与远程网关

在自己的电脑上启动网关，就能处理本地文件。把网关放到服务器上运行，合上笔记本后定时任务也能继续执行。每台主机都有各自的文件和设置。你可以在同一个桌面应用里切换网关。

[用户指南](https://docs.getpioneer.dev/desktop/remote-access) · [架构](https://docs.getpioneer.dev/architecture/gateway)

</td>
</tr>
</table>

### 其他功能

- **[文件和附件](https://docs.getpioneer.dev/desktop/artifacts)**：可以附上电脑里的文件或图片，也可以复用之前任务生成的报告。受支持的文件可以预览，也可以下载原文件。
- **[交互式 HTML](https://docs.getpioneer.dev/desktop/tools)**：请智能体做一个计算器或可筛选的列表，直接在会话里使用。保存的结果以后可以重新打开或下载。
- **[账号和设备](https://docs.getpioneer.dev/desktop/account-and-collaboration)**：同一个网关账号可以在多台设备上使用。你可以查看活跃会话，并撤销不再使用的设备的访问权限。
- **[电脑操作](https://docs.getpioneer.dev/desktop/tools)**：如果网关支持电脑操作，并且有兼容的桌面会话，就可以请智能体操作网关主机上的图形界面应用。
- **[权限](https://docs.getpioneer.dev/getting-started/permissions)**：想审核智能体的操作时，可以选 Supervised。任务需要时，也可以选 Auto-accept edits 或 Full access。
- **[凭据](https://docs.getpioneer.dev/providers/overview)**：在各自的连接设置中配置模型和 MCP 的访问权限。网关会把 API 密钥和 MCP 的机密信息保存在密钥库中。
- **[MCP 集成](https://docs.getpioneer.dev/mcp/connecting)**：在 Pioneer 里配置一次即可。Codex、Claude Code、OpenCode 等受支持的智能体会在需要时自动使用该集成。
- **[技能](https://docs.getpioneer.dev/skills/installing)**：技能只需在 Pioneer 中安装一次。当你在任务中使用它时，Pioneer 会自动为你选用的兼容智能体配置该技能，包括 Codex、Claude Code 和 OpenCode。
- **[插件](https://docs.getpioneer.dev/plugins/overview)**：你可以使用社区按 [Agent Plugins 规范](https://github.com/agentplugins/agent-plugins-spec)开发的插件。在 Pioneer 中安装一次，需要时选用。Pioneer 会把插件提供的技能和工具交给负责该任务的受支持的智能体使用。
- **更多功能**：我们会定期发布更新。关注[更新日志](https://github.com/pioneerdotai/pioneer/releases)，就能看到新功能和改动。

## 安装

### 桌面应用（macOS、Windows、Linux）

下载适用于你电脑的 Pioneer。

<table>
  <tr><th>平台</th><th>Intel / AMD (x64)</th><th>ARM64</th></tr>
  <tr><td><strong>macOS</strong></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-x86_64.dmg">DMG</a></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-aarch64.dmg">DMG</a></td></tr>
  <tr><td><strong>Windows</strong></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-x86_64.msi">MSI</a> · <a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-x86_64.exe">EXE</a></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-aarch64.msi">MSI</a> · <a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-aarch64.exe">EXE</a></td></tr>
  <tr><td><strong>Linux</strong></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/pioneer-linux-x86_64.AppImage">AppImage</a></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/pioneer-linux-aarch64.AppImage">AppImage</a></td></tr>
</table>

也可以从 [getpioneer.dev](https://getpioneer.dev/download) 下载，或在 [GitHub Releases](https://github.com/pioneerdotai/pioneer/releases) 查看已发布的版本。

#### 下载后

1. 打开 Pioneer，选择 **Start local gateway**，或者连接你已有权限访问的网关。
2. 选择工作区，连接模型提供商或受支持的智能体运行环境。
3. 新建会话。要一起工作时，可以邀请其他人加入。

[安装桌面应用](https://docs.getpioneer.dev/getting-started/installation#local-desktop-install) · [快速开始](https://docs.getpioneer.dev/getting-started/quickstart)

### 远程网关

如果你在 Pioneer Desktop 里选择过 **Start local gateway**，这台电脑上已经装了网关，可以跳过本节。

在要运行网关的电脑上执行安装程序。它会安装 `pioneer` 命令，并把网关配置为当前用户的服务。

**macOS 和 Linux**

```bash
curl -fsSL https://getpioneer.dev/install.sh | bash
```

**Windows PowerShell**

```powershell
iwr -useb https://getpioneer.dev/install.ps1 | iex
```

在网关主机上运行 `pioneer status`，查看服务状态。在 Pioneer Desktop 中选择 **Connect remote**，输入网关地址和设备激活码。如果已经有人为你运行了网关，向对方索取邀请即可。

[安装远程网关](https://docs.getpioneer.dev/getting-started/installation#remote-gateway-install) · [远程访问](https://docs.getpioneer.dev/desktop/remote-access)

## 社区与支持

- 关注 [@usepioneerai](https://x.com/usepioneerai)，了解项目动态。
- 在 [GitHub Issues](https://github.com/pioneerdotai/pioneer/issues) 报告问题，到 [Ideas](https://github.com/pioneerdotai/pioneer/discussions/categories/ideas) 提议新功能，或在 [Q&A](https://github.com/pioneerdotai/pioneer/discussions/categories/q-a) 寻求帮助。
- 如果你在使用 Pioneer，欢迎[给仓库点个 Star](https://github.com/pioneerdotai/pioneer)。

## 文档

- [安装](https://docs.getpioneer.dev/getting-started/installation)与[首次启动](https://docs.getpioneer.dev/getting-started/quickstart)
- [远程访问](https://docs.getpioneer.dev/desktop/remote-access)和[移动端设置](https://docs.getpioneer.dev/mobile/overview)
- [权限模式](https://docs.getpioneer.dev/getting-started/permissions)
- [接入模型和外部智能体](https://docs.getpioneer.dev/providers/overview)
- [安装 Pioneer 应用](https://docs.getpioneer.dev/apps/installing)、[连接 MCP 工具](https://docs.getpioneer.dev/mcp/connecting)和[安装技能](https://docs.getpioneer.dev/skills/installing)

[查看全部文档](https://docs.getpioneer.dev)

## 参与贡献

我们能投入审查和维护贡献的资源有限。提交修复时，请让一个拉取请求只解决一个问题。想增加新功能的话，先在 [GitHub Discussions 的 Ideas 分类](https://github.com/pioneerdotai/pioneer/discussions/categories/ideas)发起讨论，与维护者商定实现方案，再提交拉取请求。

- 报告问题或提交拉取请求前，请先阅读 [CONTRIBUTING.md](./CONTRIBUTING.md)。
- 新功能建议请发到 [Ideas](https://github.com/pioneerdotai/pioneer/discussions/categories/ideas)。
- 按照[开发环境配置指南](https://docs.getpioneer.dev/contributing#run-pioneer-locally)从源码运行 Pioneer。想了解网关和客户端如何配合，可以阅读[架构概览](https://docs.getpioneer.dev/architecture/overview)。

## 安全

如发现漏洞，请通过邮件私下报告至 [security@getpioneer.dev](mailto:security@getpioneer.dev)。报告需要包含哪些信息，请参阅[安全政策](./SECURITY.md)。

## 隐私
[隐私与遥测](https://docs.getpioneer.dev/getting-started/privacy-and-telemetry)说明了 Pioneer 会发送哪些数据，以及如何在安装前或通过 Pioneer Desktop 的设置关闭遥测。

## 许可证

本仓库的源代码采用 [MIT 许可证](./LICENSE)发布。
