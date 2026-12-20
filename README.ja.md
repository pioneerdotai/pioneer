<p align="center">
  <img src="assets/pioneer.png" alt="Pioneer" width="50">
</p>

<h1 align="center">Pioneer — 人とAIエージェントのための作業スペース</h1>

<p align="center">
    <a href="https://github.com/pioneerdotai/pioneer/commits/main/"><img src="https://img.shields.io/github/last-commit/pioneerdotai/pioneer/main" alt="mainの最新コミット"></a>
    <a href="https://github.com/pioneerdotai/pioneer/graphs/commit-activity"><img src="https://img.shields.io/github/commit-activity/m/pioneerdotai/pioneer" alt="月間コミット数"></a>
    <a href="https://github.com/pioneerdotai/pioneer/pulls?q=is%3Apr+is%3Amerged"><img src="https://img.shields.io/github/issues-search/pioneerdotai/pioneer?query=is%3Apr%20is%3Amerged&amp;label=merged%20PRs" alt="マージ済みプルリクエスト"></a>
    <a href="./LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="MITライセンス"></a>
</p>

<p align="center">
  <a href="README.md">English</a> · <a href="README.de.md">Deutsch</a> · <a href="README.es.md">Español</a> · <a href="README.fr.md">Français</a> · <a href="README.ru.md">Русский</a> · <a href="README.hi.md">हिन्दी</a> · <a href="README.ja.md">日本語</a> · <a href="README.zh-CN.md">简体中文</a>
</p>

<h2 align="center">人とエージェントが、同じ情報をもとに一緒に作業できる環境です。</h2>

<p align="center">
Pioneerでは、作業について話し合う場でエージェントも動きます。スレッドで相談し、エージェントにタスクを任せたら、その会話の中で成果を確認できます。一人でも、チームでも、家族でも使えます。
</p>
<p align="center">
Pioneerの組み込みエージェントのほか、Claude Code、Codex、OpenCodeなど、対応する外部エージェントも接続できます。Pioneerが各エージェントのタスクを調整し、必要なコンテキストとツールを渡します。自分のパソコンや、自分で管理するサーバーで動かせます。
</p>

<p align="center">
  <a href="https://github.com/pioneerdotai/pioneer/releases">ダウンロード</a>
  ·
  <a href="https://docs.getpioneer.dev/getting-started/installation">インストール</a>
  ·
  <a href="https://docs.getpioneer.dev/getting-started/quickstart">クイックスタート</a>
  ·
  <a href="https://docs.getpioneer.dev">ドキュメント</a>
</p>

## できること

- **チームでバグを調査する。** Sentryなどの監視サービスからWebhookでアラートが届くと、Pioneerはエージェントを起動して調査を始めます。エージェントはログとコードを調べ、分かったことと修正案をチームのスレッドに投稿します。報告をもとに修正方針を話し合い、決まったらエージェントに実装を依頼できます。
- **ローンチを準備する。** 誰に向けたローンチか、何をリリースできるかを話し合います。エージェントに競合調査や文案の作成を頼み、スレッドでフィードバックを返せます。インストール済みのPioneerアプリでは、チームとエージェントが一緒に作業できます。たとえばSpacesのホワイトボードで計画を整理したり、Slidesで資料を作ったりすれば、みんなで計画を見ながら意見を出せます。
- **過去の判断を振り返る。** なぜその方法を選んだのかを聞いてみましょう。エージェントは過去の議論を検索し、関連するメッセージや紐づけられたファイルをもとに回答できます。
- **家族旅行を計画する。** 家族のスレッドで日程や行き先を相談します。保存した好みをもとに航空便やホテルを比較するようエージェントに頼み、候補をみんなで確認できます。決まったら、チケットの購入やホテルの予約も依頼できます。エージェントはコンピューター操作などのツールを使って、予約サイトで手続きを進められます。

## 機能

<table>
<tr>
<td width="100%" valign="middle">

### エージェントと一緒に作業する

チームメンバーや家族を共有ワークスペースに招待できます。**Chat**で作業について話し合い、すぐに答えがほしいときは**Ask**、ツールが必要なタスクには**Agent**を使います。エージェントがバックグラウンドで作業している間も、会話は続けられます。結果が同じスレッドに届くので、みんなで確認できます。

[ユーザーガイド](https://docs.getpioneer.dev/desktop/account-and-collaboration) · [会話モード](https://docs.getpioneer.dev/desktop/threads) · [アーキテクチャ](https://docs.getpioneer.dev/architecture/identity-and-authorization)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### 通話、音声入力、テキスト

スレッドでは、手入力でも音声入力でもメッセージを送れます。みんなで話し合いたいことがあれば、同じスレッドでグループ音声通話やグループビデオ通話を始めたり、参加したりできます。

[ユーザーガイド](https://docs.getpioneer.dev/desktop/voice-and-calls) · [アーキテクチャ](https://docs.getpioneer.dev/architecture/calls)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### アプリ

必要なアプリをインストールして、Pioneerを自分の使い方に合わせられます。アプリはPioneerの中で開き、一人でもエージェントと一緒でも作業できます。チームや家族と作業するときにも、エージェントを参加させられます。たとえばSheetsで一緒に旅行の計画を立て、エージェントに費用を比較してもらえます。Slidesでチームの資料を作るなら、数枚の下書きをエージェントに任せて、みんなで確認できます。

[ユーザーガイド](https://docs.getpioneer.dev/apps/overview) · [アーキテクチャ](https://docs.getpioneer.dev/architecture/apps/capabilities) · [Pioneerアプリを開発する](https://docs.getpioneer.dev/apps/developing)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### ワークフロー

スレッドで作業の手順を説明し、エージェントにワークフローとして保存してもらえます。たとえば、あるエージェントに会議のメモからタスクを洗い出してもらい、別のエージェントにフォローアップメールの下書きを任せられます。担当者が決まっていないタスクがあれば、メールを書く前にワークフローを一時停止して、誰が担当するかを尋ねるように設定できます。会議のたびに新しいメモで同じワークフローを実行し、各ステップの結果をスレッドで確認できます。

[ユーザーガイド](https://docs.getpioneer.dev/workflows/overview) · [初めてのワークフローを試す](https://docs.getpioneer.dev/workflows/first-workflow) · [アーキテクチャ](https://docs.getpioneer.dev/architecture/workflows/overview)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### エージェントとタスクの委任

名前を付けたエージェントに、繰り返し発生する仕事を任せられます。大きな仕事なら、エージェントは一部をサブエージェントに振り分けられます。それぞれのタスクカードを開くと進捗を確認できます。確認が必要な成果は、内容を承認するか、担当したサブエージェントに修正を依頼できます。

[ユーザーガイド](https://docs.getpioneer.dev/tasks/automation) · [アーキテクチャ](https://docs.getpioneer.dev/architecture/tasks)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### タスクのスケジュールとトリガー

毎週月曜日に調査のまとめを受け取ったり、あるタスクが終わったら次のタスクを始めたりできます。外部サービスからのイベントをWebhookで受け取り、タスクを起動することもできます。結果の送り先は、スレッドかタスクの受信箱を選べます。

[ユーザーガイド](https://docs.getpioneer.dev/tasks/scheduling) · [アーキテクチャ](https://docs.getpioneer.dev/architecture/tasks)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### 共有コンテキストを使う

判断の理由を尋ねると、エージェントは当時の議論と関連ファイルを探します。プロジェクトのルールや好みをメモリに保存しておけば、後のタスクでも使えます。エージェントが参照するのは、アクセス権のあるスレッド内の関連資料です。モデルプロバイダーを切り替えても、履歴とメモリはPioneerに残ります。

[ユーザーガイド](https://docs.getpioneer.dev/desktop/memory) · [アーキテクチャ](https://docs.getpioneer.dev/architecture/thread-episodic-context) · [メモリのアーキテクチャ](https://docs.getpioneer.dev/architecture/memory)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### モデルとエージェントのランタイム

APIでモデルを使うには、Anthropic、OpenAI、Gemini、OpenRouterなどのプロバイダーを接続するか、Ollamaでモデルを実行します。ゲートウェイのホストにインストールしたClaude Code、Codex、OpenCodeも使えます。

[ユーザーガイド](https://docs.getpioneer.dev/providers/overview) · [アーキテクチャ](https://docs.getpioneer.dev/architecture/cli-runtime) · [プロバイダーのアーキテクチャ](https://docs.getpioneer.dev/architecture/providers)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### ローカルとリモートのゲートウェイ

パソコンでゲートウェイを起動すると、ローカルファイルを使えます。サーバーで動かせば、ノートパソコンを閉じている間も、予定されたタスクが実行されます。ファイルや設定はホストごとに管理されます。同じデスクトップアプリから接続先のゲートウェイを切り替えられます。

[ユーザーガイド](https://docs.getpioneer.dev/desktop/remote-access) · [アーキテクチャ](https://docs.getpioneer.dev/architecture/gateway)

</td>
</tr>
</table>

### その他の機能

- **[ファイルと添付](https://docs.getpioneer.dev/desktop/artifacts)**：パソコンからファイルや画像を添付できます。以前のタスクで作ったレポートも再利用できます。対応するファイルはプレビューでき、元のファイルもダウンロードできます。
- **[インタラクティブHTML](https://docs.getpioneer.dev/desktop/tools)**：会話の中で使える計算機や絞り込み付きのリストをエージェントに作ってもらえます。保存した結果は後で開き直したり、ダウンロードしたりできます。
- **[アカウントとデバイス](https://docs.getpioneer.dev/desktop/account-and-collaboration)**：同じゲートウェイアカウントを複数のデバイスで使えます。アクティブなセッションを確認し、使わなくなったデバイスのアクセス権を取り消せます。
- **[コンピューター操作](https://docs.getpioneer.dev/desktop/tools)**：対応するデスクトップセッションがあり、ゲートウェイでコンピューター操作を利用できる場合、ゲートウェイのホストにあるGUIアプリの操作をエージェントに頼めます。
- **[権限](https://docs.getpioneer.dev/getting-started/permissions)**：エージェントの操作を確認したいときはSupervisedを選びます。タスクに応じてAuto-accept editsやFull accessも選べます。
- **[認証情報](https://docs.getpioneer.dev/providers/overview)**：モデルとMCPへのアクセスは、それぞれの接続設定で構成します。APIキーとMCPのシークレットは、ゲートウェイのキーストアに保存されます。
- **[MCP連携](https://docs.getpioneer.dev/mcp/connecting)**：Pioneerで一度設定すれば、Codex、Claude Code、OpenCodeなどの対応エージェントが必要に応じて自動で利用できます。
- **[スキル](https://docs.getpioneer.dev/skills/installing)**：スキルはPioneerに一度インストールするだけです。タスクで使うと、Codex、Claude Code、OpenCodeなど、選んだ対応エージェント向けにPioneerが自動で設定します。
- **[プラグイン](https://docs.getpioneer.dev/plugins/overview)**：[Agent Plugins仕様](https://github.com/agentplugins/agent-plugins-spec)に沿ってコミュニティが作ったプラグインを使えます。Pioneerに一度インストールしておき、必要になったら選びます。タスクを担当する対応エージェントは、そのプラグインのスキルとツールをPioneer経由で使えます。
- **ほかにも**：Pioneerは定期的にアップデートを公開しています。追加や変更の内容は[変更履歴](https://github.com/pioneerdotai/pioneer/releases)をご覧ください。

## インストール

### デスクトップアプリ（macOS、Windows、Linux）

お使いのパソコン向けのPioneerをダウンロードしてください。

<table>
  <tr><th>プラットフォーム</th><th>Intel / AMD (x64)</th><th>ARM64</th></tr>
  <tr><td><strong>macOS</strong></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-x86_64.dmg">DMG</a></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-aarch64.dmg">DMG</a></td></tr>
  <tr><td><strong>Windows</strong></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-x86_64.msi">MSI</a> · <a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-x86_64.exe">EXE</a></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-aarch64.msi">MSI</a> · <a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-aarch64.exe">EXE</a></td></tr>
  <tr><td><strong>Linux</strong></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/pioneer-linux-x86_64.AppImage">AppImage</a></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/pioneer-linux-aarch64.AppImage">AppImage</a></td></tr>
</table>

[getpioneer.dev](https://getpioneer.dev/download)からもダウンロードできます。リリース一覧は[GitHub Releases](https://github.com/pioneerdotai/pioneer/releases)で確認できます。

#### ダウンロードしたら

1. Pioneerを開き、**Start local gateway**を選ぶか、すでにアクセスできるゲートウェイに接続します。
2. ワークスペースを選び、モデルプロバイダーか、対応するエージェントのランタイムを接続します。
3. スレッドを作ります。共同作業をする場合は、メンバーを招待してください。

[デスクトップアプリのインストール](https://docs.getpioneer.dev/getting-started/installation#local-desktop-install) · [クイックスタート](https://docs.getpioneer.dev/getting-started/quickstart)

### リモートゲートウェイ

Pioneer Desktopで**Start local gateway**を選んだ場合、そのパソコンにはすでにゲートウェイがインストールされています。このセクションは飛ばして構いません。

ゲートウェイを動かすコンピューターでインストーラーを実行します。`pioneer`コマンドがインストールされ、ゲートウェイが現在のユーザー用のサービスとして設定されます。

**macOSとLinux**

```bash
curl -fsSL https://getpioneer.dev/install.sh | bash
```

**Windows PowerShell**

```powershell
iwr -useb https://getpioneer.dev/install.ps1 | iex
```

ホスト上で`pioneer status`を実行し、サービスの状態を確認します。Pioneer Desktopで**Connect remote**を選び、ゲートウェイのアドレスとデバイスのアクティベーションコードを入力します。すでに利用できるゲートウェイを誰かが運用している場合は、その人に招待を依頼してください。

[リモートゲートウェイのインストール](https://docs.getpioneer.dev/getting-started/installation#remote-gateway-install) · [リモートアクセス](https://docs.getpioneer.dev/desktop/remote-access)

## コミュニティとサポート

- プロジェクトの最新情報は[@usepioneerai](https://x.com/usepioneerai)でお知らせします。
- バグ報告は[GitHub Issues](https://github.com/pioneerdotai/pioneer/issues)、機能の提案は[Ideas](https://github.com/pioneerdotai/pioneer/discussions/categories/ideas)、使い方などの質問は[Q&A](https://github.com/pioneerdotai/pioneer/discussions/categories/q-a)へ。
- Pioneerをお使いなら、[リポジトリにスターを付けてください](https://github.com/pioneerdotai/pioneer)。

## ドキュメント

- [インストール](https://docs.getpioneer.dev/getting-started/installation)と[初回起動](https://docs.getpioneer.dev/getting-started/quickstart)
- [リモートアクセス](https://docs.getpioneer.dev/desktop/remote-access)と[モバイルの設定](https://docs.getpioneer.dev/mobile/overview)
- [権限モード](https://docs.getpioneer.dev/getting-started/permissions)
- [モデルと外部エージェントの接続](https://docs.getpioneer.dev/providers/overview)
- [Pioneerアプリのインストール](https://docs.getpioneer.dev/apps/installing)、[MCPツールの接続](https://docs.getpioneer.dev/mcp/connecting)、[スキルのインストール](https://docs.getpioneer.dev/skills/installing)

[ドキュメント一覧](https://docs.getpioneer.dev)

## コントリビュート

変更のレビューや保守に割けるリソースには限りがあります。バグ修正のプルリクエストは、1件につき1つの問題に絞ってください。新機能を追加したい場合は、[GitHub DiscussionsのIdeasカテゴリ](https://github.com/pioneerdotai/pioneer/discussions/categories/ideas)で議論を始め、実装方針についてメンテナーと合意してからプルリクエストを出してください。

- バグ報告やプルリクエストの前に[CONTRIBUTING.md](./CONTRIBUTING.md)をお読みください。
- 機能の提案は[Ideas](https://github.com/pioneerdotai/pioneer/discussions/categories/ideas)へ投稿してください。
- Pioneerをソースコードから動かすには[開発環境のセットアップガイド](https://docs.getpioneer.dev/contributing#run-pioneer-locally)に従ってください。ゲートウェイとクライアントの関係は[アーキテクチャの概要](https://docs.getpioneer.dev/architecture/overview)で説明しています。

## セキュリティ

脆弱性は公開せず、[security@getpioneer.dev](mailto:security@getpioneer.dev)にメールでご報告ください。記載事項は[セキュリティポリシー](./SECURITY.md)をご覧ください。

## プライバシー
[プライバシーとテレメトリー](https://docs.getpioneer.dev/getting-started/privacy-and-telemetry)では、Pioneerが送信するデータと、インストール前またはPioneer Desktopの設定でテレメトリーを無効にする方法を説明しています。

## ライセンス

このリポジトリのソースコードは[MITライセンス](./LICENSE)で公開されています。
