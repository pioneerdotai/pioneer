<p align="center">
  <img src="assets/pioneer.png" alt="Pioneer" width="50">
</p>

<h1 align="center">Pioneer — Arbeitsräume für Menschen und KI-Agenten</h1>

<p align="center">
    <a href="https://github.com/pioneerdotai/pioneer/commits/main/"><img src="https://img.shields.io/github/last-commit/pioneerdotai/pioneer/main" alt="Letzter Commit auf main"></a>
    <a href="https://github.com/pioneerdotai/pioneer/graphs/commit-activity"><img src="https://img.shields.io/github/commit-activity/m/pioneerdotai/pioneer" alt="Commits pro Monat"></a>
    <a href="https://github.com/pioneerdotai/pioneer/pulls?q=is%3Apr+is%3Amerged"><img src="https://img.shields.io/github/issues-search/pioneerdotai/pioneer?query=is%3Apr%20is%3Amerged&amp;label=merged%20PRs" alt="Zusammengeführte Pull Requests"></a>
    <a href="./LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="MIT-Lizenz"></a>
</p>

<p align="center">
  <a href="README.md">English</a> · <a href="README.de.md">Deutsch</a> · <a href="README.es.md">Español</a> · <a href="README.fr.md">Français</a> · <a href="README.ru.md">Русский</a> · <a href="README.hi.md">हिन्दी</a> · <a href="README.ja.md">日本語</a> · <a href="README.zh-CN.md">简体中文</a>
</p>

<h2 align="center">Eine gemeinsame Arbeitsumgebung, in der Menschen und Agenten zusammenarbeiten und auf demselben Kontext aufbauen.</h2>

<p align="center">
In Pioneer arbeiten Agenten dort, wo ihr eure Arbeit besprecht. Tauscht euch in einem Thread aus, gebt einem Agenten eine Aufgabe und schaut euch das Ergebnis im selben Gespräch an. Ihr könnt Pioneer allein, im Team oder mit eurer Familie nutzen.
</p>
<p align="center">
Nutzt die integrierten Agenten von Pioneer oder bindet Claude Code, Codex, OpenCode und andere unterstützte Agenten ein. Pioneer koordiniert ihre Aufgaben und stellt den nötigen Kontext und die passenden Werkzeuge bereit. Ihr könnt Pioneer auf eurem Rechner oder auf einem selbst verwalteten Server betreiben.
</p>

<p align="center">
  <a href="https://github.com/pioneerdotai/pioneer/releases">Download</a>
  ·
  <a href="https://docs.getpioneer.dev/getting-started/installation">Installation</a>
  ·
  <a href="https://docs.getpioneer.dev/getting-started/quickstart">Schnellstart</a>
  ·
  <a href="https://docs.getpioneer.dev">Dokumentation</a>
</p>

## Was ihr mit Pioneer machen könnt

- **Gemeinsam einen Fehler untersuchen.** Meldet Sentry oder ein anderer Monitoring-Dienst einen Fehler per Webhook, startet Pioneer einen Agenten zur Untersuchung. Der Agent prüft Logs und Code und schreibt in den Team-Thread, was er gefunden hat und wie sich der Fehler beheben lässt. Besprecht den Bericht, einigt euch auf eine Lösung und lasst sie vom Agenten umsetzen.
- **Einen Launch vorbereiten.** Besprecht, wen ihr mit dem Launch erreichen wollt und was ihr veröffentlichen könnt. Lasst Agenten die Konkurrenz recherchieren und Texte entwerfen. Gebt ihnen anschließend im Thread Feedback. In den installierten Pioneer-Apps könnt ihr gemeinsam mit eurem Team und den Agenten weiterarbeiten. Skizziert den Launch auf einem Whiteboard in Spaces oder erstellt eine Präsentation in Slides, damit alle den Plan sehen und mitreden können.
- **Eine Entscheidung nachvollziehen.** Fragt, warum ihr euch für einen bestimmten Ansatz entschieden habt. Ein Agent kann frühere Gespräche durchsuchen und die passenden Nachrichten und verknüpften Dateien für seine Antwort heranziehen.
- **Eine Familienreise planen.** Besprecht Termine und Reiseziele in einem Familien-Thread. Lasst einen Agenten Flüge und Hotels anhand eurer gespeicherten Vorlieben vergleichen und geht die Optionen anschließend gemeinsam durch. Wenn ihr euch entschieden habt, kann der Agent für euch Tickets kaufen und ein Hotel reservieren. Dafür kann er seine Werkzeuge einsetzen und etwa per Computersteuerung Buchungsseiten bedienen.

## Funktionen

<table>
<tr>
<td width="100%" valign="middle">

### Mit Agenten zusammenarbeiten

Ladet euer Team oder eure Familie in einen gemeinsamen Arbeitsbereich ein. Besprecht die Arbeit im Modus **Chat**, nutzt **Ask** für eine schnelle Antwort und wechselt zu **Agent**, wenn für eine Aufgabe Werkzeuge nötig sind. Während der Agent im Hintergrund arbeitet, könnt ihr euch weiter unterhalten. Das Ergebnis kommt in denselben Thread, wo ihr es gemeinsam prüfen könnt.

[Benutzerhandbuch](https://docs.getpioneer.dev/desktop/account-and-collaboration) · [Gesprächsmodi](https://docs.getpioneer.dev/desktop/threads) · [Architektur](https://docs.getpioneer.dev/architecture/identity-and-authorization)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Anrufe, Diktat, Text

Schreibt oder diktiert Nachrichten in Threads. Wenn ihr etwas in der Runde besprechen wollt, startet im selben Thread einen Gruppenanruf mit Audio oder Video oder nehmt daran teil.

[Benutzerhandbuch](https://docs.getpioneer.dev/desktop/voice-and-calls) · [Architektur](https://docs.getpioneer.dev/architecture/calls)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Apps

Richtet Pioneer so ein, wie ihr es braucht. Installiert die passenden Apps und öffnet sie direkt in Pioneer. Ihr könnt darin allein oder mit einem Agenten arbeiten. Auch wenn ihr euch im Team oder in der Familie zusammentut, könnt ihr Agenten dazuholen. Plant zum Beispiel gemeinsam eine Reise in Sheets und lasst einen Agenten die Kosten vergleichen. Oder erstellt im Team eine Präsentation in Slides und lasst einen Agenten ein paar Folien entwerfen, die ihr anschließend gemeinsam durchgeht.

[Benutzerhandbuch](https://docs.getpioneer.dev/apps/overview) · [Architektur](https://docs.getpioneer.dev/architecture/apps/capabilities) · [Eigene Pioneer-App entwickeln](https://docs.getpioneer.dev/apps/developing)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Workflows

Beschreibt in einem Thread, wie ihr eine Aufgabe erledigt, und bittet einen Agenten, den Ablauf als Workflow zu speichern. Lasst zum Beispiel einen Agenten die Aufgaben aus euren Besprechungsnotizen herausarbeiten und einen zweiten eine E-Mail mit den Ergebnissen entwerfen. Ist bei einer Aufgabe noch offen, wer sie übernimmt, kann der Workflow vor dem Schreiben der E-Mail anhalten und euch fragen. Nach jeder Besprechung könnt ihr denselben Workflow mit den neuen Notizen starten und jeden Schritt im Thread prüfen.

[Benutzerhandbuch](https://docs.getpioneer.dev/workflows/overview) · [Euren ersten Workflow ausprobieren](https://docs.getpioneer.dev/workflows/first-workflow) · [Architektur](https://docs.getpioneer.dev/architecture/workflows/overview)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Agenten und Delegation

Weist einem benannten Agenten eine wiederkehrende Aufgabe zu. Bei größeren Aufträgen kann der Agent Teile der Arbeit an Unteragenten abgeben. Öffnet deren Aufgabenkarten, um den Fortschritt zu sehen. Wenn ein Ergebnis zur Prüfung ansteht, könnt ihr es annehmen oder beim selben Unteragenten eine Überarbeitung anfordern.

[Benutzerhandbuch](https://docs.getpioneer.dev/tasks/automation) · [Architektur](https://docs.getpioneer.dev/architecture/tasks)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Geplante Aufgaben und Auslöser

Lasst euch jeden Montag eine Zusammenfassung der Recherche schicken oder startet eine Aufgabe, sobald eine andere abgeschlossen ist. Per Webhook könnt ihr eine Aufgabe auslösen, wenn ein anderer Dienst ein Ereignis meldet. Das Ergebnis geht an einen Thread oder in euren Aufgaben-Posteingang.

[Benutzerhandbuch](https://docs.getpioneer.dev/tasks/scheduling) · [Architektur](https://docs.getpioneer.dev/architecture/tasks)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Auf gemeinsamem Kontext aufbauen

Fragt nach dem Grund für eine Entscheidung und lasst den Agenten das ursprüngliche Gespräch und die zugehörigen Dateien heraussuchen. Hinterlegt Projektregeln und Vorlieben im Gedächtnis, damit sie bei späteren Aufgaben zur Verfügung stehen. Agenten holen sich passende Informationen aus den Threads, auf die sie zugreifen dürfen. Verlauf und Gedächtnis bleiben auch beim Wechsel des Modellanbieters in Pioneer.

[Benutzerhandbuch](https://docs.getpioneer.dev/desktop/memory) · [Architektur](https://docs.getpioneer.dev/architecture/thread-episodic-context) · [Architektur des Gedächtnisses](https://docs.getpioneer.dev/architecture/memory)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Modelle und Agenten-Laufzeiten

Für den Zugriff per API könnt ihr Anbieter wie Anthropic, OpenAI, Gemini oder OpenRouter anbinden oder ein Modell über Ollama ausführen. Ihr könnt auch Claude Code, Codex oder OpenCode nutzen, wenn sie auf dem Gateway-Rechner installiert sind.

[Benutzerhandbuch](https://docs.getpioneer.dev/providers/overview) · [Architektur](https://docs.getpioneer.dev/architecture/cli-runtime) · [Anbieterarchitektur](https://docs.getpioneer.dev/architecture/providers)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Lokale und entfernte Gateways

Startet ein Gateway auf eurem Rechner, um mit lokalen Dateien zu arbeiten. Auf einem Server laufen geplante Aufgaben auch dann weiter, wenn euer Laptop zugeklappt ist. Jeder Gateway-Rechner hat eigene Dateien und Einstellungen. Zwischen Gateways könnt ihr in derselben Desktop-App wechseln.

[Benutzerhandbuch](https://docs.getpioneer.dev/desktop/remote-access) · [Architektur](https://docs.getpioneer.dev/architecture/gateway)

</td>
</tr>
</table>

### Was Pioneer sonst noch mitbringt

- **[Dateien und Anhänge](https://docs.getpioneer.dev/desktop/artifacts)**: Hängt eine Datei oder ein Bild von eurem Rechner an oder verwendet den Bericht einer früheren Aufgabe erneut. Unterstützte Dateien könnt ihr in der Vorschau ansehen und im Original herunterladen.
- **[Interaktives HTML](https://docs.getpioneer.dev/desktop/tools)**: Lasst einen Agenten einen Rechner oder eine filterbare Liste erstellen, die ihr direkt im Gespräch nutzen könnt. Das gespeicherte Ergebnis lässt sich später wieder öffnen oder herunterladen.
- **[Konten und Geräte](https://docs.getpioneer.dev/desktop/account-and-collaboration)**: Nutzt dasselbe Gateway-Konto auf mehreren Geräten. Schaut nach, welche Sitzungen aktiv sind, und entzieht Geräten, die ihr nicht mehr verwendet, den Zugriff.
- **[Computersteuerung](https://docs.getpioneer.dev/desktop/tools)**: Lasst einen Agenten eine grafische Anwendung auf dem Gateway-Rechner bedienen. Dafür müssen die Computersteuerung aktiviert und eine kompatible Desktop-Sitzung verfügbar sein.
- **[Berechtigungen](https://docs.getpioneer.dev/getting-started/permissions)**: Wählt Supervised, wenn ihr Aktionen prüfen wollt. Je nach Aufgabe könnt ihr auch Auto-accept edits oder Full access wählen.
- **[Zugangsdaten](https://docs.getpioneer.dev/providers/overview)**: Richtet den Zugriff auf Modelle und MCP in den jeweiligen Verbindungseinstellungen ein. Das Gateway speichert API-Schlüssel und MCP-Geheimnisse in seinem Schlüsselspeicher.
- **[MCP-Integrationen](https://docs.getpioneer.dev/mcp/connecting)**: Richtet eine Integration einmal in Pioneer ein. Codex, Claude Code, OpenCode und andere unterstützte Agenten können sie bei Bedarf automatisch nutzen.
- **[Skills](https://docs.getpioneer.dev/skills/installing)**: Installiert einen Skill einmal in Pioneer. Wenn ihr ihn in einer Aufgabe verwendet, richtet Pioneer ihn automatisch für den unterstützten Agenten ein, mit dem ihr arbeitet, etwa Codex, Claude Code oder OpenCode.
- **[Plugins](https://docs.getpioneer.dev/plugins/overview)**: Verwendet Community-Plugins, die nach der [Agent-Plugins-Spezifikation](https://github.com/agentplugins/agent-plugins-spec) erstellt wurden. Installiert ein Plugin einmal in Pioneer und wählt es bei Bedarf aus. Pioneer stellt dem unterstützten Agenten, der die Aufgabe bearbeitet, die Skills und Werkzeuge des Plugins zur Verfügung.
- **Und mehr**: Wir veröffentlichen regelmäßig Updates. Im [Änderungsprotokoll](https://github.com/pioneerdotai/pioneer/releases) seht ihr, was neu ist.

## Installation

### Desktop-App für macOS, Windows und Linux

Ladet Pioneer für euren Rechner herunter.

<table>
  <tr><th>Plattform</th><th>Intel / AMD (x64)</th><th>ARM64</th></tr>
  <tr><td><strong>macOS</strong></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-x86_64.dmg">DMG</a></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-aarch64.dmg">DMG</a></td></tr>
  <tr><td><strong>Windows</strong></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-x86_64.msi">MSI</a> · <a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-x86_64.exe">EXE</a></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-aarch64.msi">MSI</a> · <a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-aarch64.exe">EXE</a></td></tr>
  <tr><td><strong>Linux</strong></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/pioneer-linux-x86_64.AppImage">AppImage</a></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/pioneer-linux-aarch64.AppImage">AppImage</a></td></tr>
</table>

Den Download findet ihr auch auf [getpioneer.dev](https://getpioneer.dev/download). Eine Übersicht über die Versionen gibt es unter [GitHub Releases](https://github.com/pioneerdotai/pioneer/releases).

#### Nach dem Download

1. Öffnet Pioneer und wählt **Start local gateway** oder verbindet euch mit einem Gateway, auf das ihr bereits Zugriff habt.
2. Wählt einen Arbeitsbereich und verbindet einen Modellanbieter oder eine unterstützte Agenten-Laufzeit.
3. Startet einen Thread. Ladet andere ein, wenn ihr zusammenarbeiten wollt.

[Desktop-App installieren](https://docs.getpioneer.dev/getting-started/installation#local-desktop-install) · [Schnellstart](https://docs.getpioneer.dev/getting-started/quickstart)

### Entferntes Gateway

Wenn ihr in Pioneer Desktop **Start local gateway** gewählt habt, ist das Gateway auf diesem Rechner bereits installiert. Überspringt diesen Abschnitt.

Führt das Installationsprogramm auf dem Rechner aus, der euer Gateway hosten soll. Es installiert den Befehl `pioneer` und richtet das Gateway als Dienst für den aktuellen Benutzer ein.

**macOS und Linux**

```bash
curl -fsSL https://getpioneer.dev/install.sh | bash
```

**Windows PowerShell**

```powershell
iwr -useb https://getpioneer.dev/install.ps1 | iex
```

Prüft den Dienst auf dem Gateway-Rechner mit `pioneer status`. Wählt in Pioneer Desktop **Connect remote** und gebt die Gateway-Adresse und einen Aktivierungscode für das Gerät ein. Wenn jemand bereits ein Gateway für euch betreibt, bittet die Person um eine Einladung.

[Entferntes Gateway installieren](https://docs.getpioneer.dev/getting-started/installation#remote-gateway-install) · [Fernzugriff](https://docs.getpioneer.dev/desktop/remote-access)

## Community und Support

- Folgt [@usepioneerai](https://x.com/usepioneerai) für Neuigkeiten zum Projekt.
- Meldet Fehler in [GitHub Issues](https://github.com/pioneerdotai/pioneer/issues), schlagt neue Funktionen unter [Ideas](https://github.com/pioneerdotai/pioneer/discussions/categories/ideas) vor oder stellt Fragen unter [Q&A](https://github.com/pioneerdotai/pioneer/discussions/categories/q-a).
- Wenn ihr Pioneer nutzt, [gebt dem Repository einen Stern](https://github.com/pioneerdotai/pioneer).

## Dokumentation

- [Installation](https://docs.getpioneer.dev/getting-started/installation) und [erster Start](https://docs.getpioneer.dev/getting-started/quickstart)
- [Fernzugriff](https://docs.getpioneer.dev/desktop/remote-access) und [Einrichtung auf Mobilgeräten](https://docs.getpioneer.dev/mobile/overview)
- [Berechtigungsmodi](https://docs.getpioneer.dev/getting-started/permissions)
- [Modelle und externe Agenten anbinden](https://docs.getpioneer.dev/providers/overview)
- [Pioneer-Apps installieren](https://docs.getpioneer.dev/apps/installing), [MCP-Werkzeuge anbinden](https://docs.getpioneer.dev/mcp/connecting) und [Skills installieren](https://docs.getpioneer.dev/skills/installing)

[Zur vollständigen Dokumentation](https://docs.getpioneer.dev)

## Mitwirken

Unsere Kapazitäten für die Prüfung und Pflege von Beiträgen sind begrenzt. Beschränkt einen Pull Request zur Fehlerbehebung auf ein einzelnes Problem. Wenn ihr eine neue Funktion beitragen wollt, eröffnet zuerst eine Diskussion in der [Kategorie Ideas in GitHub Discussions](https://github.com/pioneerdotai/pioneer/discussions/categories/ideas) und einigt euch mit dem Projektteam auf das Vorgehen, bevor ihr einen Pull Request eröffnet.

- Lest [CONTRIBUTING.md](./CONTRIBUTING.md), bevor ihr einen Fehler meldet oder einen Pull Request eröffnet.
- Schlagt neue Funktionen unter [Ideas](https://github.com/pioneerdotai/pioneer/discussions/categories/ideas) vor.
- Die [Anleitung zur Entwicklungsumgebung](https://docs.getpioneer.dev/contributing#run-pioneer-locally) erklärt, wie ihr Pioneer aus dem Quellcode startet. In der [Architekturübersicht](https://docs.getpioneer.dev/architecture/overview) steht, wie Gateway und Clients zusammenspielen.

## Sicherheit

Meldet Sicherheitslücken vertraulich an [security@getpioneer.dev](mailto:security@getpioneer.dev). Welche Angaben wir brauchen, steht in den [Sicherheitsrichtlinien](./SECURITY.md).

## Datenschutz
Unter [Datenschutz und Telemetrie](https://docs.getpioneer.dev/getting-started/privacy-and-telemetry) steht, welche Daten Pioneer sendet und wie ihr die Telemetrie vor der Installation oder in den Einstellungen von Pioneer Desktop abschaltet.

## Lizenz

Der Quellcode in diesem Repository steht unter der [MIT-Lizenz](./LICENSE).
