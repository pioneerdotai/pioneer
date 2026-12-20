<p align="center">
  <img src="assets/pioneer.png" alt="Pioneer" width="50">
</p>

<h1 align="center">Pioneer — Des espaces pour les personnes et les agents IA</h1>

<p align="center">
    <a href="https://github.com/pioneerdotai/pioneer/commits/main/"><img src="https://img.shields.io/github/last-commit/pioneerdotai/pioneer/main" alt="Dernier commit sur main"></a>
    <a href="https://github.com/pioneerdotai/pioneer/graphs/commit-activity"><img src="https://img.shields.io/github/commit-activity/m/pioneerdotai/pioneer" alt="Commits par mois"></a>
    <a href="https://github.com/pioneerdotai/pioneer/pulls?q=is%3Apr+is%3Amerged"><img src="https://img.shields.io/github/issues-search/pioneerdotai/pioneer?query=is%3Apr%20is%3Amerged&amp;label=merged%20PRs" alt="Pull requests fusionnées"></a>
    <a href="./LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="Licence MIT"></a>
</p>

<p align="center">
  <a href="README.md">English</a> · <a href="README.de.md">Deutsch</a> · <a href="README.es.md">Español</a> · <a href="README.fr.md">Français</a> · <a href="README.ru.md">Русский</a> · <a href="README.hi.md">हिन्दी</a> · <a href="README.ja.md">日本語</a> · <a href="README.zh-CN.md">简体中文</a>
</p>

<h2 align="center">Un environnement de travail partagé où les personnes et les agents collaborent en s'appuyant sur le même contexte.</h2>

<p align="center">
Dans Pioneer, les agents interviennent là où vous discutez du travail. Échangez dans un fil, confiez une tâche à un agent et examinez le résultat dans la même conversation. Vous pouvez utiliser Pioneer seul, en équipe ou en famille.
</p>
<p align="center">
Utilisez les agents intégrés de Pioneer ou connectez Claude Code, Codex, OpenCode et d'autres agents compatibles. Pioneer coordonne leurs tâches et leur fournit le contexte et les outils dont ils ont besoin. Vous pouvez l'exécuter sur votre ordinateur ou sur un serveur que vous administrez.
</p>

<p align="center">
  <a href="https://github.com/pioneerdotai/pioneer/releases">Télécharger</a>
  ·
  <a href="https://docs.getpioneer.dev/getting-started/installation">Installation</a>
  ·
  <a href="https://docs.getpioneer.dev/getting-started/quickstart">Démarrage rapide</a>
  ·
  <a href="https://docs.getpioneer.dev">Documentation</a>
</p>

## Ce que vous pouvez faire

- **Enquêter ensemble sur un bug.** Lorsque Sentry ou un autre service de surveillance envoie une alerte par webhook, Pioneer lance un agent pour enquêter. L'agent examine les logs et le code, puis publie ses conclusions et une proposition de correctif dans le fil de l'équipe. Discutez du rapport, convenez ensemble du correctif et demandez à l'agent de l'appliquer.
- **Préparer un lancement.** Discutez du public visé et de ce que vous pouvez livrer. Demandez aux agents d'étudier la concurrence et de rédiger une première version des textes, puis donnez-leur vos retours dans le fil. Travaillez avec votre équipe et les agents dans les applications Pioneer que vous avez installées. Esquissez le lancement sur un tableau blanc dans Spaces ou préparez une présentation dans Slides pour que chacun puisse consulter le plan et donner son avis.
- **Revenir sur une décision.** Demandez pourquoi vous avez retenu une approche. Un agent peut rechercher les échanges précédents et s'appuyer sur les messages pertinents et les fichiers associés pour répondre.
- **Préparer un voyage en famille.** Discutez des dates et des destinations dans un fil familial. Demandez à un agent de comparer les vols et les hôtels en tenant compte de vos préférences enregistrées, puis examinez les options ensemble. Quand vous avez choisi, demandez-lui d'acheter les billets et de réserver un hôtel. Il peut se servir de ses outils, notamment du contrôle de l'ordinateur, pour faire les réservations sur les sites concernés.

## Fonctionnalités

<table>
<tr>
<td width="100%" valign="middle">

### Travailler avec des agents

Invitez votre équipe ou votre famille dans un espace de travail partagé. Discutez en mode **Chat**, utilisez **Ask** pour une réponse rapide ou passez à **Agent** si la tâche demande des outils. La conversation peut continuer pendant que l'agent travaille en arrière-plan. Il renvoie le résultat dans le même fil pour que vous puissiez l'examiner ensemble.

[Guide d'utilisation](https://docs.getpioneer.dev/desktop/account-and-collaboration) · [Modes de conversation](https://docs.getpioneer.dev/desktop/threads) · [Architecture](https://docs.getpioneer.dev/architecture/identity-and-authorization)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Appels, dictée, texte

Écrivez ou dictez des messages dans les fils. Quand un sujet mérite d’être discuté en groupe, lancez ou rejoignez un appel de groupe en audio ou en vidéo dans le même fil.

[Guide d'utilisation](https://docs.getpioneer.dev/desktop/voice-and-calls) · [Architecture](https://docs.getpioneer.dev/architecture/calls)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Applications

Configurez Pioneer à votre façon. Installez les applications dont vous avez besoin et ouvrez-les dans Pioneer. Travaillez seul ou avec un agent. Vous pouvez aussi faire intervenir des agents lorsque vous travaillez en équipe ou en famille. Organisez par exemple un voyage à plusieurs dans Sheets et demandez à un agent de comparer les coûts. Ou préparez une présentation en équipe dans Slides et faites ébaucher quelques diapositives par un agent, puis relisez-les ensemble.

[Guide d'utilisation](https://docs.getpioneer.dev/apps/overview) · [Architecture](https://docs.getpioneer.dev/architecture/apps/capabilities) · [Créer votre propre application Pioneer](https://docs.getpioneer.dev/apps/developing)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Flux de travail

Décrivez les étapes à suivre dans un fil de discussion et demandez à un agent de les enregistrer sous forme de flux de travail. Par exemple, confiez à un agent le soin de relever les tâches dans vos notes de réunion et à un autre de préparer un e-mail de suivi. Si une tâche n'est attribuée à personne, le flux peut s'interrompre avant la rédaction de l'e-mail pour vous demander qui s'en chargera. Après chaque réunion, relancez le même flux avec vos nouvelles notes et vérifiez chaque étape dans le fil.

[Guide d'utilisation](https://docs.getpioneer.dev/workflows/overview) · [Essayer votre premier flux de travail](https://docs.getpioneer.dev/workflows/first-workflow) · [Architecture](https://docs.getpioneer.dev/architecture/workflows/overview)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Agents et délégation

Confiez une tâche récurrente à un agent que vous avez nommé. Pour un travail plus important, il peut en déléguer une partie à des sous-agents. Ouvrez leurs fiches de tâches pour voir où ils en sont. Quand un résultat est à examiner, vous pouvez l'accepter ou demander au même sous-agent de le retravailler.

[Guide d'utilisation](https://docs.getpioneer.dev/tasks/automation) · [Architecture](https://docs.getpioneer.dev/architecture/tasks)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Tâches planifiées et déclencheurs

Recevez une synthèse de recherche chaque lundi ou lancez une tâche dès qu'une autre se termine. Un webhook peut lancer une tâche quand un autre service signale un événement. Envoyez le résultat dans un fil ou dans votre boîte de réception des tâches.

[Guide d'utilisation](https://docs.getpioneer.dev/tasks/scheduling) · [Architecture](https://docs.getpioneer.dev/architecture/tasks)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### S'appuyer sur un contexte partagé

Demandez pourquoi vous avez pris une décision et laissez l'agent retrouver la discussion d'origine et les fichiers associés. Enregistrez les règles d'un projet ou vos préférences dans la mémoire pour les réutiliser lors de tâches ultérieures. Les agents récupèrent les éléments utiles dans les fils auxquels ils ont accès. Votre historique et votre mémoire restent dans Pioneer lorsque vous changez de fournisseur de modèles.

[Guide d'utilisation](https://docs.getpioneer.dev/desktop/memory) · [Architecture](https://docs.getpioneer.dev/architecture/thread-episodic-context) · [Architecture de la mémoire](https://docs.getpioneer.dev/architecture/memory)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Modèles et environnements d'exécution des agents

Pour accéder aux modèles par API, connectez un fournisseur comme Anthropic, OpenAI, Gemini ou OpenRouter, ou exécutez un modèle avec Ollama. Vous pouvez aussi utiliser Claude Code, Codex ou OpenCode installés sur la machine qui héberge la passerelle.

[Guide d'utilisation](https://docs.getpioneer.dev/providers/overview) · [Architecture](https://docs.getpioneer.dev/architecture/cli-runtime) · [Architecture des fournisseurs](https://docs.getpioneer.dev/architecture/providers)

</td>
</tr>
<tr>
<td width="100%" valign="middle">

### Passerelles locales et distantes

Démarrez une passerelle sur votre ordinateur pour travailler sur vos fichiers locaux. Sur un serveur, elle peut continuer à exécuter vos tâches planifiées quand votre ordinateur portable est fermé. Chaque machine a ses propres fichiers et paramètres. Passez d'une passerelle à l'autre depuis la même application de bureau.

[Guide d'utilisation](https://docs.getpioneer.dev/desktop/remote-access) · [Architecture](https://docs.getpioneer.dev/architecture/gateway)

</td>
</tr>
</table>

### Ce que Pioneer propose aussi

- **[Fichiers et pièces jointes](https://docs.getpioneer.dev/desktop/artifacts)** : joignez un fichier ou une image de votre ordinateur, ou réutilisez un rapport produit lors d'une tâche précédente. Vous pouvez prévisualiser les fichiers pris en charge et télécharger les originaux.
- **[HTML interactif](https://docs.getpioneer.dev/desktop/tools)** : demandez à un agent une calculatrice ou une liste filtrable à utiliser dans la conversation. Vous pourrez rouvrir ou télécharger le résultat enregistré.
- **[Comptes et appareils](https://docs.getpioneer.dev/desktop/account-and-collaboration)** : utilisez le même compte de passerelle sur plusieurs appareils. Consultez les sessions actives et révoquez l'accès d'un appareil que vous n'utilisez plus.
- **[Contrôle de l'ordinateur](https://docs.getpioneer.dev/desktop/tools)** : demandez à un agent de manipuler une application graphique sur la machine qui héberge la passerelle. Celle-ci doit prendre en charge le contrôle de l'ordinateur et disposer d'une session de bureau compatible.
- **[Autorisations](https://docs.getpioneer.dev/getting-started/permissions)** : choisissez Supervised pour vérifier les actions ou passez à Auto-accept edits ou Full access si la tâche le demande.
- **[Clés et secrets](https://docs.getpioneer.dev/providers/overview)** : configurez l'accès aux modèles et à MCP dans les paramètres de connexion correspondants. La passerelle conserve les clés d'API et les secrets MCP dans son magasin de clés.
- **[Intégrations MCP](https://docs.getpioneer.dev/mcp/connecting)** : configurez chaque intégration une fois dans Pioneer. Codex, Claude Code, OpenCode et les autres agents compatibles pourront l'utiliser automatiquement au besoin.
- **[Skills](https://docs.getpioneer.dev/skills/installing)** : installez un skill une fois dans Pioneer. Lorsque vous l'utilisez dans une tâche, Pioneer le configure automatiquement pour l'agent compatible avec lequel vous travaillez, par exemple Codex, Claude Code ou OpenCode.
- **[Plugins](https://docs.getpioneer.dev/plugins/overview)** : utilisez les plugins de la communauté qui suivent la [spécification Agent Plugins](https://github.com/agentplugins/agent-plugins-spec). Installez chaque plugin une fois dans Pioneer et sélectionnez-le au besoin. Pioneer met les skills et outils du plugin à la disposition de l'agent compatible qui exécute la tâche.
- **Et plus encore** : nous publions régulièrement des mises à jour. Suivez le [journal des modifications](https://github.com/pioneerdotai/pioneer/releases) pour découvrir les nouveautés.

## Installation

### Application de bureau pour macOS, Windows et Linux

Téléchargez Pioneer pour votre ordinateur.

<table>
  <tr><th>Plateforme</th><th>Intel / AMD (x64)</th><th>ARM64</th></tr>
  <tr><td><strong>macOS</strong></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-x86_64.dmg">DMG</a></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-aarch64.dmg">DMG</a></td></tr>
  <tr><td><strong>Windows</strong></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-x86_64.msi">MSI</a> · <a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-x86_64.exe">EXE</a></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-aarch64.msi">MSI</a> · <a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/Pioneer-aarch64.exe">EXE</a></td></tr>
  <tr><td><strong>Linux</strong></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/pioneer-linux-x86_64.AppImage">AppImage</a></td><td><a href="https://github.com/pioneerdotai/pioneer/releases/latest/download/pioneer-linux-aarch64.AppImage">AppImage</a></td></tr>
</table>

Vous pouvez aussi télécharger Pioneer sur [getpioneer.dev](https://getpioneer.dev/download) ou consulter les versions publiées dans [GitHub Releases](https://github.com/pioneerdotai/pioneer/releases).

#### Après le téléchargement

1. Ouvrez Pioneer et choisissez **Start local gateway**, ou connectez-vous à une passerelle à laquelle vous avez déjà accès.
2. Sélectionnez un espace de travail et connectez un fournisseur de modèles ou un environnement d'exécution d'agents compatible.
3. Ouvrez un fil. Invitez d'autres personnes si vous souhaitez travailler ensemble.

[Installer l'application de bureau](https://docs.getpioneer.dev/getting-started/installation#local-desktop-install) · [Démarrage rapide](https://docs.getpioneer.dev/getting-started/quickstart)

### Passerelle distante

Si vous avez choisi **Start local gateway** dans Pioneer Desktop, la passerelle est déjà installée sur cet ordinateur. Vous pouvez passer directement à la suite.

Exécutez le programme d'installation sur la machine qui hébergera votre passerelle. Il installe la commande `pioneer` et configure la passerelle comme service pour l'utilisateur actuel.

**macOS et Linux**

```bash
curl -fsSL https://getpioneer.dev/install.sh | bash
```

**Windows PowerShell**

```powershell
iwr -useb https://getpioneer.dev/install.ps1 | iex
```

Exécutez `pioneer status` sur la machine qui héberge la passerelle pour vérifier l'état du service. Dans Pioneer Desktop, choisissez **Connect remote**, puis saisissez l'adresse de la passerelle et un code d'activation de l'appareil. Si quelqu'un héberge déjà une passerelle pour vous, demandez-lui une invitation.

[Installer une passerelle distante](https://docs.getpioneer.dev/getting-started/installation#remote-gateway-install) · [Accès à distance](https://docs.getpioneer.dev/desktop/remote-access)

## Communauté et assistance

- Suivez [@usepioneerai](https://x.com/usepioneerai) pour vous tenir au courant de l'actualité du projet.
- Signalez les bugs dans [GitHub Issues](https://github.com/pioneerdotai/pioneer/issues), proposez des fonctionnalités dans [Ideas](https://github.com/pioneerdotai/pioneer/discussions/categories/ideas) ou demandez de l'aide dans [Q&A](https://github.com/pioneerdotai/pioneer/discussions/categories/q-a).
- Si vous utilisez Pioneer, [ajoutez une étoile au dépôt](https://github.com/pioneerdotai/pioneer).

## Documentation

- [Installation](https://docs.getpioneer.dev/getting-started/installation) et [premier lancement](https://docs.getpioneer.dev/getting-started/quickstart)
- [Accès à distance](https://docs.getpioneer.dev/desktop/remote-access) et [configuration sur mobile](https://docs.getpioneer.dev/mobile/overview)
- [Modes d'autorisation](https://docs.getpioneer.dev/getting-started/permissions)
- [Connecter des modèles et des agents externes](https://docs.getpioneer.dev/providers/overview)
- [Installer des applications Pioneer](https://docs.getpioneer.dev/apps/installing), [connecter des outils MCP](https://docs.getpioneer.dev/mcp/connecting) et [installer des skills](https://docs.getpioneer.dev/skills/installing)

[Toute la documentation](https://docs.getpioneer.dev)

## Contribuer

Nous avons des moyens limités pour examiner et maintenir les contributions. Gardez chaque pull request de correction centrée sur un seul problème. Pour proposer une nouvelle fonctionnalité, ouvrez une discussion dans la [catégorie Ideas de GitHub Discussions](https://github.com/pioneerdotai/pioneer/discussions/categories/ideas) et convenez de l'approche avec l'équipe de maintenance avant d'ouvrir une pull request.

- Lisez [CONTRIBUTING.md](./CONTRIBUTING.md) avant de signaler un bug ou d'ouvrir une pull request.
- Proposez de nouvelles fonctionnalités dans [Ideas](https://github.com/pioneerdotai/pioneer/discussions/categories/ideas).
- Pour lancer Pioneer depuis les sources, suivez le [guide de configuration de l'environnement de développement](https://docs.getpioneer.dev/contributing#run-pioneer-locally). La [présentation de l'architecture](https://docs.getpioneer.dev/architecture/overview) explique comment la passerelle et les clients fonctionnent ensemble.

## Sécurité

Signalez les vulnérabilités en privé à [security@getpioneer.dev](mailto:security@getpioneer.dev). La [politique de sécurité](./SECURITY.md) précise les informations à fournir.

## Confidentialité
La page [Confidentialité et télémétrie](https://docs.getpioneer.dev/getting-started/privacy-and-telemetry) indique les données que Pioneer envoie et comment désactiver la télémétrie avant l'installation ou dans les paramètres de Pioneer Desktop.

## Licence

Le code source de ce dépôt est distribué sous [licence MIT](./LICENSE).
