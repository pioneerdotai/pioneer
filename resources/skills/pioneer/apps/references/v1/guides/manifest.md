# App manifest

Keep `app.json` at the package root. Build a manifest in the [Next.js lesson](https://docs.getpioneer.dev/develop-apps/first-app) and add paths for the view, tools and skill as you implement them. Gateway parses strict JSON. Fields are case-sensitive, duplicate keys and unknown fields fail validation, and an optional field can usually be omitted entirely. Passing `null` does not stand in for omission.

## Required fields

| Field | Type | Rules |
| --- | --- | --- |
| `slug` | string | Stable package key. Up to 64 characters, using lowercase ASCII letters, digits, and single hyphens between nonempty segments. Keep it across updates. Registry slugs are shared across developers. |
| `name` | string | Display name, up to 80 characters. |
| `version` | string | Semantic version such as `1.2.0`. Gateway allows up to 256 characters. Registry limits it to 128 bytes and has additional ordering rules for [publishing updates](https://docs.getpioneer.dev/develop-apps/publishing#publish-an-update). |
| `shortDescription` | string | Short listing text, up to 240 characters. |
| `icon` | object | Both `light` and `dark` must point to local images. They can select the same file. |
| `developer` | object | `name` is required and has a 120-character limit. Optional `logo` has the same structure as `icon`. Optional `url` is HTTPS. |

Manifest strings must contain a non-whitespace character. Gateway and Registry decode artwork as PNG, JPEG, or WebP. Use regular files, each at most 256 KiB and at most 1024 pixels on either axis. The contents must decode to valid artwork.

## Optional fields

| Field | Type | Rules |
| --- | --- | --- |
| `longDescription` | string | Longer listing text, up to 16,000 characters. Some client projections show a shorter description. |
| `composerIcon` | object | `light` and `dark` local image paths. When omitted, the App icon is used for the composer artwork. |
| `license` | string | License text or identifier. Gateway allows up to 256 characters. Registry allows up to 128. |
| `categories` | string array | Distinct entries from `development`, `productivity`, `communication`, `education`, `finance`, and `utilities`. The array parser caps length at eight. |
| `websiteURL`, `supportURL`, `privacyPolicyURL`, `termsOfServiceURL`, `repositoryURL` | string | HTTPS URLs with a host, up to 2,048 characters in Gateway. This also applies to `developer.url`. For URL fields it projects, Registry requires a domain name and a 2,048-byte limit and rejects userinfo and fragments. `repositoryURL` is used by Gateway and is absent from the Registry publication projection. |
| `skills` | string | Relative path to the directory holding skill folders. See [Todo skill and MCP configuration](https://docs.getpioneer.dev/develop-apps/agent-tools#wire-todo-into-pioneer). |
| `mcp` | object | Required `config` path to the MCP JSON document and optional `include` array of up to 256 selected files or directories. See [Agent tools and skills](https://docs.getpioneer.dev/develop-apps/agent-tools). |
| `locales` | object | From one to 64 language tags mapped to translation JSON files. Keys must stay unique after language-tag canonicalization. |
| `defaultLocale` | string | Locale fallback. Required when `locales` is present and must name a declared locale. |
| `resources` | object | Optional [managed PostgreSQL and KiviDB connections](https://docs.getpioneer.dev/develop-apps/storage#managed-databases). Requires a managed runtime when services are requested. |
| `runtime` | object | Managed backend definition. Required for an App with a `ui` or a Pioneer runtime MCP endpoint. |
| `ui` | object | Entry point for the App view. Contains one required field, `path`. |

App context is supplied when a user shares a selection from the running view. There is no manifest field for its label, data, or destination thread. See [Attach a selection to a draft](https://docs.getpioneer.dev/develop-apps/client-sdk#bring-the-current-screen-into-a-thread).

### Localize the listing

In the project’s `app.json`, add `locales` and `defaultLocale` to the existing top-level object. Keep the existing fields.

```json
{
  "defaultLocale": "en",
  "locales": {
    "en": "locales/en.json",
    "pt-BR": "locales/pt-BR.json"
  }
}
```

From the project root, run `mkdir -p locales`. Create both files declared in the manifest. The English file supplies the default listing.

```json locales/en.json
{
  "name": "Todo"
}
```

Save the Brazilian Portuguese translation as `locales/pt-BR.json`.

```json
{
  "name": "Tarefas",
  "shortDescription": "Organize suas tarefas pessoais no Pioneer."
}
```

For a Dev App, keep both files in the project when registering or refreshing it. When [staging your release](https://docs.getpioneer.dev/develop-apps/packaging#stage-the-todo-release), copy the declared locale files into the archive at the same relative paths.

Each translation may contain `name`, `shortDescription`, and `longDescription` with the same limits as their top-level counterparts. Missing fields fall back individually. The order is exact locale, base language, default locale, and finally the top-level value. This translates catalog text. [Client SDK language](https://docs.getpioneer.dev/develop-apps/client-sdk#theme-and-language) lets your browser view translate its interface.

## Runtime and UI

```json
{
  "runtime": {
    "environment": "node",
    "cwd": "runtime",
    "command": ["node", "/app/runtime/server.mjs"],
    "port": 3000,
    "readiness": { "path": "/healthz" }
  },
  "ui": { "path": "/" }
}
```

| Field | Rules |
| --- | --- |
| `runtime.environment` | `node`, `python`, `native`, or `wasm`. Gateway selects the corresponding [runtime image](https://docs.getpioneer.dev/architecture/apps/runtime#guest-environment). |
| `runtime.cwd` | Relative path to a directory mounted under `/app`. The process starts in that directory. |
| `runtime.command` | Executable and arguments as an array of 1 to 128 nonempty strings. There is no shell expansion. Use a packaged executable for `native`. The first entry may be `./program`, `/app/path/program`, or `/payload/program` when you supply an executable at that location. Package executables need owner read and execute bits. |
| `runtime.port` | Integer from 1 to 65535. Match the backend's listening port. Prefer an unprivileged port. Bind to `0.0.0.0` inside the sandbox, so the Gateway forwarding port can reach it. |
| `runtime.readiness.path` | Gateway sends an authenticated GET here before routing traffic. See [Readiness](https://docs.getpioneer.dev/develop-apps/server-sdk#authenticate-readiness). |
| `runtime.artifacts` | Optional map keyed by `linux/amd64` and/or `linux/arm64`. Each entry has a package-relative directory `path` and a lowercase 64-hex `sha256` of the canonical member snapshot. A nonempty map must include the selected Linux architecture. |
| `ui.path` | First path requested on the backend, scoped to the view grant. `/` is convenient for a single-page view. |

Readiness and UI paths start with `/`, are at most 2,048 bytes, and reject queries, fragments, percent escapes, backslashes, consecutive slashes, control characters, and `.` or `..` path segments. Use a distinct readiness path. Put environment-specific values in backend configuration and leave infrastructure paths to Gateway.

The runtime working directory and artifact directories must be disjoint, including their descendants. Use a common runtime tree for portable code and `/payload` only for per-architecture files. Read [Package architecture-specific files](https://docs.getpioneer.dev/develop-apps/packaging#package-architecture-specific-files) for how to compute the digest and preserve modes.

## How paths select files

Use slash-separated package-relative paths. A single leading `./` and a trailing slash are normalized. Empty segments, absolute paths, `..`, `.`, colons, backslashes, and NULs are rejected. The App manifest, images, translations, skills tree, MCP config and includes select package files. For releases, Gateway adds the whole working tree at `runtime.cwd` and the declared artifact trees.

Only selected paths and their directory ancestors belong in the archive. A file under a selected directory is included even if it is ignored by Git. Stage an explicit release tree so secrets, dependency caches, and development data do not enter a selected directory. A Dev App watches authoring inputs and skips release-only runtime trees unless selected for another purpose. See [Package selection](https://docs.getpioneer.dev/architecture/apps/installation#package-selection) for validation and update behavior.

The field parser and selection rules are implemented in [manifest.rs](https://github.com/pioneerdotai/pioneer/blob/main/crates/apps/src/manifest.rs), [runtime.rs](https://github.com/pioneerdotai/pioneer/blob/main/crates/apps/src/runtime.rs), and [selection.rs](https://github.com/pioneerdotai/pioneer/blob/main/crates/apps/src/selection.rs).
