# Pioneer App SDK

The public npm package is `@pioneercompany/app-sdk`. The examples use version `0.7.0`, which has two entry points with TypeScript declarations. The Node entry supports Node.js 22 and later. The browser entry works with plain JavaScript or a frontend framework.

| Entry point | Runs in | Use it for |
| --- | --- | --- |
| `@pioneercompany/app-sdk/client` | Browser view | Scoped URLs, native theme and language, profiles, and Desktop view actions. |
| `@pioneercompany/app-sdk/server` | Node backend | Bootstrap loading, execution and user authentication, rendering, and host PTYs. |

```bash
npm install --save-exact @pioneercompany/app-sdk@0.7.0
```

With Bun, use `bun add --exact @pioneercompany/app-sdk@0.7.0`. You can install the package from the public npm registry without a token. Commit the lockfile. Change earlier `@pioneer/app-sdk` imports to the corresponding `@pioneercompany/app-sdk/client` or `@pioneercompany/app-sdk/server` entry.

```ts
// Browser module
import { connectApp } from '@pioneercompany/app-sdk/client';

// Node module
import { createAppServerContext } from '@pioneercompany/app-sdk/server';
```

Import one of the two entry points above. Each ships in ESM and CommonJS. Give your bundler separate client and server entries so the browser build omits Node modules and bootstrap material. Put backend configuration in code that runs only on the server.

## Find a method

| What you want to do | Reference |
| --- | --- |
| Discuss a selected record from the App’s sidebar or expanded view | [App context and thread selection](https://docs.getpioneer.dev/develop-apps/client-sdk#bring-the-current-screen-into-a-thread) |
| Load data for a view, follow the user’s theme and language, or look up a profile | [Client SDK](https://docs.getpioneer.dev/develop-apps/client-sdk) |
| Identify a caller or authenticate a readiness probe | [Server SDK](https://docs.getpioneer.dev/develop-apps/server-sdk#authenticate-readiness) |
| Generate a PNG or PDF, run a host terminal, or recover its output | [Host API methods](https://docs.getpioneer.dev/develop-apps/host-api) |

## Choose a backend

The runtime manifest also supports Python, native Linux executables, and WebAssembly. The published SDK targets browser JavaScript and Node backends. For another backend, use the [raw Python track](https://docs.getpioneer.dev/develop-apps/first-app-python), the [raw TypeScript track](https://docs.getpioneer.dev/develop-apps/first-app-typescript), or [Native and WebAssembly](https://docs.getpioneer.dev/develop-apps/other-runtimes). You can still bundle the browser entry regardless of the backend environment.

## Check the Gateway and Desktop together

The SDK and Pioneer release on separate schedules. For Host API calls, read `app.host.capabilities` after opening the server context. For native view actions, handle SDK rejection codes on Desktop versions that may lack a bridge method. The `host.pty` capability alone does not distinguish an older host that only supports snapshot reads from a host that supports streams. Test the actual operations your App needs through the installed-view workflow. See [Desktop and Mobile support](https://docs.getpioneer.dev/develop-apps/client-sdk#desktop-and-mobile-support) for native bridge availability.

- See [Client SDK](https://docs.getpioneer.dev/develop-apps/client-sdk) for the browser API and [Server SDK](https://docs.getpioneer.dev/develop-apps/server-sdk) for backend authentication and lifecycle.
- The SDK 0.7.0 README documents the public API, including PNG and PDF rendering. [SDK 0.7.0 README](https://github.com/pioneerdotai/pioneer-app-sdk-ts/blob/v0.7.0/README.md) · [npm package](https://www.npmjs.com/package/@pioneercompany/app-sdk/v/0.7.0) · [SDK source](https://github.com/pioneerdotai/pioneer-app-sdk-ts)

## SDK releases and App releases

Pioneer maintainers publish the SDK to npm from the source repository's version tag workflow. A stable tag such as `v0.7.0` must match `package.json`. GitHub Actions builds both formats and uses npm Trusted Publishing. The workflows and one-time trust setup are described in the [SDK publishing guide](https://github.com/pioneerdotai/pioneer-app-sdk-ts/blob/main/docs/publishing.md).

Apps that consume the SDK release their own archive and manifest version with [PAS](https://docs.getpioneer.dev/develop-apps/pas). Updating the SDK dependency in an App takes effect for users after you publish and they install a new App release.
