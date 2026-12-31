# Server SDK

Create one server context for the process. Call [`await app.resources()`](https://docs.getpioneer.dev/develop-apps/storage#managed-databases) for the PostgreSQL and KiviDB services requested in the manifest. It supplies the execution ID, the App's data directory, request authentication, and access to enabled Host API capabilities. Start your HTTP server after initialization. Use the [Next.js lesson](https://docs.getpioneer.dev/develop-apps/first-app) to add the context to `runtime/server.mjs`. The [raw execution contract](https://docs.getpioneer.dev/protocol/apps/host#execution-bootstrap) is available to other runtimes.

```ts
import {
  createAppServerContext,
  nodeRequestHeaders,
  PioneerError,
} from '@pioneercompany/app-sdk/server';

const app = await createAppServerContext();
```

## Load the bootstrap

| Mode | Bootstrap | Data directory |
| --- | --- | --- |
| Managed | Gateway sets `PIONEER_BOOTSTRAP` to `/pioneer/bootstrap.json` in the sandbox. The SDK validates the file. | Gateway sets `APP_DATA=/data`. |
| Dev App | With `NODE_ENV=development` and no explicit bootstrap or path, the SDK reads `credential.json` from the current directory. Obtain it from [pioneer dev app add](https://docs.getpioneer.dev/develop-apps/local-development). | Defaults to the absolute path of `.pioneer-data` under the current directory. |
| Explicit configuration | Use `bootstrap` for a credential object or `bootstrapPath` for an absolute file path. | Set `appData` or `APP_DATA` to an absolute path. Provide it explicitly when using a custom bootstrap configuration. |

If you supply `bootstrap`, the SDK skips file loading. Otherwise the SDK reads `bootstrapPath` or `PIONEER_BOOTSTRAP`. It accepts a regular JSON file up to 16 KiB. An invalid data directory produces `sdk.invalid_app_data`; missing development credentials produce `sdk.dev_credentials_missing`. Fix startup configuration before accepting traffic. Keep the bootstrap and its credentials out of browser configuration, response payloads, archives, logs, and diagnostics.

Read `app.execution.id`, `app.appData`, and `app.host.capabilities` from the returned context. The SDK keeps the credentials private. A bootstrap with `host_api: null` in managed mode gives an empty capability list. [Host API methods](https://docs.getpioneer.dev/develop-apps/host-api) describes the arguments, results, and lifetime of every render and terminal operation.

## Authenticate readiness

Use `authenticateServiceRequest` on the request to your manifest's readiness path.

```ts
import type { IncomingMessage, ServerResponse } from 'node:http';

function readiness(req: IncomingMessage, res: ServerResponse) {
  try {
    app.authenticateServiceRequest(nodeRequestHeaders(req));
  } catch {
    res.writeHead(401).end();
    return;
  }
  // Serve this success path after loading storage and other required resources.
  res.writeHead(204).end();
}
```

`authenticateServiceRequest(headers)` returns `void` on success and throws `sdk.unauthorized` for a missing, duplicate, or incorrect execution credential. This check also works on requests that carry no user ID.

Gateway requires a successful readiness response with its `pioneer-app-execution-credential` and a `401` or `403` without it for managed Apps. Mount the route before any catch-all HTML handler. Return success only when the server can handle App traffic. Log the failing startup stage if initialization fails and let the process exit.

## Authenticate the viewer

`authenticateRequest(headers)` checks the same execution credential and verifies the user ID Gateway sent. Use the resulting `user.id` to resolve ownership and permissions in your App. The ID is stable across that user's login sessions. Gateway admits workspace access. Your backend decides who can read or mutate a record inside the App.

```ts
function userFor(req: IncomingMessage, res: ServerResponse) {
  try {
    return app.authenticateRequest(nodeRequestHeaders(req)).user;
  } catch (error) {
    if (error instanceof PioneerError) {
      res.writeHead(error.code === 'sdk.user_missing' ? 403 : 401).end();
      return;
    }
    throw error;
  }
}
```

For Node use `nodeRequestHeaders(req)`, which detects duplicates using `rawHeaders`. Other server frameworks can supply a `get(name)` adapter that returns a string for exactly one value and `undefined` for duplicates or missing fields. Apply the same authentication to WebSocket upgrades **before** accepting them. Store the verified user in the connection context and check App-level permission on each operation.

Use service authentication for execution-only work such as readiness and the render page. An MCP tools listing can also arrive without a user. See [Agent tools and skills](https://docs.getpioneer.dev/develop-apps/agent-tools#which-identity-a-tool-receives) for the user and agent fields available on an action.

## Mount the browser view

For an installed App, the Gateway forwards the browser route underneath an opaque, leased URL. It sends `pioneer-app-base-path` with the relative path back to the grant root. The value is `./` for the root document and may be a sequence of `../` segments for nested documents. Authenticate the request before reading the header. Check or escape the value before placing it in HTML.

```ts
function viewBase(req: IncomingMessage): string {
  const headers = nodeRequestHeaders(req);
  app.authenticateServiceRequest(headers);
  const base = headers.get('pioneer-app-base-path');
  if (!base || !/^(?:\.\/|(?:\.\.\/){1,64})$/.test(base)) {
    throw new Error('Invalid App view base');
  }
  return base;
}

// Place this in the document head, before any relative URLs.
const baseTag = (req: IncomingMessage) => `<base href="${viewBase(req)}">`;
```

The example accepts at most 64 parent segments. Match the accepted depth to the routes your App serves. Use relative URLs in installed HTML and let the [Client SDK](https://docs.getpioneer.dev/develop-apps/client-sdk#resolve-app-urls) resolve requests from there. For direct development you can serve a public HTML and asset shell on loopback. Keep personal data and changes on authenticated API routes. The Dev App's SDK base comes from Desktop.

## Release resources

Install signal handling in the server you own. Stop accepting requests, settle or cancel active work, close persistent connections, and await `app.close()` before exiting. Treat `sdk.cleanup_incomplete` as a report that a remote resource cleanup could not be confirmed. Handle cleanup status without printing credentials or replaying writes blindly.

Closing cancels render calls, waits for in-flight PTY creation, attempts to close owned terminals, and shuts down the Host connection. Further SDK operations fail with `sdk.closed`. Repeated calls to `close()` return the same promise.

Use `PioneerError.code` for decisions, `source` to tell SDK validation from Host failures, and `rpcCode` for Host JSON-RPC diagnostics when available. `app.host.capabilities` lists the current execution's capabilities. [Screenshots and PDF](https://docs.getpioneer.dev/develop-apps/rendering) and [Host PTY](https://docs.getpioneer.dev/develop-apps/host-pty) show the two server integrations.
