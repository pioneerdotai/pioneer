# HTTP and WebSockets

Todo exposes `GET /api/todos` for the caller’s list, `POST /api/todos` to add a task and `POST /api/complete` to complete one. These paths are relative to the leased view root in the browser. At the backend they are regular routes on the manifest's single HTTP port.

## Add an authenticated HTTP route

```ts
const response = await fetch(app.url('/api/todos'), {
  method: 'POST',
  credentials: 'omit',
  redirect: 'error',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({ title: 'Send the proposal', dueDate: '2026-12-03' }),
});
if (!response.ok) throw new Error(`Saving failed (${response.status})`);
const task = await response.json();
```

The SDK bounds the URL to this view's grant. The raw Todo lesson's `runtime/view/todo.mjs` resolves fixed paths inside the same root. In development the assets come from a direct loopback origin, and the grant points at Gateway. Authenticate the service credential before trusting the forwarded user ID. Decide whether that user can access or change the record.

The current Gateway proxy limits HTTP request bodies to 8 MiB. Set a smaller limit for routes that accept less data. If a form resubmission could repeat an action, include an idempotency key in the application payload and record the result alongside the mutation.

## Headers at the proxy boundary

| Direction | Headers |
| --- | --- |
| Browser to backend, forwarded | `Content-Type`, `Accept`, `Accept-Language`, `Range`, `If-Range`, `If-None-Match`, `If-Modified-Since` |
| Gateway to backend, generated | `pioneer-app-execution-credential`, `pioneer-app-user-id`, `pioneer-app-base-path` |
| Backend to browser, forwarded | `Content-Type`, `Content-Length`, `Content-Encoding`, `ETag`, `Last-Modified`, `Content-Range`, `Accept-Ranges`, `Location` |
| Gateway to browser, generated | CSP, CORS, cross-origin resource policy, referrer policy, `X-Content-Type-Options`, `Cache-Control: no-store` |

The HTTP proxy omits cookies, authorization and arbitrary custom headers from the browser and drops backend response headers such as `Set-Cookie` and `Content-Disposition`. The current CORS preflight allowlist for custom request headers is `Content-Type`, `Range`, `If-Range`, `If-None-Match`, and `If-Modified-Since`. The explicitly exposed response headers are `Content-Range`, `Accept-Ranges`, `ETag`, and `Last-Modified`. Use the App's own response body for extra metadata. Keep relative redirects within the lease and test them in the browser.

The installed iframe uses an opaque origin. Gateway accepts no Origin header or an Origin of `null` on that lease. A local Dev App must send the registered loopback origin and reach Gateway over a direct loopback connection. [View protocol](https://docs.getpioneer.dev/protocol/apps/views#app-http-and-websocket-traffic)

<span id="add-a-websocket-route" />

## WebSocket upgrades

Todo uses HTTP refresh. If your App needs push updates, add a route such as `/api/live`.

1. Open a browser socket using `app.webSocketUrl('/api/live')` or construct a URL below the scoped view root and change the scheme to `ws:` or `wss:`.
2. On the backend, check the route and authenticate the viewer before accepting the upgrade. Keep the verified viewer in your connection state.
3. Send an initial snapshot. Send a new snapshot when a write changes that caller’s list. If the view also uses HTTP for reads, attach a revision so it can discard delayed snapshots.
4. Close sockets on view teardown or execution shutdown. Reload with a new lease when the old view expires.

Gateway's App View bridge has a separate 1 MiB WebSocket frame and message limit. Use a smaller traffic contract for your App. Cap concurrent connections and queued writes, and authorize every user-controlled subscription or command.

The browser socket goes to your backend through the lease. A backend connection to [Host PTY](https://docs.getpioneer.dev/develop-apps/host-pty) uses the execution credential and separate endpoint. Keep those responsibilities separate even if you connect the two streams in a terminal App.
