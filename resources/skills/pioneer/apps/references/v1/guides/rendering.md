# Screenshots and PDF

When an execution advertises `host.render`, its backend can ask Gateway to render PNG or PDF. The [Server SDK](https://docs.getpioneer.dev/develop-apps/server-sdk) owns transport and uses the execution credential from the bootstrap. Keep that credential on the backend. Authorize the user's access to the data before asking Gateway to render it.

```ts
if (!app.host.capabilities.includes('host.render')) {
  throw new Error('Rendering is unavailable on this Gateway');
}
```

## Render a PNG

Give the App a render-only route, such as `/todo-render`. Gateway loads it from the admitted execution and supplies the service credential. Serve the route only after `authenticateServiceRequest` succeeds. The route renders the snapshot supplied to the renderer.

Create `runtime/todo-render.html` if you add the screenshot operation. Serve it on `GET /todo-render` after service authentication. Stage the file alongside the backend.

```html runtime/todo-render.html
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>Todo summary</title>
  <style>body { margin: 0; background: white; color: black; font: 20px system-ui; } main { padding: 24px; }</style>
</head>
<body>
  <main><strong>Todo summary</strong><p id="summary"></p></main>
  <script>
    window.__pioneerRender = {
      async prepare(input) {
        const { open, completed } = input ?? {};
        if (![open, completed].every(value => Number.isInteger(value) && value >= 0) || open + completed > 100) {
          throw new Error('Invalid Todo summary');
        }
        document.querySelector('#summary').textContent = `Open: ${open}. Completed: ${completed}.`;
        await document.fonts.ready;
        return { width: 400, height: 128 };
      },
      capture() {
        return {
          clip: { x: 0, y: 0, width: 400, height: 128 },
          metadata: { kind: 'todo-summary' },
        };
      },
    };
  </script>
</body>
</html>
```

Calculate the summary from the authenticated caller’s snapshot before asking Gateway to render it. In a Node backend using the SDK, pass that summary to `screenshot`.

```ts
const { data } = await app.host.render.screenshot({
  path: '/todo-render',
  input: summary,
  signal: AbortSignal.timeout(20_000),
});

res.writeHead(200, {
  'content-type': 'image/png',
  'cache-control': 'no-store',
});
res.end(data);
```

Provide initial viewport dimensions from `prepare`. Gateway applies the viewport and calls `capture` for the rectangle and JSON metadata. Use a small immutable snapshot so the output reflects the same revision the user selected. Return metadata up to 4 KiB. See [Render request limits](https://docs.getpioneer.dev/protocol/apps/host#render-requests).

## Render a PDF

Pass self-contained HTML. Use escaped markup, local styles, and embedded data for images or fonts. The PDF browser context is offline and scripts are disabled.

```ts
// The Todo backend computes both numbers from the caller’s list.
const { open, completed } = summary;
const html = `<!doctype html><meta charset="utf-8">
<h1>Todo summary</h1><p>Open: ${open}. Completed: ${completed}.</p>`;

const pdf = await app.host.render.pdf({ html, signal: AbortSignal.timeout(30_000) });
res.writeHead(200, {
  'content-type': 'application/pdf',
  'cache-control': 'no-store',
});
res.end(pdf);
```

## Render a PDF for the caller

Extend any of the three Todo lessons after the list works. Send counts computed on the server for the authenticated viewer. The only data in this PDF is the number of open and completed tasks.

<Tabs>
<Tab title="Next.js">

In `runtime/server.mjs`, add this branch in `handle` after the viewer check and before the route-not-found response.

```javascript runtime/server.mjs
  if (path === '/api/summary.pdf' && method === 'GET') {
    const tasks = list(user);
    const completed = tasks.filter(task => task.completed).length;
    const html = `<!doctype html><meta charset="utf-8"><h1>Todo summary</h1>
      <p>Open: ${tasks.length - completed}. Completed: ${completed}.</p>`;
    try {
      const pdf = await app.host.render.pdf({ html, signal: AbortSignal.timeout(15000) });
      return send(res, 200, pdf, 'application/pdf');
    } catch {
      return send(res, 502, { error: 'Could not render the Todo summary.' });
    }
  }
```

</Tab>
<Tab title="Python">

At the top of `runtime/server.py` add `from http.client import HTTPConnection, HTTPSConnection`. Append the helper before `class Handler`. Convert the Host WebSocket endpoint to its HTTP counterpart and add `/render` to its path. Use the Host API credential as a bearer token. This token is separate from the credential the server checks on incoming requests.

```python runtime/server.py
def render_pdf(user):
    settings = bootstrap["host_api"]
    if not settings or "host.render" not in settings["capabilities"]:
        raise RuntimeError("Host rendering is unavailable.")
    endpoint = urlsplit(settings["endpoint"])
    if (endpoint.scheme not in ("ws", "wss") or not endpoint.hostname
            or endpoint.username is not None or endpoint.query or endpoint.fragment):
        raise RuntimeError("Invalid Host API endpoint.")
    tasks = list_tasks(user)
    completed = sum(task["completed"] for task in tasks)
    html = ("<!doctype html><meta charset=utf-8><h1>Todo summary</h1>"
            f"<p>Open: {len(tasks) - completed}. Completed: {completed}.</p>")
    transport = HTTPSConnection if endpoint.scheme == "wss" else HTTPConnection
    connection = transport(endpoint.hostname, endpoint.port, timeout=15)
    try:
        connection.request("POST", endpoint.path.rstrip("/") + "/render",
                           json.dumps({"operation": "pdf", "html": html}),
                           {"Authorization": "Bearer " + settings["credential"],
                            "Content-Type": "application/json"})
        response = connection.getresponse()
        if response.status != 200 or response.getheader("Content-Type") != "application/pdf":
            raise RuntimeError("Host render failed.")
        limit = 32 * 1024 * 1024
        output = response.read(limit + 1)
        if not 0 < len(output) <= limit:
            raise RuntimeError("Host returned an invalid PDF size.")
        return output
    finally:
        connection.close()
```

Add this branch in `handle_route` after the viewer check and before the route-not-found response.

```python runtime/server.py
        if path == "/api/summary.pdf" and self.command == "GET":
            try:
                pdf = render_pdf(user)
            except (OSError, RuntimeError):
                return send(self, 502, {"error": "Could not render the Todo summary."})
            return send(self, 200, pdf, "application/pdf")
```

</Tab>
<Tab title="TypeScript">

Add the helper in `runtime/server.ts` before `handle`. Convert the bootstrap's WebSocket URL to HTTP and append `/render`. Keep the bearer token on the server and reject redirects.

```typescript runtime/server.ts
async function renderPdf(user: string) {
  const host = bootstrap.host_api;
  if (!host?.capabilities.includes('host.render')) {
    throw new Error('Host rendering is unavailable.');
  }
  const endpoint = new URL(host.endpoint);
  if (!['ws:', 'wss:'].includes(endpoint.protocol) || endpoint.username ||
      endpoint.password || endpoint.search || endpoint.hash) {
    throw new Error('Invalid Host API endpoint.');
  }
  endpoint.protocol = endpoint.protocol === 'wss:' ? 'https:' : 'http:';
  endpoint.pathname = endpoint.pathname.replace(/\/$/, '') + '/render';
  const tasks = list(user);
  const completed = tasks.filter(task => task.completed).length;
  const html = `<!doctype html><meta charset="utf-8"><h1>Todo summary</h1>
    <p>Open: ${tasks.length - completed}. Completed: ${completed}.</p>`;
  const response = await fetch(endpoint, {
    method: 'POST', redirect: 'error', signal: AbortSignal.timeout(15000),
    headers: { authorization: 'Bearer ' + host.credential, 'content-type': 'application/json' },
    body: JSON.stringify({ operation: 'pdf', html }),
  });
  const reader = response.body?.getReader();
  if (!reader) throw new Error('Missing PDF response.');
  try {
    if (!response.ok || response.headers.get('content-type') !== 'application/pdf') {
      throw new Error('Host render failed.');
    }
    const chunks: Uint8Array[] = [];
    let size = 0;
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > 32 * 1024 * 1024) throw new Error('PDF exceeds 32 MiB.');
      chunks.push(value);
    }
    if (!size) throw new Error('Empty PDF.');
    return Buffer.concat(chunks);
  } finally {
    await reader.cancel().catch(() => {});
  }
}
```

Add this branch in `handle` after the viewer check and before the route-not-found response.

```typescript runtime/server.ts
  if (path === '/api/summary.pdf' && method === 'GET') {
    try {
      const pdf = await renderPdf(user);
      return send(res, 200, pdf, 'application/pdf');
    } catch {
      return send(res, 502, { error: 'Could not render the Todo summary.' });
    }
  }
```

</Tab>
</Tabs>

In the browser's `todo.mjs`, add this button just after **Refresh** in the HTML template.

```html
    <button type="button" class="summary">Check summary PDF</button>
```

In `mountTodo` insert this listener just before `return () => lifetime.abort();`. The button checks the response and displays its byte size.

```javascript
  panel.querySelector('.summary').addEventListener('click', async () => {
    try {
      const response = await fetch(url('api/summary.pdf'), { credentials: 'omit', signal });
      if (!response.ok) throw new Error('Could not render the Todo summary.');
      const pdf = await response.blob();
      status.textContent = `PDF ready (${pdf.size} bytes).`;
    } catch (error) {
      if (!signal.aborted) status.textContent = error.message;
    }
  }, { signal });
```

Rebuild the view for Next.js and restart the backend. In Desktop, select your App in **Apps** and click **Open App**. With `host.render` available, click **Check summary PDF** and look for **PDF ready** with a byte count. In the network panel, the request to `api/summary.pdf` under the scoped view URL should return HTTP 200 and `Content-Type: application/pdf`. In Python and TypeScript this exercises the raw Host bearer request from your backend. Run this check before staging the release.

## Deliver the result to the user

Keep the output behind a viewer-authorized App route. Return the raw bytes with `image/png` or `application/pdf`. The browser fetches through the grant. To preview PNG, create a Blob URL for the image. Release the Blob URL when the image changes or the view closes.

The [App proxy](https://docs.getpioneer.dev/develop-apps/http-and-websocket#headers-at-the-proxy-boundary) forwards the MIME type and body, and drops `Content-Disposition`. Installed Desktop and Mobile views use a sandboxed iframe without download permission. For a PDF preview, render the bytes into the App's UI using an implementation compatible with the iframe and CSP. If your product offers authenticated downloads outside the App iframe, return the file and its download filename there. Authorize the save separately.

## Handle a render failure

| Code or symptom | What to check |
| --- | --- |
| `sdk.capability_unavailable` | Read `app.host.capabilities` and check Gateway support. |
| `host.render_failed` | Check route authorization, the page's rendering hooks and bounds, or Gateway renderer availability. |
| `host.render_busy` | The Gateway has no free render slot. Report this to the user and retry an idempotent render later. |
| `host.revoked` | The execution authorization has ended. Let the next execution create a new server context. |
| `sdk.render_cancelled` | Check caller cancellation, execution shutdown, or the timeout. |

Both SDK calls accept an `AbortSignal`. Preserve the source document when rendering fails and keep temporary outputs scoped to the current request or installation.
