# Host API methods

The Host API lets a running App use services on its Gateway. A backend can render a report or start a terminal process on the Gateway computer. To attach an App selection to a conversation, use the [Client SDK in the view](https://docs.getpioneer.dev/develop-apps/client-sdk#bring-the-current-screen-into-a-thread).

These examples use `app` from [createAppServerContext()](https://docs.getpioneer.dev/develop-apps/server-sdk). Check `app.host.capabilities` for `host.render` or `host.pty` before offering the corresponding action. Authenticate the caller and check their access to the document or terminal in your own backend. For Python, Wasm, and native implementations, see the [HTTP and JSON-RPC wire reference](https://docs.getpioneer.dev/protocol/apps/host).

## Render a screenshot

`app.host.render.screenshot({ path, input, signal? })` loads a page from your running backend in the Gateway renderer. Use it when your App already knows how to draw the content, such as a selected range in a spreadsheet. The renderer visits the supplied App route independently of the user’s open view. Pass the selected range or a snapshot in the JSON input.

```ts
const { data, metadata } = await app.host.render.screenshot({
  path: '/todo-render',
  input: { open: 4, completed: 1 },
});
```

Serve the route with service authentication. Its page implements `window.__pioneerRender.prepare(input)` to populate the page and set the viewport, then `capture()` to select the rectangle and return metadata. The promise resolves with a PNG as a Node Buffer in `data` and the page’s decoded JSON in `metadata`. Your backend chooses whether to save the bytes or return them. A missing or unreadable metadata header fails with `sdk.render_invalid_metadata`. [Route implementation and hooks](https://docs.getpioneer.dev/develop-apps/rendering#render-a-png)

## Render a PDF

`app.host.render.pdf({ html, signal? })` prints a supplied HTML string in an offline renderer with scripts disabled. Provide the complete document, embedding styles and image data it needs. It returns a Node Buffer. To offer a download, return those bytes from an authenticated App route with media type `application/pdf` and handle the result in the view. [Todo PDF route and browser example](https://docs.getpioneer.dev/develop-apps/rendering#render-a-pdf-for-the-caller)

```ts
const pdf = await app.host.render.pdf({
  html: '<!doctype html><h1>Todo summary</h1><p>Four open tasks</p>',
  signal: AbortSignal.timeout(30_000),
});
```

Both render calls accept an optional AbortSignal and have a four-minute SDK deadline. Cancellation produces `sdk.render_cancelled`. If Gateway reports `host.render_busy`, offer a retry. If it reports `host.revoked`, the current execution can no longer use the service. PDF HTML is limited to 40,000,000 bytes. Both outputs are limited to 32 MiB. [Render limits](https://docs.getpioneer.dev/protocol/apps/host#render-requests)

## Create a terminal

`app.host.pty.create({ cols, rows, command?, cwd?, pixelWidth?, pixelHeight?, signal? })` starts a process with a pseudo-terminal on the Gateway host under the Gateway account. In the `command` array, put the executable first and its arguments after it. Omitting it starts the account’s default shell. The default working directory is the account’s home. Use paths and commands for the Gateway’s OS.

```ts
const terminal = await app.host.pty.create({ cols: 80, rows: 24 });
```

The promise resolves with a handle to this session, including its `id`. Keep that handle in the backend. Rows and columns must each be integers from 1 to 1000. Optional pixel dimensions range from 0 to 65535. Invalid geometry produces `sdk.invalid_dimensions`. Up to eight sessions can be active per execution. The SDK counts pending and unconfirmed creates against its limit and retries an ambiguous create once with the same key. Calling `create` again requests another process.

## Send input and resize

| Call | When to use it | What completion means |
| --- | --- | --- |
| `terminal.write(textOrBytes, { signal }?)` | Send keyboard input as a UTF-8 string or a Uint8Array, up to 16 KiB per call. Include a newline if the shell should submit the line. | Gateway accepted the input. Read output separately to learn what the process did. The SDK sequences writes. After an uncertain write it can reject subsequent input with `sdk.input_blocked`; resending a command can execute it twice. |
| `terminal.resize({ cols, rows, pixelWidth?, pixelHeight? }, { signal }?)` | Update the terminal geometry when the user resizes a terminal view. Use the same dimension limits as create. | The host confirmed the resize. The process can then redraw at the new size. |
| `terminal.keepalive({ signal }?)` | Explicitly renew the five-minute session lease. SDK-managed handles already send periodic keepalives. | Gateway confirmed the session is alive. If the SDK reports `sdk.lease_unconfirmed`, stop accepting input on that handle. |

## Read a snapshot

`terminal.read({ after, signal? })` returns retained output beginning at an absolute byte offset. Start at zero for a fresh terminal. Use `next` as the next offset. Each snapshot includes `bytes` (Uint8Array), `after`, `next`, `end`, `exitStatus`, `failed`, and `inputSequence`. An empty read can mean a running process has no new output. Finish reading once you have an exit status and have read through `end`; handle `failed` separately. If output has already fallen out of the 256 KiB replay buffer, Gateway returns `host.output_cursor_expired`. Tell the user that part of the output is missing.

`terminal.onChanged(listener)` registers a legacy notification that a session’s output or status changed. The listener receives a head with the retained `start`, `end`, `exitStatus`, and `failed`. Call `read` for the bytes and call the returned unsubscribe function to remove the listener. Gateway suppresses these hints on a connection after stream subscription.

## Stream and acknowledge output

`terminal.subscribe({ after?, onOutput, onError, signal? })` starts delivery at the specified byte offset (default zero). Use this for an interactive terminal. Only one subscription may be active on a handle. A second rejects with `sdk.subscription_exists`. Initial setup can reject the returned promise; an established subscription reports terminal stream errors through `onError`.

Each `onOutput(frame)` receives bytes covering offsets `after` through `next` (exclusive), the current output `end`, process status, and a `streamId`. Render or forward frames in order. When the consumer has processed all bytes through `next`, await `frame.ack()`. This cumulative acknowledgement gives Gateway credit to send more output. If you stop acknowledging, delivery pauses once the 64 KiB or 64-frame window fills. Snapshot reads do not release that credit.

The returned subscription exposes `cursor`, the last acknowledged offset. On reconnection the SDK can replay from there, including bytes already displayed but still unacknowledged. Track offsets at the consumer and discard queued receipts from an old stream ID. A stale acknowledgement can reject with `sdk.stale_receipt`. [Complete stream consumer](https://docs.getpioneer.dev/develop-apps/host-pty#read-and-acknowledge-output)

## Stop watching or close the process

- `subscription.dispose()` stops local callbacks and acknowledgements. The process stays alive. To resume, subscribe again with the last consumed offset.
- `await terminal.close()` detaches listeners, stops the SDK heartbeat, and asks Gateway to destroy the session. A resolved promise confirms closure. Repeated calls return the original promise.
- `await app.close()` closes all terminals owned by the server context and cancels outstanding renders during backend shutdown. If cleanup cannot be confirmed, it rejects with `sdk.cleanup_incomplete`. Gateway also releases execution-owned resources on revocation.

[Renderer implementation](https://github.com/pioneerdotai/pioneer-app-sdk-ts/blob/v0.7.0/src/server/render.ts) · [Terminal implementation](https://github.com/pioneerdotai/pioneer-app-sdk-ts/blob/v0.7.0/src/server/pty.ts)
