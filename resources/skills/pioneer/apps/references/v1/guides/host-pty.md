# Host PTY

The execution Host API can open a pseudo-terminal on the Gateway computer. The child process runs under the Gateway operating-system account. Authorize this operation in your App before creating a session. A Pioneer user ID identifies your caller and does not change the child process's OS identity.

## Open a session

Use the [Server SDK](https://docs.getpioneer.dev/develop-apps/server-sdk) from the backend. Check `host.pty` before using it. The example uses a fixed command on macOS and Linux and exits after printing one line.

```ts
if (!app.host.capabilities.includes('host.pty')) {
  throw new Error('Host terminals are unavailable');
}

const terminal = await app.host.pty.create({
  cols: 80,
  rows: 24,
  command: ['/usr/bin/printf', '%s\\n', 'Hello from the Gateway host'],
  cwd: '/tmp',
});
```

`command` is an argv array. If you omit it, the Gateway uses its account's login shell. Without `cwd`, it starts in that account's home. Gateway supplies a small environment allowlist. The PTY host and its working directory are separate from the App sandbox and its mounts.

Gateway implements PTYs on Unix and uses ConPTY on Windows when the required console functions are available. On Windows the default shell comes from `ComSpec` or `cmd.exe`; pass a Windows executable and working directory if overriding them. The fixed `printf` demo is Unix-specific. Handle host rejection even when the bootstrap advertises the capability.

## Read and acknowledge output

A `read({ after })` call returns the current replay snapshot starting at an absolute byte cursor. For a live terminal, use `subscribe` and acknowledge after the renderer has consumed the bytes. Acknowledge in order. Resolve a completion once the exit status is known and the consumer has reached `end`.

```ts
import type { OutputSubscription, Pty } from '@pioneercompany/app-sdk/server';

async function readTerminal(
  terminal: Pty,
  consume: (bytes: Uint8Array) => Promise<void>,
  signal: AbortSignal,
) {
  let subscription: OutputSubscription | undefined;
  let queue = Promise.resolve();
  let resolveExit!: (code: number) => void;
  let rejectExit!: (error: unknown) => void;
  const exited = new Promise<number>((resolve, reject) => {
    resolveExit = resolve;
    rejectExit = reject;
  });

  const abort = () => rejectExit(signal.reason);
  // Observe exit and cancellation even if they arrive during subscribe().
  void exited.catch(() => {});
  signal.addEventListener('abort', abort, { once: true });
  try {
    signal.throwIfAborted();
    subscription = await terminal.subscribe({
      after: 0,
      signal,
      onOutput(frame) {
        queue = queue.then(async () => {
          signal.throwIfAborted();
          await consume(frame.bytes);
          await frame.ack();
          if (frame.failed) throw new Error('Gateway lost the terminal process');
          if (frame.exitStatus !== null && frame.next === frame.end) {
            resolveExit(frame.exitStatus);
          }
        }).catch((error) => {
          rejectExit(error);
          throw error;
        });
        void queue.catch(() => {});
      },
      onError: rejectExit,
    });
    return await exited;
  } finally {
    signal.removeEventListener('abort', abort);
    subscription?.dispose();
    await terminal.close();
  }
}
```

Use a bounded consumer. For a simple backend-only example, print the UTF-8 output and set a finite deadline.

```ts
const decoder = new TextDecoder();
const code = await readTerminal(terminal, async (bytes) => {
  const text = decoder.decode(bytes, { stream: true });
  await new Promise<void>((resolve, reject) => {
    process.stdout.write(text, (error) => error ? reject(error) : resolve());
  });
}, AbortSignal.timeout(10_000));
process.stdout.write(decoder.decode());
```

For a reconnecting browser terminal, track each frame's `streamId`, `after`, and `next` in the output consumer. Drop queued receipts from an old stream generation, and resume from the last consumed cursor. If Gateway reports a replay gap, tell the user and reset the stream according to your App's recovery workflow.

## Use the wire protocol

With a raw backend, connect to `host_api.endpoint` from the process that owns the bootstrap. Send the Host bearer credential in the upgrade request and omit `Origin`. The app view never opens this socket.

1. Send `host.pty.create` with a create key, dimensions and the allowed command. Keep the returned `session_id`. Each JSON-RPC call needs its own 21-character request ID. Keep the same create key and arguments for a retry of the same create.
2. Send `host.pty.subscribe` with the session ID, a fresh stream ID and `after: 0`. Route `host.pty.output` notifications by session and stream while matching RPC responses by request ID.
3. Accept bytes in cursor order. Send `host.pty.ack` with `after` set to the last consumed `next` cursor. Continue reading until you have an exit status and the cursor reaches `end`.
4. Send `host.pty.close` on normal completion or cancellation when the socket still has authority. Revocation cancels the connection and closes execution-owned PTYs. Acquire a new execution before making further Host calls.

See [Host PTY wire parameters](https://docs.getpioneer.dev/protocol/apps/host#host-pty) for the shapes of the requests, notification fields, credit window and replay behavior.

## Change and close a session

- `terminal.resize({ cols, rows, pixelWidth?, pixelHeight? })` applies a new geometry. Coalesce successive window resizes so the newest dimensions win.
- `terminal.write(textOrBytes)` submits input in order. A successful response means Gateway accepted the input. If delivery becomes ambiguous, stop sending and reconcile or close the session before accepting a new command.
- `terminal.keepalive()` explicitly refreshes the session lease. The SDK also maintains its managed handles. `onChanged(listener)` provides legacy invalidation hints for snapshot clients.
- `subscription.dispose()` detaches the local stream observer. Use `terminal.close()` to close the PTY and `app.close()` on backend shutdown to close remaining SDK-owned resources.

If you expose a PTY over an App WebSocket, authenticate and authorize the upgrade, enforce ownership on every message, and cap input and output buffers. A browser should never receive Host API credentials. Bound shell or command access to what the App is meant to provide.

See [Host API protocol](https://docs.getpioneer.dev/protocol/apps/host#host-pty) for wire methods and replay limits.
