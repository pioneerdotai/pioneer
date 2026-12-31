# Client SDK

Bundle `@pioneercompany/app-sdk/client` into your browser entry. Call `connectApp()` as the module starts, before the native shell sends its first theme and language messages. Import the module from a browser entry point, and guard the call when statically rendering a Next.js Client Component.

```ts
import { connectApp } from '@pioneercompany/app-sdk/client';

const app = await connectApp();
```

The promise resolves after the SDK installs listeners and validates the base URL. Theme and language arrive separately. A plain browser can use the SDK URL helpers with a known base during development.

## Resolve App URLs

| View | Base URL |
| --- | --- |
| Installed | Use `<base href="./">` for a root-only document. For a nested route derive the relative base from the authenticated Gateway header. See [Mount the browser view](https://docs.getpioneer.dev/develop-apps/server-sdk#mount-the-browser-view). |
| Direct Dev App in Desktop | Call `connectApp()`. Desktop supplies the Gateway view root. The browser document, its assets, and HMR still use your local origin. |
| Standalone page or browser fixture | Supply an exact same-origin `baseUrl` ending in `/` or an HTML `<base href="…">`. For a fixture at the App's root, `baseUrl: './'` is sufficient. Nested pages need the full App root. |

Both `app.url(path)` and `app.webSocketUrl(path)` return strings synchronously. The latter selects `ws:` or `wss:` for the same route. Open the request or socket yourself. A missing root rejects `connectApp()` with `sdk.base_url_required`; an invalid root or escaping path produces `sdk.invalid_url`. An explicit `baseUrl` takes precedence. The SDK bounds paths to the App's view root and accepts the Desktop-injected loopback grant in a Dev App. Leading slashes in `app.url('/api/todos')` are relative to that root. External URLs, traversal segments, and encoded separators fail validation.

```ts
const load = await fetch(app.url('/api/todos'), {
  credentials: 'omit',
  redirect: 'error',
});
if (!load.ok) throw new Error(`Todo request failed (${load.status})`);
const todos = await load.json(); // Array of Todo records

// Requires a matching authenticated upgrade handler in your backend.
const socket = new WebSocket(app.webSocketUrl('/api/live'));
```

Use the same base for a SPA router and for assets embedded in installed HTML. Use relative asset URLs or a framework base derived from the document. Avoid origin-root `/api` calls and any service worker or router assumption that the App owns the Gateway origin. The SDK does not own your fetches or sockets. Close them when their components or views close.

## Theme and language

`app.theme.current` starts as `null`. It becomes an immutable snapshot with `mode`, resolved `colors`, both source palettes in `light_theme` and `dark_theme`, typography, radii, and tokens. A subscriber receives the current snapshot synchronously when one is already available. Use resolved colors for the current view.

```ts
const stopTheme = app.theme.subscribe((theme) => {
  const style = document.documentElement.style;
  style.colorScheme = theme.mode;
  style.setProperty('--app-background', theme.colors.background);
  style.setProperty('--app-text', theme.colors.foreground);
  style.setProperty('--app-radius', `${theme.radius}px`);
  if (theme.font_family) style.fontFamily = theme.font_family;
});

const stopLanguage = app.locale.lang.subscribe((lang) => {
  document.documentElement.lang = lang;
  const formatter = new Intl.DateTimeFormat(lang, { dateStyle: 'medium', timeZone: 'UTC' });
  document.querySelector('#due-date').textContent = formatter.format(new Date('2026-12-03'));
});
```

Both subscribe methods return a function that removes that listener. Call it when the component unmounts. Keep default styling and locale for the first paint. `app.locale.lang.current` is null until Desktop supplies a valid language tag. Build your translation fallback separately from the [listing translations](https://docs.getpioneer.dev/develop-apps/manifest#localize-the-listing).

## Resolve people and agents

Resolve the current viewer and visible workspace profiles without passing Gateway account tokens to your App. `identities` can contain up to 64 objects with `type` (`human` or `agent`) and `id`. Results include accessible matches. `self` is present when requested and resolved.

```ts
const { self } = await app.profiles.resolve({ includeSelf: true });
if (self) {
  document.querySelector('#viewer').textContent = self.displayName || self.nickname;
  const avatar = app.profiles.avatarUrl(self);
  if (avatar) {
    const image = document.querySelector('#avatar');
    image.crossOrigin = 'anonymous';
    image.referrerPolicy = 'no-referrer';
    image.src = avatar;
  }
}
```

For a batch lookup, pass `{ identities, includeSelf, signal }`. All three fields are optional. IDs are 21 alphanumeric characters. Match returned profiles by type and ID because inaccessible entries can be absent. A cancelled request or the SDK’s 15-second deadline produces `sdk.cancelled`. An unavailable endpoint produces `sdk.profiles_unavailable`.

A profile includes `id`, `type`, `displayName`, `nickname`, and `avatarRevision`. `avatarUrl` returns `null` when no avatar is available. Keep profile and image URLs scoped to the open view. Server-side access to a protected App record should use the authenticated caller and the App's own authorization rules.

## Move or close the view

```ts
await app.view.setPlacement('right');
```

The Desktop bridge supports `fullscreen` (the expanded App area), `bottom`, and `right`. Opening from the Apps page starts expanded. Desktop acknowledges the move after applying it, without restarting the backend. Installed and Dev Apps can use the placement bridge on supporting Desktop versions.

When your App has pending edits, save them before calling `app.view.close()`. It sends a request and returns `void`. Desktop tears down the view. When closing just your integration, call `app.dispose()` to release SDK listeners and cancel SDK-owned pending operations.

## Bring the current screen into a thread

Call `app.view.openFloatingThread(options?)` when the user chooses to discuss something in your installed App. Desktop prepares a draft and focuses a composer. The user can type a question, remove the attachment, or leave without sending. The returned `Promise<void>` acknowledges that Desktop handled the request. Sending the message is a separate user action.

### Where does the attachment appear?

| Installed App in Desktop | What the user sees |
| --- | --- |
| Right sidebar or bottom panel beside the main Threads screen, with `threadId` omitted | The attachment appears in the current thread or new-thread draft in the main window. Keyboard focus moves to its composer. If that draft is busy sending or editing a message, the request can fail. |
| Expanded App, or a panel on another screen, with `threadId` omitted | Desktop tries to reuse the most recently active floating chat. If it has a thread open, Desktop focuses its composer. Otherwise it shows the thread picker. With no existing window, Desktop opens one where the user can choose a thread or start a new one. |
| Any placement, with `threadId` supplied | Desktop opens a floating window for that specific accessible thread in the App’s workspace, including when the App itself is docked. |

### What should the App pass?

For an **Ask about this app** action, call `await app.view.openFloatingThread()`. Pioneer supplies the installed App’s ID and display name. Both `threadId` and `context` are optional. Supply a thread ID only when your App already knows which conversation the user wants.

For an **Ask about this task** action, take a snapshot of the selection when the user clicks. For example, a Todo view can call this function with its selected record:

```ts
function discussTask(task: { id: string; title: string; dueDate: string }) {
  return app.view.openFloatingThread({
    context: {
      label: task.title,
      data: { taskId: task.id, dueDate: task.dueDate },
    },
  });
}
```

With `context`, both fields are required. The composer displays the App name followed by `label`. Use a nonblank label of at most 160 Unicode characters with no control characters. Keep `data` a JSON object of at most 8,192 bytes when serialized compactly as UTF-8. Choose fields the user means to share. For example, the task ID lets an authorized tool look up the latest record, while the due date records what the user saw when they clicked. Later edits in the App do not update the snapshot.

### What happens on Send?

The attachment belongs to the receiving composer. In the main window, the attachment stays with the draft when the user switches away and back. A second attachment can replace one that is still ready to send.

On Send, Pioneer records the App identity and optional snapshot with the user’s message. In Chat and Agent modes it also includes the App among the turn’s capabilities if it was not already selected. The model receives the serialized attachment as user-provided data. Message mode records the attachment without adding an execution capability.

After Gateway accepts the send, the composer clears the attachment. It remains on the sent message in history. If sending fails before acceptance, the draft can offer the attachment again. If delivery is uncertain, Pioneer holds it pending confirmation to avoid sending it twice.

### Handle a rejected request

| Error | What to check |
| --- | --- |
| `host.invalid_context` | Check the label, JSON size, and option names. An explicit thread ID must contain 1 to 128 ASCII letters, digits, hyphens, or underscores. |
| `host.app_view_unavailable` | The request needs a visible, ready installed view in the current workspace and session. Reopen the view if the session changed. |
| `host.thread_unavailable` | Check access to the named thread or let the current draft finish its pending operation before attaching again. |
| `host.floating_thread_unavailable` | Desktop could not open or reuse the floating window. A previous attachment may still be awaiting send confirmation. |

[Desktop placement routing](https://github.com/pioneerdotai/pioneer/blob/68ffab7e039e360dda7099618da3dbc329fa4465/crates/desktop/src/desktop_shell.rs#L844-L928) · [Composer send and receipt handling](https://github.com/pioneerdotai/pioneer/blob/68ffab7e039e360dda7099618da3dbc329fa4465/crates/client/src/composer/app_context.rs)

Handle `PioneerError.code` in your UI. The bridge returns `sdk.view_timeout` when the host does not acknowledge within five seconds and `sdk.view_overloaded` after 16 pending acknowledged calls. Closing the SDK while calls are pending rejects them with `sdk.closed`.

```ts
function disposeViewBindings() {
  stopTheme();
  stopLanguage();
  app.dispose();
}
```

[App view protocol](https://docs.getpioneer.dev/protocol/apps/views) covers lease URLs, browser bridge messages, and the profile endpoint.

## Desktop and Mobile support

| Feature | Desktop | Mobile |
| --- | --- | --- |
| Installed view, scoped HTTP or WebSockets, and profile resolution | Available through an admitted Gateway view | Available through an admitted Gateway view |
| Direct loopback Dev App | Local Desktop on the Gateway computer | Use Desktop for this authoring workflow |
| Theme snapshot | Published by supporting Desktop versions | Give the App its own fallback palette |
| Locale snapshot | Published by supporting Desktop versions | Use the App's initial language or your own language preference |
| App view placement | `fullscreen`, `right`, and `bottom` | `fullscreen` only |
| Close view | Supported | Supported |
| Attach an installed App to a draft | Main composer or floating chat, depending on placement and thread selection | Unavailable |

Backend Host capabilities depend on the Gateway and execution environment. Check the advertised capability and handle operation errors. [Mobile view implementation](https://github.com/pioneerdotai/mobile/blob/31d294e903ca8637362acf4be8f44139964815b8/src/routes/app-view.tsx) · [App runtime environment](https://docs.getpioneer.dev/architecture/apps/runtime#guest-environment)
