# Clipboard in desktop App Views

Use standard DOM clipboard APIs in the top-level App document. Pioneer does
not expose clipboard data over the view bridge. Rich formats depend on the
system WebView and the source application.

- Handle keyboard and system menu operations with `copy`, `cut` and `paste`.
  Read `event.clipboardData` while handling the event. Keep native editing
  behavior in text fields unless the App is handling the operation itself.
- For custom Paste commands, start `navigator.clipboard.read()` or
  `readText()` synchronously in the click or key handler. Await the returned
  promise later. A timer or a deferred menu callback loses the gesture.
- Prefer one `read()` for multiple formats. Inspect each item's `types` for
  `text/plain`, `text/html` and `image/png`. Some WebViews expose PNG only
  through `read()` started during the paste event. Sanitize imported HTML.
- Handle `NotAllowedError` and missing APIs. Offer the system Paste command
  or Ctrl+V / ⌘V. Never retry in a loop or rely on `clipboardchange`.
- Use `writeText()` or `write()` during a user action for custom copy commands.
  For a cut, remove the selection only after a successful copy.

## Native review checklist

Use a separate application as the clipboard source on each platform. Test
ordinary paste and a custom Paste button with plain text, formatted HTML and
a PNG. Check copying back to the external application as well.

| Platform | Permission path to review |
| --- | --- |
| macOS | WKWebView handles the system Paste confirmation when required. |
| Windows | WebView2 requests a one-time decision without saving it to the profile. Verify Ctrl+Shift+R and Ctrl+Shift+C reach App key handlers. |
| Linux | WebKitGTK can request a one-time decision for external clipboard data. Older runtimes without that request retain native paste. |

Check both approval and cancellation. Copy a new value externally after
approval. Verify an idle page, a hidden view, a subframe and a synthetic click
cannot retrieve it via the async API. With a prompt open, hide the App or
navigate to another document and verify a late approval cannot complete the
old read. Confirm that another App receives no permission from this decision.
