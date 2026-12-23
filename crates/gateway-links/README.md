# Linked Gateways

This crate manages a persistent relationship between two Pioneer installations.
Both endpoints run inside the Gateway daemon. Closing Desktop or Mobile does
not interrupt an established connection. The daemon and machine must stay up
to maintain it. Stage 1 supplies pairing and authenticated presence only.
Linking grants no workspace, file, thread, agent, task or shell permissions.

## Connect two machines

1. On Gateway B open **Settings → Linked Gateways → Create code** as a Gateway
   administrator. Share the invitation privately. A new code supersedes the
   previous one. It expires after ten minutes or the first successful commit.
2. On Gateway A choose **Link Gateway**. Paste the invitation or enter B's
   reachable base address and code. A saved address is a shortcut. A performs
   the connection from its own network, including when the UI is on a phone.
3. Compare B's identity in the preview, then confirm. Both sides show the
   link. Only A initially stores a route. B can later add its own return
   route. Neither side needs an inbound port if the other side can reach it
   through an existing tunnel.
4. In details, check a route or change its priority. Changes reconnect the
   local dialer. Pause stops this side from opening or accepting sessions.
   Only the side that paused can resume. Unlink revokes the local relationship.
   A new invitation is required for a new relationship.

Direct routes use the same base URL syntax as the Pioneer client. LAN,
Tailscale and public Relay addresses must be reachable from the dialing
Gateway. A reverse proxy must forward WebSocket upgrades on
`<base>/gateway-links/v1`. Direct loopback, wildcard and multicast targets
are rejected. For a loopback-only remote listener use the SSH option and the
address reachable **from the SSH server**. The dialing daemon needs OpenSSH,
`ssh-keyscan`, and a non-interactive key with its corresponding `.pub` file
in its own `~/.ssh`. Check the displayed Ed25519 host fingerprint against a
trusted source before confirming. Only the selected key name is sent by the
UI. OpenSSH uses pinned host verification and stdio forwarding.

## Interfaces and lifecycle

- The existing authenticated Gateway RPC `gateway/links` requires
  `GatewayManage`. The typed contract lives in
  [gateway_links.rs](../protocol/src/gateway_links.rs). The `list` response
  contains identity, status, route observations and local SSH key names.
  `invite`, `fingerprint`, `preview` and `pair` drive enrollment.
  `check`, `routes`, `retry`, `pause` and `unlink` take the revision
  returned by `list`. Refresh on a conflict. A preview creates no link.
- Peers use a separate binary WebSocket. The v1 handshake uses SPAKE2 for
  enrollment and Noise NNpsk0 for the channel. The invitation stays in
  daemon memory. Reconnects use a per-link random key. A public lookup
  token selects a record and cannot authenticate a session on its own.
  Each side checks the peer Gateway ID. The endpoint has its own admission
  limiter, a 32-handshake limit, a 16-second handshake deadline and a
  4096-byte frame cap.
- Records live in the installation keystore under the local Gateway ID.
  The initiating daemon persists provisional credentials before commit.
  If the acknowledgement is lost it attempts to resume with those credentials.
  If the remote never received the commit, remove the offline entry before
  pairing again. An explicit rejection rolls the provisional entry back.
- Presence comes from live sessions. The dialer checks liveness every eight
  seconds. An exchange times out after 24 seconds. The dialer tries the next
  route and backs off up to 60 seconds between rounds. At most 16 ordered
  addresses per peer and 128 records per installation are retained.
- Offline revocation retains a private record solely for delivering the
  revocation until acknowledged or for up to seven days. If the other side
  stays offline for that period, it may still display an offline entry.
  It must remove that entry before pairing again.

## Verification

Run `cargo nextest run --locked -p pioneer-gateway-links --test-threads 2 --no-fail-fast --retries 0`.
For a two-host smoke test, pair with distinct Gateway IDs, close the UI, restart
each daemon separately and check reconnection. Disable the preferred route
and check fallback. Test pause, resume and unlink from opposite sides. Confirm
that a reused code and a stale revision are rejected. Never log invitations,
raw keystore contents or activation tokens.
