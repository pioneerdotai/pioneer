# Linked Gateways

This crate manages a persistent relationship between two Pioneer installations.
Both endpoints run inside the Gateway daemon. Closing Desktop or Mobile does
not interrupt an established connection. The daemon and machine must stay up
to maintain it. Pairing alone grants no workspace access. Administrators
can share a read-only catalog of agents and models for specific workspaces.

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

For a headless Gateway B, first connect your existing Desktop or Mobile
client to B as an administrator. A code from `pioneer device create` pairs
that client with B. In B’s **Linked Gateways**, create a separate
12-character invitation (`XXXX-XXXX-XXXX`). Switch back to A in the same
client and use the invitation in **Link Gateway**. Selecting a Gateway in
the client and linking the daemons are independent operations.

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

## Give a workspace access to another machine's catalog

1. On B, open **Settings → Linked Gateways → A → Resource access**. Under
   **Access for A**, open **Workspaces on B** and check the workspaces to publish.
2. On A, open the corresponding settings for B. Under **Access to B**, open
   a published workspace and check the local workspaces that may read its
   catalog. Changes save individually. After a conflict, refresh the list
   to see the other administrator’s change.
3. Ask an agent in one of the selected workspaces on A which machines,
   workspaces, agents and models it can see. For access from B to A, repeat
   the steps with A and B reversed.

The settings list on A shows B’s publications so the administrator can assign
them. An agent on A sees only the intersection of B’s publications and its
current workspace’s grants. A renamed workspace keeps its grants. Removing a
publication invalidates all of its references. Publishing it again issues a
fresh ID and requires new assignments. Pairing again also starts with no grants.
Disconnecting or pausing leaves the rules intact. Live reads require both
daemons to support catalog discovery.

The existing Threads, Tasks and Workflows tools share the same catalog flow.
Read `linkedGateways` in the ordinary `*_start_options` result, then use that
tool with `gatewayId` to get workspaces. Pass the same ID and the chosen
`publicationId` to list agents. Pass both IDs and an `identityId` to the
matching `*_identity_models_list` for models and reasoning options. Follow
`nextCursor` using the same arguments until `eof`. Restart pagination when
the catalog changes. A failed provider reports an availability reason.
Linked results never authorize a launch, workspace switch, file transfer or
access to messages.

## Interfaces and lifecycle

- The existing authenticated Gateway RPC `gateway/links` requires
  `GatewayManage`. The typed contract lives in
  [gateway_links.rs](../protocol/src/gateway_links.rs). The `list` response
  contains identity, status, route observations and local SSH key names.
  `invite`, `fingerprint`, `preview` and `pair` drive enrollment.
  `check`, `routes`, `retry`, `pause` and `unlink` take the revision
  returned by `list`. Refresh on a conflict. A preview creates no link.
  `access` returns local workspaces, peer publications and the current grants.
  `toggle_access` creates one grant or removes the specified grant ID. The
  optional remote publication ID distinguishes a consumer from a publisher.
  The PostgreSQL table binds each grant to a private pairing ID and a local
  workspace ID. The peer only receives the publication ID and display name.
- The identify exchange advertises catalog support. Both sides can request
  catalogs on the same authenticated connection, including on a link with
  a single dialer. Older peers continue exchanging heartbeats. The request
  vocabulary covers only workspaces, agents and models. When both peers
  advertise catalog pages, the sender streams records in bounded frames.
  Provider headers and models travel separately. The 8 MiB limit applies
  to one record, or to the full reply with a legacy catalog peer. Pending
  reads share a 128 MiB budget across peers. Each connection accepts four
  active reads and queues the rest. A read expires after 90 seconds without
  progress. The heartbeat has its own deadline.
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
