# Managed application resources

One Gateway owns a bundled PostgreSQL cluster and starts one shared KiviDB
process on demand. An external Gateway database never receives application
roles or databases. Dev Apps use their own development environment.

| Responsibility | Entry point |
| --- | --- |
| Package and install the two runtimes | [Packaging](../../scripts/packaging/README.md) |
| Declare resources and allowed extensions | [Application contract](../app-contract/src/resources.rs) |
| Start, recover and shut down services | [Gateway startup](../gateway/src/lib.rs) |
| Translate package records | [Gateway adapter](../gateway/src/message/apps/resources.rs) |
| Admit mutations, stop execution and journal retries | [Package lifecycle](../gateway/src/message/packages/lifecycle.rs) |
| Provision, retain and purge owned resources | [Lifecycle](src/lifecycle.rs) and [inventory](src/inventory.rs) |
| Issue and revoke credentials | [Execution lease](src/credentials.rs) and [sandbox delivery](../gateway/src/message/apps/runtime/resources.rs) |
| Checkpoint and restore an installation | [Recovery](src/recovery.rs) |
| Manage roles, databases, extensions and snapshots | [PostgreSQL](../postgres/src/apps/) |
| Own the process, ACLs, protocol and queue snapshots | [KiviDB](../kividb/src/) |

## Ownership and execution

A workspace and installation ID determine one stable PostgreSQL database and
role, KiviDB user and key prefix. The package mutation guard serializes changes
to an installation. PostgreSQL serializes connection budget admission across
applications. KiviDB serializes process startup. Neither lock spans the other
service.

The package journal records the operation. Under
`app-services/installations/<id>`, `inventory.json` records allocated services
including those omitted by a newer manifest. A pending creation may resume
during preparation. Normal execution requires a completed inventory and an
existing database and role.

The runtime supervisor holds a lease across launch, cancellation and cleanup.
Each execution gets fresh passwords through a private, temporary plaintext
`/pioneer/resources.json` mount. They are excluded from the inventory. The
supervisor revokes both grants even when one service fails. Gateway startup
revokes stale PostgreSQL logins and attempts to retire a previous KiviDB child.

The KiviDB administrator key lives in GatewaySecrets. Each process uses a
password derived from that key and a fresh random nonce. The owner file stores
the nonce, port and PID. The ACL file stores a password verifier. PostgreSQL
keeps its existing private cluster credentials.

## Recovery

Only the prepared update phase creates a checkpoint. The marker is published
after the requested snapshots complete. A resumed activation verifies the
target fingerprint, inventory and expected snapshots. Rollback first checks
the file backup and package journal, then validates the service inputs.

PostgreSQL clones the snapshot before switching database names in a transaction.
KiviDB verifies the checksum and namespace, restores records with their remaining
lifetimes and then removes extra keys. A queue snapshot without a checksum
cannot be restored. The filesystem and both services commit independently.
An interrupted rollback stays in the package journal for replay while execution
is blocked.

## Usage

Catalog lists and ordinary status reads do no resource measurements. An
administrator can request usage on the details RPC for one installation.
The measurements have a time budget and leave stopped services idle.
