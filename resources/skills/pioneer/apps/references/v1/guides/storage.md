# App storage

Write persistent data under the directory returned by `app.appData`, or read the absolute path from `APP_DATA` in a backend without the SDK. It belongs to one App installation in one workspace. A Dev App can use the project directory for convenience. All open views and the App's agent tools can reach that backend. Your App decides which records they share.

## Pick the scope for each record

| Record | Scope and key |
| --- | --- |
| Shared workspace record | Store once per installation. Every admitted viewer sees the same record only if the App grants that access. |
| Personal Todo lists or preferences | Key by the authenticated user ID. Todo stores one JSON file per user, keyed by a hash of the authenticated ID. |
| Agent-created records | Keep the actor and initiating user separately when the action has both. Apply the same document access rules as the view. |
| Per-view UI state | Keep transient state in the browser or project it from a persisted document. Keep state that must survive a view close in your backend. |

```ts
import { join } from 'node:path';

const { user } = app.authenticateRequest(nodeRequestHeaders(req));
const preferences = join(app.appData, 'users', user.id, 'preferences.json');
```

Create parent directories under `app.appData`. Use authenticated IDs or app-generated keys in paths. For user-supplied filenames, keep the display name as metadata and store the bytes under an internal key.

## Handle concurrent writes

The [Node versions](https://docs.getpioneer.dev/develop-apps/first-app) perform each read-modify-write synchronously. The [Python version](https://docs.getpioneer.dev/develop-apps/first-app-python) holds its state lock while committing. Both write to a temporary file in the same directory and rename it into place. The example caps each list at 100 tasks and uses one writer process for the JSON file. For multiple processes, compound changes, crash-durable commits, or larger documents, use storage with transactions and appropriate locking.

A browser and an agent can edit the same record. Put validation and mutations in a shared backend service, return a version with reads, and require the expected version with a write when overwrites would lose data. On a conflict, reload the current version and apply a new edit. Give retryable write operations an idempotency key if a client may lose the response after commit.

## Plan for updates and restarts

1. Keep generated files, caches, and the live database out of your release. Package migrations alongside the backend.
2. Run migrations against the data directory during startup. Hold the readiness response until the migration commits.
3. Keep the old format readable long enough to retry or recover from a failed migration, or provide an explicit export and import path.
4. Verify a new archive by updating a test installation with existing data. Open the view, run the agent tool, and check the same record after a backend restart.

Stopping or idle-unloading an installed backend releases its live execution. It does not erase the data directory. Removing an App offers a purge option. An ordinary release update keeps the installation's data path. See [App runtime](https://docs.getpioneer.dev/architecture/apps/runtime) and [Manage Apps](https://docs.getpioneer.dev/apps/managing).

## Know which filesystem the process sees

Inside the App sandbox, `/app` and the optional `/payload` mount are read-only. The App can write its data to `/data`. An App-owned native stdio MCP process sees the real host directory in its `APP_DATA` environment variable. If both processes write that directory, coordinate them using the same store and transaction rules. The sandbox limits growth through its data mount. Native writers can grow the host directory directly.

The Dev App fallback uses `.pioneer-data` in the project directory. To give two dev processes separate state, set `APP_DATA` to different absolute paths. Move real user data into a development environment only through an authorized export with the relevant access controls.

## Managed databases

An installed App can request a private PostgreSQL database and a KiviDB key and channel namespace. Gateway runs one PostgreSQL server for Pioneer and its Apps. It starts one KiviDB process when an App first needs it. Keep the drivers and migrations in your release. Pioneer supplies the servers.

Add this field to an App with a managed runtime.

```json
{
  "resources": {
    "postgres": { "extensions": ["unaccent", "pg_trgm", "vector"] },
    "kividb": { "lua": true }
  }
}
```

Omit either service to run without it. Use an empty object for a database with no extensions or a KiviDB user without Lua. The supported extensions are `citext`, `hstore`, `ltree`, `pg_trgm`, `unaccent` and `vector`. Gateway rejects duplicates, unknown options, user-supplied database names and credentials. Managed PostgreSQL requires the bundled cluster. A Gateway configured with an external database URL leaves cluster administration to its operator. Standalone development uses the application's own local configuration.

### Connect from a backend

```ts
import { createAppServerContext } from "@pioneercompany/app-sdk/server";
import { Pool } from "pg";
import { Redis } from "ioredis";
import { Queue } from "bullmq";

const app = await createAppServerContext();
const { postgres, kividb } = await app.resources();
if (!postgres || !kividb?.lua) throw Error("Database and queue services required");
const pool = new Pool({ connectionString: postgres.url, max: postgres.poolSize });
const redis = new Redis(kividb.url);
const queue = new Queue("mail", { connection: redis, prefix: kividb.prefix });
await redis.set(kividb.prefix + ":cache:version", "1", "EX", 60);
```

In Python, call `resources = await app.resources()`. Worker processes can call `readAppResources()` in TypeScript or `await read_app_resources()` in Python without creating a view context. Pass the file path to child processes through `PIONEER_RESOURCES`. The URLs contain passwords and must stay in the backend.

Other server runtimes can read the UTF-8 JSON file named by `PIONEER_RESOURCES`. Gateway mounts it read-only at `/pioneer/resources.json` for one execution. The object contains `version` (1), `installationId`, and the requested service objects. PostgreSQL supplies `url`, `poolSize` and `maxConnections`. KiviDB supplies `url`, `prefix` and `lua`. The file is absent if the App requested no services. Read it again on every launch. Never persist the URLs in `APP_DATA`, send them to a view or include them in logs.

### Data and limits

* One installation in one workspace owns its records. Use the authenticated user's ID to authorize access within that installation. An update keeps the same installation ID.
* Run migrations before reporting readiness. The role can create schemas, tables and indexes. Gateway owns the database and provisions extensions. Budget eight PostgreSQL sessions across all processes, including workers. The suggested pool size is four. Close pools on shutdown. Admission reserves capacity for both Gateway pools.
* Use the supplied prefix followed by a colon on every ordinary key and Pub/Sub channel. Pass the prefix unchanged to BullMQ. Request Lua for BullMQ. Every installation shares the server's 256 MiB memory budget. The server uses AOF and `noeviction`. Set TTLs on caches, expire finished jobs, handle rejected writes and keep authoritative records in PostgreSQL. Handle repeated jobs idempotently.
* Administrators can see measured database size, active session count and estimated key memory in App settings. Measurements are best effort. A busy or stopped service can leave a value unavailable.
* Before a managed update Gateway takes a local database clone and snapshots the installation's KiviDB keys with expiry times. It restores them with the data directory during activation rollback. These local recovery copies share the host's failure domain. Keep independent backups for host loss.
* Stopping a backend revokes its logins. Keeping data on removal preserves the installation for a later reinstall. Purging deletes the database, role, queue namespace and local recovery copies. A later version that omits a service stops receiving its credentials.

### Apps that run on a schedule

Explain the setting to users during setup if your App needs continuous background processing. Ask them to open the App's page in Pioneer, go to Settings and turn off **Auto unload**. Leave this choice to the user. When an App is unloaded its worker stops. Queued work resumes when the App starts again. Turning off Auto unload still requires Gateway and the host to be running.
