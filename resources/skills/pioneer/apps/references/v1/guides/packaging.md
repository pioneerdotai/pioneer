# Package a release

An App release is a gzip-compressed TAR with one top-level directory. Inside it, `app.json` selects the files Gateway installs. Publish the exact archive you install during verification.

<span id="stage-the-counter-example" />

<span id="stage-the-todo-example" />

## Stage the Todo release

Run these commands from the project root after [adding the skill and MCP config](https://docs.getpioneer.dev/develop-apps/agent-tools#wire-todo-into-pioneer). Finish the [PDF extension](https://docs.getpioneer.dev/develop-apps/rendering#render-a-pdf-for-the-caller) first to include the final Host API route and browser button. Set `slug` on the first line to `todo-next` for Next.js, `todo-py` for Python, or `todo-ts` for TypeScript. The stage contains the files selected for this release. Your development bootstrap and Todo data stay in the project.

```bash
slug=todo-next
stage=$(mktemp -d)
package_root="$stage/$slug"
mkdir -p "$package_root/runtime" dist
cp app.json .mcp.json "$package_root/"
cp -R assets skills "$package_root/"
```

If you added the [listing translations](https://docs.getpioneer.dev/develop-apps/manifest#localize-the-listing), stage both files named by that example before creating the archive.

```bash
mkdir -p "$package_root/locales"
cp locales/{en,pt-BR}.json "$package_root/locales/"
```

<Tabs>
<Tab title="Next.js">

Build the export again so the staged view matches your latest edits. Install only the backend's production dependencies in the stage.

```bash
(cd runtime && npx --no-install next build --webpack)
cp runtime/{server.mjs,tools.json,package.json,package-lock.json} "$package_root/runtime/"
cp -R runtime/out "$package_root/runtime/"
(cd "$package_root/runtime" && npm ci --omit=dev --ignore-scripts --no-bin-links)
```

</Tab>
<Tab title="Python">

```bash
cp runtime/{server.py,tools.json} "$package_root/runtime/"
cp -R runtime/view "$package_root/runtime/"
```

</Tab>
<Tab title="TypeScript">

```bash
cp runtime/{server.ts,tools.json} "$package_root/runtime/"
cp -R runtime/view "$package_root/runtime/"
```

</Tab>
</Tabs>

Create the archive and record its hash. On macOS, `COPYFILE_DISABLE=1` prevents TAR from adding AppleDouble metadata files.

```bash
archive="dist/$slug-0.1.0.tar.gz"
COPYFILE_DISABLE=1 tar -czf "$archive" -C "$stage" "$slug"
tar -tzf "$archive"
shasum -a 256 "$archive"
```

Check that all entries begin with the slug and include the manifest, assets, skill, runtime, browser files and MCP config. If you added any runtime files, stage those too. Keep this archive and digest for installation and publication.

## Archive rules and limits

| Limit | Release archive | Dev source snapshot |
| --- | --- | --- |
| Compressed size | 256 MiB | No archive |
| Expanded selected or package files | 1 GiB | 256 MiB |
| Single file | 256 MiB | 64 MiB |
| Paths | At most 16,384, depth up to 64 | Same |
| Skills and MCP servers | Up to 256 combined | Same |

Registry also caps `app.json` at 1 MiB. Use regular files and directories. Archive links, special files, duplicate paths, multiple top-level roots, and path traversal are rejected. Keep `.git`, dependency caches, bootstrap files, and live databases outside the stage. Use [the manifest reference](https://docs.getpioneer.dev/develop-apps/manifest) to check which directories are included in full.

## Package architecture-specific files

Apps with native components can ship an artifact for each Linux architecture they support. Build Linux `amd64` and `arm64` binaries or modules for the runtime image's ABI. On supported macOS and Windows hosts, Gateway also runs installed backends in a Linux sandbox. Verify runtime dependencies against the actual image. See [Gateway hosts and supported Linux architectures](https://docs.getpioneer.dev/architecture/apps/runtime#guest-environment) for the architecture map.

Place portable files in the manifest's `runtime.cwd`. Stage binaries for the two architectures in separate directories, for example `payload/linux-amd64` and `payload/linux-arm64`. Mark executable files readable and executable before hashing. Gateway exposes the selected directory at `/payload`, so `["/payload/hello-pioneer"]` starts the same named executable for either architecture.

Use a canonical member digest for each artifact. It covers the root directory at key `""`, member paths sorted by UTF-8 bytes, their modes, and file contents. Compute it **after staging** and preserve those modes when creating the archive. This Node script implements the representation used by Gateway.

```javascript scripts/payload-digest.mjs
import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { lstat, readdir } from 'node:fs/promises';
import { join } from 'node:path';

const directory = process.argv[2];
if (!directory || !(await lstat(directory)).isDirectory()) {
  throw new Error('Pass the staged payload directory');
}

const members = [];
async function collect(path, key) {
  const stat = await lstat(path, { bigint: true });
  if (!stat.isFile() && !stat.isDirectory()) throw new Error(`Invalid member: ${key}`);
  members.push({ path, name: Buffer.from(key, 'utf8'), stat });
  if (!stat.isDirectory()) return;
  for (const child of await readdir(path)) {
    await collect(join(path, child), key ? `${key}/${child}` : child);
  }
}

await collect(directory, '');
members.sort((a, b) => Buffer.compare(a.name, b.name));
const hash = createHash('sha256').update('pioneer-plugin-tree-v1\0');

const uint64 = (value) => {
  const bytes = Buffer.alloc(8);
  bytes.writeBigUInt64LE(BigInt(value));
  return bytes;
};
for (const { path, name, stat } of members) {
  const mode = Buffer.alloc(4);
  mode.writeUInt32LE(Number(stat.mode & 0o777n));
  hash.update(uint64(name.length)).update(name);
  hash.update(stat.isDirectory() ? 'd' : 'f').update(mode);
  if (stat.isFile()) {
    hash.update(uint64(stat.size));
    for await (const chunk of createReadStream(path)) hash.update(chunk);
  }
}
console.log(hash.digest('hex'));
```

For example, this command updates the staged native manifest from the staged trees. The native runtime also needs a common `runtime.cwd` directory. Here the two directories contain the same executable name.

```bash
amd64=$(node scripts/payload-digest.mjs "$package_root/payload/linux-amd64")
arm64=$(node scripts/payload-digest.mjs "$package_root/payload/linux-arm64")
node --input-type=module - "$package_root/app.json" "$amd64" "$arm64" <<'JS'
import { readFileSync, writeFileSync } from 'node:fs';
const [manifestPath, amd64, arm64] = process.argv.slice(2);
const manifest = JSON.parse(readFileSync(manifestPath, 'utf8'));
manifest.runtime.environment = 'native';
manifest.runtime.command = ['/payload/hello-pioneer'];
manifest.runtime.artifacts = {
  'linux/amd64': { path: 'payload/linux-amd64', sha256: amd64 },
  'linux/arm64': { path: 'payload/linux-arm64', sha256: arm64 },
};
writeFileSync(manifestPath, JSON.stringify(manifest, null, 2) + '\n');
JS
```

The native executable example shows how to specify the payload and its digest in the manifest. Supply your own server binary with the same readiness and view routes. If you use only one architecture, publish only that entry and state the supported architecture. Registry's archive SHA-256 covers the final compressed bytes. It serves a separate purpose from the digest of an architecture-specific payload.

## Verify the installed release

Use a test workspace with a managed runtime Gateway on every architecture you claim to support.

1. Open **Apps** and [install the archive](https://docs.getpioneer.dev/apps/installing). Check the preview name, version and components. Review activation and required approvals.
2. In Desktop, select the installed App in **Apps** and click **Open App** in the details panel. Open it from Mobile on the same Gateway and workspace if the App supports Mobile.
3. Create a task, close the view, and open it again. After Gateway starts a new execution, check that the task still has the same ID, due date, and status.
4. Follow [Create a task from chat](https://docs.getpioneer.dev/develop-apps/agent-tools#create-a-task-from-chat) with the installed App selected through **Add apps** before each message. Click **Check summary PDF** in the installed Todo when Host rendering is available. The button should report the PDF byte count.
5. Update a test installation with existing data. Verify the migration, user access, and tool catalog. Test disable and re-enable if the App holds long-lived connections.
6. Retain the checked archive and its SHA-256. Pass those bytes to [PAS](https://docs.getpioneer.dev/develop-apps/publishing).

See [Installation architecture](https://docs.getpioneer.dev/architecture/apps/installation) for the preview fingerprint, package revisions, and component reconciliation.
