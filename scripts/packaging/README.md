# Gateway service packaging

Each service has its own build script and release artifact. The scripts accept
`--target <Rust target>` and `--out <new directory>`. Build each input on its
release runner. [release-platform.yml](../../.github/workflows/release-platform.yml)
defines the runners and build steps.

| Service | Build and validate | Release input | Installed executable |
| --- | --- | --- | --- |
| PostgreSQL and extensions | [postgres-runtime.py](postgres-runtime.py) | `--postgres postgres-runtime` | `runtime/postgres/bin/postgres` |
| KiviDB with Lua | [kividb-runtime.py](kividb-runtime.py) | `--kividb kividb-runtime` | `runtime/kividb/kividb` |
| LiveKit | [livekit-runtime.py](livekit-runtime.py) | `--livekit livekit-runtime` | `runtime/livekit/livekit-server` |

Windows executables have the `.exe` suffix. KiviDB ships with its license,
notice and the exact source archive used to build the binary. The
[shared build utilities](runtime-build.py) handle downloads, checksums and
native architecture checks.

## From release input to running service

1. [package-gateway.py](package-gateway.py) validates each input and stages the
   same service tree for the default and Computer Use variants. The macOS
   signing steps include the service binaries. Desktop embeds the Computer Use
   archive. [release.yml](../../.github/workflows/release.yml) checks the
   service payloads before publication.
2. The [CLI installer](../../crates/cli/src/installer.rs) unpacks the archive
   into a staging directory and activates the runtime with the Gateway.
   [runtime-layout](../../crates/runtime-layout/src/lib.rs) resolves the service
   directory for standalone installations and the macOS app bundle.
3. [PostgreSQL](../../crates/postgres/src/lib.rs) starts with Gateway when
   configured for the bundled cluster. [KiviDB](../../crates/kividb/src/server.rs)
   starts on first demand, including when Gateway uses an external database.
   Persistent data stays under the Gateway data home in `postgres/data` and
   `app-services/kividb` respectively.

## Updating Cua Driver

From the repository root, run `python3 scripts/packaging/update-cua.py 0.90.0`
with the desired release version (Python 3.11+ and Cargo). The script updates
the SDK tag and lockfile, the packaged binaries' checksums, license hashes and
the native tool schemas already selected by Pioneer. It does not build or
launch the driver.

Review SDK changes in Gateway and compare the browser schemas in
[browser_catalog.rs](../../crates/tools/src/handlers/computer_use/browser_catalog.rs)
with the driver's `cua-driver-core/src/browser/tools.rs`. New upstream tools
require a separate review of permissions and observation requirements before
adding them to `CUA_TOOL_NAMES`. Gateway owns the session and cursor setup.

## Upgrading the standalone server

Older default CLI installers reject unknown runtime directories. For the first
release containing `runtime/kividb`, use the installer from the new archive
or ship support for that directory in a preceding CLI release. The updated
installer still accepts older packages without KiviDB. If the directory is
present, the executable, license, notice and source archive must all be present.


See [managed application resources](../../crates/app-resources/README.md) for
installation, credential lifetimes, backups and recovery.
