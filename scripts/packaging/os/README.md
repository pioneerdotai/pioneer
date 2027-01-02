# Gateway OS integration contract

Release produces pioneer-gateway-linux-x86_64-os.zip and pioneer-gateway-linux-aarch64-os.zip.
The OS installs the root-owned executable as /usr/lib/pioneer/pioneer (0755) and
pioneer-gateway.service under /usr/lib/systemd/system (0644), enables the unit
and owns replacement, restart and rollback. The archive includes no service
runtimes, state or credentials. Build the os feature of pioneer-cli separately
from computer-use. Use the same Gateway protocol and client pairing flow.

## Process groups

The system unit requires unified cgroups v2 and systemd support for
`DelegateSubgroup`. Keep the full hierarchy visible. Gateway runs in the
`gateway` child of its service and writes only inside that service. It fails
startup if delegation is unavailable. The `work` sibling holds one group per
thread or independent service instance. Each launch gets its own leaf.
Gateway runs the provider protocol and native agent loop outside these leaves.

The host keeps 2 GiB of headroom. Gateway divides available growth among
owners and then among their leaves before each launch. Releasing a process
lease wakes the worker to reclaim empty leaves and redistribute their
allowances. A surviving background process keeps its leaf until the last
member exits. A single worker waits in epoll for lease releases, changes to
`cgroup.events` and `memory.events.local`, and host memory pressure. The PSI
trigger fires at 100 ms of accumulated memory stalls in a two-second window.
After a burst of limit events the worker batches further limit notifications
for 200 ms. This delay does not apply to process exits.

Each rebalance reads current RAM and swap usage. On launches, exits and
pressure events, Gateway compares the target limits with the values it last
read or successfully wrote for each leaf. A failed write invalidates the
cached value. Periodic checks read all three limits from the kernel again.
Comparisons use whole pages.

A process can free memory silently. While work remains, Gateway verifies
the limits every ten seconds. Launches and exits do not postpone this check.
If PSI or a leaf subscription is unavailable, Gateway checks once a second
and retries the missing subscriptions during that check. Once coverage is
restored, the ten-second interval resumes. When the last group disappears,
the worker closes the PSI monitor and waits indefinitely for the next launch.

Each leaf keeps its existing charges. The kernel starts reclaim halfway
through the growth allowance. RAM and swap ceilings follow current counters.
CPU and I/O use
relative weights under contention where the device supports weighting.
The task ceilings are 4,096 per owner and 32,768 across work. The unit keeps
running after an OOM. A provider may lose only a child. A command, terminal
or browser loses its whole leaf on a local OOM.

For diagnosis, read `memory.events.local` on the leaf and its parents.
A kill in a leaf does not by itself prove that the leaf hit its own maximum.
The shared host can still experience global memory pressure. Use
`pioneer_os_doctor({"section":"resources"})` to inspect the host, Gateway
and the calling thread. The report includes aggregate task counts for
`system.slice`, the service and its work subtree. It exposes individual
process groups only for the calling thread.

The service sets the soft file descriptor limit to 65,536 and the hard
limit to 524,288. Children inherit these limits. The report distinguishes
Gateway's open descriptors from per-user limits for tasks and inotify.
The inotify counters cover the resource supervisor only. Missing watches
or an unavailable PSI monitor activate the one-second fallback while work
is running. No additional polling is needed to produce the report.

### Reproduce the local OOM test

Use a disposable Linux guest with the image sandbox directories. Build the
`pioneer-process` library test binary with the `os` feature and copy it to
`/usr/bin/test-process` in the guest. Run the ignored test in its own service.

```sh
systemd-run --unit=pioneer-process-test --wait --pipe --collect \
    -p User=pioneer -p Group=pioneer -p 'Delegate=cpu memory io pids' \
    -p DelegateSubgroup=gateway -p OOMPolicy=continue -p NoNewPrivileges=yes \
    -p CapabilityBoundingSet= -p ProtectSystem=strict -p ReadOnlyPaths=/sys/fs/cgroup \
    -p ReadWritePaths=/sys/fs/cgroup/system.slice/pioneer-process-test.service \
    /usr/bin/test-process --include-ignored --nocapture --test-threads=1
```

The test caps its own work subtree at 256 MiB, uses 19 sleeping processes as
provider stand-ins and forces an allocation failure in a separate command.
It checks the local OOM counters, sibling survival, prompt response to
`memory.high`, recovery with a missing watch, and removal of all watches.
An ordinary exit code of 137 must not produce a memory error. Run the guest
with both `psi=1` and `psi=0` to exercise both refresh intervals.

## Files and account

Provision the unprivileged pioneer user and group, with access to /dev/kvm via
the kvm group. Its home is /var/lib/pioneer-home. The system unit creates
that directory, /var/lib/pioneer-workdir (default working directory) and
/var/lib/pioneer (Gateway state). Persist all three across upgrades. Keep
service data on persistent storage under the respective service accounts.

PioneerOS prepares the shared XFS quota before Gateway starts. Keep app
packages and their writable data under apps, and VM state under apps-runtime.
Classify every new runtime directory in the OS storage policy. The host
doctor flags unknown top-level directories. Gateway uses a private tmpfs
for /tmp capped at 10% of RAM. It disappears on service restart.

Install a root-owned /etc/pioneer/gateway.toml. An empty file selects the
production defaults. The service name and state directory are fixed. Ignore
user configuration, PIONEER_CONFIG and DATABASE_URL in this edition.
Provision /etc/pioneer/credentials as root:pioneer 0750. Give each file
below an independent random 64-hex-character value, optionally followed by
a newline. Use root:pioneer 0640. Never distribute values in images or environment
variables. Give each service its own matching secret through its private
configuration. Restart the Gateway after coordinated credential rotation.

## OS-owned services

All administrative endpoints must bind only to IPv4 loopback. Reserve their
ports for the corresponding services. Run one Gateway per deployment.

* pioneer-postgres.service on 5432 owns a dedicated PostgreSQL cluster with
  pgvector and database pioneer. Match the PostgreSQL major and extensions in
  scripts/packaging/postgres-runtime.py. The postgres file authenticates the
  pioneer cluster administrator, which owns the database and provisions App
  databases and roles. The postgres-reader file authenticates pioneer_reader,
  a LOGIN without superuser or create rights, with pg_read_all_data and CONNECT
  on pioneer. Use password authentication. The Gateway applies migrations.
  Recovery revokes public CONNECT on the built-in databases and retires stale
  App logins. Never point this service at a shared cluster. Keep PGDATA, base
  and WAL on the volume mounted at /var/lib/pioneer-postgres. Gateway needs
  statfs access to this mount point for index maintenance. Keep PGDATA private.
* pioneer-kividb.service on 6379 uses the kividb file for the default ACL
  administrator. Enable Lua, ACL USERS, ACL DELUSER, AOF and noeviction, with
  no idle timeout. The instance is dedicated to Pioneer. Only the administrator
  should be provisioned in the ACL file. The Gateway retires previous pa_
  leases on startup and watches its authenticated connection for termination.
* pioneer-livekit.service uses the livekit file for API key pioneer-os.
  Use port 7880, RTC UDP 7882, no RTC TCP, room auto_create disabled and
  empty and departure timeouts of 150 seconds. Configure node IP at the service.
  For relay_media enable ICE Lite, loopback candidates and a 127.0.0.1/32 IP
  filter. For direct calls configure signaling_url and the advertised network
  at deployment. The Gateway authenticates ListRooms when calls are enabled.

## Execution

Install trusted native CLI tools in /usr/bin or /usr/local/bin. Keep /var/usrlocal root-owned when /usr/local resolves there. Linux must
support Nono with Landlock and expose usable KVM. The mandatory native
policy is in crates/os-policy. Full Access remains subject to it. The home and working
directories are shared by agents. Nono does not separate one
agent from another. Turn restrictions still apply. Gateway uses the Nono Rust
library directly. At startup it verifies that sandboxed code can write to
the working directory and cannot read or write private Gateway state.
The write probe retries on the private tmpfs for EDQUOT. For ENOSPC it
retries only when live XFS counters show zero free project blocks while
the same filesystem still has available blocks and inodes. If the counters
cannot confirm quota exhaustion, startup returns the original error.
The private-state denial checks still run. Agents may read aggregate usage
under /run/pioneer-storage. Only the host service can update it.
The image does not need the Nono CLI. PioneerOS supplies the kernel,
service units, service configurations, SELinux policy and resource limits.

## Microsandbox

Install the SDK's pinned runtime release under `/usr/libexec/pioneer/msb`.
Ship `msb` and `agentd` with mode 0755 and `libkrunfw.so` and `gateway.json`
with mode 0644. Use regular files owned by root. Verify the three release
assets against their pinned digests when building the image.

```json
{
  "paths": {
    "msb": "/usr/libexec/pioneer/msb/msb",
    "agentd": "/usr/libexec/pioneer/msb/agentd",
    "libkrunfw": "/usr/libexec/pioneer/msb/libkrunfw.so"
  }
}
```

Gateway checks the resolved paths and the version embedded in `msb` before
accepting connections. Upgrade the runtime and Gateway together. The OS
edition never installs a replacement. Apps and Workflow Code share private
state under `/var/lib/pioneer/apps-runtime/msb`. Guest OCI images have a
separate cache. Populate it before running those workloads offline.

## Local diagnostics

The OS service atomically publishes its version, bound address and startup
results for Nono and Microsandbox in `/run/pioneer-gateway/doctor.json`.
The directory is private to the service account. Doctor matches the systemd
invocation ID before using the file and checks `/health` and `/ready` locally.
Startup results describe that launch only. A workspace quota fallback verifies
writes in the private temporary directory and leaves a warning in Doctor.
A failure to publish diagnostics does not prevent Gateway startup.

## Integration acceptance

On a disposable installation, start with an empty Microsandbox home and
block outbound traffic. Confirm Gateway starts without creating a private
runtime. Run a guest from a local root filesystem or a cached image. Check
that a missing agent, an incompatible executable or a redirected runtime
path prevents startup without a download.

Verify service startup and device pairing with
both clients. Run a native CLI turn and a built-in turn with Full Access.
Verify workspace writes, denied reads of a test credential, denied system
writes, and persistence after Gateway restart. Exercise an App database,
KiviDB lease rotation, a call and a Workflow Code guest. Check that stopping
Gateway leaves service PIDs intact and that missing KVM, unavailable Nono
or invalid credentials fail closed. Run only on a dedicated fixture cluster.
