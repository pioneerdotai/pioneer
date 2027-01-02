//! One delegated systemd subtree. Never put Gateway or another command in a
//! killable leaf. All paths below the delegation are generated locally.
mod events;
use super::{Limit, Owner, Role, budget::Usage};
use events::Events;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    fs::{self, OpenOptions},
    io::{self, Read, Write},
    os::{fd::AsRawFd, unix::fs::OpenOptionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, Weak},
    time::{Duration, Instant},
};
use tokio::process::Command;

const ROOT: &str = "/sys/fs/cgroup";
const SERVICE: &str = "/sys/fs/cgroup/system.slice/pioneer-gateway.service";
const CONTROLLERS: &str = "+cpu +memory +io +pids";
const HOST_RESERVE: u64 = 2 << 30;
const OWNER_TASKS: u64 = 4096;
const WORK_TASKS: u64 = 32768;
const REFRESH_INTERVAL: Duration = Duration::from_secs(10);
const FALLBACK_INTERVAL: Duration = Duration::from_secs(1);
static MANAGER: OnceLock<Supervisor> = OnceLock::new();

struct Supervisor {
    state: Mutex<Manager>,
    events: Events,
}

// A pending notification already covers all changes up to the next scan.
// Never wait for the supervisor when dropping a lease or holding its mutex.
fn notify() {
    if let Some(supervisor) = MANAGER.get() {
        supervisor.events.notify();
    }
}

fn page_limit(bytes: u64, page_size: u64) -> u64 {
    bytes - bytes % page_size
}

fn number(path: &Path, key: &str) -> io::Result<u64> {
    fs::read_to_string(path.join(key))?
        .trim()
        .parse()
        .map_err(io::Error::other)
}
fn field(data: &str, key: &str) -> io::Result<u64> {
    data.lines()
        .find_map(|line| {
            let mut parts = line.split_whitespace();
            if parts.next()? != key {
                return None;
            }
            parts.next()?.parse().ok()
        })
        .ok_or_else(|| io::Error::other(format!("missing counter {key}")))
}
fn set(path: &Path, key: &str, value: impl ToString) -> io::Result<()> {
    // Do not block Gateway on synchronous reclaim when changing max/high.
    OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path.join(key))?
        .write_all(value.to_string().as_bytes())
}
fn usage(p: &Path) -> io::Result<Usage> {
    Ok(Usage {
        ram: number(p, "memory.current")?,
        swap: number(p, "memory.swap.current")?,
    })
}
fn remaining(p: &Path, limit: &str, current: &str) -> io::Result<u64> {
    let max = fs::read_to_string(p.join(limit))?;
    if max.trim() == "max" {
        return Ok(u64::MAX);
    }
    Ok(max
        .trim()
        .parse::<u64>()
        .map_err(io::Error::other)?
        .saturating_sub(number(p, current)?))
}

struct Host {
    total: u64,
    available: u64,
    swap: u64,
    swap_free: u64,
}
impl Host {
    fn read() -> io::Result<Self> {
        let data = fs::read_to_string("/proc/meminfo")?;
        let bytes = |key| field(&data, key).map(|n| n * 1024);
        Ok(Self {
            total: bytes("MemTotal:")?,
            available: bytes("MemAvailable:")?,
            swap: bytes("SwapTotal:")?,
            swap_free: bytes("SwapFree:")?,
        })
    }
}

struct Leaf {
    path: PathBuf,
    handle: Weak<()>,
    role: Role,
    watches: [Option<events::Watch>; 2],
    // Last confirmed high, RAM and swap limits. Usage is always read live.
    limits: [Option<u64>; 3],
}
struct Group {
    path: PathBuf,
    leaves: Vec<Leaf>,
}
struct Manager {
    work: PathBuf,
    reserve: u64,
    page_size: u64,
    next_refresh: Instant,
    host_pressure: Option<fs::File>,
    next: u64,
    groups: HashMap<Key, Group>,
}

impl Manager {
    fn new(root: &Path, reserve: u64) -> io::Result<Self> {
        // SAFETY: sysconf reads a process-wide constant and takes no pointers.
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page_size <= 0 {
            return Err(io::Error::other("cannot determine the kernel page size"));
        }
        set(root, "cgroup.subtree_control", CONTROLLERS)?;
        let work = root.join("work");
        fs::create_dir_all(&work)?;
        set(&work, "cgroup.subtree_control", CONTROLLERS)?;
        set(&work, "memory.oom.group", 0)?;
        let budget = Host::read()?
            .total
            .checked_sub(reserve)
            .filter(|n| *n > 0)
            .ok_or_else(|| io::Error::other("host cannot provide PioneerOS memory reserve"))?;
        set(&work, "memory.max", budget)?;
        set(&work, "pids.max", WORK_TASKS)?;
        // Gateway keeps the default weight 100. Owners and their leaves are peers.
        set(&work, "cpu.weight", 50)?;
        if work.join("io.weight").try_exists()? {
            set(&work, "io.weight", 50)?;
        }
        Ok(Self {
            work,
            reserve,
            page_size: page_size as u64,
            next_refresh: Instant::now(),
            host_pressure: None,
            next: 0,
            groups: HashMap::new(),
        })
    }

    fn headroom(&self, host: &Host) -> io::Result<Usage> {
        let mut free = Usage {
            ram: host.available.saturating_sub(self.reserve),
            swap: host.swap_free,
        };
        for p in self.work.ancestors().take_while(|p| *p != Path::new(ROOT)) {
            free.ram = free.ram.min(remaining(p, "memory.max", "memory.current")?);
            free.swap = free
                .swap
                .min(remaining(p, "memory.swap.max", "memory.swap.current")?);
        }
        Ok(free)
    }

    fn collect(&mut self) -> bool {
        let mut removed = false;
        self.groups.retain(|_, g| {
            let before = g.leaves.len();
            // A shell can exit while an agent-browser daemon still owns the leaf.
            // rmdir is atomic and fails while any member remains.
            g.leaves.retain(|leaf| {
                if leaf.handle.strong_count() > 0 {
                    return true;
                }
                match fs::remove_dir(&leaf.path) {
                    Ok(()) => false,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => false,
                    Err(_) => {
                        // A managed service or terminal is owned until its
                        // supervisor drops the lease. Reap detached descendants
                        // by unique leaf, never by a reusable numeric PID.
                        if leaf.role != Role::Shell {
                            let _ = set(&leaf.path, "cgroup.kill", 1);
                        }
                        true
                    }
                }
            });
            removed |= before != g.leaves.len();
            !g.leaves.is_empty()
                || matches!(
                    fs::remove_dir(&g.path), Err(e) if e.kind() != io::ErrorKind::NotFound
                )
        });
        removed
    }

    // A launch already rebalanced synchronously. A batch of exits needs
    // just one pass, and only if a leaf actually became removable.
    fn maintain(&mut self, pressure: bool) -> io::Result<Option<Duration>> {
        let removed = self.collect();
        if self.groups.is_empty() {
            self.host_pressure = None;
            return Ok(None);
        }
        if pressure || removed || Instant::now() >= self.next_refresh {
            self.refresh()?;
        }
        Ok(Some(
            self.next_refresh.saturating_duration_since(Instant::now()),
        ))
    }

    fn refresh(&mut self) -> io::Result<()> {
        // Launches must not postpone verification or subscription recovery.
        let due = Instant::now() >= self.next_refresh;
        let events = &MANAGER.get().expect("manager initialized").events;
        if due {
            events.retry_sources();
            if self.host_pressure.is_none() {
                self.host_pressure = events.host_pressure().ok();
            }
        }
        let free = self.headroom(&Host::read()?)?;
        let mut updates = Vec::new();
        let mut covered = self.host_pressure.is_some();
        let owners = self.groups.len();
        for g in self.groups.values_mut() {
            let leaves = g.leaves.len();
            for leaf in &mut g.leaves {
                let share = free.share(owners, leaves);
                if due {
                    events.watch(&leaf.path, &mut leaf.watches);
                }
                covered &= leaf.watches.iter().all(Option::is_some);
                let path = &leaf.path;
                let used = usage(path)?;
                let cap = used.ceiling(share);
                // Start kernel reclaim halfway through the remaining allowance,
                // leaving room for redistribution before a local hard limit.
                let high = used.ram + share.ram / 2;
                for (cached, (key, current, target)) in leaf.limits.iter_mut().zip([
                    ("memory.high", "memory.current", high),
                    ("memory.max", "memory.current", cap.ram),
                    ("memory.swap.max", "memory.swap.current", cap.swap),
                ]) {
                    // cgroup v2 stores these limits in whole kernel pages.
                    let target = page_limit(target, self.page_size);
                    if due || cached.is_none() {
                        *cached = None;
                        let value = fs::read_to_string(path.join(key))?;
                        *cached = Some(match value.trim() {
                            "max" => u64::MAX,
                            n => n.parse().map_err(io::Error::other)?,
                        });
                    }
                    let old = cached.expect("limit read above");
                    if old != target {
                        updates.push((target > old, path, key, current, old, target, cached));
                    }
                }
            }
        }
        // Withdraw unused allowances before expanding others. Never deliberately
        // push an existing charge below its current usage to admit a new job.
        updates.sort_unstable_by_key(|u| u.0);
        for (increase, path, key, current, old, target, cached) in updates {
            let value = if increase {
                target
            } else {
                target.max(number(path, current)?)
            };
            if value != old {
                // A failed write must force a fresh read on the next pass.
                *cached = None;
                set(path, key, value)?;
                *cached = Some(value);
            }
        }
        if due {
            self.next_refresh = Instant::now() + REFRESH_INTERVAL;
        }
        if !covered {
            self.next_refresh = self.next_refresh.min(Instant::now() + FALLBACK_INTERVAL);
        }
        Ok(())
    }

    fn allocate(&mut self, role: Role, owner: Option<&Owner>) -> io::Result<Lease> {
        // The first refresh also sets up pressure monitoring. The worker
        // acquires the same lock, so it sees the fully configured leaf.
        let events = &MANAGER.get().expect("manager initialized").events;
        if self.groups.is_empty() {
            self.next_refresh = Instant::now();
            notify();
        }
        // Migration itself does not check pids.max, only fork/clone does.
        if number(&self.work, "pids.current")? >= WORK_TASKS {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                Limit::Tasks.message(),
            ));
        }
        self.next += 1;
        let id = self.next;
        // Infrastructure instances have independent owners. None is never
        // shared with a session or used as the key for multiple launches.
        let key = owner.cloned().map(Key::Thread).unwrap_or(Key::Instance(id));
        let g = match self.groups.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let path = self.work.join(format!("owner-{id}"));
                fs::create_dir(&path)?;
                if let Err(e) = set(&path, "cgroup.subtree_control", CONTROLLERS)
                    .and_then(|_| set(&path, "pids.max", OWNER_TASKS))
                {
                    let _ = fs::remove_dir(&path);
                    return Err(e);
                }
                entry.insert(Group {
                    path,
                    leaves: Vec::new(),
                })
            }
        };
        if number(&g.path, "pids.current")? >= OWNER_TASKS {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                Limit::Tasks.message(),
            ));
        }
        let path = g.path.join(format!("run-{id}"));
        fs::create_dir(&path)?;
        let handle = Arc::new(());
        let mut watches = [None, None];
        events.watch(&path, &mut watches);
        if watches.iter().any(Option::is_none) {
            // Interrupt a longer wait if a new leaf lost event coverage.
            events.notify();
        }
        g.leaves.push(Leaf {
            path: path.clone(),
            handle: Arc::downgrade(&handle),
            role,
            watches,
            limits: [None; 3],
        });
        let lease = Lease(Some(Active {
            path,
            _handle: handle,
        }));
        let path = lease.path();
        set(path, "memory.oom.group", u8::from(role != Role::Provider))?;
        set(path, "pids.max", OWNER_TASKS)?;
        self.collect();
        self.refresh()?;
        if number(path, "memory.max")? == 0 {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "PioneerOS has no available working memory",
            ));
        }
        Ok(lease)
    }
}

#[derive(Debug, Hash, Eq, PartialEq)]
enum Key {
    Thread(Owner),
    Instance(u64),
}

fn manager() -> io::Result<std::sync::MutexGuard<'static, Manager>> {
    MANAGER
        .get()
        .ok_or_else(|| io::Error::other("PioneerOS resource delegation is not initialized"))?
        .state
        .lock()
        .map_err(|_| io::Error::other("resource manager failed"))
}
pub fn initialize() -> io::Result<()> {
    if !fs::read_to_string("/proc/self/cgroup")?
        .lines()
        .any(|line| line == "0::/system.slice/pioneer-gateway.service/gateway")
    {
        return Err(io::Error::other(
            "Gateway must run in the delegated gateway subgroup",
        ));
    }
    start(Manager::new(Path::new(SERVICE), HOST_RESERVE)?)
}
fn start(state: Manager) -> io::Result<()> {
    MANAGER
        .set(Supervisor {
            state: Mutex::new(state),
            events: Events::new()?,
        })
        .map_err(|_| io::Error::other("resource manager already initialized"))?;
    std::thread::Builder::new()
        .name("pioneer-resources".into())
        .spawn(|| {
            let events = &MANAGER.get().unwrap().events;
            let mut pressure = false;
            let mut rearm = None;
            loop {
                let wait = match manager().and_then(|mut m| m.maintain(pressure)) {
                    Ok(wait) => wait,
                    Err(error) => {
                        eprintln!("PioneerOS resource update failed: {error}");
                        Some(FALLBACK_INTERVAL)
                    }
                };
                pressure = events.wait(wait, &mut rearm).unwrap_or_else(|error| {
                    eprintln!("PioneerOS resource event wait failed: {error}");
                    if let Ok(mut state) = manager() {
                        state.host_pressure = None;
                    }
                    std::thread::sleep(FALLBACK_INTERVAL);
                    true
                });
            }
        })?;
    Ok(())
}
#[derive(Debug)]
struct Active {
    path: PathBuf,
    _handle: Arc<()>,
}
#[derive(Default, Debug)]
pub struct Lease(Option<Active>);
impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(active) = self.0.take() {
            // Release the last strong reference before notifying collect().
            drop(active);
            notify();
        }
    }
}
impl Lease {
    fn path(&self) -> &Path {
        &self.0.as_ref().expect("active lease").path
    }
    pub(super) fn prepare(
        role: Role,
        owner: Option<&Owner>,
        command: &mut Command,
    ) -> io::Result<Self> {
        let lease = manager()?.allocate(role, owner)?;
        let procs = OpenOptions::new()
            .write(true)
            .open(lease.path().join("cgroup.procs"))?;
        // SAFETY: the pre-opened CLOEXEC descriptor is owned by this closure.
        // Only async-signal-safe write(2) runs after fork. "0" moves self.
        unsafe {
            command.pre_exec(move || {
                if libc::write(procs.as_raw_fd(), b"0".as_ptr().cast(), 1) != 1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        Ok(lease)
    }
    pub fn limit(&self) -> Option<Limit> {
        let p = &self.0.as_ref()?.path;
        let event = |file: &str, key: &str| {
            fs::read_to_string(p.join(file))
                .ok()
                .and_then(|s| field(&s, key).ok())
                .unwrap_or(0)
                > 0
        };
        if event("memory.events", "oom_kill") {
            Some(Limit::Memory)
        } else if event("pids.events", "max") {
            Some(Limit::Tasks)
        } else {
            None
        }
    }
}

fn storage_available() -> Option<u64> {
    let mut bytes = Vec::new();
    fs::File::open("/run/pioneer-storage/status.json")
        .ok()?
        .take(16 * 1024 + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() > 16 * 1024 {
        return None;
    }
    let data: Value = serde_json::from_slice(&bytes).ok()?;
    let uptime = fs::read_to_string("/proc/uptime").ok()?;
    quota(&data, uptime.split('.').next()?.parse().ok()?)
}

// Apply the same freshness and reserve contract as package delivery. The
// storage service already accounts for the reserve in available_bytes.
fn quota(data: &Value, now: u64) -> Option<u64> {
    let available = data["available_bytes"].as_u64()?;
    (data["project_id"] == 41001
        && data["reserve_bytes"] == 5_u64 << 30
        && now.checked_sub(data["sampled_at_boot_seconds"].as_u64()?)? <= 90
        && available
            <= data["limit_bytes"]
                .as_u64()?
                .saturating_sub(data["used_bytes"].as_u64()?)
        && data["directories"]
            .as_array()?
            .iter()
            .any(|d| d == "/var/lib/pioneer-workdir"))
    .then_some(available)
}

fn task_limit(dir: &Path) -> io::Result<Value> {
    let value = fs::read_to_string(dir.join("pids.max"))?;
    match value.trim() {
        "max" => Ok(json!("max")),
        n => Ok(json!(n.parse::<u64>().map_err(io::Error::other)?)),
    }
}

fn task_counts(dir: &Path) -> io::Result<Value> {
    Ok(json!({"current":number(dir,"pids.current")?, "max":task_limit(dir)?}))
}

fn rlimits(resource: rustix::process::Resource) -> Value {
    let limit = rustix::process::getrlimit(resource);
    let value = |n: Option<u64>| n.map_or(json!("unlimited"), Value::from);
    json!({"soft":value(limit.current), "hard":value(limit.maximum)})
}

fn open_fds() -> io::Result<usize> {
    // Exclude the descriptor opened by read_dir itself.
    fs::read_dir("/proc/self/fd")?
        .try_fold(0usize, |n, entry| entry.map(|_| n + 1))
        .map(|n| n.saturating_sub(1))
}

pub fn resources(owner: &Owner) -> io::Result<Value> {
    let host = Host::read()?;
    let m = manager()?;
    let free = m.headroom(&host)?;
    let mut leaves = Vec::new();
    let mut total = Usage::default();
    let mut tasks = 0;
    let mut owner_limit = json!(OWNER_TASKS);
    let mut missing = 0usize;
    let mut installed = 0usize;
    for watch in m
        .groups
        .values()
        .flat_map(|g| &g.leaves)
        .flat_map(|l| &l.watches)
    {
        if watch.is_some() {
            installed += 1;
        } else {
            missing += 1;
        }
    }
    let sources = MANAGER
        .get()
        .expect("manager initialized")
        .events
        .source_count();
    let psi = m.host_pressure.is_some();
    let fallback = !m.groups.is_empty() && (!psi || missing != 0);
    let work = m.work.clone();
    if let Some(g) = m.groups.get(&Key::Thread(owner.clone())) {
        total = usage(&g.path)?;
        tasks = number(&g.path, "pids.current")?;
        owner_limit = task_limit(&g.path)?;
        for leaf in &g.leaves {
            let p = &leaf.path;
            let used = usage(p)?;
            leaves.push(json!({
                "role":format!("{:?}",leaf.role),
                "memory_bytes":used.ram,
                "memory_high_bytes":number(p,"memory.high")?,
                "memory_max_bytes":number(p,"memory.max")?,
                "swap_bytes":used.swap,
                "swap_max_bytes":number(p,"memory.swap.max")?,
                "tasks":number(p,"pids.current")?,
                "task_limit":task_limit(p)?,
                "cpu_usage_usec":field(&fs::read_to_string(p.join("cpu.stat"))?,"usage_usec")?,
            }));
        }
    }
    drop(m);
    let service = work.parent().expect("service subtree");
    let slice = service.parent().expect("system slice");
    let inotify = Path::new("/proc/sys/fs/inotify");
    use rustix::process::Resource;
    let pressure = |name: &str| fs::read_to_string(format!("/proc/pressure/{name}")).ok();
    Ok(json!({
        "memory_total_bytes":host.total,
        "memory_available_bytes":host.available,
        "working_headroom_bytes":free.ram,
        "swap_total_bytes":host.swap,
        "swap_free_bytes":host.swap_free,
        "cpus":std::thread::available_parallelism()?.get(),
        "load_average":fs::read_to_string("/proc/loadavg")?.split_whitespace().take(3).collect::<Vec<_>>(),
        "pressure":{"cpu":pressure("cpu"),"memory":pressure("memory"),"io":pressure("io")},
        "storage_available_bytes":storage_available(),
        "gateway":{
            "open_fds":open_fds().ok(),
            "nofile":rlimits(Resource::Nofile),
            "nproc_per_uid":rlimits(Resource::Nproc),
        },
        "inotify":{
            "max_user_instances":number(inotify,"max_user_instances").ok(),
            "max_user_watches":number(inotify,"max_user_watches").ok(),
            "max_queued_events":number(inotify,"max_queued_events").ok(),
            "supervisor_instances":sources,
            "supervisor_watches":installed,
            "missing_watches":missing
        },
        "supervisor":{"host_psi_active":psi, "fallback_active":fallback},
        "task_groups":{
            "system_slice":task_counts(slice).ok(),
            "service":task_counts(service).ok(),
            "work":task_counts(&work)?,
        },
        "owner_task_limit":owner_limit,
        "owner_tasks":tasks,
        "owner_memory_bytes":total.ram,
        "owner_swap_bytes":total.swap,
        "processes":leaves
    }))
}

pub fn working_memory() -> io::Result<u64> {
    number(&manager()?.work, "memory.current")
}

/// Doctor is the trusted image binary and needs its existing host inspection
/// permissions. Only install placement, leaving its existing sandbox unchanged.
pub fn prepare_doctor(command: &mut Command) -> io::Result<Lease> {
    Lease::prepare(Role::Diagnostic, None, command)
}

impl Lease {
    /// portable-pty owns pre_exec. Start only the image's non-interactive
    /// bash with the existing filtered PTY environment. No user text is
    /// interpreted by this bootstrap. Stop before starting the requested argv.
    pub fn prepare_pty(argv: &mut Vec<std::ffi::OsString>, shell: &str) -> io::Result<Self> {
        let lease = manager()?.allocate(Role::Pty, None)?;
        let mut args = std::mem::take(argv);
        if args.is_empty() {
            args.extend([shell.into(), "-l".into()]);
        }
        argv.extend(
            [
                "/usr/bin/bash",
                "--noprofile",
                "--norc",
                "-c",
                r#"kill -STOP "$$" && exec -- "$@""#,
                "pioneer-pty",
            ]
            .map(std::ffi::OsString::from),
        );
        argv.append(&mut args);
        Ok(lease)
    }

    pub fn resume_pty(&self, pid: Option<u32>) -> io::Result<()> {
        let pid = pid
            .filter(|p| *p > 0 && *p <= i32::MAX as u32)
            .ok_or_else(|| io::Error::other("missing PTY pid"))?;
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            // SAFETY: the caller exclusively owns this unreaped child. WNOWAIT
            // leaves exit status for portable-pty even on bootstrap failure.
            let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
            if unsafe {
                libc::waitid(
                    libc::P_PID,
                    pid,
                    &mut info,
                    libc::WSTOPPED | libc::WEXITED | libc::WNOWAIT | libc::WNOHANG,
                )
            } < 0
            {
                return Err(io::Error::last_os_error());
            }
            if info.si_code == libc::CLD_STOPPED && unsafe { info.si_status() } == libc::SIGSTOP {
                break;
            }
            if info.si_code != 0 || std::time::Instant::now() >= deadline {
                return Err(io::Error::other("PTY did not stop before exec"));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        set(self.path(), "cgroup.procs", pid)?;
        // SAFETY: no reaper is running yet, so the pid cannot be reused.
        if unsafe { libc::kill(pid as i32, libc::SIGCONT) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{spawn, spawn_shell};
    #[test]
    fn limits_use_the_kernel_page_size() {
        for size in [4096, 16384, 65536] {
            assert_eq!(page_limit(size - 1, size), 0);
            assert_eq!(page_limit(size, size), size);
            assert_eq!(page_limit(3 * size - 1, size), 2 * size);
        }
    }

    // Observe the real supervisor. Do not run maintenance from the test.
    async fn wait_for(timeout: Duration, ready: impl Fn() -> io::Result<bool>) -> io::Result<()> {
        tokio::time::timeout(timeout, async {
            while !ready()? {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Ok(())
        })
        .await
        .map_err(|_| io::Error::other("timed out waiting for cgroup maintenance"))?
    }

    #[test]
    fn quota_ignores_stale_or_inconsistent_reports() {
        let mut data = json!({"reserve_bytes":5_u64<<30,"project_id":41001,"sampled_at_boot_seconds":40,"limit_bytes":120,"used_bytes":20,"available_bytes":100,"directories":["/var/lib/pioneer-workdir"]});
        assert_eq!(quota(&data, 45), Some(100));
        assert_eq!(quota(&data, 131), None);
        assert_eq!(quota(&data, 39), None);
        data["available_bytes"] = json!(101);
        assert_eq!(quota(&data, 45), None);
    }

    #[test]
    fn allocate_in_child() {
        if std::env::var_os("PIONEER_TEST_HIGH").is_some() {
            std::io::stdin().read_to_end(&mut Vec::new()).unwrap();
            std::hint::black_box(vec![1u8; 12 * 1024 * 1024]);
        }
        if std::env::var_os("PIONEER_TEST_TOUCH_MEMORY").is_some() {
            let mut data = Vec::new();
            for _ in 0..320 {
                data.push(vec![1u8; 1024 * 1024]);
                std::hint::black_box(&data);
            }
        }
    }

    #[tokio::test]
    #[ignore = "requires an isolated Linux guest with a delegated test subtree and the OS sandbox roots"]
    async fn isolated_command_oom() -> io::Result<()> {
        let root = Path::new("/sys/fs/cgroup/system.slice/pioneer-process-test.service");
        assert!(
            fs::read_to_string("/proc/self/cgroup")?
                .lines()
                .any(|s| s == "0::/system.slice/pioneer-process-test.service/gateway")
        );
        let mut state = Manager::new(root, 64 << 20)?;
        // Bound this test even on a large guest.
        set(&state.work, "memory.max", 256 << 20)?;
        set(&state.work, "memory.swap.max", 0)?;
        assert_eq!(state.maintain(false)?, None);
        start(state)?;
        let test_owner = Owner::thread("w", "a");
        let failed = Command::new("/usr/bin/missing");
        assert!(spawn_shell(failed, Some(&test_owner)).is_err());
        wait_for(Duration::from_millis(750), || {
            Ok(manager()?.groups.is_empty())
        })
        .await?;
        // The child crosses a low soft limit without exiting its lease.
        // Its high event should wake the worker before even the short timer.
        let mut probe = Command::new(std::env::current_exe()?);
        probe
            .args(["--exact", "linux::tests::allocate_in_child"])
            .env("PIONEER_TEST_HIGH", "1")
            .stdin(std::process::Stdio::piped());
        let (mut probe, probe_lease) = spawn_shell(probe, Some(&test_owner))?;
        {
            let m = manager()?;
            let psi = m.host_pressure.is_some();
            let watched = m.groups.values().all(|g| {
                g.leaves
                    .iter()
                    .all(|l| l.watches.iter().all(Option::is_some))
            });
            assert!(watched);
            eprintln!("host PSI monitor active = {psi}");
            assert_eq!(m.next_refresh > Instant::now() + FALLBACK_INTERVAL, psi);
        }
        set(probe_lease.path(), "memory.high", 4 << 20)?;
        drop(probe.stdin.take());
        wait_for(Duration::from_millis(750), || {
            Ok(number(probe_lease.path(), "memory.high")? > 4 << 20)
        })
        .await?;
        assert!(probe.wait().await?.success());
        assert!(
            field(
                &fs::read_to_string(probe_lease.path().join("memory.events.local"))?,
                "high"
            )? > 0
        );
        assert_eq!(probe_lease.limit(), None);

        // Simulate lost subscriptions and a silent kernel-side change after
        // the child exited. Ordinary refreshes must not postpone recovery.
        let psi_available;
        {
            let mut m = manager()?;
            psi_available = m.host_pressure.take().is_some();
            let leaf = m
                .groups
                .values_mut()
                .flat_map(|g| &mut g.leaves)
                .find(|leaf| leaf.path == probe_lease.path())
                .unwrap();
            assert!(leaf.limits.iter().all(Option::is_some));
            drop(leaf.watches[1].take());
            m.refresh()?;
            let deadline = m.next_refresh;
            assert!(deadline <= Instant::now() + FALLBACK_INTERVAL);
            m.refresh()?;
            assert_eq!(m.next_refresh, deadline);
            set(probe_lease.path(), "memory.high", 4 << 20)?;
            notify();
        }
        wait_for(Duration::from_secs(3), || {
            let m = manager()?;
            let leaf = &m.groups.values().next().unwrap().leaves[0];
            Ok(leaf.watches.iter().all(Option::is_some)
                && m.host_pressure.is_some() == psi_available
                && number(probe_lease.path(), "memory.high")? > 4 << 20)
        })
        .await?;
        {
            let m = manager()?;
            let leaf = &m.groups.values().next().unwrap().leaves[0];
            for (cached, key) in
                leaf.limits
                    .iter()
                    .zip(["memory.high", "memory.max", "memory.swap.max"])
            {
                assert_eq!(*cached, Some(number(&leaf.path, key)?));
            }
            assert_eq!(
                m.next_refresh > Instant::now() + FALLBACK_INTERVAL,
                psi_available
            );
            assert_eq!(MANAGER.get().unwrap().events.watch_count()?, 2);
        }
        drop(probe_lease);
        let mut script = Command::new("/usr/bin/sh");
        script.args(["-c", "exit 137"]);
        let (mut child, lease) = spawn_shell(script, Some(&test_owner))?;
        assert_eq!(child.wait().await?.code(), Some(137));
        assert_eq!(lease.limit(), None);
        drop(lease);
        let mut args = vec![
            "/usr/bin/sh".into(),
            "-c".into(),
            r#"test "$1" = '$literal' && exec /usr/bin/sleep 30"#.into(),
            "test".into(),
            "$literal".into(),
        ];
        let terminal = Lease::prepare_pty(&mut args, "/usr/bin/sh")?;
        assert_eq!(args.last().unwrap(), "$literal");
        let mut stop_command = std::process::Command::new(&args[0]);
        stop_command.args(&args[1..]);
        let mut stopped = crate::launch(|| stop_command.spawn())?;
        terminal.resume_pty(Some(stopped.id()))?;
        assert_eq!(
            number(terminal.path(), "cgroup.procs")?,
            u64::from(stopped.id())
        );
        stopped.kill()?;
        stopped.wait()?;
        drop(terminal);
        // A Gateway terminal and its ACP provider get distinct leaves but
        // one owner. A local task exhaustion must not affect the provider.
        let mut provider = Command::new("/usr/bin/sleep");
        provider.arg("30");
        let (mut provider, provider_lease) =
            spawn(provider, true, Role::Provider, Some(&test_owner))?;
        let original = number(provider_lease.path(), "memory.max")?;
        let mut terminal = Command::new("/usr/bin/sh");
        terminal
            .args(["-c", "read line; /usr/bin/sleep 2 & wait"])
            .stdin(std::process::Stdio::piped());
        let (mut terminal, terminal_lease) = spawn_shell(terminal, Some(&test_owner))?;
        assert_ne!(terminal_lease.path(), provider_lease.path());
        assert_eq!(
            terminal_lease.path().parent(),
            provider_lease.path().parent()
        );
        assert!(number(provider_lease.path(), "memory.max")? < original);
        assert_eq!(
            resources(&test_owner)?["processes"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            resources(&Owner::thread("other", "a"))?["processes"],
            json!([])
        );
        set(terminal_lease.path(), "pids.max", 1)?;
        drop(terminal.stdin.take());
        terminal.wait().await?;
        assert_eq!(terminal_lease.limit(), Some(Limit::Tasks));
        assert!(provider.try_wait()?.is_none());
        // Releasing the terminal must restore the provider's allowance before
        // the one-second fallback, even when the worker was previously idle.
        drop(terminal_lease);
        wait_for(Duration::from_millis(750), || {
            Ok(number(provider_lease.path(), "memory.max")? > original * 3 / 4)
        })
        .await?;
        Box::into_pin(provider.kill()).await?;
        drop(provider_lease);
        // A daemon inherits the command leaf even after its launcher exits.
        let mut launcher = Command::new("/usr/bin/sh");
        launcher.args(["-c", "/usr/bin/sleep 60 &"]);
        let (mut child, daemon) = spawn_shell(launcher, Some(&test_owner))?;
        let path = daemon.path().to_owned();
        assert!(child.wait().await?.success());
        drop(daemon);
        assert_eq!(
            field(
                &fs::read_to_string(path.join("cgroup.events"))?,
                "populated"
            )?,
            1
        );
        let mut sandbox = Command::new("/usr/bin/sh");
        sandbox
            .args(["-c", r#": > "$1""#, "probe"])
            .arg(path.join("pids.max"));
        let (mut probe, lease) = spawn_shell(sandbox, Some(&test_owner))?;
        assert!(
            !probe.wait().await?.success(),
            "sandbox allowed writing a sibling cgroup"
        );
        drop(lease);
        set(&path, "cgroup.kill", 1)?;
        // No more lease notifications arrive for a detached daemon.
        // cgroup.events must wake the worker when its last process exits.
        wait_for(Duration::from_millis(750), || Ok(!path.try_exists()?)).await?;
        let mut orphan = Command::new("/usr/bin/sleep");
        orphan.arg("30");
        let (mut orphan, old) = spawn(orphan, true, Role::Provider, Some(&test_owner))?;
        let mut successor = Command::new("/usr/bin/sleep");
        successor.arg("30");
        let (mut successor, new) = spawn(successor, true, Role::Provider, Some(&test_owner))?;
        drop(old);
        let status = tokio::time::timeout(Duration::from_secs(3), orphan.wait())
            .await
            .expect("reap old generation")?;
        assert!(!status.success());
        assert!(successor.try_wait()?.is_none());
        Box::into_pin(successor.kill()).await?;
        drop(new);
        let mut siblings = Vec::new();
        for i in 0..19 {
            let owner = Owner::thread("workspace", &i.to_string());
            let mut cmd = Command::new("/usr/bin/sleep");
            cmd.arg("150");
            let (child, lease) = spawn(cmd, true, Role::Provider, Some(&owner))?;
            assert_eq!(number(lease.path(), "memory.oom.group")?, 0);
            assert_eq!(
                number(lease.path(), "cgroup.procs")?,
                u64::from(child.id().unwrap())
            );
            siblings.push((child, lease));
        }
        let owner = Owner::thread("workspace", "19");
        let mut cmd = Command::new(std::env::current_exe()?);
        cmd.args(["--exact", "linux::tests::allocate_in_child"])
            .env("PIONEER_TEST_TOUCH_MEMORY", "1");
        let (mut child, lease) = spawn_shell(cmd, Some(&owner))?;
        assert_eq!(number(lease.path(), "memory.oom.group")?, 1);
        let sample = resources(&owner)?;
        assert_eq!(sample["processes"].as_array().unwrap().len(), 1);
        assert_eq!(sample["processes"][0]["task_limit"], OWNER_TASKS);
        assert_eq!(sample["owner_task_limit"], OWNER_TASKS);
        assert_eq!(sample["task_groups"]["work"]["max"], WORK_TASKS);
        assert!(sample["gateway"]["open_fds"].as_u64().unwrap() > 0);
        assert_eq!(sample["inotify"]["supervisor_instances"], 2);
        assert_eq!(sample["inotify"]["missing_watches"], 0);
        assert_eq!(sample["supervisor"]["fallback_active"], !psi_available);
        assert!(!child.wait().await?.success());
        assert_eq!(lease.limit(), Some(Limit::Memory));
        assert!(
            field(
                &fs::read_to_string(lease.path().join("memory.events.local"))?,
                "oom"
            )? > 0
        );
        assert_eq!(
            field(
                &fs::read_to_string(manager()?.work.join("memory.events.local"))?,
                "oom"
            )?,
            0
        );
        drop(lease);
        for (child, lease) in &mut siblings {
            assert!(child.try_wait()?.is_none());
            assert_eq!(lease.limit(), None);
        }
        eprintln!("confirmed local OOM, 19 independent provider groups still alive");
        for (mut child, _) in siblings {
            Box::into_pin(child.kill()).await?;
        }
        wait_for(Duration::from_secs(3), || Ok(manager()?.groups.is_empty())).await?;
        assert!(manager()?.host_pressure.is_none());
        assert_eq!(MANAGER.get().unwrap().events.watch_count()?, 0);
        Ok(())
    }
}
