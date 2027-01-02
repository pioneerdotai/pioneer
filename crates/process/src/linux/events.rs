//! One blocking wait for process lifetimes, kernel memory events and host PSI.
//! inotify multiplexes all leaves without keeping a file descriptor per leaf.
use rustix::{
    event::{
        EventfdFlags, Timespec,
        epoll::{self, EventData, EventFlags},
        eventfd,
    },
    fs::inotify,
    io::{Errno, read, write},
};
use std::{
    fs::{File, OpenOptions},
    io::{self, Write},
    mem::MaybeUninit,
    os::{fd::OwnedFd, unix::fs::OpenOptionsExt},
    path::Path,
    sync::OnceLock,
    time::{Duration, Instant},
};

const WAKE: u64 = 1;
const POPULATION: u64 = 2;
const LIMIT: u64 = 3;
const PSI: u64 = 4;
const LIMIT_FLAGS: EventFlags = EventFlags::IN.union(EventFlags::ONESHOT);
const COALESCE: Duration = Duration::from_millis(200);

// kernfs may retain the watched inode after its cgroup directory disappears.
// Release each registration explicitly with its leaf, including failed spawns.
pub(super) struct Watch {
    source: &'static OwnedFd,
    wd: i32,
}
impl Drop for Watch {
    fn drop(&mut self) {
        let _ = inotify::remove_watch(self.source, self.wd);
    }
}

pub(super) struct Events {
    poll: OwnedFd,
    wake: OwnedFd,
    population: OnceLock<OwnedFd>,
    limits: OnceLock<OwnedFd>,
}

impl Events {
    pub fn new() -> io::Result<Self> {
        let poll = epoll::create(epoll::CreateFlags::CLOEXEC)?;
        let wake = eventfd(0, EventfdFlags::CLOEXEC | EventfdFlags::NONBLOCK)?;
        epoll::add(&poll, &wake, EventData::new_u64(WAKE), EventFlags::IN)?;
        let events = Self {
            poll,
            wake,
            population: OnceLock::new(),
            limits: OnceLock::new(),
        };
        events.retry_sources();
        Ok(events)
    }

    // Per-UID inotify quotas are shared with other applications. Retry only
    // missing sources on the safety timer. Existing watches keep their fds.
    pub fn retry_sources(&self) {
        for (source, key, flags) in [
            (&self.population, POPULATION, EventFlags::IN),
            (&self.limits, LIMIT, LIMIT_FLAGS),
        ] {
            if source.get().is_none()
                && let Ok(fd) =
                    inotify::init(inotify::CreateFlags::CLOEXEC | inotify::CreateFlags::NONBLOCK)
                && epoll::add(&self.poll, &fd, EventData::new_u64(key), flags).is_ok()
            {
                let _ = source.set(fd);
            }
        }
    }

    pub fn notify(&self) {
        // EAGAIN means the counter already has a pending wakeup.
        while write(&self.wake, &1_u64.to_ne_bytes()) == Err(Errno::INTR) {}
    }

    pub fn watch(&'static self, path: &Path, watches: &mut [Option<Watch>; 2]) {
        // Leave working subscriptions in place, even if the other one failed.
        for (slot, (source, name)) in watches.iter_mut().zip([
            (&self.population, "cgroup.events"),
            (&self.limits, "memory.events.local"),
        ]) {
            if slot.is_none()
                && let Some(source) = source.get()
                && let Ok(wd) =
                    inotify::add_watch(source, path.join(name), inotify::WatchFlags::MODIFY)
            {
                *slot = Some(Watch { source, wd });
            }
        }
    }

    pub fn source_count(&self) -> usize {
        usize::from(self.population.get().is_some()) + usize::from(self.limits.get().is_some())
    }

    #[cfg(test)]
    pub fn watch_count(&self) -> io::Result<usize> {
        use std::os::fd::AsRawFd;
        let mut count = 0;
        for fd in [self.population.get(), self.limits.get()]
            .into_iter()
            .flatten()
        {
            count += std::fs::read_to_string(format!("/proc/self/fdinfo/{}", fd.as_raw_fd()))?
                .lines()
                .filter(|line| line.starts_with("inotify wd:"))
                .count();
        }
        Ok(count)
    }

    pub fn host_pressure(&self) -> io::Result<File> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open("/proc/pressure/memory")?;
        // Unprivileged PSI monitors require a multiple of two seconds.
        // This measures actual accumulated memory stalls across the host.
        file.write_all(b"some 100000 2000000\0")?;
        epoll::add(&self.poll, &file, EventData::new_u64(PSI), EventFlags::PRI)?;
        Ok(file)
    }

    // Consume at most one buffer per turn. Further events remain readable.
    fn changed(fd: &OwnedFd) -> io::Result<bool> {
        let mut buf = [MaybeUninit::uninit(); 4096];
        let mut reader = inotify::Reader::new(fd, &mut buf);
        let mut changed = false;
        loop {
            let event = reader.next()?;
            changed |= event
                .events()
                .intersects(inotify::ReadFlags::MODIFY | inotify::ReadFlags::QUEUE_OVERFLOW);
            if reader.is_buffer_empty() {
                return Ok(changed);
            }
        }
    }

    // A single memory.high violation can produce many notifications while
    // reclaim runs. Keep them queued during the cooldown. Exits never wait.
    pub fn wait(&self, timeout: Option<Duration>, rearm: &mut Option<Instant>) -> io::Result<bool> {
        let deadline = timeout.map(|d| Instant::now() + d);
        loop {
            let now = Instant::now();
            if rearm.is_some_and(|at| now >= at) {
                epoll::modify(
                    &self.poll,
                    self.limits
                        .get()
                        .expect("only a registered limit can rearm"),
                    EventData::new_u64(LIMIT),
                    LIMIT_FLAGS,
                )?;
                *rearm = None;
            }
            if deadline.is_some_and(|at| now >= at) {
                return Ok(false);
            }
            let next = deadline.into_iter().chain(*rearm).min();
            let wait =
                next.map(|at| Timespec::try_from(at.saturating_duration_since(now)).unwrap());
            let mut buf = [MaybeUninit::uninit(); 4];
            let ready = match epoll::wait(&self.poll, &mut buf, wait.as_ref()) {
                Err(Errno::INTR) => continue,
                result => result?.0,
            };
            let mut pressure = false;
            let mut lifecycle = false;
            for event in ready {
                match event.data.u64() {
                    WAKE => {
                        read(&self.wake, &mut [0_u8; 8])?;
                        lifecycle = true;
                    }
                    POPULATION => {
                        lifecycle |=
                            Self::changed(self.population.get().expect("registered population"))?
                    }
                    LIMIT => {
                        *rearm = Some(Instant::now());
                        if Self::changed(self.limits.get().expect("registered limit"))? {
                            pressure = true;
                            *rearm = Some(Instant::now() + COALESCE);
                        }
                    }
                    PSI => {
                        let flags = event.flags;
                        if flags.intersects(EventFlags::ERR | EventFlags::HUP) {
                            return Err(io::Error::other("PSI monitor disconnected"));
                        }
                        pressure = true;
                    }
                    _ => unreachable!(),
                }
            }
            if pressure || lifecycle {
                return Ok(pressure);
            }
        }
    }
}
