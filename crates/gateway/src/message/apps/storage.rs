//! Coordinate App writes against available filesystem capacity.
use anyhow::{Context, Result, bail};
#[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
use std::collections::BTreeSet;
use std::{
    collections::BTreeMap,
    future::Future,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use tokio::sync::{Notify, futures::OwnedNotified};

pub(in crate::message) const MIB: u64 = 1024 * 1024;
#[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
pub(super) const ROOT_DISK_MIB: u32 = 1024;

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum PoolId {
    Device(u64),
    #[cfg(target_os = "linux")]
    Btrfs([u8; 16]),
    #[cfg(target_os = "macos")]
    Apfs(uuid::Uuid),
}
#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
type PoolId = u64;
#[cfg(windows)]
type PoolId = Vec<u16>;
#[cfg(not(any(unix, windows)))]
type PoolId = std::path::PathBuf;

#[derive(Debug)]
struct DiskCapacity {
    id: PoolId,
    total: u64,
    available: u64,
    block: u64,
}

#[cfg(target_os = "macos")]
fn validate_archive_root(path: &Path) -> Result<()> {
    for ancestor in path.ancestors() {
        let canonical = match ancestor.canonicalize() {
            Ok(canonical) => canonical,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        let suffix = path.strip_prefix(ancestor)?;
        let resolved = if suffix.as_os_str().is_empty() {
            canonical
        } else {
            canonical.join(suffix)
        };
        let prefix_bytes = path.as_os_str().len().max(resolved.as_os_str().len());
        anyhow::ensure!(
            prefix_bytes + 1 + pioneer_app_contract::archive::MAX_ARCHIVE_PATH_BYTES + 1
                <= libc::PATH_MAX as usize,
            "apps.package_root_too_long"
        );
        return Ok(());
    }
    bail!("apps.package_root_unavailable")
}

impl DiskCapacity {
    fn for_path(path: &Path) -> Result<Self> {
        let existing = path
            .ancestors()
            .find_map(|ancestor| match ancestor.canonicalize() {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                result => Some(result),
            })
            .context("apps.disk_capacity_unavailable")??;
        let stats = fs4::statvfs(&existing)?;
        Ok(Self {
            // An unresolved shared filesystem cannot use a mount-local key:
            // that would omit existing reservations against its pool.
            id: pool_id(&existing).context("apps.disk_capacity_unavailable")?,
            total: stats.total_space(),
            available: stats.available_space(),
            block: stats.allocation_granularity(),
        })
    }
}

fn available_for_writes(volume: &DiskCapacity, reclaim: bool) -> Result<u64> {
    let floor = if reclaim {
        0
    } else {
        volume.total.div_ceil(10).max(2 * 1024 * MIB)
    };
    volume
        .available
        .checked_sub(floor)
        .context("apps.disk_capacity")
}

/// The SDK quota limits growth through the guest's passthrough mount. Deduct
/// existing logical bytes so recreating a VM does not reset that allowance.
/// Native stdio MCP receives this directory as a host APP_DATA path and can
/// write directly, including before the SDK takes its first-write baseline.
/// Enforcing a combined limit for both writers requires a host filesystem quota.
#[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
pub(super) fn data_write_allowance(path: &Path) -> Result<u32> {
    let ceiling = DiskCapacity::for_path(path)?.total / 20;
    let mut remaining = ceiling;
    let mut directories = vec![std::fs::read_dir(path)?];
    while let Some(entries) = directories.last_mut() {
        let Some(entry) = entries.next() else {
            directories.pop();
            continue;
        };
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            directories.push(std::fs::read_dir(entry.path())?);
        } else if kind.is_file() {
            remaining = remaining.saturating_sub(entry.metadata()?.len());
            if remaining < MIB {
                return Ok(0);
            }
        }
    }
    Ok(u32::try_from(remaining / MIB).unwrap_or(u32::MAX))
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
fn pool_id(path: &Path) -> Result<PoolId> {
    use std::os::unix::fs::MetadataExt;
    Ok(path.metadata()?.dev())
}

#[cfg(target_os = "linux")]
fn pool_id(path: &Path) -> Result<PoolId> {
    let mut path = path.to_owned();
    let mut stats = linux_statfs(&path)?;
    if stats.f_type as u32 == libc::OVERLAYFS_SUPER_MAGIC as u32 {
        let mounts = std::fs::read("/proc/self/mountinfo")?;
        let mut visited = BTreeSet::new();
        while stats.f_type as u32 == libc::OVERLAYFS_SUPER_MAGIC as u32 {
            let mount = linux_mount_id(&path)?;
            anyhow::ensure!(visited.insert(mount), "OverlayFS upperdir cycle");
            let upper =
                overlay_upperdir(&mounts, mount).context("OverlayFS upperdir unavailable")?;
            let upper = upper
                .canonicalize()
                .context("OverlayFS upperdir is not visible")?;
            let backing = linux_statfs(&upper)?;
            // Mountinfo preserves the mount-time option string. After a mount
            // move or in another namespace that path can name a different FS.
            // Require the backing identity reported by ovl_statfs as evidence.
            // An overlay-generated FSID has no public mapping back to its upper.
            let shared = linux_fsid(&stats);
            anyhow::ensure!(
                shared != [0; 2] && shared == linux_fsid(&backing),
                "cannot verify OverlayFS writable backing filesystem"
            );
            path = upper;
            stats = backing;
        }
    }

    if stats.f_type as u32 == libc::BTRFS_SUPER_MAGIC as u32 {
        btrfs_pool_id(&path)
    } else {
        use std::os::unix::fs::MetadataExt;
        Ok(PoolId::Device(path.metadata()?.dev()))
    }
}

#[cfg(target_os = "linux")]
fn linux_statfs(path: &Path) -> Result<libc::statfs> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};

    let name = CString::new(path.as_os_str().as_bytes())?;
    let mut stats = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: name is a C string and stats points to writable output.
    if unsafe { libc::statfs(name.as_ptr(), stats.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: a successful statfs initialized the output.
    Ok(unsafe { stats.assume_init() })
}

#[cfg(target_os = "linux")]
fn linux_fsid(stats: &libc::statfs) -> [libc::c_int; 2] {
    // SAFETY: Linux fsid_t is exactly two initialized C int fields.
    unsafe { std::mem::transmute(stats.f_fsid) }
}

#[cfg(target_os = "linux")]
fn linux_mount_id(path: &Path) -> Result<u64> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};

    let name = CString::new(path.as_os_str().as_bytes())?;
    let mut info = std::mem::MaybeUninit::<libc::statx>::zeroed();
    // SAFETY: name is a C string and info points to writable output.
    if unsafe {
        libc::statx(
            libc::AT_FDCWD,
            name.as_ptr(),
            0,
            libc::STATX_MNT_ID,
            info.as_mut_ptr(),
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: the buffer started zeroed and statx filled the reported fields.
    let info = unsafe { info.assume_init() };
    anyhow::ensure!(
        info.stx_mask & libc::STATX_MNT_ID != 0,
        "mount ID unavailable"
    );
    Ok(info.stx_mnt_id)
}

#[cfg(target_os = "linux")]
fn overlay_upperdir(mounts: &[u8], id: u64) -> Option<std::path::PathBuf> {
    let id = id.to_string();
    let line = mounts
        .split(|&byte| byte == b'\n')
        .find(|line| line.split(|&byte| byte == b' ').next() == Some(id.as_bytes()))?;
    let separator = line.windows(3).position(|bytes| bytes == b" - ")?;
    let mut fields = line[separator + 3..].split(|&byte| byte == b' ');
    if fields.next()? != b"overlay" {
        return None;
    }
    let encoded = fields
        .nth(1)?
        .split(|&byte| byte == b',')
        .find_map(|option| option.strip_prefix(b"upperdir="))?;
    let upper = super::host_capacity::mountinfo_path(encoded)?;
    upper.is_absolute().then_some(upper)
}

#[cfg(target_os = "linux")]
fn btrfs_pool_id(path: &Path) -> Result<PoolId> {
    use std::os::{fd::AsRawFd, unix::fs::OpenOptionsExt};

    // st_dev and statfs.f_fsid can vary by Btrfs subvolume. FS_INFO returns
    // the filesystem ID, shared by all subvolumes and member devices.
    let metadata = path.metadata()?;
    anyhow::ensure!(
        metadata.is_dir() || metadata.is_file(),
        "apps.disk_capacity_unavailable"
    );
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
        .open(path)?;
    // linux/btrfs.h: btrfs_ioctl_fs_info_args is 1024 bytes. The fsid
    // follows two u64 fields. Leave all optional input flags zero.
    #[repr(C, align(8))]
    struct FsInfo {
        max_id: u64,
        num_devices: u64,
        fsid: [u8; 16],
        rest: [u8; 992],
    }
    let mut info = FsInfo {
        max_id: 0,
        num_devices: 0,
        fsid: [0; 16],
        rest: [0; 992],
    };
    const BTRFS_IOC_FS_INFO: libc::Ioctl = libc::_IOR::<FsInfo>(0x94, 31);
    // SAFETY: the descriptor is live and info is the initialized UAPI buffer.
    if unsafe {
        libc::ioctl(
            file.as_raw_fd(),
            BTRFS_IOC_FS_INFO,
            &mut info as *mut FsInfo,
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error().into());
    }
    anyhow::ensure!(info.fsid != [0; 16], "apps.disk_capacity_unavailable");
    Ok(PoolId::Btrfs(info.fsid))
}

#[cfg(target_os = "macos")]
fn pool_id(path: &Path) -> Result<PoolId> {
    use std::{
        ffi::{CStr, CString},
        os::unix::{ffi::OsStrExt, fs::MetadataExt},
    };
    let name = CString::new(path.as_os_str().as_bytes())?;
    let mut stats = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: name is NUL-terminated and stats is writable for a statfs.
    if unsafe { libc::statfs(name.as_ptr(), stats.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: the successful syscall initializes stats and its type name.
    let stats = unsafe { stats.assume_init() };
    let filesystem = unsafe { CStr::from_ptr(stats.f_fstypename.as_ptr()) };
    if filesystem.to_bytes() == b"apfs" {
        // The source may be a snapshot name followed by @/dev/disk... .
        let source = unsafe { CStr::from_ptr(stats.f_mntfromname.as_ptr()) };
        let device = source
            .to_bytes()
            .rsplit(|&byte| byte == b'@')
            .next()
            .and_then(|source| source.strip_prefix(b"/dev/"))
            .context("apps.disk_capacity_unavailable")?;
        let device = CString::new(device)?;
        Ok(PoolId::Apfs(
            apfs::container_uuid(&device).context("apps.disk_capacity_unavailable")?,
        ))
    } else {
        Ok(PoolId::Device(path.metadata()?.dev()))
    }
}

#[cfg(target_os = "macos")]
mod apfs {
    use std::ffi::{CStr, c_char, c_void};

    type IoObject = libc::mach_port_t;
    type CfRef = *const c_void;

    #[link(name = "IOKit", kind = "framework")]
    unsafe extern "C" {
        fn IOBSDNameMatching(port: libc::mach_port_t, options: u32, name: *const c_char) -> CfRef;
        fn IOServiceGetMatchingService(port: libc::mach_port_t, matching: CfRef) -> IoObject;
        fn IORegistryEntryGetParentEntry(
            entry: IoObject,
            plane: *const c_char,
            parent: *mut IoObject,
        ) -> libc::kern_return_t;
        fn IOObjectConformsTo(object: IoObject, class_name: *const c_char) -> libc::boolean_t;
        fn IOObjectRelease(object: IoObject) -> libc::kern_return_t;
        fn IORegistryEntryCreateCFProperty(
            entry: IoObject,
            key: CfRef,
            allocator: CfRef,
            options: u32,
        ) -> CfRef;
    }

    #[link(name = "CoreFoundation", kind = "framework")]
    unsafe extern "C" {
        fn CFStringCreateWithCString(
            allocator: CfRef,
            value: *const c_char,
            encoding: u32,
        ) -> CfRef;
        fn CFGetTypeID(value: CfRef) -> usize;
        fn CFStringGetTypeID() -> usize;
        fn CFStringGetCString(value: CfRef, buffer: *mut c_char, size: isize, encoding: u32) -> u8;
        fn CFRelease(value: CfRef);
    }

    struct RegistryEntry(IoObject);
    impl RegistryEntry {
        fn parent(&self) -> Option<Self> {
            let mut parent = 0;
            // SAFETY: we own the entry and the output is writable.
            let result = unsafe {
                IORegistryEntryGetParentEntry(self.0, c"IOService".as_ptr(), &mut parent)
            };
            (result == 0 && parent != 0).then(|| Self(parent))
        }

        fn is_a(&self, class: &CStr) -> bool {
            // SAFETY: the owned entry and the class C string are live.
            unsafe { IOObjectConformsTo(self.0, class.as_ptr()) != 0 }
        }
    }
    impl Drop for RegistryEntry {
        fn drop(&mut self) {
            // SAFETY: this object owns one registry reference.
            unsafe { IOObjectRelease(self.0) };
        }
    }

    const UTF8: u32 = 0x0800_0100;

    pub(super) fn container_uuid(device: &CStr) -> Option<uuid::Uuid> {
        // SAFETY: the name is NUL-terminated; IOKit consumes the matching dictionary.
        let service = unsafe {
            let matching = IOBSDNameMatching(0, 0, device.as_ptr());
            if matching.is_null() {
                return None;
            }
            IOServiceGetMatchingService(0, matching)
        };
        if service == 0 {
            return None;
        }

        let mut entry = RegistryEntry(service);
        // Volumes (and snapshots) are below the container partition scheme.
        // The scheme's IOMedia parent is the synthesized whole disk whose
        // UUID identifies the container even if the BSD names change.
        while !entry.is_a(c"AppleAPFSContainer") {
            entry = entry.parent()?;
        }
        let media = entry.parent()?;
        if !media.is_a(c"IOMedia") || !media.parent()?.is_a(c"AppleAPFSContainerScheme") {
            return None;
        }

        // SAFETY: all CF calls use owned references, default allocators, and
        // a writable buffer. Check the property type before using it as a string.
        unsafe {
            let key = CFStringCreateWithCString(std::ptr::null(), c"UUID".as_ptr(), UTF8);
            if key.is_null() {
                return None;
            }
            let value = IORegistryEntryCreateCFProperty(media.0, key, std::ptr::null(), 0);
            CFRelease(key);
            if value.is_null() {
                return None;
            }
            let mut buf = [0; 37];
            let valid = CFGetTypeID(value) == CFStringGetTypeID()
                && CFStringGetCString(value, buf.as_mut_ptr(), buf.len() as isize, UTF8) != 0;
            CFRelease(value);
            if !valid {
                return None;
            }
            let id = uuid::Uuid::parse_str(CStr::from_ptr(buf.as_ptr()).to_str().ok()?).ok()?;
            (!id.is_nil()).then_some(id)
        }
    }
}

#[cfg(windows)]
fn pool_id(path: &Path) -> Result<PoolId> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        GetVolumeNameForVolumeMountPointW, GetVolumePathNameW,
    };

    let path: Vec<_> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let mut mount = vec![0; 32_768];
    let mut volume = vec![0; 64];
    // SAFETY: input is NUL-terminated and both output lengths match their buffers.
    let found = unsafe {
        GetVolumePathNameW(path.as_ptr(), mount.as_mut_ptr(), mount.len() as u32) != 0
            && GetVolumeNameForVolumeMountPointW(
                mount.as_ptr(),
                volume.as_mut_ptr(),
                volume.len() as u32,
            ) != 0
    };
    anyhow::ensure!(found, std::io::Error::last_os_error());
    volume.truncate(
        volume
            .iter()
            .position(|&value| value == 0)
            .unwrap_or(volume.len()),
    );
    Ok(volume)
}

#[cfg(not(any(unix, windows)))]
fn pool_id(path: &Path) -> Result<PoolId> {
    Ok(path.to_owned())
}

#[derive(Default)]
pub(in crate::message) struct AppStorage {
    disk: Arc<DiskLedger>,
    recovery: Mutex<RecoveryFence>,
    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    startup_triggers: Mutex<BTreeMap<String, (i64, pioneer_observability::app_startup::AppTrace)>>,
}

#[derive(Default)]
enum RecoveryFence {
    #[default]
    Complete,
    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    Unknown,
    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    Pools(BTreeSet<PoolId>),
}

impl RecoveryFence {
    fn blocks(&self, _pool: &PoolId) -> bool {
        match self {
            Self::Complete => false,
            #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
            Self::Unknown => true,
            #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
            Self::Pools(pools) => pools.contains(_pool),
        }
    }
}

#[derive(Default)]
struct DiskLedger {
    pools: Mutex<BTreeMap<PoolId, PoolWrites>>,
    changed: Notify,
}

#[derive(Default)]
struct PoolWrites {
    reserved: u64,
    allocated_archive: u64,
    package: u64,
    sdk: bool,
    reclaiming: bool,
    write_changed: Arc<Notify>,
}

impl PoolWrites {
    fn pending_bytes(&self) -> u64 {
        // Allocated archive bytes are already reflected in the free-space sample.
        self.reserved - self.allocated_archive
    }

    fn is_idle(&self) -> bool {
        self.reserved == 0 && !self.sdk && !self.reclaiming
    }
}

pub(in crate::message) struct DiskReservation {
    ledger: Arc<DiskLedger>,
    writes: BTreeMap<PoolId, u64>,
    package: bool,
    // Used only by single-pool archive reservations, under the ledger mutex.
    allocated_archive: AtomicU64,
}

impl Drop for DiskReservation {
    fn drop(&mut self) {
        let mut pools = self.ledger.pools.lock().unwrap_or_else(|e| e.into_inner());
        let mut wake = false;
        for (pool, bytes) in &self.writes {
            let state = pools.get_mut(pool).expect("live disk reservation");
            state.reserved -= bytes;
            state.allocated_archive -= *self.allocated_archive.get_mut();
            if self.package {
                state.package -= bytes;
                wake |= state.package == 0;
            }
            state.write_changed.notify_waiters();
            if state.is_idle() {
                pools.remove(pool);
            }
        }
        drop(pools);
        if wake {
            self.ledger.changed.notify_waiters();
        }
    }
}

/// A capacity decision that must be repeated after work on this pool settles.
#[derive(Debug)]
pub(in crate::message) struct DiskWritePending(OwnedNotified);

impl std::fmt::Display for DiskWritePending {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("apps.install_busy")
    }
}

impl std::error::Error for DiskWritePending {}

impl DiskWritePending {
    pub(in crate::message) async fn wait(self, deadline: tokio::time::Instant) -> Result<()> {
        tokio::time::timeout_at(deadline, self.0).await?;
        anyhow::ensure!(tokio::time::Instant::now() < deadline, "apps.install_busy");
        Ok(())
    }
}

pub(in crate::message) async fn wait_for_disk<T, Attempt>(
    deadline: tokio::time::Instant,
    mut attempt: impl FnMut() -> Attempt,
) -> Result<T>
where
    Attempt: Future<Output = Result<T>> + Send,
{
    loop {
        anyhow::ensure!(tokio::time::Instant::now() < deadline, "apps.install_busy");
        match tokio::time::timeout_at(deadline, attempt())
            .await
            .context("apps.install_busy")?
        {
            Err(error) if error.is::<DiskWritePending>() => {
                error
                    .downcast::<DiskWritePending>()?
                    .wait(deadline)
                    .await
                    .context("apps.install_busy")?;
            }
            result => return result,
        }
    }
}

pub(in crate::message) enum ArchiveWriteAdmission {
    Ready(ArchiveWrite),
    Pending(OwnedNotified),
}

impl ArchiveWriteAdmission {
    pub(in crate::message) fn require_ready(self) -> Result<ArchiveWrite> {
        match self {
            Self::Ready(write) => Ok(write),
            Self::Pending(_) => bail!("apps.install_busy"),
        }
    }
}

/// Mark the write phase of an existing archive allowance without charging
/// those bytes a second time. The writer also retains the allowance itself.
pub(in crate::message) struct ArchiveWrite {
    reservation: Arc<DiskReservation>,
    pool: PoolId,
}

impl ArchiveWrite {
    pub(in crate::message) fn record_file_allocation(&self, file: &std::fs::File) {
        self.set_allocated_bytes(allocated_archive_bytes(file));
    }

    // Restore the full allowance before discarding bytes from an unacknowledged
    // write. No other admission can count freed blocks as still allocated.
    pub(in crate::message) fn before_truncate(&self) {
        self.set_allocated_bytes(0);
    }

    fn set_allocated_bytes(&self, allocated: u64) {
        let reservation = &self.reservation;
        let mut pools = reservation
            .ledger
            .pools
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let state = pools.get_mut(&self.pool).expect("live archive allowance");
        let allocated = allocated.min(reservation.writes[&self.pool]);
        let prior = reservation
            .allocated_archive
            .swap(allocated, Ordering::Relaxed);
        state.allocated_archive = state.allocated_archive - prior + allocated;
    }
}

#[cfg(unix)]
fn allocated_archive_bytes(file: &std::fs::File) -> u64 {
    use std::os::unix::fs::MetadataExt;
    file.metadata().map_or(0, |metadata| {
        metadata.blocks().saturating_mul(512).min(metadata.len())
    })
}

#[cfg(windows)]
fn allocated_archive_bytes(file: &std::fs::File) -> u64 {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_COMPRESSION_INFO, FileCompressionInfo, GetFileInformationByHandleEx,
    };

    let mut allocation = FILE_COMPRESSION_INFO::default();
    // SAFETY: the live file handle and output buffer match FileCompressionInfo.
    let ok = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FileCompressionInfo,
            (&mut allocation as *mut FILE_COMPRESSION_INFO).cast(),
            std::mem::size_of::<FILE_COMPRESSION_INFO>() as u32,
        )
    };
    if ok == 0 {
        return 0;
    }
    file.metadata().map_or(0, |metadata| {
        u64::try_from(allocation.CompressedFileSize)
            .unwrap_or(0)
            .min(metadata.len())
    })
}

#[cfg(not(any(unix, windows)))]
fn allocated_archive_bytes(_: &std::fs::File) -> u64 {
    0
}

impl Drop for ArchiveWrite {
    fn drop(&mut self) {
        let ledger = &self.reservation.ledger;
        let mut pools = ledger.pools.lock().unwrap_or_else(|e| e.into_inner());
        let state = pools.get_mut(&self.pool).expect("live archive allowance");
        state.package -= self.reservation.writes[&self.pool];
        // A completed chunk can have updated the allocation credit even
        // while other writes on the pool remain active.
        state.write_changed.notify_waiters();
        let idle = state.package == 0;
        drop(pools);
        if idle {
            ledger.changed.notify_waiters();
        }
    }
}

/// Exclusive against package writes on the affected pools. The bounded
/// reservation of an active VM remains separate and can outlive SDK startup.
#[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
pub(super) struct SdkDiskWrites {
    ledger: Arc<DiskLedger>,
    pools: BTreeSet<PoolId>,
}

#[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
impl Drop for SdkDiskWrites {
    fn drop(&mut self) {
        let mut pools = self.ledger.pools.lock().unwrap_or_else(|e| e.into_inner());
        for pool in &self.pools {
            let state = pools.get_mut(pool).expect("live SDK admission");
            state.sdk = false;
            state.write_changed.notify_waiters();
            if state.is_idle() {
                pools.remove(pool);
            }
        }
        drop(pools);
        self.ledger.changed.notify_waiters();
    }
}

/// A durable purge may have to delete files before its exact lockfile fits.
/// Keep competing writers off this pool until the reclaim and lockfile settle.
pub(in crate::message) struct SkillDiskReclaim {
    ledger: Arc<DiskLedger>,
    pool: PoolId,
}

impl Drop for SkillDiskReclaim {
    fn drop(&mut self) {
        let mut pools = self.ledger.pools.lock().unwrap_or_else(|e| e.into_inner());
        let state = pools
            .get_mut(&self.pool)
            .expect("live Skill reclaim admission");
        state.reclaiming = false;
        state.write_changed.notify_waiters();
        if state.is_idle() {
            pools.remove(&self.pool);
        }
        drop(pools);
        self.ledger.changed.notify_waiters();
    }
}

pub(crate) type AppInstallAdmission = tokio::sync::OwnedMutexGuard<()>;

pub(in crate::message) struct AppPackageSpace {
    pub extraction: DiskReservation,
    pub publication: DiskReservation,
}

impl AppStorage {
    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    pub(in crate::message) fn trace_startup(&self, app: &str, revision: i64) {
        let trace = pioneer_observability::app_startup::AppTrace::start("startup.reconcile_wait");
        self.startup_triggers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(app.to_owned(), (revision, trace));
    }

    #[cfg(all(target_os = "macos", target_arch = "x86_64"))]
    pub(in crate::message) fn trace_startup(&self, _: &str, _: i64) {}

    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    pub(super) fn take_startup_trace(
        &self,
        app: &str,
        revision: i64,
    ) -> Option<pioneer_observability::app_startup::AppTrace> {
        self.startup_triggers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(app)
            .filter(|(expected, _)| *expected == revision)
            .map(|(_, trace)| trace)
    }

    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    pub(super) fn set_recovering(&self, recovering: bool) {
        let mut state = self
            .recovery
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        *state = if recovering {
            RecoveryFence::Unknown
        } else {
            RecoveryFence::Complete
        };
    }

    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    pub(super) fn fence_recovery_paths(&self, paths: &[std::path::PathBuf]) -> Result<()> {
        let pools = paths
            .iter()
            .map(|path| DiskCapacity::for_path(path).map(|capacity| capacity.id))
            .collect::<Result<BTreeSet<_>>>()?;
        *self
            .recovery
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = RecoveryFence::Pools(pools);
        Ok(())
    }

    pub(in crate::message) fn error_code(error: &anyhow::Error) -> &'static str {
        match error.to_string().as_str() {
            "apps.package_root_too_long" => "apps.package_root_too_long",
            code => Self::capacity_error(code).unwrap_or("apps.disk_capacity_unavailable"),
        }
    }

    pub(in crate::message) fn capacity_error(code: &str) -> Option<&'static str> {
        match code {
            "apps.install_busy" => Some("apps.install_busy"),
            "apps.disk_capacity" => Some("apps.disk_capacity"),
            "apps.storage_recovering" => Some("apps.storage_recovering"),
            "apps.disk_capacity_unavailable" => Some("apps.disk_capacity_unavailable"),
            _ => None,
        }
    }

    pub(in crate::message) fn install_should_retry(code: &str) -> bool {
        matches!(
            code,
            "apps.install_busy" | "apps.storage_recovering" | "apps.disk_capacity"
        )
    }

    pub(in crate::message) fn disk_changed(&self) -> &Notify {
        &self.disk.changed
    }

    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    pub(super) fn reserve_vm(&self, writes: &[(&Path, u64)]) -> Result<DiskReservation> {
        let [reservation] = self.reserve_stages([writes], None, false, DiskCapacity::for_path)?;
        Ok(reservation)
    }

    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    pub(super) fn reserve_sdk(&self, paths: &[std::path::PathBuf]) -> Result<SdkDiskWrites> {
        self.reserve_sdk_measured(paths.iter().map(|path| DiskCapacity::for_path(path)))
    }

    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    fn reserve_sdk_measured(
        &self,
        volumes: impl IntoIterator<Item = Result<DiskCapacity>>,
    ) -> Result<SdkDiskWrites> {
        let recovery = self.recovery.lock().unwrap_or_else(|e| e.into_inner());
        let mut ledger = self.disk.pools.lock().unwrap_or_else(|e| e.into_inner());
        let mut pools = BTreeSet::new();
        // Check every path before marking any pool. Paths can share a pool
        // while exposing different available byte counts.
        for volume in volumes {
            let volume = volume?;
            anyhow::ensure!(!recovery.blocks(&volume.id), "apps.storage_recovering");
            if let Some(state) = ledger.get(&volume.id) {
                anyhow::ensure!(
                    !state.sdk && !state.reclaiming && state.package == 0,
                    "apps.install_busy"
                );
            }
            let reserved = ledger.get(&volume.id).map_or(0, PoolWrites::pending_bytes);
            anyhow::ensure!(
                reserved <= available_for_writes(&volume, false)?,
                "apps.disk_capacity"
            );
            pools.insert(volume.id);
        }
        for pool in &pools {
            ledger.entry(pool.clone()).or_default().sdk = true;
        }
        Ok(SdkDiskWrites {
            ledger: self.disk.clone(),
            pools,
        })
    }

    /// Measure while holding the ledger so admission sees the currently active
    /// writers. Charge their entire allowance until they stop writing.
    fn reserve_package_writes(&self, writes: &[(&Path, u64)]) -> Result<DiskReservation> {
        let [reservation] = self.reserve_stages([writes], None, true, DiskCapacity::for_path)?;
        Ok(reservation)
    }

    // Check all stages together, including paths sharing a storage pool, but give
    // each writer independent ownership of its share until its work settles.
    fn reserve_stages<const N: usize>(
        &self,
        stages: [&[(&Path, u64)]; N],
        reclaim: Option<&SkillDiskReclaim>,
        package: bool,
        measure: impl Fn(&Path) -> Result<DiskCapacity>,
    ) -> Result<[DiskReservation; N]> {
        let recovery = self
            .recovery
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let mut ledger = self.disk.pools.lock().unwrap_or_else(|e| e.into_inner());
        let mut pools = BTreeMap::new();
        let mut staged: [BTreeMap<PoolId, u64>; N] = std::array::from_fn(|_| BTreeMap::new());
        for (stage, writes) in staged.iter_mut().zip(stages) {
            for &(path, bytes) in writes {
                let volume = measure(path)?;
                anyhow::ensure!(!recovery.blocks(&volume.id), "apps.storage_recovering");
                if let Some(claim) = reclaim {
                    anyhow::ensure!(
                        Arc::ptr_eq(&self.disk, &claim.ledger) && volume.id == claim.pool,
                        "apps.disk_capacity_unavailable"
                    );
                }
                // A missing capacity sample means this path is below the
                // protected floor. Decide below whether it is stable.
                let available = available_for_writes(&volume, reclaim.is_some()).ok();
                let (capacity, planned) = pools
                    .entry(volume.id.clone())
                    .or_insert((Some(u64::MAX), 0u64));
                *capacity = capacity
                    .zip(available)
                    .map(|(old, available)| old.min(available));
                *planned = planned
                    .checked_add(bytes)
                    .context("apps.disk_capacity_unavailable")?;
                if bytes != 0 {
                    *stage.entry(volume.id).or_default() += bytes;
                }
            }
        }
        let mut wait = None;
        for (volume, &(capacity, planned)) in &pools {
            let state = ledger.get(volume);
            if let Some(state) = state {
                if (package && planned != 0 && state.sdk) || (state.reclaiming && reclaim.is_none())
                {
                    wait.get_or_insert_with(|| state.write_changed.clone().notified_owned());
                    continue;
                }

                let reserved = state.pending_bytes();
                if !capacity
                    .is_some_and(|capacity| reserved <= capacity && planned <= capacity - reserved)
                {
                    if !state.sdk {
                        // Bounded package stages may already occupy blocks
                        // while still carrying their full allowances.
                        let capacity = capacity.context("apps.disk_capacity")?;
                        let minimum = reserved.saturating_sub(state.package);
                        anyhow::ensure!(
                            minimum <= capacity && planned <= capacity - minimum,
                            "apps.disk_capacity"
                        );
                    }
                    // SDK writes can temporarily consume the floor. Recheck
                    // this pool after its guard releases, even for an idle
                    // archive reservation that does not exclude SDK writes.
                    wait.get_or_insert_with(|| state.write_changed.clone().notified_owned());
                    continue;
                }
                state
                    .reserved
                    .checked_add(planned)
                    .context("apps.disk_capacity_unavailable")?;
            } else {
                anyhow::ensure!(
                    capacity.is_some_and(|capacity| planned <= capacity),
                    "apps.disk_capacity"
                );
            }
        }
        // Never hold a partially granted reservation while waiting for one pool.
        if let Some(changed) = wait {
            return Err(DiskWritePending(changed).into());
        }
        for (volume, (_, bytes)) in pools {
            if bytes != 0 {
                let state = ledger.entry(volume).or_default();
                state.reserved += bytes;
                if package {
                    state.package += bytes;
                }
            }
        }
        Ok(staged.map(|writes| DiskReservation {
            ledger: self.disk.clone(),
            writes,
            package,
            allocated_archive: AtomicU64::new(0),
        }))
    }

    pub(in crate::message) fn reserve_upload_archive(
        &self,
        directory: &Path,
        bytes: u64,
    ) -> Result<DiskReservation> {
        self.reserve_file(directory, bytes, None, false)
    }

    pub(in crate::message) fn begin_archive_write(
        &self,
        reservation: Arc<DiskReservation>,
        path: &Path,
    ) -> Result<ArchiveWriteAdmission> {
        self.begin_archive_write_measured(reservation, || DiskCapacity::for_path(path))
    }

    fn begin_archive_write_measured(
        &self,
        reservation: Arc<DiskReservation>,
        measure: impl FnOnce() -> Result<DiskCapacity>,
    ) -> Result<ArchiveWriteAdmission> {
        let recovery = self.recovery.lock().unwrap_or_else(|e| e.into_inner());
        let mut pools = self.disk.pools.lock().unwrap_or_else(|e| e.into_inner());
        let volume = measure()?;
        anyhow::ensure!(!recovery.blocks(&volume.id), "apps.storage_recovering");
        let bytes = *reservation
            .writes
            .get(&volume.id)
            .context("apps.disk_capacity_unavailable")?;
        let state = pools
            .get_mut(&volume.id)
            .context("apps.disk_capacity_unavailable")?;
        if !state.sdk && !state.reclaiming {
            let available = available_for_writes(&volume, false)?;
            let pending = state.pending_bytes();
            if pending <= available {
                state.package += bytes;
                return Ok(ArchiveWriteAdmission::Ready(ArchiveWrite {
                    reservation,
                    pool: volume.id,
                }));
            }

            // In-flight writes may already occupy blocks measured here while
            // still carrying their full charge. Wait only if those charges
            // can explain the shortfall. This archive's own pending bytes
            // must fit regardless of what other writers have allocated.
            let own_pending = bytes - reservation.allocated_archive.load(Ordering::Relaxed);
            let minimum = pending.saturating_sub(state.package).max(own_pending);
            anyhow::ensure!(minimum <= available, "apps.disk_capacity");
        }

        // Capture the notification generation under the ledger lock so a
        // completion before the caller starts awaiting also triggers a retry.
        Ok(ArchiveWriteAdmission::Pending(
            state.write_changed.clone().notified_owned(),
        ))
    }

    fn reserve_file(
        &self,
        directory: &Path,
        bytes: u64,
        reclaim: Option<&SkillDiskReclaim>,
        package: bool,
    ) -> Result<DiskReservation> {
        let overhead = DiskCapacity::for_path(directory)?.block.saturating_mul(2);
        let [reservation] = self.reserve_stages(
            [&[(directory, bytes.saturating_add(overhead))]],
            reclaim,
            package,
            DiskCapacity::for_path,
        )?;
        Ok(reservation)
    }

    fn skill_capacity_error(error: anyhow::Error) -> anyhow::Error {
        if error.is::<DiskWritePending>() {
            error
        } else {
            anyhow::anyhow!(Self::error_code(&error))
        }
    }

    pub(in crate::message) fn reserve_skill_stage(
        &self,
        staging: &Path,
        native_byte_limit: usize,
        package_limits: pioneer_packages::Limits,
    ) -> Result<DiskReservation> {
        let capacity = DiskCapacity::for_path(staging).context("apps.disk_capacity_unavailable")?;
        let bytes = native_byte_limit.min(package_limits.expanded_bytes) as u64;
        // Include the shared staging lease file among the metadata blocks.
        let overhead = (package_limits.entries as u64 + 5)
            .saturating_mul(capacity.block)
            .saturating_mul(2);
        self.reserve_package_writes(&[(staging, bytes.saturating_add(overhead))])
            .map_err(Self::skill_capacity_error)
    }

    pub(in crate::message) fn begin_skill_reclaim(
        &self,
        lock_path: &Path,
    ) -> Result<SkillDiskReclaim> {
        let directory = lock_path
            .parent()
            .context("apps.disk_capacity_unavailable")?;
        self.begin_skill_reclaim_measured(|| DiskCapacity::for_path(directory))
            .map_err(Self::skill_capacity_error)
    }

    fn begin_skill_reclaim_measured(
        &self,
        measure: impl FnOnce() -> Result<DiskCapacity>,
    ) -> Result<SkillDiskReclaim> {
        let recovery = self.recovery.lock().unwrap_or_else(|e| e.into_inner());
        let mut pools = self.disk.pools.lock().unwrap_or_else(|e| e.into_inner());
        let volume = measure()?;
        anyhow::ensure!(!recovery.blocks(&volume.id), "apps.storage_recovering");
        let state = pools.entry(volume.id.clone()).or_default();
        if state.sdk || state.reclaiming || state.package != 0 {
            return Err(DiskWritePending(state.write_changed.clone().notified_owned()).into());
        }
        // The deletion itself needs no free space. Charge the atomic
        // replacement against the measured space after reclamation.
        state.reclaiming = true;
        Ok(SkillDiskReclaim {
            ledger: self.disk.clone(),
            pool: volume.id,
        })
    }

    pub(in crate::message) fn reserve_skill_lock(
        &self,
        lock_path: &Path,
        bytes: usize,
        reclaim: Option<&SkillDiskReclaim>,
    ) -> Result<DiskReservation> {
        // The atomic write allocates a sibling of the lock file. A durable
        // App removal can use the floor to finish removing native state
        // and reclaim package space. Live write reservations still count.
        let directory = lock_path
            .parent()
            .context("apps.disk_capacity_unavailable")?;
        self.reserve_file(directory, bytes as u64, reclaim, true)
            .map_err(Self::skill_capacity_error)
    }

    pub(in crate::message) async fn reserve_package(
        self: &Arc<Self>,
        archive_and_extraction: Option<(&Path, &Path)>,
        publication: &Path,
        limits: pioneer_packages::Limits,
        deadline: tokio::time::Instant,
    ) -> Result<AppPackageSpace> {
        let archive_and_extraction = archive_and_extraction
            .map(|(archive, extraction)| (archive.to_owned(), extraction.to_owned()));
        let publication = publication.to_owned();
        wait_for_disk(deadline, || {
            let storage = self.clone();
            let archive_and_extraction = archive_and_extraction.clone();
            let publication = publication.clone();
            async move {
                super::super::package_delivery::prepare(move || {
                    #[cfg(target_os = "macos")]
                    if let Some((_, extraction)) = &archive_and_extraction {
                        validate_archive_root(extraction)?;
                        validate_archive_root(&publication)?;
                        validate_archive_root(&publication.with_file_name("package-backup"))?;
                    }
                    let allowance = |path: &Path| -> Result<u64> {
                        let capacity = DiskCapacity::for_path(path)?;
                        // Budget block rounding and directory entries as well as
                        // payload. Actual metadata allocation is filesystem-specific.
                        Ok((limits.expanded_bytes as u64).saturating_add(
                            (limits.entries as u64 + 2)
                                .saturating_mul(capacity.block)
                                .saturating_mul(2),
                        ))
                    };
                    let publication = [(publication.as_path(), allowance(&publication)?)];
                    let extraction = match &archive_and_extraction {
                        // The finalized archive already occupies disk space.
                        Some((archive, extraction)) => vec![
                            (archive.as_path(), 0),
                            (extraction.as_path(), allowance(extraction)?),
                        ],
                        None => Vec::new(),
                    };
                    let [publication, extraction] = storage.reserve_stages(
                        [&publication, &extraction],
                        None,
                        true,
                        DiskCapacity::for_path,
                    )?;
                    Ok(AppPackageSpace {
                        extraction,
                        publication,
                    })
                })
                .await?
            }
        })
        .await
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::overlay_upperdir;
    use std::path::Path;

    #[test]
    fn overlay_upperdir_uses_mount_id_and_decodes_option_value() {
        let mounts = br"10 1 0:10 / /merge rw - overlay overlay rw,upperdir=/back/unused
11 1 0:11 / /merge rw - overlay overlay rw,lowerdir=/lower,upperdir=/back\040dir\0541\134a,workdir=/work
12 1 0:12 / /other ro - overlay overlay ro,lowerdir=/lower
13 1 8:1 / /direct rw - ext4 /dev/sda1 rw";
        assert_eq!(
            overlay_upperdir(mounts, 11).as_deref(),
            Some(Path::new(r"/back dir,1\a"))
        );
        assert!(overlay_upperdir(mounts, 12).is_none());
        assert!(overlay_upperdir(mounts, 13).is_none());
    }
}

#[cfg(all(
    test,
    any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64"))
))]
mod disk_admission_tests {
    use super::*;

    fn volume(id: u64) -> DiskCapacity {
        DiskCapacity {
            id: PoolId::Device(id),
            available: 8 * 1024 * MIB,
            total: 32 * 1024 * MIB,
            block: 4096,
        }
    }

    #[test]
    fn idle_upload_only_charges_bytes_and_can_retry_an_interrupted_chunk() {
        let storage = AppStorage::default();
        let [archive] = storage
            .reserve_stages([&[(Path::new("upload"), MIB)]], None, false, |_| {
                Ok(volume(1))
            })
            .unwrap();
        let archive = Arc::new(archive);
        let write = || {
            storage
                .begin_archive_write_measured(archive.clone(), || Ok(volume(1)))?
                .require_ready()
        };
        let sdk = storage.reserve_sdk_measured([Ok(volume(1))]).unwrap();
        assert_eq!(write().err().unwrap().to_string(), "apps.install_busy");
        drop(sdk);

        let chunk = write().unwrap();
        assert!(storage.reserve_sdk_measured([Ok(volume(1))]).is_err());
        drop(chunk);
        assert!(storage.reserve_sdk_measured([Ok(volume(1))]).is_ok());
    }

    #[tokio::test]
    async fn interleaved_archives_charge_only_unwritten_capacity_on_the_pool() {
        let storage = AppStorage::default();
        let capacity = |available: u64| {
            let mut disk = volume(1);
            disk.available = disk.total.div_ceil(10) + available * MIB;
            Ok(disk)
        };
        let reserve = |bytes: u64, available| {
            let [archive] = storage.reserve_stages(
                [&[(Path::new("upload"), bytes * MIB)]],
                None,
                false,
                |_| capacity(available),
            )?;
            Ok::<_, anyhow::Error>(Arc::new(archive))
        };
        let first = reserve(100, 210).unwrap();
        let second = reserve(100, 210).unwrap();
        let write = |archive: &Arc<DiskReservation>, available| {
            storage
                .begin_archive_write_measured(archive.clone(), || capacity(available))?
                .require_ready()
        };

        // B's first 25 MiB and then A's first 25 MiB are reflected in the
        // samples for later admissions. Both archives still have room to finish.
        let chunk = write(&second, 210).unwrap();
        let ArchiveWriteAdmission::Pending(changed) = storage
            .begin_archive_write_measured(first.clone(), || capacity(185))
            .unwrap()
        else {
            panic!("the allocation is still charged to the current writer");
        };
        chunk.set_allocated_bytes(25 * MIB);
        drop(chunk);
        // Completion happened before polling the wait returned by admission.
        let mut changed = std::pin::pin!(changed);
        assert!(futures_util::poll!(changed.as_mut()).is_ready());
        write(&first, 185).unwrap().set_allocated_bytes(25 * MIB);
        let chunk = write(&second, 160).unwrap();
        assert!(storage.reserve_sdk_measured([capacity(160)]).is_err());
        chunk.before_truncate();
        // Simulate replacing a tail whose database update did not persist.
        assert!(write(&first, 185).is_ok());
        chunk.set_allocated_bytes(25 * MIB);
        drop(chunk);

        let extra = reserve(10, 160).unwrap();
        drop(extra);
        let sdk = storage.reserve_sdk_measured([capacity(160)]).unwrap();
        assert_eq!(
            write(&first, 160).err().unwrap().to_string(),
            "apps.install_busy"
        );
        drop(sdk);
        assert!(write(&first, 160).is_ok());
        assert_eq!(
            write(&first, 149).err().unwrap().to_string(),
            "apps.disk_capacity"
        );
        assert_eq!(
            storage
                .reserve_sdk_measured([capacity(149)])
                .err()
                .unwrap()
                .to_string(),
            "apps.disk_capacity"
        );
        drop(second);
        assert!(write(&first, 149).is_ok());
    }

    #[tokio::test]
    async fn archive_rechecks_capacity_when_one_package_stage_finishes() {
        let storage = AppStorage::default();
        let capacity = |available: u64| {
            let mut disk = volume(1);
            disk.available = disk.total.div_ceil(10) + available * MIB;
            Ok(disk)
        };
        let [archive] = storage
            .reserve_stages([&[(Path::new("upload"), 100 * MIB)]], None, false, |_| {
                capacity(2500)
            })
            .unwrap();
        let archive = Arc::new(archive);
        let stage = [(Path::new("app"), 1152 * MIB)];
        let [extraction, publication] = storage
            .reserve_stages([&stage, &stage], None, true, |_| capacity(2500))
            .unwrap();
        let [other_pool] = storage
            .reserve_stages([&stage], None, true, |_| Ok(volume(2)))
            .unwrap();
        let begin = |available| {
            storage.begin_archive_write_measured(archive.clone(), || capacity(available))
        };
        assert!(begin(2500).unwrap().require_ready().is_ok());
        let ArchiveWriteAdmission::Pending(changed) = begin(1900).unwrap() else {
            panic!("wait for the extraction charge to settle");
        };
        let mut changed = std::pin::pin!(changed);
        drop(other_pool);
        assert!(futures_util::poll!(changed.as_mut()).is_pending());
        assert_eq!(begin(99).err().unwrap().to_string(), "apps.disk_capacity");

        drop(extraction);
        assert!(futures_util::poll!(changed.as_mut()).is_ready());
        assert!(begin(1900).unwrap().require_ready().is_ok());

        let ArchiveWriteAdmission::Pending(changed) = begin(1200).unwrap() else {
            panic!("wait for the publication charge to settle");
        };
        drop(publication);
        let mut changed = std::pin::pin!(changed);
        assert!(futures_util::poll!(changed.as_mut()).is_ready());
        assert!(begin(1200).unwrap().require_ready().is_ok());
        assert_eq!(begin(99).err().unwrap().to_string(), "apps.disk_capacity");
    }

    #[tokio::test]
    async fn new_package_reservation_rechecks_overlapping_writes_on_its_pool() {
        let storage = AppStorage::default();
        let capacity = |available: u64| {
            let mut disk = volume(1);
            disk.available = disk.total.div_ceil(10) + available * MIB;
            Ok(disk)
        };
        let stage = [(Path::new("app"), 1152 * MIB)];
        let reserve = |available| {
            storage.reserve_stages([&stage, &stage], None, true, |_| capacity(available))
        };
        let [first_extraction, first_publication] = reserve(4700).unwrap();
        let pending = reserve(4100)
            .err()
            .unwrap()
            .downcast::<DiskWritePending>()
            .unwrap();
        // Another pool needs neither this installation nor this wake-up.
        let [independent] = storage
            .reserve_stages([&stage], None, true, |_| Ok(volume(2)))
            .unwrap();
        let mut changed = std::pin::pin!(pending.0);
        drop(independent);
        assert!(futures_util::poll!(changed.as_mut()).is_pending());
        assert_eq!(
            reserve(2303).err().unwrap().to_string(),
            "apps.disk_capacity"
        );

        drop(first_extraction);
        assert!(futures_util::poll!(changed.as_mut()).is_ready());
        assert!(reserve(4100).is_ok());
        drop(first_publication);

        let sdk = storage.reserve_sdk_measured([capacity(4100)]).unwrap();
        let pending = reserve(4100)
            .err()
            .unwrap()
            .downcast::<DiskWritePending>()
            .unwrap();
        drop(sdk);
        let mut changed = std::pin::pin!(pending.0);
        assert!(futures_util::poll!(changed.as_mut()).is_ready());
        assert!(reserve(4100).is_ok());
    }

    #[tokio::test]
    async fn reservations_below_the_floor_wait_for_sdk_only_on_its_pool() {
        let storage = AppStorage::default();
        let sdk = storage.reserve_sdk_measured([Ok(volume(1))]).unwrap();
        let writes = [(Path::new("upload"), MIB)];
        let low = || {
            let mut disk = volume(1);
            disk.available = disk.total.div_ceil(10) - 1;
            Ok(disk)
        };
        let mut pending = Vec::new();
        for package in [false, true] {
            let blocked = storage
                .reserve_stages([&writes], None, package, |_| low())
                .err()
                .unwrap()
                .downcast::<DiskWritePending>()
                .unwrap();
            pending.push(blocked.0);
            assert!(
                storage
                    .reserve_stages([&writes], None, package, |_| Ok(volume(2)))
                    .is_ok()
            );
        }
        // An idle archive can still reserve bytes while the SDK is active
        // if the sample already covers the floor and all reservations.
        assert!(
            storage
                .reserve_stages([&writes], None, false, |_| Ok(volume(1)))
                .is_ok()
        );

        drop(sdk);
        for changed in pending {
            let mut changed = std::pin::pin!(changed);
            assert!(futures_util::poll!(changed.as_mut()).is_ready());
        }
        for package in [false, true] {
            assert_eq!(
                storage
                    .reserve_stages([&writes], None, package, |_| low())
                    .err()
                    .unwrap()
                    .to_string(),
                "apps.disk_capacity"
            );
            assert!(
                storage
                    .reserve_stages([&writes], None, package, |_| Ok(volume(1)))
                    .is_ok()
            );
        }
    }

    #[tokio::test]
    async fn skill_reclaim_waits_for_writers_and_can_use_reclaimed_bytes_below_the_floor() {
        let storage = AppStorage::default();
        let sdk = storage.reserve_sdk_measured([Ok(volume(1))]).unwrap();
        let pending = storage
            .begin_skill_reclaim_measured(|| Ok(volume(1)))
            .err()
            .unwrap()
            .downcast::<DiskWritePending>()
            .unwrap();
        drop(sdk);
        let mut changed = std::pin::pin!(pending.0);
        assert!(futures_util::poll!(changed.as_mut()).is_ready());

        let writes = [(Path::new("skills"), MIB)];
        let reserve = |pool| storage.reserve_stages([&writes], None, true, |_| Ok(volume(pool)));
        let package = reserve(1).unwrap();
        assert!(
            storage
                .begin_skill_reclaim_measured(|| Ok(volume(1)))
                .is_err()
        );
        drop(package);

        let free = |available| {
            let mut disk = volume(1);
            disk.available = available;
            Ok(disk)
        };
        let claim = storage.begin_skill_reclaim_measured(|| free(0)).unwrap();
        assert!(storage.reserve_sdk_measured([Ok(volume(1))]).is_err());
        assert!(reserve(1).err().unwrap().is::<DiskWritePending>());
        assert!(reserve(2).is_ok());
        assert_eq!(
            storage
                .reserve_stages([&writes], Some(&claim), true, |_| free(0))
                .err()
                .unwrap()
                .to_string(),
            "apps.disk_capacity"
        );
        assert!(
            storage
                .reserve_stages([&writes], Some(&claim), true, |_| free(MIB))
                .is_ok()
        );
        drop(claim);
        assert!(reserve(1).is_ok());
    }

    #[tokio::test]
    async fn cancelled_archive_write_keeps_admission_until_blocking_io_finishes() {
        let storage = AppStorage::default();
        let [archive] = storage
            .reserve_stages([&[(Path::new("upload"), MIB)]], None, false, |_| {
                Ok(volume(1))
            })
            .unwrap();
        let archive = Arc::new(archive);
        // Headers and pauses between chunks retain only the byte reservation.
        assert!(storage.reserve_sdk_measured([Ok(volume(1))]).is_ok());
        let write = storage
            .begin_archive_write_measured(archive, || Ok(volume(1)))
            .unwrap()
            .require_ready()
            .unwrap();
        let (writing, started) = tokio::sync::oneshot::channel();
        let (release, finish) = tokio::sync::oneshot::channel();
        let job = tokio::task::spawn_blocking(move || {
            let _write = write;
            writing.send(()).unwrap();
            let _ = finish.blocking_recv();
        });
        started.await.unwrap();
        job.abort();
        assert!(storage.reserve_sdk_measured([Ok(volume(1))]).is_err());
        release.send(()).unwrap();
        job.await.unwrap();
        assert!(storage.reserve_sdk_measured([Ok(volume(1))]).is_ok());
    }

    #[tokio::test]
    async fn package_and_sdk_writes_exclude_each_other_only_on_shared_pools() {
        let storage = AppStorage::default();
        let bounded = |id, package| {
            let [reservation] =
                storage.reserve_stages([&[(Path::new("write"), MIB)]], None, package, |_| {
                    Ok(volume(id))
                })?;
            Ok::<_, anyhow::Error>(reservation)
        };
        let first = bounded(1, true).unwrap();
        let second = bounded(1, true).unwrap();
        let vm = bounded(1, false).unwrap();
        assert!(
            storage
                .reserve_sdk_measured([Ok(volume(2)), Ok(volume(1))])
                .is_err()
        );
        let disjoint = bounded(2, true).unwrap(); // failed multi-pool admission left no fence

        let mut changed = std::pin::pin!(storage.disk_changed().notified());
        changed.as_mut().enable();
        drop(first);
        assert!(futures_util::poll!(changed.as_mut()).is_pending());
        drop(second);
        assert!(futures_util::poll!(changed.as_mut()).is_ready());

        // A VM allowance still counts against the floor even though it does
        // not exclude the SDK outright.
        let mut low_space = volume(1);
        low_space.available = low_space.total.div_ceil(10);
        assert_eq!(
            storage
                .reserve_sdk_measured([Ok(low_space)])
                .err()
                .unwrap()
                .to_string(),
            "apps.disk_capacity"
        );
        let sdk = storage.reserve_sdk_measured([Ok(volume(1))]).unwrap();
        assert_eq!(
            bounded(1, true).err().unwrap().to_string(),
            "apps.install_busy"
        );
        assert!(storage.reserve_sdk_measured([Ok(volume(1))]).is_err());
        let another_disjoint = bounded(2, true).unwrap();
        let mut changed = std::pin::pin!(storage.disk_changed().notified());
        changed.as_mut().enable();
        drop(sdk);
        assert!(futures_util::poll!(changed.as_mut()).is_ready());
        assert!(bounded(1, true).is_ok());
        drop((vm, disjoint, another_disjoint));
    }
}
