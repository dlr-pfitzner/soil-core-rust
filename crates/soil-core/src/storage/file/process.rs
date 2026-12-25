use std::fs::{File, OpenOptions};
use std::path::Path;

use crate::storage::StorageError;

pub(super) const PROCESS_LOCK_FILE_NAME: &str = ".soil.lock";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ProcessLockKind {
    Shared,
    Exclusive,
}

pub(super) struct ProcessLock {
    _file: File,
}

impl ProcessLock {
    pub(super) fn acquire(directory: &Path, kind: ProcessLockKind) -> Result<Self, StorageError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(directory.join(PROCESS_LOCK_FILE_NAME))?;
        platform::lock(&file, kind)?;
        Ok(Self { _file: file })
    }
}

#[cfg(unix)]
mod platform {
    use std::fs::File;
    use std::os::fd::AsRawFd;
    use std::os::raw::c_int;

    use super::ProcessLockKind;
    use crate::storage::StorageError;

    unsafe extern "C" {
        fn flock(fd: c_int, operation: c_int) -> c_int;
    }

    pub(super) fn lock(file: &File, kind: ProcessLockKind) -> Result<(), StorageError> {
        let operation = match kind {
            ProcessLockKind::Shared => 1,
            ProcessLockKind::Exclusive => 2,
        };
        loop {
            if unsafe { flock(file.as_raw_fd(), operation) } == 0 {
                return Ok(());
            }
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::Interrupted {
                return Err(error.into());
            }
        }
    }
}

#[cfg(windows)]
mod platform {
    use std::fs::File;
    use std::os::raw::c_void;
    use std::os::windows::io::AsRawHandle;

    use super::ProcessLockKind;
    use crate::storage::StorageError;

    #[repr(C)]
    struct Overlapped {
        internal: usize,
        internal_high: usize,
        offset: u32,
        offset_high: u32,
        event: *mut c_void,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn LockFileEx(
            file: *mut c_void,
            flags: u32,
            reserved: u32,
            bytes_low: u32,
            bytes_high: u32,
            overlapped: *mut Overlapped,
        ) -> i32;
    }

    pub(super) fn lock(file: &File, kind: ProcessLockKind) -> Result<(), StorageError> {
        let flags = match kind {
            ProcessLockKind::Shared => 0,
            ProcessLockKind::Exclusive => 2,
        };
        let mut overlapped: Overlapped = unsafe { std::mem::zeroed() };
        let result = unsafe {
            LockFileEx(
                file.as_raw_handle(),
                flags,
                0,
                u32::MAX,
                u32::MAX,
                &mut overlapped,
            )
        };
        if result == 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(())
    }
}

#[cfg(not(any(unix, windows)))]
mod platform {
    use std::fs::File;

    use super::ProcessLockKind;
    use crate::storage::StorageError;

    pub(super) fn lock(_file: &File, _kind: ProcessLockKind) -> Result<(), StorageError> {
        Err(StorageError::Unsupported(
            "multi-process file locking is unsupported on this platform".to_owned(),
        ))
    }
}
