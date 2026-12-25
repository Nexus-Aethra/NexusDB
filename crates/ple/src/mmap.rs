//! Read-only memory mapping wrapper.

use crate::error::PleError;
use crate::image::OpenOptions;

#[cfg_attr(not(unix), allow(dead_code))]
pub(crate) struct MemMap {
    ptr: *mut u8,
    len: usize,
    locked: bool,
}

#[cfg(unix)]
impl MemMap {
    pub(crate) fn map_file(
        file: &std::fs::File,
        len: usize,
        opts: OpenOptions,
    ) -> Result<Self, PleError> {
        use std::os::fd::AsRawFd;

        if len == 0 {
            return Err(PleError::InvalidLayout("cannot mmap empty file".into()));
        }
        let mut flags = libc::MAP_SHARED;
        #[cfg(target_os = "linux")]
        if opts.populate {
            flags |= libc::MAP_POPULATE;
        }
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                flags,
                file.as_raw_fd(),
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(PleError::Io(std::io::Error::last_os_error()));
        }
        let ptr = ptr.cast::<u8>();
        if opts.hugepages {
            #[cfg(target_os = "linux")]
            let advice = libc::MADV_HUGEPAGE;
            #[cfg(not(target_os = "linux"))]
            let advice = libc::MADV_WILLNEED;
            let _ = unsafe { libc::madvise(ptr.cast(), len, advice) };
        }
        let locked = if opts.lock {
            unsafe { libc::mlock(ptr.cast(), len) == 0 }
        } else {
            false
        };
        let map = Self { ptr, len, locked };
        if opts.populate {
            map.warmup();
        }
        Ok(map)
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    pub(crate) fn warmup(&self) -> usize {
        let mut pages = 0usize;
        let mut off = 0usize;
        while off < self.len {
            let _ = unsafe { std::ptr::read_volatile(self.ptr.add(off)) };
            pages += 1;
            off += 4096;
        }
        pages
    }

    pub(crate) fn is_locked(&self) -> bool {
        self.locked
    }
}

#[cfg(unix)]
impl Drop for MemMap {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.ptr.cast(), self.len);
        }
    }
}

// SAFETY: the mapping is read-only and immutable for its whole lifetime.
#[cfg(unix)]
unsafe impl Send for MemMap {}
// SAFETY: shared read-only access to an immutable mapping is sound.
#[cfg(unix)]
unsafe impl Sync for MemMap {}

#[cfg(not(unix))]
impl MemMap {
    pub(crate) fn map_file(
        _file: &std::fs::File,
        _len: usize,
        _opts: OpenOptions,
    ) -> Result<Self, PleError> {
        Err(PleError::UnsupportedPlatform)
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        &[]
    }

    pub(crate) fn warmup(&self) -> usize {
        0
    }

    pub(crate) fn is_locked(&self) -> bool {
        false
    }
}
