use super::pid::PidLocation;

/// Legacy/default page size and supported runtime sizes.
pub use page::{PAGE_SIZE, is_supported_page_size};

/// Block / Chunk / Mate 容量 (来自 DESIGN §4.3.1).
pub const CHUNK_SIZE: usize = 1024 * 1024; // 1 MiB
pub const BLOCK_SIZE: usize = 10 * CHUNK_SIZE; // 10 MiB
pub const CHUNKS_PER_BLOCK: usize = 10;
/// Legacy 16 KiB pages per chunk. Runtime code should use
/// [`pages_per_chunk_for`] with the page size carried by a `PidLocation`.
pub const PAGES_PER_CHUNK: usize = CHUNK_SIZE / PAGE_SIZE; // 64

/// Number of slots in a homogeneous chunk for a given page size.
pub const fn pages_per_chunk_for(page_size: usize) -> usize {
    CHUNK_SIZE / page_size
}

/// `PidLocation.flags` bits 4..5 carry the runtime page-size code.  Code 0 is
/// deliberately 16 KiB so all legacy `PID_ALIVE` pids keep their old meaning.
pub const PID_SIZE_SHIFT: u8 = 4;
pub const PID_SIZE_MASK: u8 = 0b0011_0000;
pub const PID_SIZE_16K: u8 = 0;
pub const PID_SIZE_4K: u8 = 1;
pub const PID_SIZE_8K: u8 = 2;
pub const PID_SIZE_32K: u8 = 3;

/// Map a supported page size to its compact `PidLocation` code.
pub const fn pid_size_code(page_size: usize) -> Option<u8> {
    match page_size {
        16_384 => Some(PID_SIZE_16K),
        4_096 => Some(PID_SIZE_4K),
        8_192 => Some(PID_SIZE_8K),
        32_768 => Some(PID_SIZE_32K),
        _ => None,
    }
}

/// Decode the page size carried by a `PidLocation`.
pub fn pid_page_size(pid: &PidLocation) -> usize {
    match (pid.flags() & PID_SIZE_MASK) >> PID_SIZE_SHIFT {
        PID_SIZE_4K => 4 * 1024,
        PID_SIZE_8K => 8 * 1024,
        PID_SIZE_32K => 32 * 1024,
        _ => PAGE_SIZE,
    }
}

/// Replace only the page-size bits, preserving ALIVE/IN_TXN/DIRTY/FREED.
pub fn pid_with_page_size(mut pid: PidLocation, page_size: usize) -> PidLocation {
    let code = pid_size_code(page_size).expect("unsupported page size");
    let flags = (pid.flags() & !PID_SIZE_MASK) | (code << PID_SIZE_SHIFT);
    pid.flags = flags;
    pid
}

/// MetaCache 容量 (来自 DESIGN §4.3.4).
pub const MATE_CACHE_SIZE: usize = 10 * 1024 * 1024; // 10 MiB
pub const INDEX_SIZE: usize = 1024 * 1024; // 1 MiB
pub const INDEX_COUNT: usize = 10;
pub const SLOTS_PER_INDEX: usize = INDEX_SIZE / 8; // 128K
