//! Read-only, zero-copy PLE (Per-Layer Embedding) tensor image.
//!
//! The crate is intentionally independent from the database engine: it provides
//! a memory-mapped, fixed-stride, token-major row format and a synchronous,
//! allocation-free read API for embedding engines.
#![deny(unsafe_op_in_unsafe_fn)]

pub mod builder;
pub mod crc;
mod error;
pub mod header;
pub mod image;
#[cfg(feature = "import")]
pub mod import;
pub mod layout;
mod mmap;

pub use builder::PleBuilder;
pub use error::PleError;
pub use header::{DATA_OFFSET, HEADER_SIZE, MAGIC, PleHeader, VERSION};
pub use image::{OpenOptions, PleImage};
pub use layout::{QuantId, RowLayout, Scalar};
