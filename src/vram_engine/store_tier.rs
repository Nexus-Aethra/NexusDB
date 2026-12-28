//! Store tier adapter: reuses NexusDB [`crate::page_space`] as the cold tier.
//!
//! No new page storage, WAL or durability mechanism is implemented here.  One
//! logical vram page maps to one fixed-size [`PageId`] in a dedicated page
//! space; writes use [`PageSpace::write_from`] so Relaxed/Strict durability
//! semantics, CRC WAL frames and checkpoints are inherited unchanged.

use std::path::PathBuf;

use crate::page_space::{
    Durability, PageClass, PageError, PageId, PageSpace, PageStore, PageStoreOptions,
};

use super::types::VramError;

/// Configuration of the optional Store tier.
#[derive(Clone, Debug)]
pub struct StoreTierConfig {
    /// Persistent directory; `None` for an ephemeral in-memory store.
    pub data_dir: Option<PathBuf>,
    pub durability: Durability,
    pub capacity_pages: u32,
    pub namespace: String,
    pub space: String,
}

impl StoreTierConfig {
    pub fn ephemeral(capacity_pages: u32) -> Self {
        Self {
            data_dir: None,
            durability: Durability::Ephemeral,
            capacity_pages,
            namespace: "vram".to_string(),
            space: "pages".to_string(),
        }
    }

    pub fn persistent(
        data_dir: impl Into<PathBuf>,
        durability: Durability,
        capacity_pages: u32,
    ) -> Self {
        Self {
            data_dir: Some(data_dir.into()),
            durability,
            capacity_pages,
            namespace: "vram".to_string(),
            space: "pages".to_string(),
        }
    }
}

pub(crate) struct StoreTier {
    space: PageSpace,
    store: PageStore,
    durability: Durability,
}

impl StoreTier {
    pub(crate) fn open(page_bytes: usize, cfg: &StoreTierConfig) -> Result<Self, VramError> {
        let Some(class) = PageClass::from_bytes(page_bytes) else {
            return Err(VramError::InvalidArgument(format!(
                "store tier requires a fixed page class (4096/8192/16384/32768), got {page_bytes}"
            )));
        };
        if cfg.capacity_pages == 0 {
            return Err(VramError::InvalidArgument(
                "store capacity_pages must be > 0".into(),
            ));
        }
        let options = match cfg.durability {
            Durability::Ephemeral => PageStoreOptions::ephemeral(),
            Durability::Relaxed | Durability::Strict => {
                let dir = cfg.data_dir.clone().ok_or_else(|| {
                    VramError::InvalidArgument(
                        "persistent store durability requires data_dir".into(),
                    )
                })?;
                PageStoreOptions::persistent(dir, cfg.durability)
            }
        };
        let store = PageStore::open(options).map_err(store_err)?;
        if !store.list_namespaces().iter().any(|n| n == &cfg.namespace) {
            store
                .create_namespace(&cfg.namespace, None)
                .map_err(store_err)?;
        }
        let space = match store.page_space(&cfg.namespace, &cfg.space) {
            Ok(space) => space,
            Err(PageError::SpaceNotFound { .. }) => store
                .create_page_space(&cfg.namespace, &cfg.space, class, cfg.capacity_pages)
                .map_err(store_err)?,
            Err(err) => return Err(store_err(err)),
        };
        if space.page_size() != page_bytes {
            return Err(VramError::Store(format!(
                "existing store space page size {} != engine page size {page_bytes}",
                space.page_size()
            )));
        }
        Ok(Self {
            space,
            store,
            durability: cfg.durability,
        })
    }

    pub(crate) fn durability(&self) -> Durability {
        self.durability
    }

    pub(crate) fn alloc(&self) -> Result<PageId, VramError> {
        self.space.alloc().map_err(store_err)
    }

    pub(crate) fn free(&self, page: PageId) -> Result<(), VramError> {
        self.space.free(page).map_err(store_err)
    }

    pub(crate) fn write(&self, page: PageId, data: &[u8]) -> Result<(), VramError> {
        self.space.write_from(page, data).map_err(store_err)
    }

    pub(crate) fn read(&self, page: PageId, dst: &mut [u8]) -> Result<(), VramError> {
        self.space
            .read_into(page, dst)
            .map(|_| ())
            .map_err(store_err)
    }

    pub(crate) fn flush(&self) -> Result<(), VramError> {
        self.store.flush().map_err(store_err)
    }

    pub(crate) fn checkpoint(&self) -> Result<(), VramError> {
        self.store.checkpoint().map_err(store_err).map(|_| ())
    }
}

fn store_err(err: PageError) -> VramError {
    VramError::Store(format!("{}: {err}", err.code()))
}
