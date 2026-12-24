use std::collections::BTreeMap;
use std::marker::PhantomData;

use page::{
    ItemKind, PAGE_HEADER_SIZE, PageType, Vpid, decode_item, leaf_new_sized, page_check_magic,
    page_type,
};

use crate::pager::Pager;
use crate::types::is_supported_page_size;
use crate::vector_table::VectorIndexType;

use super::types::*;

pub struct TableDirectory {
    /// TableDirectory BTree 的 root vpid (对应一个 leaf page).
    pub root_vpid: Vpid,
    /// Immutable page size inherited from the owning db.
    pub page_size: u16,
    _not_send_sync: PhantomData<*mut Pager>,
}

impl TableDirectory {
    pub async fn create_new(pager: &mut Pager, page_size: u16) -> Result<Self, TableDirError> {
        if !is_supported_page_size(page_size as usize) {
            return Err(TableDirError::UnsupportedPageSize(page_size));
        }
        let page = leaf_new_sized(page_size as usize);
        let vpid = pager
            .create(crate::page_pool::PageBuf::from_vec(page))
            .await?;
        Ok(Self {
            root_vpid: vpid,
            page_size,
            _not_send_sync: PhantomData,
        })
    }

    pub async fn open(root_vpid: Vpid, pager: &mut Pager) -> Result<Self, TableDirError> {
        let page = pager.read(root_vpid).await?;
        page_check_magic(&page).map_err(|_| TableDirError::BadMagic)?;
        let pt = page_type(&page);
        if pt != PageType::Leaf && pt != PageType::Internal {
            return Err(TableDirError::InvalidPageType { got: pt });
        }
        // Internal pages reuse the header vpid field as `first_child` (page
        // crate convention), so only a leaf root carries its own vpid. A
        // split directory root is internal and must be accepted here.
        if pt == PageType::Leaf {
            let v = page::page_vpid(&page);
            if v != root_vpid {
                return Err(TableDirError::InvalidVpid {
                    expected: root_vpid,
                    got: v,
                });
            }
        }
        let page_size = page.len() as u16;
        if !is_supported_page_size(page_size as usize) {
            return Err(TableDirError::UnsupportedPageSize(page_size));
        }
        Ok(Self {
            root_vpid,
            page_size,
            _not_send_sync: PhantomData,
        })
    }

    pub async fn create_table(
        &mut self,
        pager: &mut Pager,
        name: &str,
    ) -> Result<Vpid, TableDirError> {
        let page_size = self.page_size;
        self.create_table_segment(pager, name, page_size).await
    }

    pub async fn create_table_segment(
        &mut self,
        pager: &mut Pager,
        name: &str,
        page_size: u16,
    ) -> Result<Vpid, TableDirError> {
        self.create_table_with_format(pager, name, page_size, TableFormat::SegmentV2)
            .await
    }

    pub async fn create_table_vector(
        &mut self,
        pager: &mut Pager,
        name: &str,
        page_size: u16,
        index_type: VectorIndexType,
    ) -> Result<Vpid, TableDirError> {
        self.create_table_with_format(pager, name, page_size, TableFormat::Vector { index_type })
            .await
    }

    /// Legacy helper name retained for low-level tests.
    pub async fn create_table_vector_arena(
        &mut self,
        pager: &mut Pager,
        name: &str,
    ) -> Result<Vpid, TableDirError> {
        let page_size = self.page_size;
        self.create_table_vector(pager, name, page_size, VectorIndexType::Flat)
            .await
    }

    async fn create_table_with_format(
        &mut self,
        pager: &mut Pager,
        name: &str,
        page_size: u16,
        format: TableFormat,
    ) -> Result<Vpid, TableDirError> {
        use crate::btree::btree_insert;
        if !is_supported_page_size(page_size as usize) {
            return Err(TableDirError::UnsupportedPageSize(page_size));
        }
        if page_size != self.page_size {
            return Err(TableDirError::PageOp(format!(
                "table page size {page_size} does not match db page size {}",
                self.page_size
            )));
        }
        if self.get_table_entry(pager, name).await?.is_some() {
            return Err(TableDirError::AlreadyExists(name.to_string()));
        }
        let root_page = match format {
            TableFormat::SegmentV2 => leaf_new_sized(self.page_size as usize),
            TableFormat::Vector { index_type } => {
                crate::vector_table::initial_vector_meta_page(self.page_size as usize, index_type)
            }
        };
        let table_root_vpid = pager
            .create(crate::page_pool::PageBuf::from_vec(root_page))
            .await?;
        let entry = match format {
            TableFormat::SegmentV2 => TableEntry::segment(table_root_vpid, page_size),
            TableFormat::Vector { index_type } => {
                TableEntry::vector(table_root_vpid, page_size, index_type)
            }
        };
        if let Some(new_root) =
            btree_insert(pager, self.root_vpid, name.as_bytes(), &entry.encode()).await?
        {
            self.root_vpid = new_root;
        }
        Ok(table_root_vpid)
    }

    pub async fn drop_table(
        &mut self,
        pager: &mut Pager,
        name: &str,
    ) -> Result<bool, TableDirError> {
        use crate::btree::btree_delete;
        let existed = btree_delete(pager, self.root_vpid, name.as_bytes()).await?;
        Ok(existed)
    }

    pub async fn get_table_entry(
        &self,
        pager: &mut Pager,
        name: &str,
    ) -> Result<Option<TableEntry>, TableDirError> {
        use crate::btree::btree_lookup;
        let value = btree_lookup(pager, self.root_vpid, name.as_bytes()).await?;
        match value {
            Some(v) => Ok(Some(TableEntry::decode(&v)?)),
            None => Ok(None),
        }
    }

    pub async fn get_table(
        &self,
        pager: &mut Pager,
        name: &str,
    ) -> Result<Option<Vpid>, TableDirError> {
        Ok(self
            .get_table_entry(pager, name)
            .await?
            .map(|e| e.root_vpid))
    }

    pub async fn update_table(
        &mut self,
        pager: &mut Pager,
        name: &str,
        new_root_vpid: Vpid,
    ) -> Result<bool, TableDirError> {
        use crate::btree::{btree_lookup, btree_update};
        let old = btree_lookup(pager, self.root_vpid, name.as_bytes()).await?;
        let Some(old_bytes) = old else {
            return Ok(false);
        };
        let mut entry = TableEntry::decode(&old_bytes)?;
        entry.root_vpid = new_root_vpid;
        let updated = btree_update(pager, self.root_vpid, name.as_bytes(), &entry.encode()).await?;
        Ok(updated)
    }

    /// Replace a complete table descriptor (format and root).
    pub async fn update_table_entry(
        &mut self,
        pager: &mut Pager,
        name: &str,
        entry: TableEntry,
    ) -> Result<bool, TableDirError> {
        use crate::btree::btree_update;
        Ok(btree_update(pager, self.root_vpid, name.as_bytes(), &entry.encode()).await?)
    }

    pub async fn list_tables(&self, pager: &mut Pager) -> Result<Vec<String>, TableDirError> {
        use crate::btree::btree_collect_leaves;
        let leaves = btree_collect_leaves(pager, self.root_vpid).await?;
        let mut tables = BTreeMap::new();
        for leaf_vpid in leaves {
            let page = pager.read(leaf_vpid).await?;
            let _idx = page::PageIndex::load(&page, ItemKind::Leaf)
                .map_err(|e| TableDirError::PageDecode(format!("PageIndex::load: {:?}", e)))?;
            let mut prev_key: Vec<u8> = Vec::new();
            let mut off = PAGE_HEADER_SIZE;
            let free = page::page_free_off(&page) as usize;
            let mut i = 0;
            while off < free {
                let (item, n) = decode_item(&page, off, ItemKind::Leaf)
                    .map_err(|e| TableDirError::PageDecode(format!("decode_item: {:?}", e)))?;
                let full = item.full_key(&prev_key)?;
                if i > 0 {
                    TableEntry::decode(item.value)?;
                    let name =
                        String::from_utf8(full.clone()).map_err(|_| TableDirError::NonUtf8Name)?;
                    tables.insert(name, ());
                }
                prev_key = full;
                off += n;
                i += 1;
            }
        }
        Ok(tables.into_keys().collect())
    }

    pub async fn table_count(&self, pager: &mut Pager) -> Result<usize, TableDirError> {
        Ok(self.list_tables(pager).await?.len())
    }

    pub async fn flush(&self, pager: &mut Pager) -> Result<(), TableDirError> {
        pager.flush().await?;
        Ok(())
    }
}

impl std::fmt::Debug for TableDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableDirectory")
            .field("root_vpid", &self.root_vpid)
            .field("page_size", &self.page_size)
            .finish()
    }
}
