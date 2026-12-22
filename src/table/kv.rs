//! Synchronous key-value and typed accessors.

use super::super::*;

impl Table {
    pub fn database_name(&self) -> &str {
        &self.database
    }
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Stores raw application bytes.  The embedded API owns the internal value
    /// type tag so values interoperate with RESP/Binary callers.
    pub fn set(&self, key: &[u8], value: &[u8]) -> EmbeddedResult<()> {
        self.manager
            .put(&self.database, &self.name, key, &tag_raw(value), 0)?;
        Ok(())
    }

    /// Returns raw application bytes; NexusDB's internal type tag is hidden.
    pub fn get(&self, key: &[u8]) -> EmbeddedResult<Option<Vec<u8>>> {
        Ok(self
            .manager
            .get(&self.database, &self.name, key, 0)
            .map(|value| value.map(strip_tag))?)
    }

    /// Deletes a key and reports whether it existed.
    pub fn del(&self, key: &[u8]) -> EmbeddedResult<bool> {
        Ok(self.manager.delete(&self.database, &self.name, key, 0)?)
    }

    /// Same-table multi-set.  Operations are grouped by shard internally.
    pub fn set_many(&self, entries: &[(&[u8], &[u8])]) -> Vec<EmbeddedResult<()>> {
        let tagged: Vec<_> = entries
            .iter()
            .map(|(key, value)| (*key, tag_raw(value)))
            .collect();
        let refs: Vec<_> = tagged
            .iter()
            .map(|(key, value)| (*key, value.as_slice()))
            .collect();
        self.manager
            .batch_put(&self.database, &self.name, &refs)
            .into_iter()
            .map(|result| result.map_err(EmbeddedError::from))
            .collect()
    }

    /// Same-table multi-get.  Results retain input order.
    pub fn get_many(&self, keys: &[&[u8]]) -> Vec<EmbeddedResult<Option<Vec<u8>>>> {
        self.manager
            .batch_get(&self.database, &self.name, keys)
            .into_iter()
            .map(|result| {
                result
                    .map(|value| value.map(strip_tag))
                    .map_err(EmbeddedError::from)
            })
            .collect()
    }

    /// 单点类型感知 get: 与 `get` 行为相同, 但返回 `TypedValue` 而非 `Option<Vec<u8>>`.
    /// key 不存在 → `Ok(None)`.
    pub fn get_typed(&self, key: &[u8]) -> EmbeddedResult<Option<TypedValue>> {
        Ok(self
            .manager
            .get(&self.database, &self.name, key, 0)?
            .map(decode_typed))
    }
}
