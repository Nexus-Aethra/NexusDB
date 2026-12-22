use std::sync::Arc;

use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;
use crate::schema::TableSchema;

use super::types::se;

impl StorageEngine {
    /// 设置表 schema: 先落 `[$]` 行再更新内存镜像 (write-through).
    /// 幂等可重复调用 (SetSchema 广播重试安全).
    pub async fn set_schema(
        &mut self,
        db: &str,
        table: &str,
        schema: &TableSchema,
    ) -> Result<(), RegistryError> {
        self.put_physical(db, table, &ks::encode_schema_row(), &schema.encode())
            .await?;
        // ⭐ Y1: 为各索引建空 bloom (建表时刻无数据, 空 bloom 即完备)
        for idx in &schema.indexes {
            self.bloom_entry(db, table, idx.iid);
        }
        self.schema_cache_put(db, table, Some(Arc::new(schema.clone())));
        Ok(())
    }

    /// 读表 schema: 镜像命中零 IO; miss 时 lazy load `[$]` 行,
    /// 无行 = 纯 KV 表 (缓存 None 免重复探盘).
    pub async fn get_schema(
        &mut self,
        db: &str,
        table: &str,
    ) -> Result<Option<Arc<TableSchema>>, RegistryError> {
        if let Some(slot) = self.schema_cache_get(db, table) {
            return Ok(slot.clone());
        }
        let slot = match self
            .get_physical(db, table, &ks::encode_schema_row())
            .await?
        {
            Some(bytes) => Some(Arc::new(TableSchema::decode(&bytes).map_err(se)?)),
            None => None,
        };
        self.schema_cache_put(db, table, slot.clone());
        Ok(slot)
    }
}
