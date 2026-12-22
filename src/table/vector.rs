//! Vector operations.

use super::super::*;

impl Table {
    pub fn put_vec(
        &self,
        key: &[u8],
        dim: u32,
        metric: crate::vector::VectorMetric,
        model_id: &str,
        model_version: &str,
        values: &[f32],
    ) -> EmbeddedResult<()> {
        use crate::vector::{
            VectorDtype, VectorMeta, encode_payload, parse_point_key, scope_string,
        };

        let (scope, id) = parse_point_key(key)?;
        let scope = scope_string(scope)?;
        let meta = VectorMeta {
            dim,
            dtype: VectorDtype::F32,
            normalized: false,
            metric: Some(metric),
            model_id: model_id.to_owned(),
            model_version: model_version.to_owned(),
        };
        let val = encode_payload(&meta, values)?;
        let sid = self.manager.route(&self.database, &self.name, key);
        let result = self.vector_op_on_shard(
            sid,
            shard_manager::BatchOp::PutVec {
                db: self.database.clone(),
                table: self.name.clone(),
                scope,
                key: id.to_vec(),
                val,
            },
        )?;
        match result {
            shard_manager::BatchResult::PutVecOk(_) => Ok(()),
            shard_manager::BatchResult::Error(error) => {
                Err(EmbeddedError::Engine(ShardError::StorageError(error)))
            }
            _ => Err(unexpected_vector_result()),
        }
    }

    /// Reads a canonical f32 vector.  Missing keys return `None`.
    pub fn get_vec(&self, key: &[u8]) -> EmbeddedResult<Option<crate::vector::OwnedVector>> {
        use crate::vector::{decode_payload, parse_point_key, scope_string};

        let (scope, id) = parse_point_key(key)?;
        let scope = scope_string(scope)?;
        let sid = self.manager.route(&self.database, &self.name, key);
        let result = self.vector_op_on_shard(
            sid,
            shard_manager::BatchOp::GetVec {
                db: self.database.clone(),
                table: self.name.clone(),
                scope,
                key: id.to_vec(),
            },
        )?;
        match result {
            shard_manager::BatchResult::GetVecValue(None) => Ok(None),
            shard_manager::BatchResult::GetVecValue(Some(payload)) => {
                Ok(Some(decode_payload(&payload)?))
            }
            shard_manager::BatchResult::Error(error) => {
                Err(EmbeddedError::Engine(ShardError::StorageError(error)))
            }
            _ => Err(unexpected_vector_result()),
        }
    }

    /// Runs exact Top-K search inside one scope.  The active route must be
    /// colon affinity with domain depth 2; no cross-shard fallback is allowed.
    pub fn vec_search(
        &self,
        prefix: &[u8],
        dim: u32,
        metric: crate::vector::VectorMetric,
        k: u32,
        query: &[f32],
    ) -> EmbeddedResult<Vec<crate::vector::VectorMatch>> {
        use crate::vector::{
            VectorError, affinity_shard, parse_search_prefix, scope_string, validate_values,
        };

        let scope_bytes = parse_search_prefix(prefix)?;
        let scope = scope_string(scope_bytes)?;
        validate_values(dim, query)?;
        if k == 0 {
            return Err(VectorError::InvalidK.into());
        }
        let k = usize::try_from(k).map_err(|_| EmbeddedError::Vector(VectorError::InvalidK))?;
        let sid = affinity_shard(
            &self.database,
            &self.name,
            scope_bytes,
            self.manager.num_shards(),
        )?;
        let result = self.vector_op_on_shard(
            sid,
            shard_manager::BatchOp::VecSearch {
                db: self.database.clone(),
                table: self.name.clone(),
                scope: scope.clone(),
                prefix: prefix.to_vec(),
                query: query.to_vec(),
                metric,
                k,
            },
        )?;
        let candidates = match result {
            shard_manager::BatchResult::VecSearchResults(candidates) => candidates,
            shard_manager::BatchResult::Stale {
                start_epoch,
                end_epoch,
            } => {
                return Err(VectorError::Index(shard_manager::IndexError::Stale {
                    start_epoch,
                    end_epoch,
                })
                .into());
            }
            shard_manager::BatchResult::Error(error) => {
                return Err(EmbeddedError::Engine(ShardError::StorageError(error)));
            }
            _ => return Err(unexpected_vector_result()),
        };
        let mut hits = Vec::with_capacity(candidates.len());
        for candidate in candidates {
            hits.push(crate::vector::VectorMatch {
                id: candidate.key,
                score: candidate.score,
            });
        }
        hits.sort_by(|left, right| {
            let ordering = left
                .score
                .partial_cmp(&right.score)
                .unwrap_or(std::cmp::Ordering::Equal);
            let ordering = match metric {
                crate::vector::VectorMetric::L2 => ordering,
                crate::vector::VectorMetric::InnerProduct | crate::vector::VectorMetric::Cosine => {
                    ordering.reverse()
                }
            };
            ordering.then_with(|| left.id.cmp(&right.id))
        });
        Ok(hits)
    }

    /// Deletes a point vector and reports whether it existed.
    pub fn delete_vec(&self, key: &[u8]) -> EmbeddedResult<bool> {
        use crate::vector::{parse_point_key, scope_string};

        let (scope, id) = parse_point_key(key)?;
        let scope = scope_string(scope)?;
        let sid = self.manager.route(&self.database, &self.name, key);
        let result = self.vector_op_on_shard(
            sid,
            shard_manager::BatchOp::DeleteVec {
                db: self.database.clone(),
                table: self.name.clone(),
                scope,
                key: id.to_vec(),
            },
        )?;
        match result {
            shard_manager::BatchResult::DeleteExisted(existed) => Ok(existed),
            shard_manager::BatchResult::Error(error) => {
                Err(EmbeddedError::Engine(ShardError::StorageError(error)))
            }
            _ => Err(unexpected_vector_result()),
        }
    }

    fn vector_op_on_shard(
        &self,
        sid: usize,
        op: shard_manager::BatchOp,
    ) -> EmbeddedResult<shard_manager::BatchResult> {
        static NEXT_CALLER: std::sync::atomic::AtomicU32 =
            std::sync::atomic::AtomicU32::new(0x8000_0000);
        thread_local! {
            static CALLER: u32 = NEXT_CALLER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            static NEXT_REQ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
        }
        let (caller, req_id) = CALLER.with(|caller| {
            NEXT_REQ.with(|next_req| {
                let req_id = next_req.get();
                next_req.set(req_id.wrapping_add(1));
                (*caller, req_id)
            })
        });
        self.manager
            .task_inbox(sid)
            .push_spin(shard_manager::ShardTask {
                conn_id: u64::from(caller),
                req_id,
                worker_id: caller,
                group: 0,
                op,
            });
        let bus = self.manager.reply_bus_set.get(caller);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            for result in bus.try_drain() {
                if result.conn_id == u64::from(caller) && result.req_id == req_id {
                    return Ok(result.result);
                }
            }
            if std::time::Instant::now() >= deadline {
                return Err(EmbeddedError::Engine(ShardError::StorageError(
                    "vector shard reply timed out".into(),
                )));
            }
            std::hint::spin_loop();
        }
    }
}
