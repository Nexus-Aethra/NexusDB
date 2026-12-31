//! ResidencyCatalog: unified descriptors for every resident object class.
//!
//! Implements the IResidencyCatalog contract from
//! `shallow-infra-memory/residency_catalog.hpp` (register/update/lookup/find/
//! remove/plan/stats) in model-agnostic Rust.  Control-plane only: called at
//! model load / model switch / session create, never per token.

use std::collections::BTreeMap;

use super::types::{CatalogStats, ObjectClass, ObjectDesc, VramError, object_desc_coherent};

#[derive(Default)]
pub(crate) struct Catalog {
    objects: BTreeMap<u64, ObjectDesc>,
    next_object_id: u64,
    catalog_generation: u64,
    plan_calls: u64,
    failed_registrations: u64,
}

impl Catalog {
    pub(crate) fn new() -> Self {
        Self {
            objects: BTreeMap::new(),
            next_object_id: 1,
            catalog_generation: 0,
            plan_calls: 0,
            failed_registrations: 0,
        }
    }

    pub(crate) fn register(&mut self, mut desc: ObjectDesc) -> Result<u64, VramError> {
        if let Err(msg) = object_desc_coherent(&desc) {
            self.failed_registrations += 1;
            return Err(VramError::InvalidArgument(msg.to_string()));
        }
        let id = if desc.object_id == 0 {
            let id = self.next_object_id;
            self.next_object_id = self.next_object_id.saturating_add(1);
            id
        } else {
            if self.objects.contains_key(&desc.object_id) {
                self.failed_registrations += 1;
                return Err(VramError::AlreadyExists);
            }
            let id = desc.object_id;
            self.next_object_id = self.next_object_id.max(id.saturating_add(1));
            id
        };
        desc.object_id = id;
        self.objects.insert(id, desc);
        self.catalog_generation = self.catalog_generation.wrapping_add(1);
        Ok(id)
    }

    pub(crate) fn update(&mut self, desc: ObjectDesc) -> Result<(), VramError> {
        if desc.object_id == 0 || !self.objects.contains_key(&desc.object_id) {
            return Err(VramError::NotFound);
        }
        if let Err(msg) = object_desc_coherent(&desc) {
            self.failed_registrations += 1;
            return Err(VramError::InvalidArgument(msg.to_string()));
        }
        self.objects.insert(desc.object_id, desc);
        self.catalog_generation = self.catalog_generation.wrapping_add(1);
        Ok(())
    }

    pub(crate) fn lookup(&self, object_id: u64) -> Result<ObjectDesc, VramError> {
        self.objects
            .get(&object_id)
            .cloned()
            .ok_or(VramError::NotFound)
    }

    pub(crate) fn find(&self, class: ObjectClass, session_id: u32, layer: u32) -> Option<u64> {
        self.objects
            .values()
            .filter(|d| d.object_class == class && d.session_id == session_id && d.layer == layer)
            .map(|d| d.object_id)
            .min()
    }

    pub(crate) fn remove(&mut self, object_id: u64) -> Result<(), VramError> {
        if self.objects.remove(&object_id).is_none() {
            return Err(VramError::NotFound);
        }
        self.catalog_generation = self.catalog_generation.wrapping_add(1);
        Ok(())
    }

    /// Boundary rebalance hook: validates catalog coherence and records the
    /// plan call.  Tier movement planning will be extended in phase 2; the
    /// current phase never schedules work per token.
    pub(crate) fn plan(&mut self) -> Result<(), VramError> {
        for desc in self.objects.values() {
            if let Err(msg) = object_desc_coherent(desc) {
                return Err(VramError::InvalidArgument(msg.to_string()));
            }
        }
        self.plan_calls = self.plan_calls.saturating_add(1);
        Ok(())
    }

    pub(crate) fn stats(&self) -> CatalogStats {
        let mut out = CatalogStats {
            objects: self.objects.len() as u64,
            catalog_generation: self.catalog_generation,
            plan_calls: self.plan_calls,
            failed_registrations: self.failed_registrations,
            ..CatalogStats::default()
        };
        for d in self.objects.values() {
            if d.hbm.present {
                out.resident_hbm += 1;
                out.hbm_bytes += d.hbm.bytes;
            }
            if d.host_ram.present {
                out.resident_ram += 1;
                out.host_ram_bytes += d.host_ram.bytes;
            }
            if d.store.present {
                out.store_backed += 1;
                out.store_bytes += d.store.bytes;
            }
        }
        out
    }
}
