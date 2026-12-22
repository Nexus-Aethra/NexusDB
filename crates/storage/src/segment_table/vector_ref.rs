use std::ops::ControlFlow;

use page::Vpid;

use crate::btree::{btree_delete, btree_insert, btree_lookup, btree_scan, btree_update};
use crate::pager::Pager;
use crate::table_directory::TableFormat;
use crate::vector::VectorRef;

use super::types::{
    SegmentError, VECTOR_REF_VALUE_LEN, encode_vector_ref, parse_vector_ref, require_vector_arena,
};

/// Look up a 16B VectorRef in a VectorArena table.
pub async fn lookup_vector_ref(
    pager: &mut Pager,
    root: Vpid,
    format: TableFormat,
    key: &[u8],
) -> Result<Option<VectorRef>, SegmentError> {
    require_vector_arena(format)?;
    lookup_vector_ref_raw(pager, root, key).await
}

pub(crate) async fn lookup_vector_ref_raw(
    pager: &mut Pager,
    root: Vpid,
    key: &[u8],
) -> Result<Option<VectorRef>, SegmentError> {
    match btree_lookup(pager, root, key).await? {
        Some(value) => Ok(Some(parse_vector_ref(&value)?)),
        None => Ok(None),
    }
}

/// Insert or replace a key's 16B VectorRef in a VectorArena table.
///
/// Returns the new root when the insertion splits the root page. No arena IO is
/// performed; the caller owns persistence of the referenced vector body.
pub async fn put_vector_ref(
    pager: &mut Pager,
    root: Vpid,
    format: TableFormat,
    key: &[u8],
    vector_ref: VectorRef,
) -> Result<Option<Vpid>, SegmentError> {
    require_vector_arena(format)?;
    put_vector_ref_raw(pager, root, key, vector_ref).await
}

pub(crate) async fn put_vector_ref_raw(
    pager: &mut Pager,
    root: Vpid,
    key: &[u8],
    vector_ref: VectorRef,
) -> Result<Option<Vpid>, SegmentError> {
    let value = encode_vector_ref(vector_ref);
    if btree_update(pager, root, key, &value).await? {
        Ok(None)
    } else {
        Ok(btree_insert(pager, root, key, &value).await?)
    }
}

/// Delete a key's VectorRef from a VectorArena table.
///
/// Returns true when an index entry was removed. Arena reclamation is left to
/// the arena layer.
pub async fn delete_vector_ref(
    pager: &mut Pager,
    root: Vpid,
    format: TableFormat,
    key: &[u8],
) -> Result<bool, SegmentError> {
    require_vector_arena(format)?;
    delete_vector_ref_raw(pager, root, key).await
}

pub(crate) async fn delete_vector_ref_raw(
    pager: &mut Pager,
    root: Vpid,
    key: &[u8],
) -> Result<bool, SegmentError> {
    Ok(btree_delete(pager, root, key).await?)
}

/// Scan a VectorArena table by key prefix in B+Tree key order.
///
/// The callback receives each matching key and its decoded 16B VectorRef.
/// Returning `ControlFlow::Break` stops the scan early.
pub async fn scan_vector_refs<F>(
    pager: &mut Pager,
    root: Vpid,
    format: TableFormat,
    prefix: &[u8],
    f: &mut F,
) -> Result<(), SegmentError>
where
    F: FnMut(&[u8], VectorRef) -> ControlFlow<()>,
{
    require_vector_arena(format)?;
    scan_vector_refs_impl(pager, root, prefix, f, false).await
}

/// Mixed SegmentV2 tables may also contain canonical vector refs under the
/// reserved `vec:` namespace. Non-16B values belong to ordinary KV and are
/// skipped by this variant.
pub(crate) async fn scan_vector_refs_mixed<F>(
    pager: &mut Pager,
    root: Vpid,
    prefix: &[u8],
    f: &mut F,
) -> Result<(), SegmentError>
where
    F: FnMut(&[u8], VectorRef) -> ControlFlow<()>,
{
    scan_vector_refs_impl(pager, root, prefix, f, true).await
}

async fn scan_vector_refs_impl<F>(
    pager: &mut Pager,
    root: Vpid,
    prefix: &[u8],
    f: &mut F,
    skip_non_vector: bool,
) -> Result<(), SegmentError>
where
    F: FnMut(&[u8], VectorRef) -> ControlFlow<()>,
{
    let mut parse_error = None;
    btree_scan(
        pager,
        root,
        prefix,
        &mut |key, value| match parse_vector_ref(value) {
            Ok(vector_ref) => f(key, vector_ref),
            Err(_error) if skip_non_vector && value.len() != VECTOR_REF_VALUE_LEN => {
                ControlFlow::Continue(())
            }
            Err(error) => {
                parse_error = Some(error);
                ControlFlow::Break(())
            }
        },
    )
    .await?;
    match parse_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}
