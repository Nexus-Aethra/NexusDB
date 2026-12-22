use std::io::Write;

use crate::cli::Globals;
use crate::error::Result;
use crate::output::{human_row, json_row, HumanRow, JsonObject};
use crate::segment::StoreDir;

pub(super) fn emit_bad<W: Write>(
    out: &mut W,
    globals: &Globals,
    kind: &str,
    shard_id: u32,
    detail: &str,
) -> Result<()> {
    match globals.output_mode() {
        crate::output::OutputMode::Human => {
            human_row(
                out,
                &HumanRow::new()
                    .field(format!("shard={shard_id}"))
                    .field(format!("[BAD-{kind}]"))
                    .field(detail),
            )?;
        }
        crate::output::OutputMode::Json => {
            json_row(
                out,
                &JsonObject::new()
                    .field("shard", shard_id as u64)
                    .field("bad", true)
                    .field("kind", kind)
                    .field("detail", detail),
            )?;
        }
    }
    Ok(())
}

pub(super) fn store_matches(store: &StoreDir, db: &Option<String>) -> bool {
    match db {
        Some(d) => store.db_name == *d || store.db_label == *d,
        None => true,
    }
}
