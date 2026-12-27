//! Compatibility shim: pure SQL value conversion helpers now live in
//! `protocol::sql::convert` so the Windows build (embedded SQL API) shares them.

pub(crate) use crate::protocol::sql::convert::*;
