//! ⭐ Z2/Z3: SQL 门面 (MySQL wire protocol) e2e.
//!
//! 手写最小 MySQL 客户端: 握手 → mysql_native_password 登录 → COM_QUERY
//! → OK/ERR/文本结果集解析. 覆盖免密/密码/密码错/AuthSwitch 流程.

use std::io::{Read, Write};
use std::sync::Arc;
use std::time::Duration;

use network::protocol::mysql as my;
use network::{KvLimits, NetworkServer, NetworkServerConfig, ProtocolKind};
use shard_manager::{ShardManager, ShardManagerOptions};
use storage::{IoBackend, IoBackendConfig};

use client::*;
use prepared::*;
use support::*;

#[path = "sql_e2e/client.rs"]
mod client;
#[path = "sql_e2e/prepared.rs"]
mod prepared;
#[path = "sql_e2e/support.rs"]
mod support;

#[path = "sql_e2e/mysql_basic.rs"]
mod mysql_basic;
#[path = "sql_e2e/mysql_dml.rs"]
mod mysql_dml;
#[path = "sql_e2e/mysql_foreign_keys.rs"]
mod mysql_foreign_keys;
#[path = "sql_e2e/mysql_group_by.rs"]
mod mysql_group_by;
#[path = "sql_e2e/mysql_information_schema.rs"]
mod mysql_information_schema;
#[path = "sql_e2e/mysql_isolation.rs"]
mod mysql_isolation;
#[path = "sql_e2e/mysql_join_optimizer.rs"]
mod mysql_join_optimizer;
#[path = "sql_e2e/mysql_joins.rs"]
mod mysql_joins;
#[path = "sql_e2e/mysql_limits.rs"]
mod mysql_limits;
#[path = "sql_e2e/mysql_orm.rs"]
mod mysql_orm;
#[path = "sql_e2e/mysql_persistence.rs"]
mod mysql_persistence;
#[path = "sql_e2e/mysql_prepared.rs"]
mod mysql_prepared;
#[path = "sql_e2e/mysql_regression_guards.rs"]
mod mysql_regression_guards;
#[path = "sql_e2e/mysql_scan_insert.rs"]
mod mysql_scan_insert;
#[path = "sql_e2e/mysql_schema_types.rs"]
mod mysql_schema_types;
#[path = "sql_e2e/mysql_segment.rs"]
mod mysql_segment;
#[path = "sql_e2e/mysql_select.rs"]
mod mysql_select;
#[path = "sql_e2e/mysql_subqueries.rs"]
mod mysql_subqueries;
#[path = "sql_e2e/mysql_subquery_advanced.rs"]
mod mysql_subquery_advanced;
#[path = "sql_e2e/mysql_syntax.rs"]
mod mysql_syntax;
#[path = "sql_e2e/mysql_transactions.rs"]
mod mysql_transactions;
#[path = "sql_e2e/mysql_unique.rs"]
mod mysql_unique;
#[path = "sql_e2e/mysql_update.rs"]
mod mysql_update;
#[path = "sql_e2e/mysql_workers_bench.rs"]
mod mysql_workers_bench;
