use super::*;

#[test]
fn mysql_segment_table_page_size_options() {
    let (server, mgr, tmp) = start_segment_sql_server();
    let mut c = MyConn::handshake_login(&server, "");

    // Every table is segment_v2; only page-size and charset options remain.
    assert!(
        matches!(
            c.query("CREATE TABLE seg_t (id INT PRIMARY KEY, v TEXT) PAGE_SIZE=16384"),
            QueryResult::Ok { .. }
        ),
        "CREATE TABLE ... PAGE_SIZE=16384 should succeed"
    );
    assert!(
        matches!(
            c.query("CREATE TABLE plain_t (id INT PRIMARY KEY, v TEXT) DEFAULT CHARSET=utf8mb4"),
            QueryResult::Ok { .. }
        ),
        "MySQL-style DEFAULT CHARSET should be tolerated"
    );
    c.query("INSERT INTO seg_t VALUES (1, 'a'), (2, 'b')");
    c.query("INSERT INTO plain_t VALUES (1, 'x')");
    assert_eq!(
        c.query("SELECT id, v FROM seg_t ORDER BY id"),
        QueryResult::Rows(vec![
            vec![Some("1".into()), Some("a".into())],
            vec![Some("2".into()), Some("b".into())],
        ])
    );
    assert_eq!(c.ids("SELECT v FROM plain_t WHERE id = 1"), vec!["x"]);

    let seg_ddl = match c.query("SHOW CREATE TABLE seg_t") {
        QueryResult::Rows(rows) => rows[0][1].clone().unwrap(),
        other => panic!("SHOW CREATE TABLE seg_t failed: {other:?}"),
    };
    assert!(seg_ddl.contains("PAGE_SIZE=16384"), "{seg_ddl}");
    assert!(!seg_ddl.contains("STORAGE_FORMAT"), "{seg_ddl}");
    let plain_ddl = match c.query("SHOW CREATE TABLE plain_t") {
        QueryResult::Rows(rows) => rows[0][1].clone().unwrap(),
        other => panic!("SHOW CREATE TABLE plain_t failed: {other:?}"),
    };
    assert!(plain_ddl.contains("PAGE_SIZE=16384"), "{plain_ddl}");
    assert!(!plain_ddl.contains("STORAGE_FORMAT"), "{plain_ddl}");

    let meta = c.query(
        "SELECT table_name, engine, page_size FROM information_schema.tables WHERE table_name = 'seg_t'",
    );
    assert_eq!(
        meta,
        QueryResult::Rows(vec![vec![
            Some("seg_t".into()),
            Some("segment_v2".into()),
            Some("16384".into()),
        ]])
    );

    // Unsupported page sizes and mismatches with an existing table fail loudly.
    let bad_ps = c.query("CREATE TABLE bad_ps (id INT PRIMARY KEY) PAGE_SIZE=8192");
    assert!(matches!(bad_ps, QueryResult::Err { .. }), "{bad_ps:?}");
    let mismatch = c.query("CREATE TABLE seg_t (id INT PRIMARY KEY) PAGE_SIZE=8192");
    assert!(matches!(mismatch, QueryResult::Err { .. }), "{mismatch:?}");

    assert!(
        has_segment_store(tmp.path()),
        "segment store should exist for seg_t"
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

#[test]
fn mysql_segment_stats_observability() {
    let (server, mgr, _tmp) = start_segment_sql_server();
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE seg_s (id INT PRIMARY KEY, v TEXT)");
    for i in 0..20 {
        c.query(&format!("INSERT INTO seg_s VALUES ({i}, 'val{i}')"));
    }
    c.query("DELETE FROM seg_s WHERE id = 0");

    let r = c.query(
        "SELECT shard, db, segments, records, alive_handles, clean FROM information_schema.segment_stats WHERE db = 'app'",
    );
    let QueryResult::Rows(rows) = r else {
        panic!("expected segment_stats rows, got {r:?}");
    };
    assert!(!rows.is_empty(), "segment_stats should return shard rows");
    let mut total_records = 0u64;
    let mut total_alive = 0u64;
    for row in &rows {
        assert_eq!(row[1].as_deref(), Some("app"));
        assert!(row[2].as_deref().unwrap().parse::<u64>().unwrap() >= 1);
        total_records += row[3].as_deref().unwrap().parse::<u64>().unwrap();
        total_alive += row[4].as_deref().unwrap().parse::<u64>().unwrap();
        assert!(
            matches!(row[5].as_deref(), Some("true") | Some("false")),
            "clean flag must be boolean: {row:?}"
        );
    }
    assert!(total_records >= 20, "records={total_records}");
    assert!(total_alive >= 19, "alive_handles={total_alive}");

    // SHOW SEGMENT STATUS uses the same broadcast path.
    let r = c.query("SHOW SEGMENT STATUS");
    assert!(
        matches!(r, QueryResult::Rows(ref rows) if !rows.is_empty()),
        "SHOW SEGMENT STATUS rows expected: {r:?}"
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

#[test]
fn mysql_segment_txn_unique_delete_reinsert() {
    // Single shard: v1 UNIQUE is shard-local (documented cross-shard gap).
    let (server, mgr, _tmp) = start_segment_sql_server_with_shards(1);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE u (id INT PRIMARY KEY, email TEXT UNIQUE)");
    c.query("INSERT INTO u VALUES (1, 'a@x'), (2, 'b@x')");

    // Delete the holder of a unique value and re-insert it under a new pk in
    // the same transaction: staged unique validation must see the delete.
    assert!(matches!(c.query("BEGIN"), QueryResult::Ok { .. }));
    assert!(matches!(
        c.query("DELETE FROM u WHERE id = 1"),
        QueryResult::Ok { .. }
    ));
    assert!(matches!(
        c.query("INSERT INTO u VALUES (3, 'a@x')"),
        QueryResult::Ok { .. }
    ));
    assert!(matches!(c.query("COMMIT"), QueryResult::Ok { .. }));
    assert_eq!(c.ids("SELECT id FROM u WHERE email = 'a@x'"), vec!["3"]);

    // Rollback must discard staged delete + reinsert.
    c.query("BEGIN");
    c.query("DELETE FROM u WHERE id = 3");
    c.query("INSERT INTO u VALUES (4, 'a@x')");
    c.query("ROLLBACK");
    assert_eq!(c.ids("SELECT id FROM u WHERE email = 'a@x'"), vec!["3"]);

    assert_eq!(c.ids("SELECT id FROM u WHERE email = 'b@x'"), vec!["2"]);
    let auto_dup = c.query("INSERT INTO u VALUES (6, 'b@x')");
    assert!(
        matches!(auto_dup, QueryResult::Err { .. }),
        "autocommit dup: {auto_dup:?}"
    );
    // Conflict with a committed unique value still rejects the commit.
    c.query("BEGIN");
    c.query("INSERT INTO u VALUES (5, 'b@x')");
    let commit = c.query("COMMIT");
    assert!(matches!(commit, QueryResult::Err { .. }), "{commit:?}");
    assert_eq!(
        c.query("SELECT id FROM u WHERE id = 5"),
        QueryResult::Rows(vec![])
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

#[test]
fn mysql_segment_table_e2e() {
    let (server, mgr, tmp) = start_segment_sql_server();
    let mut c1 = MyConn::handshake_login(&server, "");
    let mut c2 = MyConn::handshake_login(&server, "");

    // DDL via SQL CREATE TABLE (lazy ensure_table on shards must create segment tables).
    assert_eq!(
        c1.query(
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, score DOUBLE, INDEX(name), INDEX(score))"
        ),
        QueryResult::Ok { affected: 0 }
    );
    for i in 1..=6 {
        let score = format!("{}.0", i);
        let name = match i % 3 {
            0 => "carol",
            1 => "alice",
            _ => "bob",
        };
        assert_eq!(
            c1.query(&format!(
                "INSERT INTO users VALUES ({i}, '{name}', {score})"
            )),
            QueryResult::Ok { affected: 1 }
        );
    }
    // Primary key point lookup.
    assert_eq!(c1.ids("SELECT id FROM users WHERE id = 3"), vec!["3"]);
    // Secondary index equality + range scans.
    assert_eq!(
        c1.ids("SELECT id FROM users WHERE name = 'bob' ORDER BY id"),
        vec!["2", "5"]
    );
    assert_eq!(
        c1.ids("SELECT id FROM users WHERE score >= 4.0 ORDER BY id"),
        vec!["4", "5", "6"]
    );
    // Row update (secondary index values must move).
    assert_eq!(
        c1.query("UPDATE users SET name = 'robert', score = 9.5 WHERE id = 2"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(
        c1.ids("SELECT id FROM users WHERE name = 'robert' ORDER BY id"),
        vec!["2"]
    );
    assert_eq!(
        c1.ids("SELECT id FROM users WHERE name = 'bob' ORDER BY id"),
        vec!["5"]
    );
    // Row delete.
    assert_eq!(
        c1.query("DELETE FROM users WHERE id = 4"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(
        c1.query("SELECT id FROM users WHERE id = 4"),
        QueryResult::Rows(vec![])
    );
    // Transaction commit: RYOW + isolation + persisted index updates.
    assert_eq!(c1.query("BEGIN"), QueryResult::Ok { affected: 0 });
    assert_eq!(
        c1.query("INSERT INTO users VALUES (100, 'txn', 7.0)"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(
        c1.query("UPDATE users SET name = 'txn-upd' WHERE id = 1"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(
        c1.query("DELETE FROM users WHERE id = 6"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(c1.ids("SELECT id FROM users WHERE id = 100"), vec!["100"]);
    assert_eq!(
        c2.query("SELECT id FROM users WHERE id = 100"),
        QueryResult::Rows(vec![])
    );
    assert!(matches!(c1.query("COMMIT"), QueryResult::Ok { .. }));
    assert_eq!(
        c2.ids("SELECT id FROM users WHERE name = 'txn-upd' ORDER BY id"),
        vec!["1"]
    );
    assert_eq!(
        c2.ids("SELECT id FROM users WHERE name = 'txn' ORDER BY id"),
        vec!["100"]
    );
    assert_eq!(
        c2.query("SELECT id FROM users WHERE id = 6"),
        QueryResult::Rows(vec![])
    );
    // Transaction rollback leaves nothing behind.
    assert_eq!(c1.query("BEGIN"), QueryResult::Ok { affected: 0 });
    assert_eq!(
        c1.query("INSERT INTO users VALUES (101, 'ghost', 1.0)"),
        QueryResult::Ok { affected: 1 }
    );
    assert!(matches!(c1.query("ROLLBACK"), QueryResult::Ok { .. }));
    assert_eq!(
        c2.query("SELECT id FROM users WHERE id = 101"),
        QueryResult::Rows(vec![])
    );
    assert!(
        has_segment_store(tmp.path()),
        "SQL CREATE TABLE under segment_v2 config must create segment store"
    );

    drop(c1);
    drop(c2);
    server.shutdown().unwrap();
    drop(mgr);
}
