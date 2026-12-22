use super::*;

/// 嵌入式 SQL 全部列类型往返 + NULL + 更新 + 重开持久化.
#[test]
fn embedded_sql_all_supported_types_roundtrip_and_reopen() {
    let (temp, db, mut session) = open_sql_fixture(2);
    session
        .execute(
            "CREATE TABLE typed (\
                id INT PRIMARY KEY,\
                flag BOOLEAN NOT NULL,\
                big BIGINT,\
                flt FLOAT,\
                dec DECIMAL(10,2),\
                txt TEXT,\
                raw BLOB,\
                js JSON,\
                d DATE,\
                t TIME,\
                ts TIMESTAMP,\
                u UUID\
            )",
            &[],
        )
        .expect("create typed table");

    let uuid = "00112233-4455-6677-8899-aabbccddeeff";
    session
        .execute(
            "INSERT INTO typed VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            &[
                1_i64.into(),
                true.into(),
                9_000_000_000_i64.into(),
                1.25_f64.into(),
                SqlValue::Str("12345.67".into()),
                "hello".into(),
                SqlValue::Bytes(vec![0, 1, 2, 255]),
                SqlValue::Json(br#"{"a":1}"#.to_vec()),
                SqlValue::Str("1970-01-02".into()),
                SqlValue::Str("01:02:03".into()),
                SqlValue::Str("1970-01-02 01:02:03".into()),
                SqlValue::Str(uuid.into()),
            ],
        )
        .expect("insert typed row");
    session
        .execute("INSERT INTO typed (id, flag) VALUES (2, FALSE)", &[])
        .expect("insert NULL typed row");

    let rows = session
        .query("SELECT * FROM typed ORDER BY id ASC", &[])
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 2);

    let row = &rows[0];
    assert!(row.get::<bool>("flag").unwrap());
    assert_eq!(row.get::<i64>("big").unwrap(), 9_000_000_000);
    assert_eq!(row.get::<f64>("flt").unwrap(), 1.25);
    assert_eq!(
        row.get::<SqlValue>("dec").unwrap(),
        SqlValue::Decimal {
            value: 1_234_567,
            scale: 2
        }
    );
    assert_eq!(row.get::<String>("txt").unwrap(), "hello");
    assert_eq!(row.get::<Vec<u8>>("raw").unwrap(), vec![0, 1, 2, 255]);
    assert_eq!(row.get::<Vec<u8>>("js").unwrap(), br#"{"a":1}"#.to_vec());
    assert_eq!(row.get::<SqlValue>("d").unwrap(), SqlValue::Date(1));
    assert_eq!(
        row.get::<SqlValue>("t").unwrap(),
        SqlValue::Time(3_723_000_000)
    );
    assert_eq!(
        row.get::<SqlValue>("ts").unwrap(),
        SqlValue::Timestamp(90_123_000_000)
    );
    let expected_uuid = [
        0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee,
        0xff,
    ];
    assert_eq!(
        row.get::<SqlValue>("u").unwrap(),
        SqlValue::Uuid(expected_uuid)
    );

    let null_row = &rows[1];
    assert!(!null_row.get::<bool>("flag").unwrap());
    for column in ["big", "flt", "dec", "txt", "raw", "js", "d", "t", "ts", "u"] {
        assert_eq!(
            null_row.get::<SqlValue>(column).unwrap(),
            SqlValue::Null,
            "column {column} should be NULL"
        );
    }

    // 更新后重开仍保持精确值与类型.
    session
        .execute(
            "UPDATE typed SET dec = '0.01', txt = 'changed', raw = ?, js = ? WHERE id = 1",
            &[
                SqlValue::Bytes(vec![9, 8, 7]),
                SqlValue::Json(br#"{"b":2}"#.to_vec()),
            ],
        )
        .unwrap();

    db.flush().expect("flush before close");
    drop(session);
    db.close().expect("close database");

    let mut options = EmbeddedOptions::new(temp.path());
    options.num_shards = 2;
    options.io_backend = EmbeddedIoBackend::StdFs;
    let reopened = NexusDb::open(options).expect("reopen database");
    let mut session = reopened.sql("app").expect("reopen SQL session");
    let rows = session
        .query("SELECT * FROM typed ORDER BY id ASC", &[])
        .unwrap()
        .rows;
    assert_eq!(
        rows[0].get::<SqlValue>("dec").unwrap(),
        SqlValue::Decimal { value: 1, scale: 2 }
    );
    assert_eq!(rows[0].get::<String>("txt").unwrap(), "changed");
    assert_eq!(rows[0].get::<Vec<u8>>("raw").unwrap(), vec![9, 8, 7]);
    assert_eq!(
        rows[0].get::<Vec<u8>>("js").unwrap(),
        br#"{"b":2}"#.to_vec()
    );
    assert_eq!(rows[0].get::<SqlValue>("d").unwrap(), SqlValue::Date(1));
    assert_eq!(
        rows[0].get::<SqlValue>("u").unwrap(),
        SqlValue::Uuid(expected_uuid)
    );
    assert_eq!(rows[1].get::<SqlValue>("txt").unwrap(), SqlValue::Null);

    drop(session);
    reopened.close().expect("close reopened database");
}
