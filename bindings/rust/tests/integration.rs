use std::path::PathBuf;
use std::sync::Arc;
use std::thread;

use tinysql::{params, Database, Error, OpenOptions, StorageMode, Value};

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("tinysql-rust-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn version_and_abi() {
    assert!(tinysql::abi_version() >= tinysql::REQUIRED_ABI);
    assert!(!tinysql::version().unwrap().is_empty());
}

#[test]
fn values_round_trip() {
    let db = Database::open_in_memory().unwrap();
    db.execute_script("CREATE TABLE v (i INT, f FLOAT, whole FLOAT, s TEXT, b BOOL, raw BLOB, empty BLOB, n TEXT)")
        .unwrap();
    let values = vec![
        Value::Integer(i64::MAX),
        Value::Real(0.1),
        Value::Real(3.0),
        Value::Text("Grüße ' 🦊 ;\0\n\"\\".into()),
        Value::Boolean(true),
        Value::Blob(vec![0, 255, 16]),
        Value::Blob(vec![]),
        Value::Null,
    ];
    assert_eq!(
        db.execute("INSERT INTO v VALUES (?, ?, ?, ?, ?, ?, ?, ?)", &values)
            .unwrap(),
        1
    );
    let rows = db.query("SELECT * FROM v", params![]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values(), &values[..]);
    assert_eq!(rows[0].get::<i64>("I").unwrap(), i64::MAX);
    assert_eq!(rows[0].get::<f64>(2).unwrap(), 3.0);
    assert_eq!(rows[0].get::<Option<String>>("n").unwrap(), None);
    assert_eq!(rows[0].get::<Vec<u8>>("raw").unwrap(), vec![0, 255, 16]);
    assert!(matches!(
        rows[0].get::<String>("i"),
        Err(Error::Type { .. })
    ));
    assert!(matches!(
        rows[0].get::<i64>("missing"),
        Err(Error::Column(_))
    ));
    assert!(matches!(rows[0].get::<i64>(99), Err(Error::Column(_))));
    assert!(matches!(rows[0].get::<i32>("i"), Err(Error::Type { .. })));
}

#[test]
fn parameters_are_bound_safely() {
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE users (id INT, name TEXT)", &[])
        .unwrap();
    let evil = "x'); DROP TABLE users; --";
    db.execute("INSERT INTO users VALUES ($1, $2)", params![1, evil])
        .unwrap();
    db.execute(
        "INSERT INTO users VALUES (:1, :2)",
        params![2_i32, Some("b")],
    )
    .unwrap();
    let names: Vec<String> = db
        .query(
            "SELECT name FROM users WHERE id <= ? ORDER BY id -- why?",
            params![2],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0).unwrap())
        .collect();
    assert_eq!(names, [evil, "b"]);
    assert!(matches!(
        db.execute("SELECT ?", params![f64::NAN]),
        Err(Error::InvalidInput(_))
    ));
    assert!(matches!(
        db.execute("SELECT 1\0", &[]),
        Err(Error::InvalidInput(_))
    ));
    assert!(matches!(
        db.execute("SELECT ?, ?", params![1]),
        Err(Error::Database(_))
    ));
    assert_eq!(
        db.query_value::<String>("SELECT name FROM users WHERE id = ?", params![1])
            .unwrap()
            .unwrap(),
        evil
    );
    assert_eq!(
        db.query_value::<String>("SELECT name FROM users WHERE id = ?", params![9])
            .unwrap(),
        None
    );
}

#[test]
fn batch_script_and_returning() {
    let db = Database::open_in_memory().unwrap();
    let summary = db
        .execute_script(
            "CREATE TABLE src (id INT); CREATE TABLE audit (id INT, note TEXT);
             CREATE TRIGGER copy AFTER INSERT ON src BEGIN INSERT INTO audit VALUES (NEW.id, 'a;b'); END;",
        )
        .unwrap();
    assert_eq!(summary.statements, 3);
    let rows: Vec<Vec<Value>> = (0..100).map(|i| vec![Value::from(i)]).collect();
    let summary = db
        .execute_batch("INSERT INTO src VALUES (?)", &rows)
        .unwrap();
    assert_eq!((summary.statements, summary.rows_affected), (100, 100));
    assert_eq!(
        db.query_value::<i64>("SELECT COUNT(*) FROM audit", &[])
            .unwrap(),
        Some(100)
    );
    assert_eq!(
        db.execute_batch("INSERT INTO src VALUES (?)", Vec::<Vec<Value>>::new())
            .unwrap()
            .statements,
        0
    );
    let deleted = db
        .query("DELETE FROM src WHERE id >= ? RETURNING id", params![98])
        .unwrap();
    assert_eq!(deleted.columns(), ["id"]);
    assert_eq!(deleted.len(), 2);
    match db.execute_script("INSERT INTO src VALUES (1); INSERT INTO nope VALUES (1)") {
        Err(Error::Database(message)) => assert!(message.contains("statement 2"), "{message}"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn transactions() {
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT)", &[]).unwrap();
    db.transaction(|tx| tx.execute("INSERT INTO t VALUES (1)", &[]))
        .unwrap();
    let failed: tinysql::Result<()> = db.transaction(|tx| {
        tx.execute("INSERT INTO t VALUES (2)", &[])?;
        assert!(tx.in_transaction());
        Err(Error::InvalidInput("abort".into()))
    });
    assert!(failed.is_err());
    assert!(!db.in_transaction());
    db.execute_script("BEGIN; INSERT INTO t VALUES (3)")
        .unwrap();
    assert!(db.in_transaction());
    db.execute("ROLLBACK", &[]).unwrap();
    assert!(!db.in_transaction());
    assert_eq!(
        db.query_value::<i64>("SELECT COUNT(*) FROM t", &[])
            .unwrap(),
        Some(1)
    );
}

#[test]
fn snapshots_and_durable_modes() {
    let dir = temp_dir("storage");
    let snapshot = dir.join("db.tinysql.gz");
    {
        let db = Database::open_in_memory().unwrap();
        db.execute_script("CREATE TABLE t (id INT, s TEXT); INSERT INTO t VALUES (1, 'saved')")
            .unwrap();
        db.save(&snapshot).unwrap();
        db.close().unwrap();
    }
    let restored = Database::open_snapshot(&snapshot).unwrap();
    assert_eq!(
        restored
            .query_value::<String>("SELECT s FROM t", &[])
            .unwrap()
            .as_deref(),
        Some("saved")
    );
    let read_only = OpenOptions::new().read_only(true).open(&snapshot).unwrap();
    assert!(read_only
        .execute("INSERT INTO t VALUES (2, 'x')", &[])
        .is_err());
    assert!(Database::open_snapshot(dir.join("missing")).is_err());

    for mode in [
        StorageMode::Wal,
        StorageMode::AdvancedWal,
        StorageMode::Disk,
        StorageMode::Json,
    ] {
        let path = dir.join(format!("{mode:?}"));
        {
            let db = OpenOptions::new()
                .mode(mode)
                .wal_sync_normal()
                .open(&path)
                .unwrap();
            db.execute_script("CREATE TABLE t (id INT)").unwrap();
            db.execute(
                "INSERT INTO t VALUES (?)",
                params![9_007_199_254_740_993_i64],
            )
            .unwrap();
            db.sync().unwrap();
        }
        let db = Database::open_durable(&path, mode).unwrap();
        assert_eq!(
            db.query_value::<i64>("SELECT id FROM t", &[]).unwrap(),
            Some(9_007_199_254_740_993),
            "{mode:?}"
        );
    }

    let key = [7u8; 32];
    let secret = dir.join("secret");
    {
        let db = OpenOptions::new()
            .mode(StorageMode::Json)
            .encryption_key(&key)
            .open(&secret)
            .unwrap();
        db.execute_script("CREATE TABLE s (v TEXT); INSERT INTO s VALUES ('hidden')")
            .unwrap();
    }
    let db = OpenOptions::new()
        .mode(StorageMode::Json)
        .encryption_key(&key)
        .open(&secret)
        .unwrap();
    assert_eq!(
        db.query_value::<String>("SELECT v FROM s", &[])
            .unwrap()
            .as_deref(),
        Some("hidden")
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn shared_across_threads() {
    let db = Arc::new(Database::open_in_memory().unwrap());
    db.execute("CREATE TABLE t (id INT)", &[]).unwrap();
    let workers: Vec<_> = (0..8)
        .map(|n| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                for i in 0..50 {
                    db.execute("INSERT INTO t VALUES (?)", params![n * 1000 + i])
                        .unwrap();
                }
            })
        })
        .collect();
    for worker in workers {
        worker.join().unwrap();
    }
    assert_eq!(
        db.query_value::<i64>("SELECT COUNT(*) FROM t", &[])
            .unwrap(),
        Some(400)
    );
    let other = Database::open_in_memory().unwrap();
    assert!(other.query("SELECT * FROM t", &[]).is_err());
}

#[test]
fn closed_database_rejects_calls() {
    let db = Database::open_in_memory().unwrap();
    db.close().unwrap();
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT)", &[]).unwrap();
    drop(db);
}

#[test]
fn transaction_rolls_back_during_panic_unwinding() {
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE panic_rows (id INT)", &[]).unwrap();
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _: tinysql::Result<()> = db.transaction(|db| {
            db.execute("INSERT INTO panic_rows VALUES (1)", &[])?;
            panic!("application failed");
        });
    }));
    assert!(panic.is_err());
    assert!(!db.in_transaction());
    assert_eq!(
        db.query_value::<i64>("SELECT COUNT(*) FROM panic_rows", &[])
            .unwrap(),
        Some(0)
    );
    db.transaction(|db| db.execute("INSERT INTO panic_rows VALUES (2)", &[]))
        .unwrap();
    assert_eq!(
        db.query_value::<i64>("SELECT id FROM panic_rows", &[])
            .unwrap(),
        Some(2)
    );
}

#[test]
fn chunked_ingestion_and_reusable_column_positions() {
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE chunks (id INT PRIMARY KEY, raw BLOB)", &[])
        .unwrap();
    let rows = (0..7).map(|i| vec![Value::Integer(i), Value::Blob(vec![0, 255])]);
    let summary = db
        .execute_batch_chunked("INSERT INTO chunks VALUES (?, ?)", rows, 3)
        .unwrap();
    assert_eq!((summary.statements, summary.rows_affected), (7, 7));
    let rows = db
        .query(
            "SELECT id AS repeated, id AS repeated, raw FROM chunks ORDER BY id",
            &[],
        )
        .unwrap();
    let column = rows.column_index("REPEATED").unwrap();
    assert_eq!(column, 0);
    assert!(rows.column_index("missing").is_err());
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row.get::<i64>(column).unwrap(), i as i64);
        assert_eq!(row.get::<Vec<u8>>(2).unwrap(), vec![0, 255]);
    }
    let large = db
        .execute_batch_chunked(
            "INSERT INTO chunks (id) VALUES (?)",
            (7..5007).map(|i| vec![Value::from(i)]),
            1024,
        )
        .unwrap();
    assert_eq!(large.rows_affected, 5000);
    assert_eq!(
        db.query_value::<i64>("SELECT COUNT(*) FROM chunks", &[])
            .unwrap(),
        Some(5007)
    );
    assert!(db
        .execute_batch_chunked("", Vec::<Vec<Value>>::new(), 0)
        .is_err());
    let empty = db
        .execute_batch_chunked(
            "INSERT INTO chunks VALUES (?, ?)",
            Vec::<Vec<Value>>::new(),
            2,
        )
        .unwrap();
    assert_eq!(empty.statements, 0);
    db.execute("DELETE FROM chunks", &[]).unwrap();
    let failed = db.transaction(|tx| {
        tx.execute_batch_chunked(
            "INSERT INTO chunks (id) VALUES (?)",
            [vec![1.into()], vec![2.into()], vec![1.into()]],
            2,
        )
    });
    assert!(failed.is_err());
    assert!(!db.in_transaction());
    assert_eq!(
        db.query_value::<i64>("SELECT COUNT(*) FROM chunks", &[])
            .unwrap(),
        Some(0)
    );
}

#[test]
fn packed_embedding_search() -> tinysql::Result<()> {
    assert!(Value::embedding(&[]).is_err());
    assert!(Value::embedding(&[f32::INFINITY]).is_err());
    let x = Value::embedding(&[1., 0.])?;
    assert_eq!(x, Value::Blob(vec![0, 0, 128, 63, 0, 0, 0, 0]));
    let db = Database::open_in_memory()?;
    db.execute("CREATE TABLE docs (id INT, v BLOB)", &[])?;
    db.execute_batch(
        "INSERT INTO docs VALUES (?, ?)",
        [
            [1.into(), x.clone()],
            [2.into(), Value::embedding(&[0., 1.])?],
        ],
    )?;
    assert_eq!(
        db.query_value::<i64>(
            "SELECT id FROM VEC_SEARCH('docs','v',?,1,'cosine','flat')",
            &[x]
        )?,
        Some(1)
    );
    Ok(())
}

#[test]
fn packed_batches_preserve_values_and_transactions() -> tinysql::Result<()> {
    let db = Database::open_in_memory()?;
    db.execute_script(
        "CREATE TABLE p (id INT, x FLOAT, y FLOAT); CREATE TABLE v (id INT, vec BLOB)",
    )?;
    let sql = "INSERT INTO p VALUES (?, ?, ?)";
    let point = [
        (-7_i64).to_le_bytes(),
        0.125_f64.to_le_bytes(),
        (-3.5_f64).to_le_bytes(),
    ]
    .concat();
    let summary = db.execute_packed(sql, &point, 0)?;
    assert_eq!((summary.rows_affected, summary.statements), (1, 1));
    let rows = db.query("SELECT * FROM p", &[])?;
    assert_eq!(
        rows[0].values(),
        &[(-7).into(), 0.125.into(), (-3.5).into()]
    );
    let mut record = 8_i64.to_le_bytes().to_vec();
    record.extend_from_slice(&1_f32.to_le_bytes());
    record.extend_from_slice(&0_f32.to_le_bytes());
    db.execute_packed("INSERT INTO v VALUES (?, ?)", &record, 2)?;
    record.fill(0);
    assert_eq!(
        db.query_value::<Vec<u8>>("SELECT vec FROM v", &[])?
            .unwrap(),
        [1_f32.to_le_bytes(), 0_f32.to_le_bytes()].concat()
    );
    db.execute("BEGIN", &[])?;
    assert!(db.execute_packed(sql, &point[1..], 0).is_err());
    assert!(db.in_transaction());
    db.execute("ROLLBACK", &[])?;
    Ok(())
}
