use crate::control::{Control, IO, OBJECTS};
use crate::sql::{self, Kind};
use mysql_async::{Opts, OptsBuilder, Value as Parameter, prelude::Queryable};
use runnel_core::commit::{CasResult, CommitControlPort};
use serde_json::json;
use std::sync::Arc;

#[test]
fn mysql_identifiers_and_statement_shapes() {
    let hostile = "a".to_owned() + &char::from(96).to_string() + "; SELECT 1";
    assert_eq!(
        sql::quote(&hostile),
        format!("{q}a{q}{q}; SELECT 1{q}", q = char::from(96))
    );
    let fields =
        sql::columns(&json!({"properties":{(hostile.as_str()): {"type":"integer"}}})).unwrap();
    let append = sql::move_rows("stage", "output", &fields, false, false);
    assert!(append.starts_with("INSERT INTO "));
    assert!(append.contains(&sql::quote(&hostile)));
    let dedup = sql::move_rows("stage", "output", &fields, true, true);
    assert!(dedup.contains("ROW_NUMBER() OVER (PARTITION BY"));
    assert!(dedup.contains("ON DUPLICATE KEY UPDATE"));
    // One declared column, the payload and the five control columns.
    assert_eq!(fields.len(), 7);
    let entry = format!("({})", ["?"; 7].join(", "));
    assert!(
        sql::insert_batch("stage", &fields, false, 2)
            .ends_with(&format!("VALUES {entry}, {entry}"))
    );
    assert!(
        fields[1..]
            .iter()
            .all(|column| column.name.starts_with("_runnel_")
                || column.name == "_runnel_record_json")
    );
}

#[test]
fn mysql_exact_decimals_and_timestamps() {
    let exact = "123456789012345678901234567890.000000000000000000000000000001";
    let value = serde_json::from_str(exact).unwrap();
    assert_eq!(
        (Kind::Decimal {
            precision: 65,
            scale: 30
        })
        .parameter(&value)
        .unwrap(),
        Parameter::Bytes(exact.as_bytes().to_vec())
    );
    assert!(
        (Kind::Decimal {
            precision: 65,
            scale: 30
        })
        .parameter(&serde_json::from_str("1e-31").unwrap())
        .is_err()
    );
    assert_eq!(
        Kind::Timestamp
            .parameter(&json!("2026-03-04T11:12:13.123456+02:00"))
            .unwrap(),
        Parameter::Bytes(b"2026-03-04 09:12:13.123456".to_vec())
    );
    assert_eq!(
        sql::columns(&json!({"properties":{"nested":{"type":["null","object"]}}})).unwrap()[0].kind,
        Kind::Json,
    );
}

#[test]
fn mysql_marker_comment_is_ascii_and_fits_a_table_comment() {
    // A table comment holds at most 2048 characters; the owner and the key policy are two digests.
    let marker = format!("runnel-mysql-v1-{}-{}", "a".repeat(64), "b".repeat(64));
    assert_eq!(marker.len(), 16 + 64 + 1 + 64);
    let columns = sql::columns(&json!({"properties":{"id":{"type":"integer"}}})).unwrap();
    let create = sql::create("t", &columns, true, false, &marker);
    assert!(create.contains(&format!("COMMENT='{marker}'")));
    assert!(create.contains("INVISIBLE PRIMARY KEY"));
    assert!(sql::create("t", &columns, false, true, "").starts_with("CREATE TEMPORARY TABLE"));
}

#[test]
fn mysql_overwrite_deletes_then_inserts_without_an_update_clause() {
    let columns = sql::columns(&json!({"properties":{"id":{"type":"integer"}}})).unwrap();
    let overwrite = sql::move_rows("stage", "output", &columns, true, false);
    assert!(!overwrite.contains("ON DUPLICATE KEY UPDATE"));
    assert!(overwrite.contains("winner_rank = 1"));
}

/// The disposable server of a local run: its loopback port and the generated password.
fn server() -> Option<Opts> {
    if std::env::var("RUNNEL_TEST_MYSQL_DISPOSABLE").as_deref() != Ok("1") {
        return None;
    }
    let port: u16 = std::env::var("RUNNEL_TEST_MYSQL_PORT").ok()?.parse().ok()?;
    let password = std::env::var("RUNNEL_TEST_MYSQL_PASSWORD").ok()?;
    Some(
        OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(port)
            .user(Some("root"))
            .pass(Some(password))
            .prefer_socket(false)
            .ssl_opts(None::<mysql_async::SslOpts>)
            .into(),
    )
}

/// A database of its own, dropped at the end of the test.
struct Scratch {
    options: Opts,
    admin: Opts,
    name: String,
}

impl Scratch {
    fn new(label: &str) -> Option<Self> {
        let admin = server()?;
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let name = format!("u_{label}_{nonce}");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let mut conn = mysql_async::Conn::new(admin.clone()).await.unwrap();
            conn.query_drop(format!("CREATE DATABASE `{name}`"))
                .await
                .unwrap();
        });
        let options = OptsBuilder::from_opts(admin.clone())
            .db_name(Some(name.clone()))
            .into();
        Some(Self {
            options,
            admin,
            name,
        })
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let admin = self.admin.clone();
        let name = self.name.clone();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            if let Ok(mut conn) = mysql_async::Conn::new(admin).await {
                let _ = conn
                    .query_drop(format!("DROP DATABASE IF EXISTS `{name}`"))
                    .await;
            }
        });
    }
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn the_control_table_meets_the_store_contract() {
    let scratch = Scratch::new("contract").expect("disposable fixture");
    let mut one = Control::open(scratch.options.clone()).unwrap();
    let mut two = Control::open(scratch.options.clone()).unwrap();
    // Create-only: the first write wins, the same bytes again are idempotent, other bytes fail.
    assert_eq!(one.create_immutable("a/b", b"1".to_vec(), IO).unwrap(), 1);
    assert_eq!(two.create_immutable("a/b", b"1".to_vec(), IO).unwrap(), 1);
    assert!(two.create_immutable("a/b", b"2".to_vec(), IO).is_err());
    assert_eq!(one.read("a/b", IO).unwrap().unwrap().bytes, b"1");
    // Compare-and-swap: of two writers that read the same generation exactly one wins.
    assert_eq!(
        one.compare_and_swap("p", None, b"v1".to_vec(), IO).unwrap(),
        CasResult::Written { generation: 1 }
    );
    assert_eq!(
        two.compare_and_swap("p", None, b"x".to_vec(), IO).unwrap(),
        CasResult::Conflict
    );
    assert_eq!(
        one.compare_and_swap("p", Some(1), b"v2".to_vec(), IO)
            .unwrap(),
        CasResult::Written { generation: 2 }
    );
    assert_eq!(
        two.compare_and_swap("p", Some(1), b"stale".to_vec(), IO)
            .unwrap(),
        CasResult::Conflict
    );
    let seen = two.read("p", IO).unwrap().unwrap();
    assert_eq!((seen.generation, seen.bytes), (2, b"v2".to_vec()));
    assert!(one.read("missing", IO).unwrap().is_none());
    assert_eq!(
        one.compare_and_swap("p", Some(7), b"x".to_vec(), IO)
            .unwrap(),
        CasResult::Conflict
    );
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn racing_compare_and_swaps_have_exactly_one_winner() {
    let scratch = Scratch::new("racecas").expect("disposable fixture");
    Control::open(scratch.options.clone()).unwrap();
    for round in 0..30 {
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let winners: Vec<bool> = (0..2)
            .map(|n| {
                let options = scratch.options.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let mut control = Control::open(options).unwrap();
                    barrier.wait();
                    matches!(
                        control
                            .compare_and_swap(&format!("race/{round}"), None, vec![n], IO,)
                            .unwrap(),
                        CasResult::Written { .. }
                    )
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();
        assert_eq!(
            winners.iter().filter(|won| **won).count(),
            1,
            "round {round}"
        );
    }
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn the_control_table_is_created_once_and_a_foreign_one_is_kept() {
    let scratch = Scratch::new("foreign").expect("disposable fixture");
    let mut observer = crate::control::Session::connect(scratch.options.clone()).unwrap();
    observer
        .text(
            &format!(
                "CREATE TABLE {} (path VARCHAR(10) PRIMARY KEY) ENGINE=InnoDB",
                sql::quote(OBJECTS)
            ),
            IO,
        )
        .unwrap();
    // A table of that name that this destination did not make is refused and left as it is.
    assert!(Control::open(scratch.options.clone()).is_err());
    let rows: Vec<String> = observer
        .query(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
            (OBJECTS,),
            IO,
        )
        .unwrap();
    assert_eq!(rows, ["path"]);
    observer
        .text(&format!("DROP TABLE {}", sql::quote(OBJECTS)), IO)
        .unwrap();
    // Opened twice, the table is made once, with the same columns the PostgreSQL destination has.
    Control::open(scratch.options.clone()).unwrap();
    Control::open(scratch.options.clone()).unwrap();
    let columns: Vec<String> = observer
        .query(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
            (OBJECTS,),
            IO,
        )
        .unwrap();
    assert_eq!(columns, ["path", "generation", "bytes", "updated_at"]);
}

/// Thirty runs that meet an empty database together each open the control table: all of them open
/// it, and it is made once. Before the creation was serialized, the server could fail one of the
/// concurrent `CREATE TABLE IF NOT EXISTS` statements, and that run ended as `storage_failed`.
#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn thirty_concurrent_opens_create_the_control_table_once() {
    let scratch = Scratch::new("openrace").expect("disposable fixture");
    let barrier = Arc::new(std::sync::Barrier::new(30));
    let opened: Vec<bool> = (0..30)
        .map(|_| {
            let options = scratch.options.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                Control::open(options).is_ok()
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect();
    assert!(opened.iter().all(|opened| *opened), "{opened:?}");
    let mut observer = crate::control::Session::connect(scratch.options.clone()).unwrap();
    let tables: Vec<u64> = observer
        .query(
            "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
            (OBJECTS,),
            IO,
        )
        .unwrap();
    assert_eq!(tables, [1]);
}

fn instant(text: &str) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339(text)
        .unwrap()
        .with_timezone(&chrono::Utc)
}

#[test]
fn mysql_repair_statements_replace_a_window_or_compare_keys() {
    let columns = sql::columns(
        &json!({"properties":{"id":{"type":"integer"},"day":{"type":"string","format":"date"}}}),
    )
    .unwrap();
    let delete = sql::repair_delete_window(
        "events",
        "day",
        Kind::Date,
        instant("2026-02-03T00:00:00Z"),
        instant("2026-02-04T00:00:00Z"),
    )
    .unwrap();
    assert_eq!(
        delete,
        "DELETE FROM `events` WHERE `day` >= '2026-02-03' AND `day` < '2026-02-04'"
    );
    assert!(
        sql::repair_delete_window(
            "events",
            "id",
            Kind::Integer,
            instant("2026-02-03T00:00:00Z"),
            instant("2026-02-04T00:00:00Z")
        )
        .is_err()
    );
    let keys = ["id".to_owned()];
    let insert = sql::repair_insert_absent("stage", "events", &columns, &keys);
    assert!(
        insert.contains(
            "ROW_NUMBER() OVER (PARTITION BY `id` ORDER BY `_runnel_stage_ordinal` DESC)"
        ),
        "{insert}"
    );
    assert!(
        insert.contains("runnel_existing.`id` <=> runnel_winner.`id`"),
        "{insert}"
    );
    assert!(insert.contains("runnel_winner.runnel_rank = 1"), "{insert}");
    let changed = sql::repair_delete_changed("stage", "events", &keys);
    assert!(
        changed.starts_with("DELETE runnel_existing FROM `events` AS runnel_existing JOIN"),
        "{changed}"
    );
    assert!(
        changed.contains(
            "NOT (runnel_existing.`_runnel_record_json` <=> runnel_winner.`_runnel_record_json`)"
        ),
        "{changed}"
    );
    // A staging table keeps the position of each row only when a repair compares keys.
    assert!(
        sql::create_with_ordinal("s", &columns, false, true, true, "")
            .contains("AUTO_INCREMENT PRIMARY KEY")
    );
    assert!(
        !sql::create_with_ordinal("s", &columns, false, true, false, "").contains("AUTO_INCREMENT")
    );
    let count = sql::repair_count_by_day(
        "events",
        "day",
        Kind::Date,
        instant("2026-02-01T00:00:00Z"),
        instant("2026-02-07T00:00:00Z"),
    )
    .unwrap();
    assert!(
        count.contains("DATE_FORMAT(DATE(`day`), '%Y-%m-%d')"),
        "{count}"
    );
}

#[test]
fn mysql_a_widening_is_applied_only_to_a_pair_that_keeps_every_value_and_its_text() {
    let number = Kind::Decimal {
        precision: 65,
        scale: 30,
    };
    let decimal = |precision, scale| Kind::Decimal { precision, scale };
    // An integer reads the same as a wider decimal, and as text.
    assert!(sql::widens("bigint", number));
    assert!(sql::widens("bigint", decimal(19, 0)));
    assert!(!sql::widens("bigint", decimal(18, 0)));
    assert!(!sql::widens("bigint", decimal(38, 30)));
    assert!(sql::widens("bigint", Kind::Text));
    // A decimal keeps its digits before and after the point.
    assert!(sql::widens("decimal(10,2)", decimal(12, 4)));
    assert!(sql::widens("decimal(10,2)", decimal(10, 2)));
    assert!(!sql::widens("decimal(10,2)", decimal(11, 4)));
    assert!(!sql::widens("decimal(10,2)", decimal(12, 1)));
    // A date keeps its value as a timestamp at midnight, and reads the same as text.
    assert!(sql::widens("date", Kind::Timestamp));
    assert!(sql::widens("date", Kind::LocalTimestamp));
    assert!(sql::widens("date", Kind::Text));
    // Text that would read differently after the change, and every other pair, stay refused.
    assert!(!sql::widens("decimal(10,2)", Kind::Text));
    assert!(!sql::widens("tinyint(1)", Kind::Text));
    assert!(!sql::widens("datetime(6)", Kind::Text));
    assert!(!sql::widens("longtext", Kind::Integer));
    assert!(!sql::widens("longtext", number));
    assert!(!sql::widens("bigint", Kind::Boolean));
    assert!(!sql::widens("bigint", Kind::Json));
    assert!(!sql::widens("json", Kind::Text));
    assert!(!sql::widens("decimal(x,y)", number));
}

#[test]
fn mysql_a_widening_statement_changes_one_column_and_keeps_it_nullable() {
    let column = sql::Column {
        name: "score".to_owned(),
        kind: Kind::Decimal {
            precision: 65,
            scale: 30,
        },
    };
    assert_eq!(
        sql::modify_column("runnel_items", &column),
        "ALTER TABLE `runnel_items` MODIFY COLUMN `score` decimal(65,30) NULL"
    );
    let hostile = sql::Column {
        name: "a`; DROP TABLE x; --".to_owned(),
        kind: Kind::Text,
    };
    let statement = sql::modify_column("runnel_items", &hostile);
    assert!(statement.contains("`a``; DROP TABLE x; --`"), "{statement}");
}
