//! ClickHouse control table, insert-only lease log, and the publication markers that decide how
//! a retry recovers.

use crate::client::ClickHouseClient;
use crate::types::quote_identifier;
use runnel_core::commit::CursorCheckpoint;
use runnel_core::execution::HttpPort;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// One holder of the run lease of a connection. The lease is a claim in the insert-only log
/// `<table_prefix>_lease_log`; see [`ClickHouseControlStore::acquire_lease`] for what it does and
/// does not guarantee.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lease {
    pub connection_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub owner: String,
    /// How long one claim lasts, in milliseconds of the server's clock.
    pub ttl_ms: u64,
}

impl Lease {
    fn params(&self) -> BTreeMap<String, String> {
        let mut params = BTreeMap::new();
        params.insert("conn".to_owned(), self.connection_id.clone());
        params.insert("run".to_owned(), self.run_id.clone());
        params.insert("att".to_owned(), self.attempt_id.clone());
        params.insert("owner".to_owned(), self.owner.clone());
        params
    }
}

/// The control status of a stream whose visibility statement is about to be sent.
pub const STATUS_PUBLISHING: &str = "publishing";
/// The control status of a stream whose visibility statement the server confirmed.
pub const STATUS_PUBLISHED: &str = "published";
/// The control status of a run whose every stream was published.
pub const STATUS_SUCCEEDED: &str = "succeeded";

/// The committed cursor of one incremental stream, as a publication marker carries it.
///
/// The cursor is part of the marker that records the rows it covers: it is written with the
/// `publishing` marker, before the visibility statement, and it counts as committed only when a
/// `published` marker carries it. There is no other place a cursor is kept, so it cannot advance
/// without the publication it belongs to. It can stay behind a publication the server confirmed
/// when the `published` marker is not written after the visibility statement succeeded. A retry
/// of the same run then confirms the rows from the target and writes the marker with the
/// cursor, so the rows stay once. A new run reads the older cursor and publishes the range
/// again: the delivery is at-least-once.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CursorRecord {
    /// The generation the publishing run gave the stream. A later run always has a higher one,
    /// so the committed cursor is the one with the highest generation, whatever the clocks of
    /// the machines that wrote the markers say.
    pub generation: i64,
    pub checkpoint: CursorCheckpoint,
}

/// What a publication marker records about one stream of one attempt. It is written to the
/// control table once before the visibility statement (`publishing`) and once after the server
/// confirmed it (`published`), so a later attempt of the same run can tell what happened.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationMarker {
    pub stream_key: String,
    pub attempt_id: String,
    pub staging_table: String,
    pub target_table: String,
    pub rows: u64,
    /// The cursor the rows of this publication end at, for an incremental stream.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Box<CursorRecord>>,
}

/// What earlier attempts of this run left behind for one stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PriorPublication {
    /// No earlier attempt reached the visibility statement.
    None,
    /// An earlier attempt recorded its intent and never recorded the confirmation: whether its
    /// visibility statement ran is unknown and must be reconciled before anything is replayed.
    Unconfirmed(Vec<PublicationMarker>),
    /// An earlier attempt published this stream and the server confirmed it.
    Published(PublicationMarker),
}

/// Reduce the markers of one run, in the order they were recorded, to the state of one stream.
pub fn prior_publication(
    markers: &[(String, PublicationMarker)],
    stream_key: &str,
) -> PriorPublication {
    let of_stream = || {
        markers
            .iter()
            .filter(move |(_, marker)| marker.stream_key == stream_key)
    };
    if let Some((_, marker)) = of_stream().find(|(status, _)| status == STATUS_PUBLISHED) {
        return PriorPublication::Published(marker.clone());
    }
    let intents: Vec<PublicationMarker> = of_stream()
        .filter(|(status, _)| status == STATUS_PUBLISHING)
        .map(|(_, marker)| marker.clone())
        .collect();
    if intents.is_empty() {
        PriorPublication::None
    } else {
        PriorPublication::Unconfirmed(intents)
    }
}

/// Hexadecimal SHA-256 of the parts joined by `|`.
pub fn digest_parts(parts: &[&str]) -> String {
    let mut hasher = Sha256::new();
    for (index, part) in parts.iter().enumerate() {
        if index > 0 {
            hasher.update(b"|");
        }
        hasher.update(part.as_bytes());
    }
    hex::encode(hasher.finalize())
}

/// Deterministic `insert_deduplication_token` derived from connection, run key, and stream key.
pub fn deduplication_token(connection_id: &str, run_key: &str, stream_key: &str) -> String {
    digest_parts(&[connection_id, run_key, stream_key])
}

/// The `query_id` of the statement that appends the rows of one stream of one run. It does not
/// contain the attempt, so a retry names the statement an earlier attempt sent.
pub fn append_query_id(connection_id: &str, run_id: &str, stream_key: &str) -> String {
    format!(
        "runnel-append-{}",
        &digest_parts(&[connection_id, run_id, stream_key])[..32]
    )
}

pub struct ClickHouseControlStore {
    pub database: String,
    pub table_prefix: String,
}

impl ClickHouseControlStore {
    pub fn new(database: impl Into<String>, table_prefix: impl Into<String>) -> Self {
        Self {
            database: database.into(),
            table_prefix: table_prefix.into(),
        }
    }

    pub fn control_table(&self) -> String {
        format!(
            "{}.{}",
            quote_identifier(&self.database),
            quote_identifier(&format!("{}_control", self.table_prefix))
        )
    }

    pub fn lease_table(&self) -> String {
        format!(
            "{}.{}",
            quote_identifier(&self.database),
            quote_identifier(&format!("{}_lease_log", self.table_prefix))
        )
    }

    pub fn ensure_tables(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
    ) -> Result<(), &'static str> {
        let control_sql = format!(
            "CREATE TABLE IF NOT EXISTS {} (\
                connection_id String, \
                run_id String, \
                status String, \
                recorded_at DateTime64(6, 'UTC'), \
                payload String\
            ) ENGINE = MergeTree() ORDER BY (connection_id, run_id)",
            self.control_table()
        );
        client.execute_sql(http, &control_sql, &BTreeMap::new(), None)?;

        let lease_sql = format!(
            "CREATE TABLE IF NOT EXISTS {} (\
                connection_id String, \
                run_id String, \
                attempt_id String, \
                owner String, \
                acquired_at_ms Int64, \
                expires_at_ms Int64, \
                generation UInt64\
            ) ENGINE = MergeTree() ORDER BY (connection_id, generation, acquired_at_ms)",
            self.lease_table()
        );
        client.execute_sql(http, &lease_sql, &BTreeMap::new(), None)?;
        Ok(())
    }

    /// Take the run lease of the connection, or fail with `lease_held`.
    ///
    /// ClickHouse has no conditional write, so the lease is built from an insert-only log and a
    /// read that follows the writer's own insert: the claim is inserted (the server's clock sets
    /// its start and its end), then every live claim of another holder is counted. A writer that
    /// finds none proceeds; a writer that finds one withdraws its own claim and fails. Two
    /// writers can therefore both fail, never both proceed: the writer whose insert finished
    /// last reads the claim of the other. This holds on one server, where a finished insert is
    /// visible to the next read. It does not fence a holder that stalls longer than `ttl_ms`.
    ///
    /// # Errors
    /// `lease_held` when another holder has a live claim, or the code of the statement that failed.
    pub fn acquire_lease(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        lease: &Lease,
    ) -> Result<(), &'static str> {
        self.claim_lease(client, http, lease)?;
        if self.rival_claims(client, http, lease)? > 0 {
            self.release_lease(client, http, lease)?;
            return Err("lease_held");
        }
        Ok(())
    }

    /// Extend the claim of a holder and check that nobody else claimed meanwhile.
    ///
    /// # Errors
    /// `lease_lost` when another holder has a live claim, or the code of the statement that failed.
    pub fn renew_lease(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        lease: &Lease,
    ) -> Result<(), &'static str> {
        self.claim_lease(client, http, lease)?;
        if self.rival_claims(client, http, lease)? > 0 {
            return Err("lease_lost");
        }
        Ok(())
    }

    /// Insert one claim row. `generation` is `0` for a claim and `1` for a release.
    pub fn claim_lease(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        lease: &Lease,
    ) -> Result<(), &'static str> {
        let mut params = lease.params();
        params.insert("ttl".to_owned(), lease.ttl_ms.to_string());
        let sql = format!(
            "INSERT INTO {} (connection_id, run_id, attempt_id, owner, acquired_at_ms, expires_at_ms, generation) SELECT {{conn:String}}, {{run:String}}, {{att:String}}, {{owner:String}}, toUnixTimestamp64Milli(now64(3)), toUnixTimestamp64Milli(now64(3)) + {{ttl:UInt64}}, toUInt64(0)",
            self.lease_table()
        );
        client.execute_sql(http, &sql, &params, None)?;
        Ok(())
    }

    /// Withdraw the claim of a holder by inserting its release row.
    pub fn release_lease(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        lease: &Lease,
    ) -> Result<(), &'static str> {
        let sql = format!(
            "INSERT INTO {} (connection_id, run_id, attempt_id, owner, acquired_at_ms, expires_at_ms, generation) SELECT {{conn:String}}, {{run:String}}, {{att:String}}, {{owner:String}}, toUnixTimestamp64Milli(now64(3)), toUInt64(0), toUInt64(1)",
            self.lease_table()
        );
        client.execute_sql(http, &sql, &lease.params(), None)?;
        Ok(())
    }

    /// The number of holders other than `lease` whose claim is live: not released and not past
    /// its end on the server's clock.
    pub fn rival_claims(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        lease: &Lease,
    ) -> Result<u64, &'static str> {
        let sql = format!(
            "SELECT count() FROM (SELECT run_id, attempt_id, owner FROM {} WHERE connection_id = {{conn:String}} GROUP BY run_id, attempt_id, owner HAVING max(generation) = 0 AND max(expires_at_ms) > toUnixTimestamp64Milli(now64(3)) AND NOT (run_id = {{run:String}} AND attempt_id = {{att:String}} AND owner = {{owner:String}})) FORMAT TabSeparated",
            self.lease_table()
        );
        client
            .execute_sql(http, &sql, &lease.params(), None)?
            .body
            .trim()
            .parse()
            .map_err(|_| "clickhouse_response_invalid")
    }

    /// Whether the server still runs a statement named `query_id`.
    pub fn query_in_flight(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        query_id: &str,
    ) -> Result<bool, &'static str> {
        let mut params = BTreeMap::new();
        params.insert("qid".to_owned(), query_id.to_owned());
        let running: u64 = client
            .execute_sql(
                http,
                "SELECT count() FROM system.processes WHERE query_id = {qid:String} FORMAT TabSeparated",
                &params,
                None,
            )?
            .body
            .trim()
            .parse()
            .map_err(|_| "clickhouse_response_invalid")?;
        Ok(running > 0)
    }

    pub fn has_terminal_record(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        connection_id: &str,
        run_id: &str,
    ) -> Result<bool, &'static str> {
        let mut params = BTreeMap::new();
        params.insert("conn".to_owned(), connection_id.to_owned());
        params.insert("run".to_owned(), run_id.to_owned());
        let sql = format!(
            "SELECT count() FROM {} WHERE connection_id = {{conn:String}} AND run_id = {{run:String}} AND status = '{STATUS_SUCCEEDED}' FORMAT TabSeparated",
            self.control_table()
        );
        let resp = client.execute_sql(http, &sql, &params, None)?;
        let count: u64 = resp
            .body
            .trim()
            .parse()
            .map_err(|_| "clickhouse_response_invalid")?;
        Ok(count > 0)
    }

    /// The generation a run gives a stream: one more than the number of other runs of the
    /// connection that published the stream. The control table is the only state of the
    /// stream, and a publication marker with the status `published` is the record that a run
    /// replaced or extended it. A retry of the same run counts the same runs and takes the same
    /// generation, because its own markers are left out.
    pub fn stream_generation(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        connection_id: &str,
        run_id: &str,
        stream_key: &str,
    ) -> Result<i64, &'static str> {
        let mut params = BTreeMap::new();
        params.insert("conn".to_owned(), connection_id.to_owned());
        params.insert("run".to_owned(), run_id.to_owned());
        params.insert("stream".to_owned(), stream_key.to_owned());
        let sql = format!(
            "SELECT uniqExact(run_id) FROM {} WHERE connection_id = {{conn:String}} AND run_id != {{run:String}} AND status = '{STATUS_PUBLISHED}' AND JSONExtractString(payload, 'stream_key') = {{stream:String}} FORMAT TabSeparated",
            self.control_table()
        );
        let resp = client.execute_sql(http, &sql, &params, None)?;
        let published: i64 = resp
            .body
            .trim()
            .parse()
            .map_err(|_| "clickhouse_response_invalid")?;
        published
            .checked_add(1)
            .filter(|generation| *generation > 0)
            .ok_or("control_state_invalid")
    }

    /// The committed cursor of one stream: the cursor of the `published` marker with the highest
    /// generation among the other runs of the connection. A marker of the run itself is left
    /// out, so a retry reads the range its first attempt read, and a stream that run already
    /// published keeps the cursor of that publication.
    pub fn committed_cursor(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        connection_id: &str,
        run_id: &str,
        stream_key: &str,
    ) -> Result<Option<CursorRecord>, &'static str> {
        let mut params = BTreeMap::new();
        params.insert("conn".to_owned(), connection_id.to_owned());
        params.insert("run".to_owned(), run_id.to_owned());
        params.insert("stream".to_owned(), stream_key.to_owned());
        let sql = format!(
            "SELECT payload FROM {} WHERE connection_id = {{conn:String}} AND run_id != {{run:String}} AND status = '{STATUS_PUBLISHED}' AND JSONExtractString(payload, 'stream_key') = {{stream:String}} AND JSONHas(payload, 'cursor') ORDER BY JSONExtractInt(payload, 'cursor', 'generation') DESC, recorded_at DESC LIMIT 1 FORMAT JSONEachRow",
            self.control_table()
        );
        let rows = client.query_json_rows(http, &sql, &params)?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        let marker = row
            .get("payload")
            .and_then(serde_json::Value::as_str)
            .and_then(|payload| serde_json::from_str::<PublicationMarker>(payload).ok())
            .ok_or("control_state_invalid")?;
        marker
            .cursor
            .map(|cursor| Some(*cursor))
            .ok_or("control_state_invalid")
    }

    /// The publication markers of one run, in the order they were recorded.
    pub fn publication_markers(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        connection_id: &str,
        run_id: &str,
    ) -> Result<Vec<(String, PublicationMarker)>, &'static str> {
        let mut params = BTreeMap::new();
        params.insert("conn".to_owned(), connection_id.to_owned());
        params.insert("run".to_owned(), run_id.to_owned());
        let sql = format!(
            "SELECT status, payload FROM {} WHERE connection_id = {{conn:String}} AND run_id = {{run:String}} AND status IN ('{STATUS_PUBLISHING}', '{STATUS_PUBLISHED}') ORDER BY recorded_at FORMAT JSONEachRow",
            self.control_table()
        );
        let mut markers = Vec::new();
        for row in client.query_json_rows(http, &sql, &params)? {
            let status = row
                .get("status")
                .and_then(serde_json::Value::as_str)
                .ok_or("control_state_invalid")?;
            let marker = row
                .get("payload")
                .and_then(serde_json::Value::as_str)
                .and_then(|payload| serde_json::from_str::<PublicationMarker>(payload).ok())
                .ok_or("control_state_invalid")?;
            markers.push((status.to_owned(), marker));
        }
        Ok(markers)
    }

    /// Record one publication marker of a stream.
    pub fn record_marker(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        connection_id: &str,
        run_id: &str,
        status: &str,
        marker: &PublicationMarker,
    ) -> Result<(), &'static str> {
        let payload = serde_json::to_string(marker).map_err(|_| "json_serialize_failed")?;
        self.record_terminal(client, http, connection_id, run_id, status, &payload)
    }

    pub fn record_terminal(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        connection_id: &str,
        run_id: &str,
        status: &str,
        terminal_json: &str,
    ) -> Result<(), &'static str> {
        let row = serde_json::json!({
            "connection_id": connection_id,
            "run_id": run_id,
            "status": status,
            "recorded_at": chrono::Utc::now().format("%Y-%m-%d %H:%M:%S%.6f").to_string(),
            "payload": terminal_json,
        });
        let body = format!("{}\n", row).into_bytes();
        client.insert_json_each_row(http, &self.control_table(), body, None)?;
        Ok(())
    }
}
