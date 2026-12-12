//! The run lease against a stand-in server that keeps the weaknesses of the real one: the lease
//! table has no unique key and no conditional write, so two writers can both insert a claim, and
//! only a read that follows a writer's own insert tells whether another claim exists.

use runnel_clickhouse::client::ClickHouseClient;
use runnel_clickhouse::control::{ClickHouseControlStore, Lease};
use runnel_core::execution::{ExecutionError, HttpPort, HttpRequest, HttpResponse};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use url::Url;

/// One row of the insert-only log.
#[derive(Clone)]
struct Row {
    run: String,
    attempt: String,
    owner: String,
    expires_at_ms: u64,
    generation: u64,
}

#[derive(Default)]
struct Log {
    rows: Vec<Row>,
    now_ms: u64,
}

struct Server(Arc<Mutex<Log>>);

impl HttpPort for Server {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let url = Url::parse(&request.url).unwrap();
        let param = |name: &str| {
            url.query_pairs()
                .find(|(key, _)| key == &format!("param_{name}"))
                .map(|(_, value)| value.into_owned())
                .unwrap_or_default()
        };
        let sql = String::from_utf8(request.body.clone().unwrap()).unwrap();
        let mut log = self.0.lock().unwrap();
        let mut answer = String::new();
        if sql.starts_with("INSERT INTO `db`.`runnel_lease_log`") {
            let release = sql.contains("toUInt64(1)");
            let ttl: u64 = param("ttl").parse().unwrap_or(0);
            let now = log.now_ms;
            log.rows.push(Row {
                run: param("run"),
                attempt: param("att"),
                owner: param("owner"),
                expires_at_ms: if release { 0 } else { now + ttl },
                generation: u64::from(release),
            });
        } else if sql.starts_with("SELECT count() FROM (SELECT run_id") {
            let mut holders: BTreeMap<(String, String, String), (u64, u64)> = BTreeMap::new();
            for row in &log.rows {
                let entry = holders
                    .entry((row.run.clone(), row.attempt.clone(), row.owner.clone()))
                    .or_default();
                entry.0 = entry.0.max(row.generation);
                entry.1 = entry.1.max(row.expires_at_ms);
            }
            let me = (param("run"), param("att"), param("owner"));
            let rivals = holders
                .iter()
                .filter(|(key, (generation, expires))| {
                    **key != me && *generation == 0 && *expires > log.now_ms
                })
                .count();
            answer = format!("{rivals}\n");
        }
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: answer.into_bytes(),
        })
    }
}

fn lease(run: &str) -> Lease {
    Lease {
        connection_id: "conn".to_owned(),
        run_id: run.to_owned(),
        attempt_id: "a1".to_owned(),
        owner: format!("owner-{run}"),
        ttl_ms: 120_000,
    }
}

fn client() -> ClickHouseClient {
    ClickHouseClient::with_credentials("https://ch.invalid", "db", "u", "p").unwrap()
}

#[test]
fn a_second_writer_is_refused_while_the_first_holds_the_lease() {
    let log = Arc::new(Mutex::new(Log::default()));
    let (client, control) = (client(), ClickHouseControlStore::new("db", "runnel"));
    let mut http = Server(log.clone());
    control
        .acquire_lease(&client, &mut http, &lease("a"))
        .unwrap();
    assert_eq!(
        control.acquire_lease(&client, &mut http, &lease("b")),
        Err("lease_held")
    );
    // The refused writer withdrew its claim, so the holder keeps it and nothing else blocks.
    control
        .renew_lease(&client, &mut http, &lease("a"))
        .unwrap();
    control
        .release_lease(&client, &mut http, &lease("a"))
        .unwrap();
    control
        .acquire_lease(&client, &mut http, &lease("b"))
        .unwrap();
}

#[test]
fn a_claim_that_ran_past_its_end_does_not_block_the_next_writer() {
    let log = Arc::new(Mutex::new(Log::default()));
    let (client, control) = (client(), ClickHouseControlStore::new("db", "runnel"));
    let mut http = Server(log.clone());
    control
        .acquire_lease(&client, &mut http, &lease("a"))
        .unwrap();
    log.lock().unwrap().now_ms = 120_001;
    control
        .acquire_lease(&client, &mut http, &lease("b"))
        .unwrap();
}

/// The two writers' steps are a claim insert and a read of the other claims. Whatever the order
/// in which the server finishes them, at most one writer reads no other claim.
#[test]
fn two_writers_never_both_proceed_in_any_interleaving() {
    #[derive(Clone, Copy)]
    enum Step {
        Claim(usize),
        Read(usize),
    }
    let orders = [
        [0, 1, 2, 3], // a claims, a reads, b claims, b reads
        [0, 2, 1, 3], // a claims, b claims, a reads, b reads
        [0, 2, 3, 1],
        [2, 0, 1, 3],
        [2, 0, 3, 1],
        [2, 3, 0, 1],
    ];
    let steps = [Step::Claim(0), Step::Read(0), Step::Claim(1), Step::Read(1)];
    for order in orders {
        let log = Arc::new(Mutex::new(Log::default()));
        let (client, control) = (client(), ClickHouseControlStore::new("db", "runnel"));
        let mut http = Server(log);
        let leases = [lease("a"), lease("b")];
        let mut alone = [false, false];
        for index in order {
            match steps[index] {
                Step::Claim(who) => control
                    .claim_lease(&client, &mut http, &leases[who])
                    .unwrap(),
                Step::Read(who) => {
                    alone[who] = control
                        .rival_claims(&client, &mut http, &leases[who])
                        .unwrap()
                        == 0;
                }
            }
        }
        assert!(!(alone[0] && alone[1]), "both proceeded in order {order:?}");
        // A claim is a row that nothing makes unique: both claims are in the log.
    }
}
