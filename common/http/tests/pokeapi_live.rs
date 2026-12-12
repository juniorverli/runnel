//! One live request to PokeAPI, the only public data source allowed in cloud tests. It needs no
//! cloud resource and no credential. It is ignored by default, and it sends nothing unless the
//! environment variable `RUNNEL_LIVE_POKEAPI` is `1`:
//!
//! ```sh
//! RUNNEL_LIVE_POKEAPI=1 cargo test --locked -p runnel-http --test pokeapi_live -- --ignored
//! ```
//!
//! The request goes out under a generic client name. A path that does not exist answers 404, the
//! status the core fails on after one request and never retries.
use runnel_core::execution::{HttpMethod, HttpPort, HttpRequest};
use runnel_http::HttpsClient;
use std::{collections::BTreeMap, time::Duration};

#[test]
#[ignore = "sends one real request to pokeapi.co; set RUNNEL_LIVE_POKEAPI=1 and pass --ignored"]
fn a_missing_pokemon_answers_404() {
    if std::env::var("RUNNEL_LIVE_POKEAPI").as_deref() != Ok("1") {
        eprintln!("RUNNEL_LIVE_POKEAPI is not 1: no request sent");
        return;
    }
    let mut client = HttpsClient::new().expect("a strict client builds");
    let request = HttpRequest {
        url: "https://pokeapi.co/api/v2/pokemon/runnel-does-not-exist".into(),
        method: HttpMethod::Get,
        headers: BTreeMap::from([("user-agent".into(), "api-client-check/1.0".into())]),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    };
    let response = client
        .send(&request, 64 * 1024, Duration::from_secs(30))
        .expect("the request gets an answer");
    assert_eq!(response.status, 404);
}
