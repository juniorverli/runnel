use chrono::NaiveDate;
use runnel_core::destinations::DestinationStore;
use runnel_enrich::Period;

use super::*;
use crate::store::ResultStore;

fn day(text: &str) -> NaiveDate {
    text.parse().unwrap()
}

fn store(name: &str) -> ResultStore<DestinationStore> {
    let dir = std::env::temp_dir().join(format!("enrich-spend-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let local = runnel_local::LocalObjectStore::new(dir).unwrap();
    ResultStore::new(DestinationStore::new(local), "")
}

fn paid(store: &ResultStore<DestinationStore>, at: &str, job: &str, tokens: u64) {
    record_batch(store, "tickets", day(at), job, Spend { usd: 0.5, tokens }).unwrap();
}

#[test]
fn a_period_adds_the_records_of_its_own_days_only() {
    let store = store("periods");
    paid(&store, "2026-11-30", "a", 1);
    paid(&store, "2026-12-01", "b", 20);
    paid(&store, "2026-12-01", "c", 300);
    paid(&store, "2026-12-31", "d", 4_000);
    paid(&store, "2027-01-01", "e", 50_000);
    let tokens = |period, at| spent_in(&store, "tickets", period, day(at)).unwrap().1;
    assert_eq!(tokens(Some(Period::Day), "2026-12-01"), 320);
    assert_eq!(tokens(Some(Period::Day), "2026-12-02"), 0);
    assert_eq!(tokens(Some(Period::Month), "2026-12-15"), 4_320);
    assert_eq!(tokens(Some(Period::Month), "2027-01-31"), 50_000);
    assert_eq!(tokens(None, "2026-12-15"), 54_321, "no period: all of them");
    assert_eq!(
        spent_on(&store, "tickets", day("2026-12-01")).unwrap().1,
        320,
        "the day total is the one the daily cap read"
    );
}

#[test]
fn another_stage_does_not_count() {
    let store = store("stages");
    paid(&store, "2026-12-01", "a", 7);
    assert_eq!(
        spent_in(&store, "other", None, day("2026-12-01")).unwrap(),
        (0.0, 0)
    );
}

#[test]
fn a_replayed_batch_record_adds_nothing() {
    // The record is create-only: collecting the same job twice charges once.
    let store = store("replay");
    paid(&store, "2026-12-01", "a", 7);
    paid(&store, "2026-12-01", "a", 7);
    assert_eq!(
        spent_in(&store, "tickets", Some(Period::Day), day("2026-12-01"))
            .unwrap()
            .1,
        7
    );
}
