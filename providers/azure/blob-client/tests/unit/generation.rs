use super::*;

#[test]
fn a_generation_round_trips_through_its_etag_text() {
    let etag = "\"0x8DC4B1F5E2A3B70\"";
    let generation = generation_of_etag(etag).unwrap();
    assert_eq!(etag_of_generation(generation), etag);
}

#[test]
fn an_etag_that_does_not_round_trip_is_refused() {
    assert_eq!(generation_of_etag("W/\"0x8DC4B1F5E2A3B70\""), None);
    assert_eq!(generation_of_etag("\"0x8dc4b1f5e2a3b70\""), None);
    assert_eq!(generation_of_etag("\"0x0000000000000001\""), None);
    assert_eq!(generation_of_etag("\"0x0\""), None);
    assert_eq!(generation_of_etag("\"abc\""), None);
    assert_eq!(generation_of_etag("\"0x11111111111111111\""), None);
}

#[test]
fn an_unquoted_etag_from_a_listing_is_accepted() {
    assert_eq!(generation_of_etag("0x1F"), Some(31));
    assert_eq!(etag_of_generation(31), "\"0x1F\"");
}
