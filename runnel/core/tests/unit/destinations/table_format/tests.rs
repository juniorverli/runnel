use super::*;
use crate::destinations::{DestinationContract, ObjectDestinationContract, StreamSelection};
use crate::diagnostics::diagnostic;
use serde_json::json;
use std::sync::Mutex;

/// Records the stream count of each call and appends one diagnostic.
struct Recording {
    name: &'static str,
    calls: Mutex<Vec<usize>>,
}

impl TableFormat for Recording {
    fn name(&self) -> &'static str {
        self.name
    }
    fn validate(&self, _destination: &Value, selected: usize, errors: &mut Vec<Diagnostic>) {
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(selected);
        errors.push(diagnostic(
            "RNL-TEST-FAKE-TABLE",
            "destination",
            "/table",
            "Fake table rule.",
        ));
    }
}

fn recording(name: &'static str) -> Arc<Recording> {
    Arc::new(Recording {
        name,
        calls: Mutex::new(Vec::new()),
    })
}

#[test]
fn registering_a_name_twice_succeeds_once() {
    assert!(register_table_format(recording("table-format-twice")));
    assert!(!register_table_format(recording("table-format-twice")));
    assert!(table_format("table-format-twice").is_some());
}

#[test]
fn an_empty_name_is_refused() {
    assert!(!register_table_format(recording("")));
    assert!(table_format("").is_none());
}

#[test]
fn registered_names_keep_registration_order() {
    assert!(register_table_format(recording("order-first")));
    assert!(register_table_format(recording("order-second")));
    let ours: Vec<&str> = registered_table_formats()
        .into_iter()
        .filter(|name| name.starts_with("order-"))
        .collect();
    assert_eq!(ours, ["order-first", "order-second"]);
}

#[test]
fn a_registered_format_runs_where_the_table_rules_ran() {
    let format = recording("fake-table");
    assert!(register_table_format(format.clone()));
    let destination = json!({
        "bucket": "warehouse-bucket",
        "format": "xml",
        "write_mode": "append",
        "table": "fake-table"
    });
    let streams: Vec<StreamSelection> = (0..2)
        .map(|index| StreamSelection {
            index,
            name: None,
            sync_mode: None,
            primary_key: Ok(None),
            cursor: None,
        })
        .collect();
    let codes: Vec<&str> = ObjectDestinationContract::new("test-object")
        .validate(&destination, &streams)
        .iter()
        .map(|diagnostic| diagnostic.code)
        .collect();
    assert_eq!(format.calls.lock().unwrap().as_slice(), [2]);
    assert_eq!(
        codes,
        [
            "RNL-DESTINATION-FORMAT-INVALID",
            "RNL-TEST-FAKE-TABLE",
            "RNL-DESTINATION-SCHEMA-REQUIRED",
        ]
    );
}
