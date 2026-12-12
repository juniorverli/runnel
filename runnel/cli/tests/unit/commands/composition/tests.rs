use super::*;

#[test]
fn explicit_control_database_never_silently_falls_back() {
    crate::register_destinations().unwrap();
    let path = Path::new("control.duckdb");
    for destination in ["duckdb", "gcs", "bigquery", "unknown"] {
        assert_eq!(control_database(destination, None), Ok(None));
        assert_eq!(
            control_database(destination, Some(path)),
            Err("control_database_unsupported")
        );
    }
}
