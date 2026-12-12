use super::*;

#[test]
fn iceberg_table_names_from_a_template() {
    assert_eq!(
        iceberg_table_name("ice_{stream}", "users").as_deref(),
        Some("ice_users")
    );
    assert_eq!(
        iceberg_table_name("ice_{stream}", "a-b/c d").as_deref(),
        Some("ice_a_b_c_d")
    );
    assert_eq!(
        iceberg_table_name("{stream}", "orders").as_deref(),
        Some("orders")
    );
    assert_eq!(
        iceberg_table_name("raw-{stream}-v2", "é1").as_deref(),
        Some("raw-_1-v2")
    );
    // An empty name, an over-long result and a template that is not one are refused.
    assert_eq!(iceberg_table_name("ice_{stream}", ""), None);
    let longest = "k".repeat(128 - "ice_".len());
    assert_eq!(
        iceberg_table_name("ice_{stream}", &longest).map(|name| name.len()),
        Some(128)
    );
    assert_eq!(
        iceberg_table_name("ice_{stream}", &format!("{longest}k")),
        None
    );
    assert_eq!(iceberg_table_name("plain", "users"), None);
    assert_eq!(iceberg_table_name("a_{stream}_{stream}", "users"), None);
    assert_eq!(iceberg_table_name("a_{streams}", "users"), None);
    assert_eq!(iceberg_table_name("a.{stream}", "users"), None);

    let names = |template: &str, keys: &[&str]| table_names(template, keys);
    assert_eq!(
        names("ice_{stream}", &["users", "orders"]),
        Ok(vec!["ice_users".to_owned(), "ice_orders".to_owned()])
    );
    assert_eq!(
        names("ice_{stream}", &["a-b", "a_b"]),
        Err(TableNameError::Collision),
        "two names that sanitize alike are refused"
    );
    assert_eq!(
        names("ice_{stream}", &["users", ""]),
        Err(TableNameError::EmptyStreamName)
    );
    assert_eq!(
        names("ice_{stream}", &[&"k".repeat(200)]),
        Err(TableNameError::TooLong)
    );
    assert_eq!(
        names("a_{stream}_{stream}", &["users"]),
        Err(TableNameError::Template)
    );
    // A plain identifier names the one table of one stream.
    assert_eq!(names("fleet", &["users"]), Ok(vec!["fleet".to_owned()]));
    assert_eq!(
        names("fleet", &["users", "orders"]),
        Err(TableNameError::StreamCount)
    );
}
