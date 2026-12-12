use super::*;

fn offered() -> Vec<Offered> {
    let stream = |name: &str, modes: &[&str]| Offered {
        name: name.into(),
        namespace: None,
        modes: modes.iter().map(|mode| (*mode).to_owned()).collect(),
    };
    vec![
        stream("ability", &["full_refresh"]),
        stream("events", &["full_refresh", "incremental"]),
        stream("items", &["full_refresh", "incremental"]),
    ]
}

#[test]
fn all_with_incremental_uses_it_only_where_the_stream_supports_it() {
    let chosen = choose_all(&offered(), "incremental");
    let modes: Vec<&str> = chosen.iter().map(|c| c.mode.as_str()).collect();
    assert_eq!(modes, ["full_refresh", "incremental", "incremental"]);
}

#[test]
fn named_streams_take_their_mode_and_refuse_unknown_names_and_modes() {
    let chosen = choose_named(
        &offered(),
        &["events:incremental".into(), "ability".into()],
        "full_refresh",
    )
    .unwrap();
    assert_eq!(chosen[0].mode, "incremental");
    assert_eq!(chosen[1].mode, "full_refresh");
    for (request, fragment) in [
        ("nope", "no stream"),
        ("ability:incremental", "supports"),
        ("events", "selected twice"),
    ] {
        let requests = if request == "events" {
            vec!["events".to_owned(), "events".to_owned()]
        } else {
            vec![request.to_owned()]
        };
        let error = choose_named(&offered(), &requests, "full_refresh").unwrap_err();
        assert!(error.contains(fragment), "{request}: {error}");
    }
}

#[test]
fn a_name_shared_by_several_namespaces_needs_the_namespace() {
    let stream = |namespace: &str| Offered {
        name: "users".into(),
        namespace: Some(namespace.into()),
        modes: vec!["full_refresh".into()],
    };
    let offered = vec![stream("eu"), stream("us")];
    let error = choose_named(&offered, &["users".into()], "full_refresh").unwrap_err();
    assert!(error.contains("NAMESPACE/users"), "{error}");
    let chosen = choose_named(
        &offered,
        &["us/users".into(), "eu/users".into()],
        "full_refresh",
    )
    .unwrap();
    assert_eq!(chosen[0].stream.namespace.as_deref(), Some("us"));
    assert_eq!(chosen[1].stream.namespace.as_deref(), Some("eu"));
    let error = choose_named(
        &offered,
        &["us/users".into(), "us/users".into()],
        "full_refresh",
    )
    .unwrap_err();
    assert!(error.contains("selected twice"), "{error}");
    assert!(choose_named(&offered, &["asia/users".into()], "full_refresh").is_err());
}
