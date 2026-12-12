use super::*;

#[test]
fn a_reference_key_is_one_field_or_two_to_four_plain_segments() {
    for ok in [
        "api_key",
        "a.b",
        "credentials.client_secret",
        "a.b.c.d",
        "A-1.b_2",
    ] {
        assert!(valid_reference_key(ok), "{ok}");
    }
    for bad in [
        "",
        " ",
        "a.",
        ".a",
        "a..b",
        "a.b.c.d.e",
        "a. b",
        "a.b c",
        "a.b/c",
        "a.[0]",
        &format!("a.{}", "x".repeat(65)),
    ] {
        assert!(!valid_reference_key(bad), "{bad:?}");
    }
}

#[test]
fn the_key_set_holds_each_reference_and_all_its_prefixes() {
    let keys = [
        "api_key".to_owned(),
        "credentials.client_secret".to_owned(),
        "a.b.c".to_owned(),
    ];
    assert_eq!(
        key_set(&keys).into_iter().collect::<Vec<_>>(),
        vec![
            "a",
            "a.b",
            "a.b.c",
            "api_key",
            "credentials",
            "credentials.client_secret"
        ]
    );
}

#[test]
fn lookup_collision_and_insert_agree_on_nested_paths() {
    let mut config = serde_json::json!({"credentials":{"auth_type":"oauth"},"plain":1})
        .as_object()
        .unwrap()
        .clone();
    assert_eq!(
        lookup(&config, "credentials.auth_type"),
        Some(&"oauth".into())
    );
    assert_eq!(lookup(&config, "credentials.absent"), None);
    assert_eq!(lookup(&config, "plain.x"), None);
    assert!(collides(&config, "credentials.auth_type"));
    assert!(collides(&config, "plain.x"));
    assert!(collides(&config, "plain"));
    assert!(!collides(&config, "credentials.client_secret"));
    assert!(!collides(&config, "other.a"));
    assert!(insert(&mut config, "credentials.client_secret", "s".into()));
    assert!(insert(&mut config, "fresh.deep.leaf", "d".into()));
    assert!(!insert(&mut config, "plain.x", "no".into()));
    assert_eq!(
        Value::Object(config),
        serde_json::json!({
            "credentials":{"auth_type":"oauth","client_secret":"s"},
            "plain":1,
            "fresh":{"deep":{"leaf":"d"}}
        })
    );
}

#[test]
fn the_spec_names_its_secret_leaves_as_the_cdk_does() {
    let spec = serde_json::json!({"type":"object","properties":{
        "api_key":{"type":"string","secret":true},
        "name":{"type":"string"},
        "extra":{"type":"object","anyOf":[{"properties":{"token":{"secret":true}}}]},
        "credentials":{"type":"object","oneOf":[
            {"properties":{"auth_method":{"const":"oauth"},
                "client_id":{"type":"string","secret":true},
                "client_secret":{"type":"string","secret":true}}},
            {"properties":{"auth_method":{"const":"api_key"},
                "api_key":{"type":"string","secret":true}}}
        ]}
    }});
    assert_eq!(
        spec_secret_paths(&spec).into_iter().collect::<Vec<_>>(),
        vec![
            "api_key",
            "credentials.api_key",
            "credentials.client_id",
            "credentials.client_secret",
            "extra.token"
        ]
    );
    let config = serde_json::json!({
        "name":"n","credentials":{"auth_method":"oauth","client_id":"literal","client_secret":""}
    });
    assert_eq!(
        literal_secret_leaves(&spec, config.as_object().unwrap()),
        vec!["credentials.client_id"],
        "an empty value is not a secret, a literal one is"
    );
}

#[test]
fn a_secret_leaf_schema_is_relaxed_to_a_string_wherever_the_spec_nests_it() {
    let mut schema = serde_json::json!({"type":"object","properties":{
        "api_key":{"type":"string","pattern":"^sk-"},
        "name":{"type":"string","minLength":3},
        "credentials":{"type":"object","oneOf":[
            {"properties":{"client_secret":{"type":"string","minLength":40},
                "auth_method":{"const":"oauth"}}},
            {"properties":{"client_secret":{"type":"string","minLength":40}}}
        ]}
    }});
    let references: BTreeSet<String> =
        ["api_key".to_owned(), "credentials.client_secret".to_owned()].into();
    relax_secret_leaves(&mut schema, &references);
    assert_eq!(
        schema["properties"]["api_key"],
        serde_json::json!({"type":"string"})
    );
    assert_eq!(schema["properties"]["name"]["minLength"], 3);
    for branch in 0..2 {
        assert_eq!(
            schema["properties"]["credentials"]["oneOf"][branch]["properties"]["client_secret"],
            serde_json::json!({"type":"string"})
        );
    }
    assert_eq!(
        schema["properties"]["credentials"]["oneOf"][0]["properties"]["auth_method"],
        serde_json::json!({"const":"oauth"})
    );
}

#[test]
fn a_reference_may_not_sit_above_another() {
    let keys = |list: &[&str]| list.iter().map(|k| (*k).to_owned()).collect::<Vec<_>>();
    assert!(has_prefix_conflict(&keys(&[
        "credentials",
        "credentials.x"
    ])));
    assert!(has_prefix_conflict(&keys(&["a.b", "a.b.c"])));
    assert!(!has_prefix_conflict(&keys(&[
        "credentials.a",
        "credentials.b"
    ])));
    assert!(!has_prefix_conflict(
        &keys(&["ab", "a.b", "a"]).split_at(2).0.to_vec()
    ));
}

#[test]
fn a_field_named_secret_is_a_field_and_only_true_marks_a_leaf() {
    let schema = serde_json::json!({"type":"object","properties":{
        "secret":{"type":"string"},
        "nested":{"type":"object","properties":{"secret":true}},
        "plain":{"type":"string","secret":false},
        "token":{"type":"string","secret":true}
    }});
    assert_eq!(
        spec_secret_paths(&schema).into_iter().collect::<Vec<_>>(),
        vec!["token"]
    );
}

#[cfg(feature = "airbyte-import")]
#[test]
fn the_converter_translates_the_foreign_marker_and_keeps_its_value() {
    let mut schema = serde_json::json!({"type":"object","properties":{
        "api_key":{"type":"string","airbyte_secret":true},
        "open":{"type":"string","airbyte_secret":false},
        "credentials":{"oneOf":[{"properties":{"client_secret":{"airbyte_secret":true}}}]}
    }});
    // Before the translation the marker of another format names no secret.
    assert!(spec_secret_paths(&schema).is_empty());
    crate::native_manifest::translate_secret_markers(&mut schema);
    assert_eq!(
        schema,
        serde_json::json!({"type":"object","properties":{
            "api_key":{"type":"string","secret":true},
            "open":{"type":"string","secret":false},
            "credentials":{"oneOf":[{"properties":{"client_secret":{"secret":true}}}]}
        }})
    );
    assert_eq!(
        spec_secret_paths(&schema).into_iter().collect::<Vec<_>>(),
        vec!["api_key", "credentials.client_secret"]
    );
}
