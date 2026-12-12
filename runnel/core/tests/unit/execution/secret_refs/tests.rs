use super::*;
use serde_json::json;

fn refs(references: Value, config: Value) -> Result<SecretRefs> {
    SecretRefs::from_connection(&json!({"secrets": references}), config.as_object().unwrap())
}

#[test]
fn a_leaf_reference_taints_its_parent_object_and_nothing_beside_it() {
    let secrets = refs(
        json!({"api_key":"projects/p/secrets/a/versions/1","credentials.client_secret":"projects/p/secrets/b/versions/1"}),
        json!({"credentials":{"auth_type":"oauth"}}),
    )
    .unwrap();
    for tainted in [
        "api_key",
        "api_key.part",
        "credentials",
        "credentials.client_secret",
        "credentials.client_secret.part",
    ] {
        assert!(secrets.contains_key(tainted), "{tainted}");
    }
    for clean in [
        "auth_type",
        "credentials.auth_type",
        "credentials.client_secret_extra",
        "api_key_extra",
        "cred",
        "credentialsx",
        "api",
    ] {
        assert!(!secrets.contains_key(clean), "{clean}");
    }
    assert_eq!(secrets.paths().count(), 2);
    assert_eq!(secrets.paths().next().map(String::as_str), Some("api_key"));
}

#[test]
fn secret_refs_hold_opaque_references_in_key_order() {
    let secrets = refs(
        json!({
            "token": "projects/p/secrets/t/versions/1",
            "api_key": "projects/p/secrets/a/versions/2",
        }),
        json!({}),
    )
    .unwrap();
    let entries: Vec<(&str, &str)> = secrets
        .as_map()
        .iter()
        .map(|(path, reference)| (path.as_str(), &**reference))
        .collect();
    assert_eq!(
        entries,
        [
            ("api_key", "projects/p/secrets/a/versions/2"),
            ("token", "projects/p/secrets/t/versions/1"),
        ]
    );
    assert_eq!(
        secrets.resource("token").map(|reference| &**reference),
        Some("projects/p/secrets/t/versions/1")
    );
    assert!(secrets.resource("missing").is_none());
}

#[test]
fn secret_ref_derefs_to_its_text_and_displays_it() {
    let reference = SecretRef::from_backend("projects/p/secrets/s/versions/1".to_owned());
    let text: &str = &reference;
    assert_eq!(text, "projects/p/secrets/s/versions/1");
    assert_eq!(reference.to_string(), text);
    assert!(text.starts_with("projects/"));
}

#[test]
fn validator_names_recover_leaves_without_tainting_siblings() {
    let names = ["credentials", "credentials.token", "other"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    let secrets = SecretRefs::from_reference_set(&names);
    assert_eq!(
        secrets.paths().map(String::as_str).collect::<Vec<_>>(),
        ["credentials.token", "other"]
    );
    for path in ["credentials", "credentials.token", "credentials.token.part"] {
        assert!(secrets.contains_key(path), "{path}");
    }
    for path in [
        "credentials.auth_type",
        "credentials.tokenized",
        "other_key",
    ] {
        assert!(!secrets.contains_key(path), "{path}");
    }
}

#[test]
fn a_reference_that_collides_with_a_literal_or_conflicts_with_another_is_refused() {
    let resource = "projects/p/secrets/s/versions/1";
    assert!(matches!(
        refs(json!({"api_key":resource}), json!({"api_key":"x"})),
        Err(ExecutionError::Collision)
    ));
    assert!(matches!(
        refs(
            json!({"credentials.client_secret":resource}),
            json!({"credentials":{"client_secret":"x"}})
        ),
        Err(ExecutionError::Collision)
    ));
    assert!(matches!(
        refs(
            json!({"credentials.client_secret":resource}),
            json!({"credentials":"flat"})
        ),
        Err(ExecutionError::Collision)
    ));
    assert!(matches!(
        refs(
            json!({"credentials":resource,"credentials.client_secret":resource}),
            json!({})
        ),
        Err(ExecutionError::Configuration)
    ));
    assert!(matches!(
        refs(json!({"a.b.c.d.e":resource}), json!({})),
        Err(ExecutionError::Configuration)
    ));
    assert!(matches!(
        refs(json!({"a.b":1}), json!({})),
        Err(ExecutionError::Configuration)
    ));
}
