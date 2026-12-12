//! A secret reference may name its project by ID or by number. Secret Manager answers with the
//! number, so a pin check must accept that alias and nothing else.
use super::*;

const PROJECT_NUMBER: &str = "123456789";

/// A Secret Manager stand-in: it answers every read with the resource name in the project
/// number form, the secret and version it was told to answer with.
struct NumberFormSecrets {
    answer_secret: &'static str,
    answer_version: &'static str,
    calls: Vec<String>,
}

impl NumberFormSecrets {
    fn answering(answer_secret: &'static str, answer_version: &'static str) -> Self {
        Self {
            answer_secret,
            answer_version,
            calls: Vec::new(),
        }
    }
}

impl SecretPort for NumberFormSecrets {
    fn access(&mut self, reference: &str, _: Duration) -> Result<SecretValue> {
        self.calls.push(reference.to_owned());
        Ok(SecretValue {
            version: format!(
                "projects/{PROJECT_NUMBER}/secrets/{}/versions/{}",
                self.answer_secret, self.answer_version
            ),
            value: "SECRET-canary".into(),
        })
    }
}

fn run_with_reference(
    reference: &str,
    secrets: &mut NumberFormSecrets,
    pins: &BTreeMap<String, String>,
) -> Result<()> {
    let (mut source, mut connection) = documents();
    source["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
        "type":"ApiKeyAuthenticator",
        "api_token":"{{ config['api_key'] }}",
        "inject_into":{"type":"RequestOption","inject_into":"header","field_name":"X-API-Key"}
    });
    connection["secrets"] = json!({ "api_key": reference });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    plan.execute(
        &mut http,
        secrets,
        &mut Time::default(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Extract,
        pins,
    )
    .map(|_| ())
}

#[test]
fn a_numbered_reference_by_project_id_resolves_to_the_number_form() {
    let mut secrets = NumberFormSecrets::answering("key", "7");
    run_with_reference(
        "projects/example-project/secrets/key/versions/7",
        &mut secrets,
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(
        secrets.calls,
        ["projects/example-project/secrets/key/versions/7"]
    );
}

#[test]
fn a_numbered_reference_by_project_number_resolves() {
    let mut secrets = NumberFormSecrets::answering("key", "7");
    run_with_reference(
        &format!("projects/{PROJECT_NUMBER}/secrets/key/versions/7"),
        &mut secrets,
        &BTreeMap::new(),
    )
    .unwrap();
}

#[test]
fn a_latest_reference_by_project_id_resolves() {
    let mut secrets = NumberFormSecrets::answering("key", "7");
    run_with_reference(
        "projects/example-project/secrets/key/versions/latest",
        &mut secrets,
        &BTreeMap::new(),
    )
    .unwrap();
}

#[test]
fn an_answer_for_another_version_is_refused_for_either_project_form() {
    for project in ["example-project", PROJECT_NUMBER] {
        let mut secrets = NumberFormSecrets::answering("key", "8");
        let result = run_with_reference(
            &format!("projects/{project}/secrets/key/versions/7"),
            &mut secrets,
            &BTreeMap::new(),
        );
        assert_eq!(result.err(), Some(ExecutionError::Secret), "{project}");
    }
}

#[test]
fn an_answer_for_another_secret_is_refused_for_either_project_form() {
    for project in ["example-project", PROJECT_NUMBER] {
        for version in ["7", "latest"] {
            let mut secrets = NumberFormSecrets::answering("other", "7");
            let result = run_with_reference(
                &format!("projects/{project}/secrets/key/versions/{version}"),
                &mut secrets,
                &BTreeMap::new(),
            );
            assert_eq!(
                result.err(),
                Some(ExecutionError::Secret),
                "{project} {version}"
            );
        }
    }
}

#[test]
fn a_supplied_pin_resolves_a_reference_by_project_id() {
    let pins = BTreeMap::from([(
        "api_key".to_owned(),
        format!("projects/{PROJECT_NUMBER}/secrets/key/versions/7"),
    )]);
    let mut secrets = NumberFormSecrets::answering("key", "7");
    run_with_reference(
        "projects/example-project/secrets/key/versions/latest",
        &mut secrets,
        &pins,
    )
    .unwrap();
    assert_eq!(
        secrets.calls,
        [format!("projects/{PROJECT_NUMBER}/secrets/key/versions/7")]
    );
}

#[test]
fn a_supplied_pin_must_be_a_number_version_of_the_same_secret() {
    for pin in [
        "projects/example-project/secrets/key/versions/latest".to_owned(),
        format!("projects/{PROJECT_NUMBER}/secrets/key/versions/latest"),
        format!("projects/{PROJECT_NUMBER}/secrets/other/versions/7"),
    ] {
        let pins = BTreeMap::from([("api_key".to_owned(), pin.clone())]);
        let mut secrets = NumberFormSecrets::answering("key", "7");
        let result = run_with_reference(
            "projects/example-project/secrets/key/versions/latest",
            &mut secrets,
            &pins,
        );
        assert_eq!(result.err(), Some(ExecutionError::Secret), "{pin}");
        assert!(secrets.calls.is_empty(), "{pin}: nothing was read");
    }
}
