use super::*;

fn settings(config: Value, secret: Option<(&str, &str)>) -> StoreSettings {
    StoreSettings::new(
        config.as_object().cloned().unwrap_or_default(),
        secret.map(|(reference, value)| (reference.to_owned(), value.to_owned())),
    )
}

#[cfg(feature = "s3")]
#[test]
fn an_s3_store_opens_from_the_settings_of_the_s3_destination() {
    assert!(open_s3("raw-bucket", &settings(json!({}), None)).is_ok());
    assert!(
        open_s3(
            "raw-bucket",
            &settings(json!({"region": "eu-west-1"}), None)
        )
        .is_ok()
    );
    // A settings field of another store is not read.
    assert!(open_s3("raw-bucket", &settings(json!({"account": "devacct"}), None)).is_ok());
    // A loopback endpoint needs the switch, as it does on the destination.
    let loopback = json!({"endpoint": "http://127.0.0.1:4566", "allow_insecure_loopback": true});
    assert!(open_s3("raw-bucket", &settings(loopback, None)).is_ok());
}

#[cfg(feature = "s3")]
#[test]
fn an_s3_store_refuses_the_settings_the_s3_destination_refuses() {
    for config in [
        json!({"region": "Eu West"}),
        json!({"endpoint": "http://127.0.0.1:4566"}),
        json!({"endpoint": "https://s3.example.test/bucket"}),
        json!({"allow_insecure_loopback": "yes"}),
    ] {
        assert!(
            matches!(
                open_s3("raw-bucket", &settings(config.clone(), None)),
                Err(ExecutionError::Configuration)
            ),
            "{config}"
        );
    }
    assert!(matches!(
        open_s3("Raw_Bucket", &settings(json!({}), None)),
        Err(ExecutionError::Configuration)
    ));
}

#[cfg(feature = "azure")]
const KEY: &str = "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=";

#[cfg(feature = "azure")]
fn env_syntax() {
    runnel_core::secrets::register_syntax(std::sync::Arc::new(runnel_core::secrets::EnvSyntax));
}

#[cfg(feature = "azure")]
#[test]
fn an_azure_store_opens_from_the_settings_of_the_azure_destination() {
    env_syntax();
    let secret = Some(("env:RUNNEL_TEST_FILES_AZ_KEY", KEY));
    assert!(
        open_azure(
            "raw-container",
            &settings(json!({"account": "devacct"}), secret)
        )
        .is_ok()
    );
    let loopback = json!({
        "account": "devacct",
        "endpoint": "http://127.0.0.1:4577",
        "allow_insecure_loopback": true,
        "auth": "shared_key",
    });
    assert!(open_azure("raw-container", &settings(loopback, secret)).is_ok());
}

#[cfg(feature = "azure")]
#[test]
fn an_azure_store_refuses_the_settings_the_azure_destination_refuses() {
    env_syntax();
    let secret = Some(("env:RUNNEL_TEST_FILES_AZ_KEY", KEY));
    for (config, secret) in [
        // No account: the path names the container only.
        (json!({}), secret),
        // The default authorization is the account key, which needs the secret.
        (json!({"account": "devacct"}), None),
        (json!({"account": "devacct", "auth": "sas"}), None),
        // An identity takes no secret.
        (
            json!({"account": "devacct", "auth": "workload_identity"}),
            secret,
        ),
        (json!({"account": "devacct", "auth": "kerberos"}), secret),
        (json!({"account": "Dev Acct"}), secret),
        (
            json!({"account": "devacct", "endpoint": "http://127.0.0.1:4577"}),
            secret,
        ),
    ] {
        assert!(
            matches!(
                open_azure("raw-container", &settings(config.clone(), secret)),
                Err(ExecutionError::Configuration)
            ),
            "{config}"
        );
    }
    assert!(matches!(
        open_azure(
            "Raw_Container",
            &settings(json!({"account": "devacct"}), secret)
        ),
        Err(ExecutionError::Configuration)
    ));
}
