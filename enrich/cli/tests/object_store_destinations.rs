//! A Runnel Enrich stage on Amazon S3 and on Azure Blob Storage, each behind an in-memory loopback double:
//! the enriched rows are objects under the output's own connection, and nothing is written under
//! the stream the stage read.
#![cfg(any(feature = "s3", feature = "azure"))]

#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;
#[path = "../../../runnel/cli/tests/support/object_doubles.rs"]
mod object_doubles;
#[path = "support/responder.rs"]
mod responder;

use fixture::{Memo, Settings, World};
use responder::Script;

/// Enriches two memos on the destination block `destination` holds.
fn run_stage(name: &str, destination: &str, environment: &[(&str, &str)]) {
    let world = World::new(name);
    world.publish_origin("origin-1", &[Memo::stored("r1"), Memo::stored("r2")]);
    let (fake, _) = responder::start(Script::default());
    // The fixture writes a local directory: this test replaces it with the object store.
    let mut settings = Settings::new("surveys-objects", &fake.endpoint);
    settings.destination = Some(destination.to_owned());
    let connection = world.write_connection(&settings);
    let output = world
        .enrich(
            &["run", "--json", "--idempotency-key", "objects-1"],
            &connection,
        )
        .envs(environment.iter().copied())
        .output()
        .expect("run runnel-enrich");
    let (code, result, stderr) = fixture::parsed(output);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["items"], 2, "{result}");
}

/// The stage's table is the only data written: Parquet under the output's connection.
fn assert_only_the_stage_table(keys: &[String]) {
    let data: Vec<&String> = keys
        .iter()
        .filter(|key| key.ends_with(".parquet"))
        .collect();
    assert!(!data.is_empty(), "no data object: {keys:?}");
    assert!(
        data.iter()
            .all(|key| key.contains("surveys-objects--memo_enrichment")),
        "a data object outside the stage's table: {data:?}"
    );
}

#[cfg(feature = "s3")]
#[test]
fn a_stage_enriches_into_an_s3_bucket() {
    let fake = object_doubles::FakeS3::start();
    run_stage(
        "objects-s3",
        &format!(
            "destination:\n  manifest: s3\n  config:\n    bucket: stage-bucket\n    region: us-east-1\n    endpoint: {}\n    allow_insecure_loopback: true\n    format: parquet\n",
            fake.endpoint()
        ),
        &[
            ("AWS_ACCESS_KEY_ID", "test"),
            ("AWS_SECRET_ACCESS_KEY", "test"),
        ],
    );
    assert_only_the_stage_table(&fake.keys());
}

#[cfg(feature = "azure")]
#[test]
fn a_stage_enriches_into_an_azure_blob_container() {
    const KEY_ENV: &str = "RUNNEL_TEST_AZURE_STAGE_KEY";
    let fake = object_doubles::FakeAzureBlob::start();
    run_stage(
        "objects-azure",
        &format!(
            "destination:\n  manifest: azure_blob\n  config:\n    account: devacct\n    container: stage-container\n    endpoint: {}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{KEY_ENV}\n",
            fake.endpoint()
        ),
        &[(KEY_ENV, "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=")],
    );
    assert_only_the_stage_table(&fake.keys());
}
