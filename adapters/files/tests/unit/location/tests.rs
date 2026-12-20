use super::*;

const GS: &[&str] = &["gs"];
const ALL: &[&str] = &["file", "gs", "s3", "az"];

fn code(text: &str) -> &'static str {
    parse(text, "/streams/0/path", GS)
        .map(|_| "ok")
        .unwrap_or_else(|diagnostic| diagnostic.code)
}

#[test]
fn a_bucket_and_a_prefix_parse() {
    let location = parse("gs://raw-bucket/exports/orders/", "", GS).expect("valid");
    assert_eq!(location.scheme, "gs");
    assert_eq!(location.bucket, "raw-bucket");
    assert_eq!(location.prefix, "exports/orders/");
    assert_eq!(parse("gs://raw-bucket/", "", GS).unwrap().prefix, "");
    assert_eq!(parse("gs://raw-bucket", "", GS).unwrap().prefix, "");
}

#[test]
fn a_location_with_a_credential_is_refused() {
    for text in [
        "gs://user:secret@bucket/exports/",
        "gs://token@bucket/exports/",
        "gs://bucket/exports/?X-Goog-Signature=abc",
        "gs://bucket/exports/#part",
    ] {
        assert_eq!(code(text), "RNL-FILES-PATH-CREDENTIALS", "{text}");
    }
}

#[test]
fn a_malformed_location_is_refused() {
    for text in [
        "",
        "bucket/exports/",
        "gs:/bucket/exports/",
        "gs://Bucket/exports/",
        "gs://ab/exports/",
        "gs://bucket/exports",
        "gs://bucket/exports//orders/",
        "gs://bucket/../exports/",
        "gs://bucket/./exports/",
        "gs://bucket/exp\\orts/",
        "gs://bucket/exp\u{7}orts/",
    ] {
        assert_eq!(code(text), "RNL-FILES-PATH-INVALID", "{text:?}");
    }
    assert_eq!(
        code(&format!("gs://bucket/{}/", "a".repeat(1024))),
        "RNL-FILES-PATH-INVALID"
    );
}

#[test]
fn a_store_this_build_does_not_read_is_refused() {
    for text in [
        "s3://bucket/exports/",
        "https://bucket/exports/",
        "file://bucket/x/",
    ] {
        assert_eq!(code(text), "RNL-FILES-SCHEME-UNSUPPORTED", "{text}");
    }
}

#[test]
fn prefixes_overlap_when_one_starts_the_other_in_the_same_bucket() {
    let at = |text: &str| parse(text, "", GS).unwrap();
    let orders = at("gs://bucket/exports/orders/");
    assert!(orders.overlaps(&at("gs://bucket/exports/")));
    assert!(orders.overlaps(&at("gs://bucket/")));
    assert!(orders.overlaps(&at("gs://bucket/exports/orders/2026/")));
    assert!(orders.overlaps(&orders.clone()));
    assert!(!orders.overlaps(&at("gs://bucket/exports/orders_old/")));
    assert!(!orders.overlaps(&at("gs://other-bucket/exports/orders/")));
}

#[test]
fn only_parquet_files_that_are_not_markers_are_read() {
    for name in ["exports/part-0.parquet", "exports/a/B.PARQUET", "x.parquet"] {
        assert!(readable_object(name), "{name}");
    }
    for name in [
        "exports/",
        "exports/_SUCCESS",
        "exports/_committed_1.parquet",
        "exports/.part-0.parquet.crc",
        "exports/.hidden.parquet",
        "exports/part-0.csv",
        "exports/.parquet",
    ] {
        assert!(!readable_object(name), "{name}");
    }
}

fn code_in(schemes: &[&str], text: &str) -> &'static str {
    parse(text, "/streams/0/path", schemes)
        .map(|_| "ok")
        .unwrap_or_else(|diagnostic| diagnostic.code)
}

#[test]
fn an_s3_bucket_and_a_prefix_parse() {
    let location = parse("s3://raw-bucket/exports/orders/", "", ALL).expect("valid");
    assert_eq!(location.scheme, "s3");
    assert_eq!(location.bucket, "raw-bucket");
    assert_eq!(location.prefix, "exports/orders/");
    assert_eq!(parse("s3://raw-bucket/", "", ALL).unwrap().prefix, "");
    assert_eq!(parse("s3://raw-bucket", "", ALL).unwrap().prefix, "");
    assert_eq!(
        parse("s3://my.raw.bucket/a/", "", ALL).unwrap().bucket,
        "my.raw.bucket"
    );
    assert_eq!(
        parse(&format!("s3://{}/", "a".repeat(63)), "", ALL)
            .unwrap()
            .prefix,
        ""
    );
}

#[test]
fn an_az_container_and_a_prefix_parse() {
    let location = parse("az://raw-container/exports/orders/", "", ALL).expect("valid");
    assert_eq!(location.scheme, "az");
    assert_eq!(location.bucket, "raw-container");
    assert_eq!(location.prefix, "exports/orders/");
    assert_eq!(parse("az://raw-container/", "", ALL).unwrap().prefix, "");
    assert_eq!(parse("az://raw-container", "", ALL).unwrap().prefix, "");
    assert_eq!(
        parse(&format!("az://{}/", "a".repeat(63)), "", ALL)
            .unwrap()
            .prefix,
        ""
    );
}

#[test]
fn an_s3_bucket_the_service_would_refuse_is_invalid_offline() {
    for text in [
        "s3://ab/exports/",
        "s3://Raw-Bucket/exports/",
        "s3://raw_bucket/exports/",
        "s3://-raw-bucket/exports/",
        "s3://raw-bucket-/exports/",
        "s3://.raw-bucket/exports/",
        "s3://raw..bucket/exports/",
        "s3://192.168.0.1/exports/",
        "s3://raw-bucket/exports",
        "s3://raw-bucket/exports//orders/",
        "s3://raw-bucket/../exports/",
    ] {
        assert_eq!(code_in(ALL, text), "RNL-FILES-PATH-INVALID", "{text}");
    }
    assert_eq!(
        code_in(ALL, &format!("s3://{}/", "a".repeat(64))),
        "RNL-FILES-PATH-INVALID"
    );
}

#[test]
fn an_az_container_the_service_would_refuse_is_invalid_offline() {
    for text in [
        "az://ab/exports/",
        "az://Raw-Container/exports/",
        "az://raw_container/exports/",
        "az://raw.container/exports/",
        "az://-raw-container/exports/",
        "az://raw-container-/exports/",
        "az://raw--container/exports/",
        "az://raw-container/exports",
        "az://raw-container/./exports/",
    ] {
        assert_eq!(code_in(ALL, text), "RNL-FILES-PATH-INVALID", "{text}");
    }
    assert_eq!(
        code_in(ALL, &format!("az://{}/", "a".repeat(64))),
        "RNL-FILES-PATH-INVALID"
    );
}

#[test]
fn an_s3_or_az_location_with_a_credential_is_refused() {
    for text in [
        "s3://key:secret@raw-bucket/exports/",
        "s3://raw-bucket/exports/?X-Amz-Signature=abc",
        "s3://raw-bucket/exports/#part",
        "az://account@raw-container/exports/",
        "az://raw-container/exports/?sv=2022-11-02&sig=abc",
    ] {
        assert_eq!(code_in(ALL, text), "RNL-FILES-PATH-CREDENTIALS", "{text}");
    }
}

#[test]
fn a_store_whose_feature_is_not_compiled_in_is_refused_and_names_the_feature() {
    // A build without `s3` or `azure` registers neither scheme: only `file` and `gs` here.
    let build = ["file", "gs"];
    for (text, feature) in [
        ("s3://raw-bucket/exports/", "s3 feature"),
        ("az://raw-container/exports/", "azure feature"),
    ] {
        let refusal = parse(text, "/streams/0/path", &build).expect_err(text);
        assert_eq!(refusal.code, "RNL-FILES-SCHEME-UNSUPPORTED", "{text}");
        assert_eq!(refusal.path, "/streams/0/path");
        assert!(refusal.message.contains(feature), "{}", refusal.message);
    }
    let refusal = parse("gs://raw-bucket/exports/", "", &["file"]).expect_err("gs");
    assert_eq!(refusal.code, "RNL-FILES-SCHEME-UNSUPPORTED");
    assert!(
        refusal.message.contains("gcs feature"),
        "{}",
        refusal.message
    );
    // A scheme that no build reads says which ones exist.
    let refusal = parse("https://raw-bucket/exports/", "", ALL).expect_err("https");
    assert_eq!(refusal.code, "RNL-FILES-SCHEME-UNSUPPORTED");
    assert!(refusal.message.contains("az://"), "{}", refusal.message);
}

#[test]
fn the_same_bucket_name_in_two_stores_is_not_one_prefix() {
    let at = |text: &str| parse(text, "", ALL).unwrap();
    let s3 = at("s3://raw-bucket/exports/orders/");
    assert!(s3.overlaps(&at("s3://raw-bucket/exports/")));
    assert!(!s3.overlaps(&at("s3://raw-bucket/exports/orders_old/")));
    assert!(!s3.overlaps(&at("gs://raw-bucket/exports/orders/")));
    assert!(!s3.overlaps(&at("az://raw-bucket/exports/orders/")));
}
