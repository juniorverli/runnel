use super::*;

const GS: &[&str] = &["gs"];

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
