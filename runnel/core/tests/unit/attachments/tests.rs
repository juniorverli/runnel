use super::*;
use serde_json::json;

fn path(s: &str) -> Vec<String> {
    vec![s.into()]
}
fn descriptor() -> AttachmentDescriptor {
    AttachmentDescriptor {
        resource: "contact-image".into(),
        parent_id: path("id"),
        declared_count: Some(path("images_count")),
        collection: Collection::Array {
            path: path("images"),
            item_id: path("id"),
            url: path("file_url"),
            size: Some(path("file_size")),
            observed_version: Some(path("updated_at")),
        },
        max_items_per_parent: 20,
        max_item_bytes: 100,
    }
}
fn provenance() -> RecordProvenance {
    RecordProvenance {
        pointer_generation: 4,
        stream: "contacts".into(),
        object_path: "raw/staging/connection/part.parquet".into(),
        object_generation: 5,
        object_sha256: "a".repeat(64),
        object_bytes: 42,
        row: 3,
    }
}
#[test]
fn inventory_is_redacted_and_counted() {
    let payload = json!({"id": 9, "images_count": 1, "images": [{"id": 2,
        "file_url": "https://example.test/canary?secret=canary", "file_size": 3,
        "updated_at": "2026-01-01T00:00:00Z"}]});
    let out = inventory_record("account", &descriptor(), provenance(), &payload).unwrap();
    assert!(out.pending.is_empty());
    assert_eq!(out.observed_count, Some(1));
    assert_eq!(out.items[0].inventory.expected_bytes, Some(3));
    assert!(
        out.items[0]
            .url
            .as_ref()
            .unwrap()
            .expose()
            .contains("canary")
    );
    assert!(!format!("{out:?}").contains("canary"));
    assert!(
        !serde_json::to_string(&out.items[0].inventory)
            .unwrap()
            .contains("canary")
    );
    let receipt = SuccessReceipt {
        item: out.items[0].inventory.clone(),
        object_generation: 7,
        bytes: 3,
        sha256: "b".repeat(64),
    };
    assert!(receipt.validate(100).is_ok());
    assert!(!serde_json::to_string(&receipt).unwrap().contains("canary"));
}
#[test]
fn count_unknown_mismatch_duplicates_and_unavailable_are_pending() {
    let payload = json!({"id": 1, "images_count": 3, "images": [
        {"id": 2, "file_url": "x", "file_size": 2},
        {"id": 2, "file_url": "x", "file_size": 2}]});
    let out = inventory_record("account", &descriptor(), provenance(), &payload).unwrap();
    assert!(out.pending.contains(&PendingReason::CountMismatch));
    assert!(out.pending.contains(&PendingReason::DuplicateIdentity));
    let mut desc = descriptor();
    desc.collection = Collection::Unavailable;
    let out = inventory_record("account", &desc, provenance(), &json!({"id": 1})).unwrap();
    assert!(out.pending.contains(&PendingReason::CollectionUnavailable));
    assert!(out.pending.contains(&PendingReason::CountMissingOrInvalid));
    assert_eq!(out.observed_count, None);
}
#[test]
fn omitted_count_is_unverified_but_does_not_block_item_transfer() {
    let mut desc = descriptor();
    desc.declared_count = None;
    let payload = json!({"id": 1, "images": [{"id": 2,
        "file_url": "https://example.test/image", "file_size": 2,
        "updated_at": "2026-01-01T00:00:00Z"}]});
    let out = inventory_record("account", &desc, provenance(), &payload).unwrap();
    assert!(out.pending.contains(&PendingReason::CountUnverified));
    assert!(out.items[0].inventory.pending.is_empty());
    assert!(out.items[0].inventory.observed_version_hash.is_some());
    assert_eq!(
        out.items[0].inventory.version_binding,
        VersionBinding::Unverified
    );
    let mut saved = serde_json::to_value(&out.items[0].inventory).unwrap();
    saved.as_object_mut().unwrap().remove("version_binding");
    let restored: ItemInventory = serde_json::from_value(saved).unwrap();
    assert_eq!(restored.version_binding, VersionBinding::Unverified);
    let receipt = SuccessReceipt {
        item: restored,
        object_generation: 3,
        bytes: 2,
        sha256: "b".repeat(64),
    };
    assert!(receipt.validate(100).is_ok());
    assert_eq!(
        serde_json::to_value(receipt).unwrap()["item"]["version_binding"],
        "unverified"
    );
}
#[test]
fn identity_and_receipt_validation_are_scoped_and_bounded() {
    let payload = json!({"id": "12", "images_count": 1, "images": [{"id": "3", "file_url": "x", "file_size": 101}]});
    let out = inventory_record("a", &descriptor(), provenance(), &payload).unwrap();
    assert!(
        out.items[0]
            .inventory
            .pending
            .contains(&PendingReason::SizeOverLimit)
    );
    let other = inventory_record("b", &descriptor(), provenance(), &payload).unwrap();
    assert_ne!(
        out.items[0].inventory.identity,
        other.items[0].inventory.identity
    );
    let receipt = SuccessReceipt {
        item: out.items[0].inventory.clone(),
        object_generation: 1,
        bytes: 101,
        sha256: "a".repeat(64),
    };
    assert!(receipt.validate(100).is_err());
    let mut bad = provenance();
    bad.object_path = "raw/../escape?secret=1".into();
    assert_eq!(
        inventory_record("a", &descriptor(), bad, &payload).unwrap_err(),
        InventoryError::InvalidProvenance
    );
}
