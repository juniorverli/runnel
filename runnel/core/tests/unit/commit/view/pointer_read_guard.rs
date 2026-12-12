use super::*;
use crate::commit::{CommitPointer, MAX_POINTER_BYTES, MemoryStore, VersionedObject};
use std::time::Duration;

#[test]
fn view_pointer_read_refuses_zero_generation_and_oversize() {
    let path = pointer_path("conn");
    let valid = serde_json::to_vec(&CommitPointer::empty()).unwrap();
    let planted = [
        VersionedObject {
            bytes: valid,
            generation: 0,
        },
        VersionedObject {
            bytes: vec![b' '; MAX_POINTER_BYTES + 1],
            generation: 1,
        },
    ];
    for object in planted {
        let mut store = MemoryStore::default();
        store.objects.insert(path.clone(), object);
        let error = resolve_stream_view(&mut store, "conn", "items", Duration::from_secs(1)).err();
        assert_eq!(error, Some(CommitError::InvalidPointer));
    }
}
