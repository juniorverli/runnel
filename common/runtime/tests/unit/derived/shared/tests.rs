use super::*;
use std::collections::BTreeMap;

#[derive(Default)]
struct Store(BTreeMap<String, VersionedObject>);

impl CommitControlPort for Store {
    fn object_namespace(&self) -> Option<&str> {
        Some("scope")
    }
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.0.get(path).cloned())
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        self.0.insert(
            path.to_owned(),
            VersionedObject {
                bytes,
                generation: 1,
            },
        );
        Ok(1)
    }
    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        Ok(CasResult::Conflict)
    }
}

#[test]
fn clones_reach_one_store_and_keep_its_namespace() {
    let mut first = SharedControl::new(Store::default());
    let mut second = first.clone();
    first
        .create_immutable("a", b"x".to_vec(), Duration::from_secs(1))
        .expect("write");
    let read = second.read("a", Duration::from_secs(1)).expect("read");
    assert_eq!(read.map(|object| object.bytes), Some(b"x".to_vec()));
    assert_eq!(second.object_namespace(), Some("scope"));
}
