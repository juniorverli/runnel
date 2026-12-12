use super::*;

#[test]
fn the_memory_store_meets_the_store_contract() {
    run(MemoryObjectStore::default);
}
