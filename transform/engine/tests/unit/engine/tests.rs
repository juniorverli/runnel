use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use arrow::array::{RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};

use super::{EngineError, QueryLimits, Relations, execute};
use crate::{Batches, Relation};

struct One(RecordBatch);

impl Relation for One {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }

    fn scan(&self) -> Batches {
        Box::new(std::iter::once(Ok(self.0.clone())))
    }
}

/// Layer two of the no-I/O rule. The statement check rejects `COPY` first; this test calls the
/// engine directly and proves the object-store registry also refuses the write.
#[test]
fn the_object_store_registry_refuses_copy_when_the_statement_check_is_bypassed() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "_runnel_record_json",
        DataType::Utf8,
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![Some("{}")]))])
        .expect("batch");
    let relation: Arc<dyn Relation> = Arc::new(One(batch));
    let relations: Relations = std::collections::BTreeMap::from([("raw".to_string(), relation)]);
    let target =
        std::env::temp_dir().join(format!("transform-engine-copy-{}.csv", std::process::id()));
    let _ = std::fs::remove_file(&target);
    let sql = format!("COPY raw TO '{}'", target.display());
    let limits = QueryLimits {
        max_memory_bytes: 64 << 20,
        max_input_rows: 1_000,
        max_input_bytes: 64 << 20,
    };

    let result = execute(
        &sql,
        &relations,
        limits,
        None,
        &Arc::new(AtomicBool::new(false)),
        &mut |_| true,
    );

    assert!(
        matches!(result, Err(EngineError::Sql(_))),
        "COPY must be refused, got {result:?}"
    );
    assert!(
        !target.exists(),
        "COPY must not create {}",
        target.display()
    );
}
