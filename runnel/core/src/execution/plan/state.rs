//! Validation and migration of imported per-partition Airbyte cursor state.
use super::*;

pub(super) fn import_partition_cursor_state(
    router: &Partition,
    cursor: &Cursor,
    stream_state: &serde_json::Map<String, Value>,
    migrate_legacy: bool,
) -> Result<Value> {
    if let Some(states) = stream_state.get("states") {
        match stream_state.get("use_global_cursor") {
            None | Some(Value::Bool(false)) => {}
            Some(Value::Bool(true)) => return Err(ExecutionError::Unsupported),
            Some(_) => return Err(ExecutionError::Configuration),
        }
        return import_partition_states(router, cursor, states);
    }
    if stream_state.get("use_global_cursor").is_some() {
        return Err(ExecutionError::Unsupported);
    }
    if migrate_legacy {
        return import_legacy_partition_cursor_state(router, cursor, stream_state);
    }
    Err(ExecutionError::Configuration)
}

fn import_partition_states(router: &Partition, cursor: &Cursor, states: &Value) -> Result<Value> {
    let states = states
        .as_array()
        .filter(|states| !states.is_empty() && states.len() <= 10_000)
        .ok_or(ExecutionError::Configuration)?;
    let mut imported = serde_json::Map::new();
    for state in states {
        let state = state.as_object().ok_or(ExecutionError::Configuration)?;
        let partition = state
            .get("partition")
            .and_then(Value::as_object)
            .filter(|partition| valid_imported_partition(router, partition))
            .ok_or(ExecutionError::Configuration)?;
        let key = super::super::cursor::partition_state_key(partition)?;
        let cursor_state = state
            .get("cursor")
            .and_then(Value::as_object)
            .filter(|cursor_state| cursor_state.len() == 1)
            .ok_or(ExecutionError::Configuration)?;
        let value = cursor_state
            .get(&cursor.field)
            .ok_or(ExecutionError::Configuration)?;
        super::super::cursor::parse_cursor_datetime(cursor, value)?;
        if imported.insert(key, value.clone()).is_some() {
            return Err(ExecutionError::Collision);
        }
    }
    Ok(Value::Object(imported))
}

fn import_legacy_partition_cursor_state(
    router: &Partition,
    cursor: &Cursor,
    legacy_state: &serde_json::Map<String, Value>,
) -> Result<Value> {
    let field = match router {
        Partition::List { field, .. } | Partition::Parent { field, .. } => field,
        // A product's partition holds several fields; the legacy state has one key each.
        Partition::Product(_) => return Err(ExecutionError::Unsupported),
        // The legacy migration creates one scalar partition ID per key. A
        // grouped router requires an array-valued partition instead.
        Partition::ParentGrouped { .. } => return Err(ExecutionError::Unsupported),
    };
    if legacy_state.is_empty() || legacy_state.len() > 10_000 {
        return Err(if legacy_state.len() > 10_000 {
            ExecutionError::Budget
        } else {
            ExecutionError::Configuration
        });
    }
    let mut imported = serde_json::Map::new();
    for (partition_id, legacy_cursor) in legacy_state {
        let legacy_cursor = legacy_cursor
            .as_object()
            .filter(|value| value.len() == 1)
            .ok_or(ExecutionError::Configuration)?;
        let value = legacy_cursor
            .get(&cursor.field)
            .ok_or(ExecutionError::Configuration)?;
        super::super::cursor::parse_cursor_datetime(cursor, value)?;
        let mut partition = serde_json::Map::new();
        partition.insert(field.clone(), Value::String(partition_id.clone()));
        if !valid_imported_partition(router, &partition) {
            return Err(ExecutionError::Configuration);
        }
        let key = super::super::cursor::partition_state_key(&partition)?;
        if imported.insert(key, value.clone()).is_some() {
            return Err(ExecutionError::Collision);
        }
    }
    Ok(Value::Object(imported))
}

fn valid_imported_partition(
    router: &Partition,
    partition: &serde_json::Map<String, Value>,
) -> bool {
    let (field, allowed_values, grouped) = match router {
        Partition::List { values, field, .. } => (field, Some(values.as_slice()), false),
        Partition::Parent { field, .. } => (field, None, false),
        Partition::ParentGrouped { field, .. } => (field, None, true),
        // Imported state for a product is not accepted: its partitions have several fields.
        Partition::Product(_) => return false,
    };
    if partition.len() != 1 {
        return false;
    }
    let Some(value) = partition.get(field) else {
        return false;
    };
    if grouped {
        let Some(values) = value.as_array() else {
            return false;
        };
        if values.is_empty()
            || values
                .iter()
                .any(|value| !value.is_string() && !value.is_number())
        {
            return false;
        }
    } else if !value.is_string() && !value.is_number() && !value.is_boolean() {
        return false;
    }
    allowed_values.is_none_or(|allowed| allowed.contains(value))
}
