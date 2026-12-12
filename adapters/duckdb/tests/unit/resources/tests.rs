use super::*;
use crate::{DestinationConfig, DuckDbControlStore};
use runnel_core::execution::{InstanceLimits, MIB};
use serde_json::json;

fn destination(extra: Value) -> Value {
    let mut value = json!({
        "type": "duckdb",
        "path": "/data/runnel.duckdb",
        "schema": {"type": "object", "properties": {"id": {"type": "integer"}}},
    });
    for (key, field) in extra.as_object().unwrap() {
        value[key] = field.clone();
    }
    value
}

#[test]
fn a_configuration_without_resources_keeps_the_engine_defaults_and_its_identity() {
    let config = DestinationConfig::parse(&destination(json!({}))).unwrap();
    assert!(config.resources.is_empty());
    assert_eq!(config.resources.memory_total_estimate(), None);
    let limited = DestinationConfig::parse(&destination(json!({
        "memory_limit_bytes": 256 * 1024 * 1024,
        "threads": 2,
    })))
    .unwrap();
    // Limits tune the engine; they do not change the data a table holds.
    assert_eq!(
        config.commit_identity().unwrap(),
        limited.commit_identity().unwrap()
    );
}

#[test]
fn resources_are_validated_offline_with_the_path_of_the_first_invalid_field() {
    let invalid = |extra: Value| DestinationConfig::parse(&destination(extra)).unwrap_err();
    assert_eq!(
        invalid(json!({"memory_limit_bytes": 1024})),
        "/memory_limit_bytes"
    );
    assert_eq!(
        invalid(json!({"memory_limit_bytes": "256MiB"})),
        "/memory_limit_bytes"
    );
    assert_eq!(invalid(json!({"threads": 0})), "/threads");
    assert_eq!(invalid(json!({"threads": 257})), "/threads");
    assert_eq!(invalid(json!({"threads": 1.5})), "/threads");
    assert_eq!(invalid(json!({"temp_directory": ""})), "/temp_directory");
    assert_eq!(
        invalid(json!({"temp_directory": "s3://bucket/spill"})),
        "/temp_directory"
    );
    assert_eq!(
        invalid(json!({"max_temp_directory_bytes": 10})),
        "/max_temp_directory_bytes"
    );
    let valid = DestinationConfig::parse(&destination(json!({
        "memory_limit_bytes": 512 * 1024 * 1024,
        "threads": 4,
        "temp_directory": "/var/spill",
        "max_temp_directory_bytes": 2 * 1024 * 1024 * 1024u64,
    })))
    .unwrap();
    assert_eq!(
        valid.resources,
        Resources {
            memory_limit_bytes: Some(512 * 1024 * 1024),
            threads: Some(4),
            temp_directory: Some("/var/spill".to_owned()),
            max_temp_directory_bytes: Some(2 * 1024 * 1024 * 1024),
        }
    );
}

#[test]
fn the_estimate_adds_an_allowance_outside_the_engine_to_its_limit() {
    let resources = Resources {
        memory_limit_bytes: Some(256 * 1024 * 1024),
        threads: Some(2),
        ..Resources::default()
    };
    let outside = resources.memory_outside_engine_estimate().unwrap();
    assert_eq!(
        outside,
        OUTSIDE_ENGINE_FIXED_BYTES + 2 * OUTSIDE_ENGINE_BYTES_PER_THREAD
    );
    assert_eq!(
        resources.memory_total_estimate(),
        Some(256 * 1024 * 1024 + outside)
    );
}

#[test]
fn an_unset_thread_count_is_estimated_at_one_thread_per_core() {
    let cores = std::thread::available_parallelism().map_or(1, |cores| cores.get() as u64);
    let resources = Resources {
        memory_limit_bytes: Some(256 * 1024 * 1024),
        ..Resources::default()
    };
    assert_eq!(
        resources.memory_outside_engine_estimate(),
        Some(OUTSIDE_ENGINE_FIXED_BYTES + cores * OUTSIDE_ENGINE_BYTES_PER_THREAD)
    );
}

#[test]
fn an_enormous_limit_saturates_the_estimate_instead_of_overflowing() {
    let resources = Resources {
        memory_limit_bytes: Some(u64::MAX),
        threads: Some(256),
        ..Resources::default()
    };
    assert_eq!(resources.memory_total_estimate(), Some(u64::MAX));
}

#[test]
fn a_connection_opened_with_resources_runs_under_them() {
    let dir = std::env::temp_dir().join(format!(
        "runnel-duckdb-resources-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let spill = dir.join("spill");
    let resources = Resources {
        memory_limit_bytes: Some(256 * 1024 * 1024),
        threads: Some(1),
        temp_directory: Some(spill.to_string_lossy().into_owned()),
        max_temp_directory_bytes: Some(512 * 1024 * 1024),
    };
    let store = DuckDbControlStore::open_with_resources(dir.join("db.duckdb"), &resources).unwrap();
    let effective = store.effective_resources().unwrap();
    assert_eq!(effective.threads, 1);
    assert_eq!(effective.memory_limit, "256.0 MiB");
    assert_eq!(effective.max_temp_directory_size, "512.0 MiB");
    assert_eq!(effective.temp_directory, spill.to_string_lossy());
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

fn instance_of_512_mib() -> InstanceLimits {
    InstanceLimits {
        memory_bytes: 512 * MIB,
        cpus: 2,
    }
}

#[test]
fn engine_defaults_follow_the_instance_table() {
    // Instance MiB, CPUs, then the expected memory limit in MiB, thread count and temp cap in MiB.
    let rows: [(u64, u32, u64, u32, u64); 15] = [
        (256, 1, 16, 1, 32),
        (256, 2, 16, 1, 32),
        (256, 4, 16, 1, 32),
        (512, 1, 74, 1, 64),
        (512, 2, 74, 1, 64),
        (512, 4, 74, 1, 64),
        (1024, 1, 245, 1, 128),
        (1024, 2, 213, 2, 128),
        (1024, 4, 149, 4, 128),
        (2048, 1, 586, 1, 256),
        (2048, 2, 554, 2, 256),
        (2048, 4, 490, 4, 256),
        (8192, 1, 2634, 1, 1024),
        (8192, 2, 2602, 2, 1024),
        (8192, 4, 2538, 4, 1024),
    ];
    for (mib, cpus, limit, threads, temp) in rows {
        let defaults = EngineDefaults::for_instance(InstanceLimits {
            memory_bytes: mib * MIB,
            cpus,
        });
        assert_eq!(
            defaults,
            EngineDefaults {
                memory_limit_bytes: limit * MIB,
                threads,
                max_temp_bytes: temp * MIB,
            },
            "instance {mib} MiB with {cpus} CPUs"
        );
    }
}

#[test]
fn unset_fields_take_the_instance_profile_and_the_document_keeps_its_own() {
    let instance = instance_of_512_mib();
    let derived = Resources::default().with_instance_defaults(instance);
    assert_eq!(
        derived,
        Resources {
            memory_limit_bytes: Some(74 * MIB),
            threads: Some(1),
            temp_directory: None,
            max_temp_directory_bytes: Some(64 * MIB),
        }
    );
    assert!(!derived.is_empty());

    let limited = Resources {
        memory_limit_bytes: Some(128 * MIB),
        ..Resources::default()
    }
    .with_instance_defaults(instance);
    assert_eq!(limited.memory_limit_bytes, Some(128 * MIB));
    assert_eq!(limited.threads, Some(1));
    assert_eq!(limited.max_temp_directory_bytes, Some(64 * MIB));

    // A document value larger than the profile's is the operator's decision, so it stays too.
    let larger = Resources {
        memory_limit_bytes: Some(1024 * MIB),
        ..Resources::default()
    }
    .with_instance_defaults(instance);
    assert_eq!(larger.memory_limit_bytes, Some(1024 * MIB));
}

#[test]
fn a_fully_set_document_is_returned_unchanged_by_the_profile() {
    let full = Resources {
        memory_limit_bytes: Some(256 * MIB),
        threads: Some(2),
        temp_directory: Some("/var/spill".to_owned()),
        max_temp_directory_bytes: Some(512 * MIB),
    };
    assert_eq!(full.with_instance_defaults(instance_of_512_mib()), full);
}

#[test]
fn a_connection_opened_with_the_derived_resources_of_a_512_mib_instance_runs_under_them() {
    let dir = std::env::temp_dir().join(format!(
        "runnel-duckdb-derived-resources-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let resources = Resources::default().with_instance_defaults(instance_of_512_mib());
    let store = DuckDbControlStore::open_with_resources(dir.join("db.duckdb"), &resources).unwrap();
    let effective = store.effective_resources().unwrap();
    assert_eq!(effective.threads, 1);
    assert_eq!(effective.memory_limit, "74.0 MiB");
    assert_eq!(effective.max_temp_directory_size, "64.0 MiB");
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn resources_apply_to_a_connection_the_caller_opened() {
    let store = DuckDbControlStore::in_memory().unwrap();
    let before = store.effective_resources().unwrap();
    let resources = Resources {
        memory_limit_bytes: Some(128 * 1024 * 1024),
        threads: Some(1),
        ..Resources::default()
    };
    store.apply_resources(&resources).unwrap();
    let after = store.effective_resources().unwrap();
    assert_eq!(after.threads, 1);
    assert_eq!(after.memory_limit, "128.0 MiB");
    // Unset fields stay as the engine had them.
    assert_eq!(after.temp_directory, before.temp_directory);
    assert_eq!(
        after.max_temp_directory_size,
        before.max_temp_directory_size
    );
}
