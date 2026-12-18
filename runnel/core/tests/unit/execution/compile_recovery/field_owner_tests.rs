use std::collections::BTreeSet;

/// The literal field lists the compiler carried before they became registry lookups
///, copied from the pre-edit source: `(component, literal)`. Each row names
/// the component the migrated call now passes to `fields_of`.
const MIGRATED_LITERALS: &[(&str, &[&str])] = &[
    (
        "ManifestSource",
        &[
            "version",
            "check",
            "streams",
            "dynamic_streams",
            "definitions",
            "schemas",
            "spec",
            "metadata",
            "description",
            "api_budget",
            "concurrency_level",
            "max_concurrent_async_job_count",
            "stream_groups",
        ],
    ),
    (
        "ManifestStream",
        &[
            "type",
            "name",
            "namespace",
            "reader",
            "schema_loader",
            "incremental_sync",
            "primary_key",
            "transformations",
            "file_uploader",
            "streaming",
        ],
    ),
    (
        "PageReader",
        &[
            "request",
            "record_selector",
            "paginator",
            "partition_router",
            "decoder",
            "pagination_reset",
            "request_window_splitting",
            "page_size_reduction",
            "conditional_get",
            "partition_concurrency",
        ],
    ),
    // compile.rs: the request body wrapper; the four body types share this list.
    ("RequestBodyJsonObject", &["type", "value"]),
    (
        "RecordSelect",
        &[
            "extractor",
            "record_filter",
            "transform_before_filtering",
            "schema_normalization",
        ],
    ),
    ("RecordFilter", &["condition", "$params"]),
    ("InlineSchema", &["schema"]),
    (
        "DynamicStreamCheck",
        &[
            "type",
            "stream_count",
            "use_check_availability",
            "config_overrides",
        ],
    ),
    ("FileRecords", &["preserve_na_values"]),
    ("PathExtractor", &["field_path", "record_expander"]),
    (
        "CombinedRecords",
        &["extractors", "mode", "skip_empty_records"],
    ),
    (
        "QueryProperties",
        &[
            "property_list",
            "always_include_properties",
            "property_chunking",
            "property_selector",
        ],
    ),
    ("PropertiesFromEndpoint", &["property_field_path", "reader"]),
    (
        "PropertyChunking",
        &[
            "type",
            "property_limit_type",
            "property_limit",
            "record_merge_strategy",
        ],
    ),
    ("GroupByKeyMergeStrategy", &["type", "key"]),
    (
        "PropertyChunking",
        &[
            "type",
            "property_limit_type",
            "property_limit",
            "record_merge_strategy",
        ],
    ),
    ("GroupByKeyMergeStrategy", &["type", "key"]),
    ("JsonSchemaPropertySelector", &["transformations"]),
    ("TypesMap", &["current_type", "target_type", "condition"]),
    ("PaginationReset", &["type", "action", "limits"]),
    ("PaginationResetLimits", &["type", "number_of_records"]),
    (
        "RequestWindowSplitting",
        &["type", "failure_message", "min_split_window"],
    ),
    (
        "ListPartitions",
        &["values", "cursor_field", "request_option"],
    ),
    (
        "GroupedPartitions",
        &["group_size", "underlying_partition_router", "deduplicate"],
    ),
    (
        "ListPartitions",
        &["values", "cursor_field", "request_option"],
    ),
    ("ParentPartitions", &["parent_stream_configs"]),
    ("ParentPartitions", &["parent_stream_configs"]),
    (
        "ParentStreamConfig",
        &[
            "stream",
            "parent_key",
            "partition_field",
            "request_option",
            "incremental_dependency",
            "extra_fields",
        ],
    ),
    (
        "MinMaxDatetime",
        &[
            "datetime",
            "datetime_format",
            "min_datetime",
            "max_datetime",
            "min_datetime_format",
            "max_datetime_format",
        ],
    ),
    (
        "DatetimeCursor",
        &[
            "cursor_field",
            "incremental_cursor",
            "path",
            "name",
            "datetime_format",
            "cursor_datetime_formats",
            "start_datetime",
            "end_datetime",
            "step",
            "cursor_granularity",
            "lookback_window",
            "beyond",
            "start_time_option",
            "end_time_option",
            "is_client_side_incremental",
            "is_data_feed",
            "global_substream_cursor",
            "is_compare_strictly",
            "partition_field_start",
            "partition_field_end",
        ],
    ),
    (
        "IncrementingCountCursor",
        &[
            "cursor_field",
            "allow_catalog_defined_cursor_field",
            "start_value",
            "start_value_option",
            "start_offset",
        ],
    ),
];

fn without(list: &[&str], dropped: &[&str]) -> BTreeSet<String> {
    list.iter()
        .filter(|name| !dropped.contains(*name))
        .map(|name| (*name).to_owned())
        .collect()
}

#[test]
fn migrated_literals_equal_the_registry() {
    assert_eq!(MIGRATED_LITERALS.len(), 31);
    for (component, literal) in MIGRATED_LITERALS {
        let registered: &[&str] = crate::manifest::component_fields(Some(component), "")
            .unwrap()
            .unwrap_or_else(|| panic!("{component} is not in the registry"));
        assert_eq!(
            without(literal, &["type", "$params"]),
            without(registered, &["$params"]),
            "{component}"
        );
        assert_eq!(
            literal.contains(&"$params"),
            registered.contains(&"$params"),
            "{component}: $params"
        );
    }
}
