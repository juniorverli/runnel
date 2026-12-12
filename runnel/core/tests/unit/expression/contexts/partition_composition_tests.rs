use super::Template;

#[test]
fn parent_concatenation_only_uses_literal_strings_and_static_record_paths() {
    for expression in [
        "{{ 'issue/' ~ record['id'] }}",
        "{{ record['kind'] ~ '/' ~ record.id }}",
    ] {
        assert!(
            Template::parse_record_value(expression)
                .unwrap()
                .partition_parent_value(),
            "{expression}"
        );
    }
    for expression in [
        "{{ 'issue/' ~ config['id'] }}",
        "{{ 'issue/' ~ record[config['key']] }}",
        "{{ 'issue/' ~ stream_partition['id'] }}",
        "{{ 'issue/' ~ now_utc() }}",
        "{{ 'issue/' ~ record['id'] | lower }}",
        "{% set x = record['id'] %}{{ 'issue/' ~ x }}",
    ] {
        assert!(
            !Template::parse_record_value(expression).is_ok_and(|t| t.partition_parent_value()),
            "{expression}"
        );
    }
}

#[test]
fn only_deterministic_record_expressions_are_partition_composition_safe() {
    for expression in ["{{ record['keep'] == true }}", "{{ record['name'] }}"] {
        let template = Template::parse_record_filter(expression).unwrap();
        assert!(template.partition_record_only(), "{expression}");
    }
    assert!(
        !Template::parse_record_value("fixed")
            .unwrap()
            .partition_record_only()
    );
    for expression in [
        "{{ config['choice'] == true }}",
        "{{ config[record['key']] }}",
        "{{ now_utc() }}",
        "{{ stream_slice['key'] }}",
        "{{ stream_interval['start_time'] }}",
        "{{ parameters['key'] }}",
        "{{ response['key'] }}",
        "{% set alias = config %}{{ alias['choice'] }}",
        "{{ record['name'] == 'literal' }}",
        "{{ record.get('name', 'literal') }}",
        "{{ record['name'] | lower }}",
    ] {
        let safe = Template::parse_record_filter(expression)
            .is_ok_and(|template| template.partition_record_only());
        assert!(!safe, "{expression}");
    }
}

#[test]
fn scope_values_allow_only_static_direct_reads_and_constants() {
    for expression in [
        "{{ record }}",
        "{{ {'version': 1} }}",
        "{{ stream_partition['id'] }}",
        "{{ stream_slice.extra_fields['_scope_id'] }}",
        "{{ stream_slice['start_time'] }}",
        "{{ stream_slice['end_time'] }}",
        "{{ stream_interval.start_time }}",
        "{{ stream_interval.end_time }}",
    ] {
        let template = Template::parse_record_value(expression).unwrap();
        assert!(template.partition_scope_value(), "{expression}");
    }
    for expression in [
        "{{ config['scope'] }}",
        "{{ stream_slice['parent_id'] }}",
        "{{ stream_interval.start_time | lower }}",
        "{{ stream_slice.extra_fields }}",
        "{{ stream_partition['__runnel_next_page_token'] }}",
        "{{ stream_partition['parent_slice']['id'] }}",
        "{{ now_utc() }}",
        "{{ record[config['key']] }}",
        "{{ record['name'] | lower }}",
        "prefix {{ record['name'] }}",
    ] {
        assert!(
            !Template::parse_record_value(expression)
                .is_ok_and(|template| template.partition_scope_value()),
            "{expression}"
        );
    }
}
