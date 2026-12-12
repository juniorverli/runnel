use crate::execution::ExecutionError;
use crate::expression::Template;

#[test]
fn a_form_outside_the_supported_set_is_refused_with_its_own_error() {
    assert_eq!(
        Template::parse("{{ 'a'.casefold() }}").unwrap_err(),
        ExecutionError::TemplateUnsupported
    );
    assert_eq!(
        Template::parse("{{ config | tojson }}").unwrap_err(),
        ExecutionError::TemplateUnsupported
    );
}

#[test]
fn a_form_only_the_engine_reads_is_accepted() {
    assert!(Template::parse("{{ 'a'.zfill(5) }}").is_ok());
}

#[test]
fn a_native_template_never_needs_the_engine() {
    assert!(!Template::parse("{{ config['k'] }}").unwrap().uses_engine());
}
