use super::unknown_table_text;

#[test]
fn the_refusal_names_files_and_each_registered_format() {
    assert_eq!(unknown_table_text(&[]), "Destination table must be files.");
    assert_eq!(
        unknown_table_text(&["alpha"]),
        "Destination table must be files or alpha."
    );
    assert_eq!(
        unknown_table_text(&["alpha", "beta"]),
        "Destination table must be files, alpha, or beta."
    );
    assert_eq!(
        unknown_table_text(&["alpha", "beta", "gamma"]),
        "Destination table must be files, alpha, beta, or gamma."
    );
}
