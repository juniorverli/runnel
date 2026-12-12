//! The BigLake warehouse name, `bl://projects/PROJECT/catalogs/CATALOG`. Destination validation
//! reads it whether or not the Iceberg client is compiled, so it stays outside that feature gate.

/// The project of a BigLake catalog warehouse, `bl://projects/PROJECT/catalogs/CATALOG`.
/// Single-bucket `gs://` warehouses are a different catalog type and are not accepted here.
pub fn biglake_project(warehouse: &str) -> Option<&str> {
    let rest = warehouse.strip_prefix("bl://projects/")?;
    let (project, catalog) = rest.split_once("/catalogs/")?;
    let valid = |value: &str| {
        !value.is_empty()
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte))
    };
    (valid(project) && valid(catalog)).then_some(project)
}
