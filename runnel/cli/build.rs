//! Embed only reviewed manifests, and the editor schemas shipped by this binary.
use std::{env, fs, path::Path};
fn main() {
    let root = Path::new("../..");
    let allowlist = root.join("sources/image-manifest-allowlist.sha256");
    println!("cargo:rerun-if-changed={}", allowlist.display());
    let mut catalog = String::from("pub(super) const CATALOG: &[(&str, &str, &[u8])] = &[\n");
    for line in fs::read_to_string(&allowlist)
        .expect("manifest allowlist")
        .lines()
    {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let fields: Vec<_> = line.split_whitespace().collect();
        assert_eq!(fields.len(), 2, "invalid manifest allowlist entry");
        let path = Path::new(fields[1]);
        assert!(path.starts_with("sources") && path.file_name().unwrap() == "manifest.yaml");
        assert!(
            path.components()
                .all(|part| matches!(part, std::path::Component::Normal(_)))
        );
        let id = path
            .parent()
            .unwrap()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap();
        let file = root
            .join(path)
            .canonicalize()
            .expect("allowlisted manifest");
        println!("cargo:rerun-if-changed={}", file.display());
        catalog.push_str(&format!(
            "({id:?}, {:?}, include_bytes!({:?})),\n",
            fields[0], file
        ));
    }
    catalog.push_str("];\n");
    let schema_dir = root.join("schemas");
    println!("cargo:rerun-if-changed={}", schema_dir.display());
    let mut schemas: Vec<_> = fs::read_dir(schema_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_str().unwrap().ends_with(".schema.json"))
        .collect();
    schemas.sort();
    catalog.push_str("pub(super) const SCHEMAS: &[(&str, &[u8])] = &[\n");
    for schema in schemas {
        println!("cargo:rerun-if-changed={}", schema.display());
        catalog.push_str(&format!(
            "({:?}, include_bytes!({:?})),\n",
            schema.file_name().unwrap(),
            schema.canonicalize().unwrap()
        ));
    }
    catalog.push_str("];\n");
    fs::write(
        Path::new(&env::var_os("OUT_DIR").unwrap()).join("init_assets.rs"),
        catalog,
    )
    .unwrap();
}
