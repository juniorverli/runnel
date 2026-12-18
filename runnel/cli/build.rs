//! Embed only reviewed manifests, and the editor schemas shipped by this binary.
use std::{env, fs, path::Path};
fn main() {
    let root = Path::new("../..");
    let allowlist = root.join("sources/image-manifest-allowlist.sha256");
    println!("cargo:rerun-if-changed={}", allowlist.display());
    let mut seen = std::collections::BTreeSet::new();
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
        // `sources/<id>/<x.y.z>/manifest.yaml`: one version of each id is shipped, the newest.
        let parts: Vec<&str> = path
            .components()
            .map(|part| match part {
                std::path::Component::Normal(name) => name.to_str().expect("manifest path"),
                _ => panic!("invalid manifest allowlist entry"),
            })
            .collect();
        assert!(
            parts.len() == 4 && parts[0] == "sources" && parts[3] == "manifest.yaml",
            "invalid manifest allowlist entry"
        );
        let id = parts[1];
        assert!(
            seen.insert(id.to_owned()),
            "the allowlist ships one version of each id"
        );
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
    // The index of every published version of the official manifests (`runnel source list`).
    let index = root.join("sources/index.json");
    println!("cargo:rerun-if-changed={}", index.display());
    catalog.push_str(&format!(
        "pub(super) const INDEX: &[u8] = include_bytes!({:?});\n",
        index.canonicalize().expect("sources/index.json")
    ));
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
