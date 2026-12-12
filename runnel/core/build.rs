//! Compiles the destination catalog into the crate: every `destinations/<id>/manifest.yaml` of the
//! repository, so a destination manifest moves with the code of the adapter it describes.
use std::{env, fs, path::Path};

fn main() {
    let directory = Path::new("../../destinations");
    println!("cargo:rerun-if-changed={}", directory.display());
    let mut entries: Vec<_> = fs::read_dir(directory)
        .expect("the destinations directory")
        .map(|entry| entry.expect("a destinations entry").path())
        .filter(|path| path.is_dir())
        .collect();
    entries.sort();
    let mut catalog = String::from("pub(super) const CATALOG: &[(&str, &[u8])] = &[\n");
    for path in entries {
        let manifest = path.join("manifest.yaml");
        println!("cargo:rerun-if-changed={}", manifest.display());
        let id = path
            .file_name()
            .and_then(|name| name.to_str())
            .expect("a destination id");
        let manifest = manifest
            .canonicalize()
            .unwrap_or_else(|_| panic!("destinations/{id}/manifest.yaml is missing"));
        catalog.push_str(&format!("({id:?}, include_bytes!({manifest:?})),\n"));
    }
    catalog.push_str("];\n");
    fs::write(
        Path::new(&env::var_os("OUT_DIR").expect("OUT_DIR")).join("destination_catalog.rs"),
        catalog,
    )
    .expect("write the destination catalog");
}
