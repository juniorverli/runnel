use std::path::PathBuf;

use runnel_runtime::companion::{Located, LocationSource};

use super::*;

#[test]
fn moved_message_suggests_direct_invocation_and_notes_location_or_install() {
    let args = vec![
        "run".to_owned(),
        "--connection".to_owned(),
        "c.yaml".to_owned(),
    ];
    let beside = moved_message(
        &TRANSFORM,
        &args,
        Ok(Located {
            path: PathBuf::from("/usr/bin/runnel-transform"),
            source: LocationSource::Beside,
        }),
    );
    assert_eq!(
        beside,
        "RNL-COMMAND-MOVED: runnel-transform is its own executable. Run 'runnel-transform run --connection c.yaml' (found beside runnel)."
    );

    let implicit = vec!["--connection".to_owned(), "c.yaml".to_owned()];
    let via_env = moved_message(
        &ENRICH,
        &implicit,
        Ok(Located {
            path: PathBuf::from("/opt/runnel-enrich"),
            source: LocationSource::Env,
        }),
    );
    assert_eq!(
        via_env,
        "RNL-COMMAND-MOVED: runnel-enrich is its own executable. Run 'runnel-enrich run --connection c.yaml' (found via RUNNEL_ENRICH_BIN)."
    );

    let missing = moved_message(&TRANSFORM, &[], Err("not found".to_owned()));
    assert!(missing.contains("RNL-COMMAND-MOVED: runnel-transform is its own executable."));
    assert!(missing.contains("runnel-transform run --connection ..."));
    assert!(missing.contains("RUNNEL_TRANSFORM_BIN"));
}
