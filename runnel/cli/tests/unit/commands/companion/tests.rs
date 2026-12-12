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
        &SLUICE,
        &args,
        Ok(Located {
            path: PathBuf::from("/usr/bin/sluice"),
            source: LocationSource::Beside,
        }),
    );
    assert_eq!(
        beside,
        "RNL-COMMAND-MOVED: sluice is its own executable. Run 'sluice run --connection c.yaml' (found beside runnel)."
    );

    let implicit = vec!["--connection".to_owned(), "c.yaml".to_owned()];
    let via_env = moved_message(
        &OUZEL,
        &implicit,
        Ok(Located {
            path: PathBuf::from("/opt/ouzel"),
            source: LocationSource::Env,
        }),
    );
    assert_eq!(
        via_env,
        "RNL-COMMAND-MOVED: ouzel is its own executable. Run 'ouzel run --connection c.yaml' (found via RUNNEL_OUZEL_BIN)."
    );

    let missing = moved_message(&SLUICE, &[], Err("not found".to_owned()));
    assert!(missing.contains("RNL-COMMAND-MOVED: sluice is its own executable."));
    assert!(missing.contains("sluice run --connection ..."));
    assert!(missing.contains("RUNNEL_SLUICE_BIN"));
}
