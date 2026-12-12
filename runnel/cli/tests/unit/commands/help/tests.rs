use clap::CommandFactory;
use runnel_runtime::help::{top_level_subcommands, verify_tree};

use crate::{COMMAND_ANNOTATIONS, Cli};

#[test]
fn u12_t19_clap_tree_and_json_tree_have_no_drift() {
    let cmd = Cli::command();
    let tree = verify_tree(&cmd, COMMAND_ANNOTATIONS).unwrap_or_else(|errors| {
        panic!("help tree drifted from Clap parser:\n{}", errors.join("\n"))
    });

    assert_eq!(tree.binary, "runnel");
    assert_eq!(tree.schema_version, 1);

    // Every visible top-level subcommand is present in completions, and hidden stubs are absent.
    let completions = top_level_subcommands(&cmd);
    assert!(completions.contains(&"destination".to_owned()));
    assert!(completions.contains(&"inspect".to_owned()));
    assert!(completions.contains(&"help".to_owned()));
    for hidden in [
        "history",
        "gc",
        "repartition",
        "attachments",
        "transform",
        "enrich",
    ] {
        assert!(!completions.iter().any(|name| name == hidden));
    }
}

#[test]
fn u12_t19_missing_annotation_fails_drift_check() {
    let cmd = Cli::command();
    let err = verify_tree(&cmd, &COMMAND_ANNOTATIONS[..COMMAND_ANNOTATIONS.len() - 1])
        .expect_err("omitting an annotation must fail the drift check");
    assert!(
        err.iter()
            .any(|msg| msg.contains("missing annotation for command `help`")),
        "{err:?}"
    );
}
