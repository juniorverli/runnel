//! The vocabulary rule of `docs/reference/glossary.md` for the help of `runnel-mcp`. The rule and
//! the list of terms live in one file, shared by path with the other command-line crates. The
//! texts of the tools, which a client reads through the protocol, are checked in `stdio.rs`.

use std::path::Path;

#[path = "../../cli/tests/support/vocabulary.rs"]
mod vocabulary;

#[test]
fn help_uses_the_glossary() {
    let violations = vocabulary::help_violations(Path::new(env!("CARGO_BIN_EXE_runnel-mcp")));
    vocabulary::assert_none("The help of `runnel-mcp`", &violations);
}
