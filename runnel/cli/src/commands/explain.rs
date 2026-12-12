//! Offline help for a registered diagnostic code.
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::process::ExitCode;

use runnel_core::diagnostic_registry;
use runnel_runtime::result::{Console, Process};

fn explain(code: &str, console: &mut dyn Console) -> u8 {
    let Some(entry) = diagnostic_registry::lookup(code) else {
        console.err(&format!("Unknown diagnostic code {code:?}"));
        return EXIT_NOT_STARTED;
    };
    console.out(&format!("{}\n{}", entry.code, entry.summary));
    if let Some(hint) = diagnostic_registry::hint(code) {
        console.out(&format!("Action: {hint}"));
    }
    EXIT_SUCCESS
}

pub(crate) fn run(code: &str) -> ExitCode {
    ExitCode::from(explain(code, &mut Process))
}

#[cfg(test)]
mod tests {
    use super::*;
    use runnel_runtime::result::Collect;

    #[test]
    fn explains_runnel_enrich_and_ops_codes() {
        for code in [
            "RNL-COMMAND-MOVED",
            "ENR-ANALYSIS-AUTOMATIC-DUPLICATE",
            "gc_scope_invalid",
        ] {
            let mut console = Collect::default();
            let entry = diagnostic_registry::lookup(code).unwrap();
            assert_eq!(explain(code, &mut console), 0);
            assert!(console.stdout.contains(code));
            assert!(console.stdout.contains(&entry.summary));
            assert!(console.stdout.contains(&entry.action));
            assert!(console.stderr.is_empty());
        }
    }

    #[test]
    fn unknown_code_has_a_usage_exit_code() {
        let mut console = Collect::default();
        assert_eq!(explain("unknown", &mut console), 2);
        assert!(console.stdout.is_empty());
        assert!(console.stderr.contains("Unknown diagnostic code"));
    }
}
