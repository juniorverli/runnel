//! The closed class of a refusal to start, for the `class` label of `runnel-mcp.start_failures`.
//!
//! `start` refuses with a text that begins with its code, as `CODE: reason`. The class is a function
//! of the code alone, so no path or text of the reason can become a label.
use crate::companion;
use crate::tools::RUNNEL_UNAVAILABLE;

/// The class of the start-up refusal `message`, one of `runnel_runtime::result::START_FAILURE_CLASSES`.
/// A code this server does not list is `other`.
pub(crate) fn class_of(message: &str) -> &'static str {
    let code = message.split(':').next().unwrap_or_default();
    match code {
        crate::WORKDIR_INVALID | crate::ALLOW_LIST_INVALID | crate::AUDIT_LOG_REQUIRED => {
            "arguments"
        }
        crate::AUDIT_LOG_EXPOSED => "configuration",
        crate::SECRET_UNMASKABLE => "secrets",
        crate::AUDIT_LOG_UNWRITABLE | RUNNEL_UNAVAILABLE | companion::UNAVAILABLE => "environment",
        _ => "other",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use runnel_runtime::result::START_FAILURE_CLASSES;

    #[test]
    fn each_refusal_to_start_has_a_class_of_the_closed_set() {
        let refusals = [
            (crate::WORKDIR_INVALID, "arguments"),
            (crate::ALLOW_LIST_INVALID, "arguments"),
            (crate::AUDIT_LOG_REQUIRED, "arguments"),
            (crate::AUDIT_LOG_EXPOSED, "configuration"),
            (crate::SECRET_UNMASKABLE, "secrets"),
            (crate::AUDIT_LOG_UNWRITABLE, "environment"),
            (RUNNEL_UNAVAILABLE, "environment"),
            (companion::UNAVAILABLE, "environment"),
        ];
        for (code, class) in refusals {
            let message = crate::refusal(code, "A reason: with a colon.");
            assert_eq!(class_of(&message), class, "{code}");
            assert!(START_FAILURE_CLASSES.contains(&class), "{class}");
        }
    }

    #[test]
    fn a_code_that_is_not_listed_and_a_text_with_no_code_are_other() {
        assert_eq!(class_of("RNL-MCP-NEW-CODE: a reason"), "other");
        assert_eq!(class_of("/tmp/secret/path is not a directory."), "other");
        assert_eq!(class_of(""), "other");
        assert!(START_FAILURE_CLASSES.contains(&"other"));
    }
}
