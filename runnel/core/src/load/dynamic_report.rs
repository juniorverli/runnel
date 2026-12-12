//! A selected stream that a source with dynamic streams no longer generates.

use crate::diagnostics::{Diagnostic, diagnostic};

/// The diagnostics of a load, where each `RNL-STREAM-UNDECLARED` of a source that declares
/// dynamic streams is followed by one that names the likely cause: an instance that its list held
/// when the stream was selected, and holds no more. The Connection is refused, as it is for a
/// static stream the manifest no longer declares, and the diagnostic names the selection it is at
/// (`/streams/<n>`), never a value of the list.
pub(super) fn explain_missing_instances(
    errors: Vec<Diagnostic>,
    dynamic_origin: bool,
) -> Vec<Diagnostic> {
    if !dynamic_origin {
        return errors;
    }
    errors
        .into_iter()
        .flat_map(|error| {
            let explanation = (error.code == "RNL-STREAM-UNDECLARED").then(|| {
                diagnostic(
                    "RNL-STREAM-DYNAMIC-INSTANCE-MISSING",
                    error.document,
                    error.path.clone(),
                    "A selected stream is not one the manifest generates now: the instance it came from may have disappeared from its list.",
                )
            });
            std::iter::once(error).chain(explanation)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_undeclared_stream_of_a_dynamic_source_gets_an_explanation() {
        let undeclared = diagnostic("RNL-STREAM-UNDECLARED", "connection", "/streams/1", "x");
        let other = diagnostic("RNL-STREAM-DUPLICATE", "connection", "/streams/2", "y");
        let explained = explain_missing_instances(vec![undeclared.clone(), other.clone()], true);
        let codes: Vec<&str> = explained.iter().map(|error| error.code).collect();
        assert_eq!(
            codes,
            [
                "RNL-STREAM-UNDECLARED",
                "RNL-STREAM-DYNAMIC-INSTANCE-MISSING",
                "RNL-STREAM-DUPLICATE"
            ]
        );
        assert_eq!(explained[1].path, "/streams/1");
        let plain = explain_missing_instances(vec![undeclared], false);
        assert_eq!(plain.len(), 1);
    }
}
