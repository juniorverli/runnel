//! The diagnostic of the template seam. A template the native grammar does not read goes to the
//! engine behind `template_engine`; one the engine's supported set leaves out is refused, before any
//! request is made, with [`TEMPLATE_UNSUPPORTED`].

/// Diagnostic code for a template outside the supported set.
pub(crate) const TEMPLATE_UNSUPPORTED: &str = "RNL-TEMPLATE-UNSUPPORTED";

/// The safe message for [`TEMPLATE_UNSUPPORTED`]. It names no template text: a template may have
/// read a credential.
pub(crate) fn template_unsupported_message() -> &'static str {
    "This template uses a name, function, filter, test, method or statement outside the supported set, or reads `config` in a way that names no key. Rewrite it with the forms the engine supports."
}

#[cfg(test)]
#[path = "../tests/unit/runnel_template/tests.rs"]
mod tests;
