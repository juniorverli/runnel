//! The names that carry the product's name, each defined here once.
//!
//! Every crate that reaches `runnel-core` reads a product name from this module instead of
//! spelling it: the executables, the environment variable prefix and the variables themselves, the
//! diagnostic code prefix, the document identifiers, the HTTP header names, the MCP server and
//! resource names and the directory a user's configuration lives in. A new name that carries the
//! product's name is added here, next to its neighbours, and used by path.
//!
//! Three kinds of name are not here and must not be added here:
//!
//! - Stored names (`_runnel_*` columns, the `_runnel` hidden area, `runnel_*` control tables,
//!   ownership markers, hashed identity strings). They sit in users' destinations and keep their
//!   own single definitions beside the code that reads them (`output_contract`, `commit::hidden_area`,
//!   each adapter's control table).
//! - Individual diagnostic codes. A code is a literal that the registry
//!   (`runnel/core/registry/*.tsv`) and the reference pages name; only the prefix is defined here.
//! - Telemetry names. Each instrument, span and attribute is a literal that the guard test
//!   `telemetry_docs` reads and compares with `docs/operations/observability.md`; only the
//!   namespace and the service names are defined here.
//!
//! `runnel/cli/tests/architecture.rs` counts the literals that still spell these names outside this
//! module (`product_names_are_defined_once`), and its ceilings only go down.

/// The product name as it is written in file and directory names, client identifiers and prefixes.
pub const NAME: &str = "runnel";

/// The product name as it is written in titles.
pub const DISPLAY_NAME: &str = "Runnel";

pub mod env;

/// The executables. `service.name` of the telemetry of each is its executable's name, and the
/// companions verify one another by these names.
pub mod binary {
    /// The extraction and load executable.
    pub const CLI: &str = "runnel";
    /// The operator commands that ship apart from the runtime executable.
    pub const OPS: &str = "runnel-ops";
    /// The Model Context Protocol server.
    pub const MCP: &str = "runnel-mcp";
    /// The transform tool.
    pub const TRANSFORM: &str = "runnel-transform";
    /// The enrichment tool.
    pub const ENRICH: &str = "runnel-enrich";
}

/// The directory a user's configuration lives in, below the platform's configuration directory.
pub const CONFIG_DIRECTORY_NAME: &str = "runnel";

/// The directory in a pipelines project that the product keeps local state in, and that the
/// project's `.gitignore` names.
pub const PROJECT_DIRECTORY: &str = ".runnel";

/// The diagnostic codes.
pub mod diagnostic {
    /// The first characters of every diagnostic code the product prints.
    pub const PREFIX: &str = "RNL-";

    /// Whether `text` starts with the diagnostic code prefix. It does not check that the rest of
    /// `text` is a registered code: use `diagnostic_registry::lookup` for that.
    pub fn has_prefix(text: &str) -> bool {
        text.starts_with(PREFIX)
    }
}

/// The telemetry names.
pub mod telemetry {
    /// The namespace of the instruments, spans and attributes of the runtime executable and the
    /// libraries: every such name is this, then a lower-case dotted path.
    pub const NAMESPACE: &str = "runnel.";
}

/// The identifiers of the documents a user writes.
pub mod document {
    /// The only `api_version` a document may declare.
    pub const API_VERSION: &str = "runnel/v1";
    /// The `kind` of the view document the product generates for the output of an earlier stage.
    pub const VIEW_KIND: &str = "runnel-view";
}

/// The names of HTTP headers and schema keywords the product defines.
pub mod header {
    /// The header that carries the serve token of `runnel serve`, unless the operator names another.
    pub const SERVE_TOKEN: &str = "X-Runnel-Token";
    /// The same header, in the lower case an HTTP library requires of a static name.
    pub const SERVE_TOKEN_LOWER: &str = "x-runnel-token";
    /// The header that carries the serve token of `runnel-transform serve`, unless the operator
    /// names another.
    pub const TRANSFORM_SERVE_TOKEN: &str = "X-Runnel-Transform-Token";
    /// The header a caller of `runnel serve` sets to make a request safe to repeat.
    pub const IDEMPOTENCY_KEY: &str = "x-runnel-idempotency-key";
    /// The header a webhook manifest reads the stream position from, by default.
    pub const WEBHOOK_POSITION: &str = "X-Runnel-Webhook-Position";
}

/// The Model Context Protocol server's names.
pub mod mcp {
    /// `serverInfo.name`.
    pub const SERVER_NAME: &str = super::binary::MCP;
    /// `serverInfo.title`.
    pub const SERVER_TITLE: &str = super::DISPLAY_NAME;
    /// The scheme of the resources the server offers.
    pub const RESOURCE_SCHEME: &str = "runnel://";
}

/// A resource URI of the Model Context Protocol server: the scheme, then `$path`. A macro so that
/// a `const` item can build it.
#[macro_export]
macro_rules! resource_uri {
    ($path:literal) => {
        concat!("runnel://", $path)
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_executables_are_the_product_name_and_its_companions() {
        assert_eq!(binary::CLI, NAME);
        for companion in [binary::OPS, binary::MCP, binary::TRANSFORM, binary::ENRICH] {
            assert!(
                companion.starts_with(&format!("{NAME}-")),
                "{companion} is not named after the product"
            );
        }
    }

    #[test]
    fn the_resource_macro_builds_the_scheme_then_the_path() {
        assert_eq!(
            resource_uri!("docs/reference/glossary.md"),
            format!("{}docs/reference/glossary.md", mcp::RESOURCE_SCHEME)
        );
    }

    #[test]
    fn the_header_names_agree_in_case() {
        assert!(header::SERVE_TOKEN.eq_ignore_ascii_case(header::SERVE_TOKEN_LOWER));
        assert_eq!(
            header::SERVE_TOKEN_LOWER,
            header::SERVE_TOKEN_LOWER.to_ascii_lowercase()
        );
        assert!(header::IDEMPOTENCY_KEY.starts_with("x-"));
    }

    #[test]
    fn the_diagnostic_prefix_is_found_only_at_the_start() {
        let code = format!("{}CLI-PIPELINE-REQUIRED", diagnostic::PREFIX);
        assert!(diagnostic::has_prefix(&code));
        assert!(!diagnostic::has_prefix(&format!(" {code}")));
        assert!(!diagnostic::has_prefix("PIPELINE-REQUIRED"));
    }

    #[test]
    fn the_telemetry_namespace_is_the_product_name_and_a_dot() {
        assert_eq!(telemetry::NAMESPACE, format!("{NAME}."));
    }
}
