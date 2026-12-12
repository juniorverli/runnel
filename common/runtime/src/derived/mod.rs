//! The derived-output runner shared by the tools that write tables derived from a connection's
//! committed rows: Runnel Transform (SQL over the rows) and Runnel Enrich (enrichment of the rows).
//!
//! The runner owns what is the same for every such tool: the input run that captures the origin
//! view ([`sink`]), the output connection `<connection>--<table>` of each table ([`output`]), the
//! source family that feeds its nested run ([`family`]), the spool files that keep the input and the
//! outputs off the heap between the steps ([`spool`]), the one control store shared by
//! the input run and the nested runs ([`shared`]), the checks that run before anything commits
//! ([`guard`]), the commit protocol with its lease, keys and replay ([`run`]) and the post-commit
//! Iceberg and event publication of each output run ([`publication`]). What differs is one closure
//! from the captured input relations to the rows of an output: an [`run::OutputProducer`]. The
//! runner names no SQL engine and no model provider.

use runnel_core::Diagnostic;

pub mod convert;
pub mod family;
pub mod guard;
pub mod output;
#[cfg(any(feature = "gcs", feature = "localfs"))]
pub mod publication;
pub mod run;
mod run_key;
pub mod shared;
pub mod sink;
pub mod spool;
pub mod table;
pub mod target;

/// The block of the connection document that a derived stage runs for: `runnel-transform` or `runnel-enrich`. A
/// refusal of the stage points at the block's own keys, so each tool's diagnostics name its own
/// block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Block(&'static str);

impl Block {
    /// The `transform` block.
    pub const TRANSFORM: Self = Self("transform");
    /// The `enrich` block.
    pub const ENRICH: Self = Self("enrich");

    /// The run outcome code of a stage whose input streams cannot be named.
    #[must_use]
    pub fn input_invalid_code(self) -> &'static str {
        if self == Self::ENRICH {
            "enrich_input_invalid"
        } else {
            "transform_input_invalid"
        }
    }

    /// The JSON pointer of the block.
    #[must_use]
    pub fn path(self) -> String {
        format!("/{}", self.0)
    }

    /// The JSON pointer of the block's `outputs` map.
    #[must_use]
    pub fn outputs_path(self) -> String {
        format!("/{}/outputs", self.0)
    }

    /// The JSON pointer of one output table.
    #[must_use]
    pub fn output_path(self, table: &str) -> String {
        format!("/{}/outputs/{table}", self.0)
    }

    /// The JSON pointer of one input stream of the stage.
    #[must_use]
    pub fn stream_path(self, name: &str) -> String {
        format!("/{}/streams/{name}", self.0)
    }
}

/// A refusal of the connection document with a registered code, at a JSON pointer.
pub fn diagnostic(code: &'static str, path: String, message: &'static str) -> Diagnostic {
    Diagnostic {
        code,
        document: "connection",
        path: runnel_core::transform::retarget(&path),
        message,
        http_error: None,
    }
}
