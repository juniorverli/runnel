//! What a partial manifest leaves out, as plain data: the ignored streams `validate` reports and
//! the validation report carries. The partition that fills them is `partial`'s.

/// What was left out of a partial manifest.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IgnoredKind {
    /// A declared stream that reaches a Custom component.
    Stream,
    /// A dynamic stream declaration with a Custom component in its template or resolver.
    DynamicStream,
    /// A config validation whose strategy is Custom. It only rejects configurations.
    Validation,
}

/// Why a stream is ignored.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IgnoredCause {
    /// The stream reaches a Custom component.
    Custom,
    /// A component or field Runnel does not support.
    UnsupportedComponent,
    /// An interpolation outside the supported set.
    Interpolation,
    /// A secret or an unsafe value in a place Runnel does not allow.
    SecretPlacement,
    /// An `api_budget` matcher the engine cannot express.
    ApiBudget,
    /// An authentication form Runnel does not support.
    Authentication,
    /// Two declared outputs or parameters collide.
    CompileCollision,
    /// Another compile failure.
    Compile,
}

impl IgnoredCause {
    /// The name the report and the diagnostics use.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Custom => "custom",
            Self::UnsupportedComponent => "unsupported_component",
            Self::Interpolation => "interpolation",
            Self::SecretPlacement => "secret_placement",
            Self::ApiBudget => "api_budget",
            Self::Authentication => "authentication",
            Self::CompileCollision => "compile_collision",
            Self::Compile => "compile",
        }
    }
}

/// One piece of the manifest that Runnel does not run: a stream that reaches a Custom component or
/// that fails a validation pass or the compiler.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct IgnoredStream {
    pub kind: IgnoredKind,
    /// The stream's name (the dynamic stream's name for a dynamic declaration).
    pub name: String,
    /// The first Custom component found: its `type`, then its `class_name` when it has one. Empty
    /// for a cause other than Custom.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub custom_component: String,
    /// Where the cause is, in the resolved document.
    pub path: String,
    /// The registered diagnostic code of the first error of the stream.
    pub code: String,
    /// The class of that error.
    pub cause: IgnoredCause,
}

/// The ignored streams of a manifest, as `validate` reports them.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct IgnoredStreams {
    /// How many streams and dynamic stream declarations were ignored.
    pub count: usize,
    /// Everything ignored, streams first.
    pub streams: Vec<IgnoredStream>,
}

impl IgnoredStreams {
    pub(crate) fn new(streams: Vec<IgnoredStream>) -> Self {
        let count = streams
            .iter()
            .filter(|ignored| ignored.kind != IgnoredKind::Validation)
            .count();
        Self { count, streams }
    }
}
