//! Why a repartition stops before it reads a stream.

use runnel_runtime::exit::Exit;

/// Why a repartition stops before it reads a stream: a registered code, or a destination type the
/// command does not support, which the output names.
#[derive(Debug)]
pub(super) enum Refusal {
    Code(&'static str),
    DestinationType(String),
}

impl From<&'static str> for Refusal {
    fn from(code: &'static str) -> Self {
        Self::Code(code)
    }
}

impl Refusal {
    pub(super) fn exit(self, json: bool) -> Exit {
        match self {
            Self::Code(code) => super::repartition::fail(json, code),
            Self::DestinationType(destination_type) => {
                super::refuse_destination_type(json, &destination_type)
            }
        }
    }
}
