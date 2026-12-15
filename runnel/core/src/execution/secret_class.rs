//! The closed classes a failed secret call is told by, and the steps of a credential rotation. A
//! class says why a call failed, never which secret: no reference, name, path, version or value
//! of a secret, and no text of the store's answer, crosses this port.

/// Why a secret call failed. The set is closed: a store's answer maps to one of these, never to
/// text. `Invalid` is a payload that was fetched but refused (a wrong pin, an empty value, a
/// checksum that does not match); the others are about reaching the secret.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SecretClass {
    /// The credentials were refused, or the identity may not read or write the secret.
    Denied,
    /// The secret, its version or its source has no usable value.
    NotFound,
    /// The call did not finish within its time.
    Deadline,
    /// The store could not be reached or answered with a failure of its own.
    Unavailable,
    /// The payload was fetched but is not acceptable.
    Invalid,
}

impl SecretClass {
    /// Every class, in the order the documents list them.
    pub const ALL: [Self; 5] = [
        Self::Denied,
        Self::NotFound,
        Self::Deadline,
        Self::Unavailable,
        Self::Invalid,
    ];

    /// The label value of the class: `denied`, `not_found`, `deadline`, `unavailable` or `invalid`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Denied => "denied",
            Self::NotFound => "not_found",
            Self::Deadline => "deadline",
            Self::Unavailable => "unavailable",
            Self::Invalid => "invalid",
        }
    }
}

/// The step of a refresh-token rotation that failed. The set is closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RotationStage {
    /// Taking the credential's claim and reading its newest version, before the provider is asked.
    Claim,
    /// Writing the new refresh token as a new version, after the provider has spent the old one.
    Persist,
    /// Releasing the claim after a handled exchange.
    Release,
}

impl RotationStage {
    /// Every stage, in the order a rotation takes them.
    pub const ALL: [Self; 3] = [Self::Claim, Self::Persist, Self::Release];

    /// The field value of the stage: `claim`, `persist` or `release`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Claim => "claim",
            Self::Persist => "persist",
            Self::Release => "release",
        }
    }
}
