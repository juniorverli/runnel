//! Google Secret Manager for every Runnel product. Construction is lazy and errors never retain SDK
//! chains.
//!
//! - `secret_manager`: access with version pins, payload integrity checks and the rotation guard.
//! - `secret_syntax`: the Secret Manager reference syntax a pin is checked against.
mod secret_manager;
mod secret_syntax;

pub use secret_manager::SecretManager;
pub use secret_syntax::{SECRET_MANAGER_SYNTAX, register_secret_syntax};
