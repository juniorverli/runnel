//! The integration test executable of `runnel-http`.
//!
//! Cargo links one executable for every file of `tests/`, so the test files are modules of this
//! file and `Cargo.toml` sets `autotests = false`. To add a test, put the file next to this one and
//! declare it below in file-name order; a file that is neither declared here nor named by a
//! `[[test]]` entry in `Cargo.toml` never runs. A test that measures time, reads the environment or
//! binds a fixed port keeps its own `[[test]]` entry instead.

#[path = "explicit_tls_provider.rs"]
mod explicit_tls_provider;
#[path = "hardened_client.rs"]
mod hardened_client;
#[path = "insecure_http.rs"]
mod insecure_http;
#[path = "mutual_tls.rs"]
mod mutual_tls;
#[path = "no_bare_builders.rs"]
mod no_bare_builders;
#[path = "post_quantum_tls.rs"]
mod post_quantum_tls;
#[path = "private_ca.rs"]
mod private_ca;
