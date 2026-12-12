#![no_main]
//! Feature set: runnel-core's `fuzzing` feature, which `dev/fuzz/Cargo.toml` enables. The entry point
//! reaches both the native grammar and the template engine's reader.

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        runnel_core::fuzz_api::template(text);
    }
});
