//! The forms a credential is searched in. The `secrets` module of this battery and the stdio test
//! of `runnel-mcp` (`runnel/mcp/tests/stdio.rs`) include this file, so both apply one criterion.

use base64::Engine;
use base64::engine::general_purpose::STANDARD_NO_PAD;

/// The forms of `secrets` that are searched for, each with a label: the text, its base64 and
/// the base64 of `Bearer <secret>`.
pub fn needles(secrets: &[&str]) -> Vec<(String, Vec<u8>)> {
    let mut needles = Vec::new();
    for secret in secrets {
        needles.push(((*secret).to_owned(), secret.as_bytes().to_vec()));
        needles.push((
            format!("{secret} (base64)"),
            STANDARD_NO_PAD.encode(secret).into_bytes(),
        ));
        needles.push((
            format!("{secret} (Bearer base64)"),
            STANDARD_NO_PAD
                .encode(format!("Bearer {secret}"))
                .into_bytes(),
        ));
    }
    needles
}

pub fn contains(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len()).any(|window| window == needle)
}
