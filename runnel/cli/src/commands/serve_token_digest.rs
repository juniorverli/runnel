//! `runnel serve-token-digest`: the SHA-256 digest form of a serve token, for
//! `RUNNEL_SERVE_AUTH_TOKEN_SHA256` and its three siblings. The token comes on standard input only:
//! an argument would show in the process list and the shell history, and a terminal would echo it.
//! The command prints the digest and never the token.
use std::io::{IsTerminal, Read, Write};
use std::process::ExitCode;

use runnel_core::serve_auth::{TOKEN_MALFORMED_CODE, check_token, token_digest};
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS, EXIT_USAGE};

#[derive(clap::Args)]
pub(crate) struct ServeTokenDigestArgs {
    /// Refused without being printed: a token given as an argument shows in the process list and
    /// the shell history, so the command takes it on standard input only.
    #[arg(hide = true, trailing_var_arg = true, allow_hyphen_values = true)]
    refused: Vec<String>,
}

/// The most standard input read. A header value this long is refused by every HTTP stack, so a
/// longer token could not be presented.
const MAX_TOKEN_BYTES: u64 = 65_536;

/// What the token the command names is checked as in messages.
const SUBJECT: &str = "the token on standard input";

/// The digest of the token `reader` holds. One trailing newline is dropped, because a pipe from
/// a secret store or `openssl` ends in one; the digest is of the token without it, which is what a
/// caller sends. Any other byte must pass the check a plaintext serve token passes at start-up, so
/// the token is at least 32 bytes of printable ASCII.
fn digest_of(reader: impl Read) -> Result<String, String> {
    let mut bytes = Vec::new();
    reader
        .take(MAX_TOKEN_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "standard input could not be read".to_owned())?;
    if bytes.len() as u64 > MAX_TOKEN_BYTES {
        return Err(format!(
            "{TOKEN_MALFORMED_CODE}: {SUBJECT} is longer than {MAX_TOKEN_BYTES} bytes; \
             see `explain {TOKEN_MALFORMED_CODE}`"
        ));
    }
    let text = bytes
        .strip_suffix(b"\n")
        .map(|rest| rest.strip_suffix(b"\r").unwrap_or(rest))
        .unwrap_or(&bytes);
    let token = std::str::from_utf8(text).map_err(|_| {
        format!(
            "{TOKEN_MALFORMED_CODE}: {SUBJECT} must hold only printable ASCII characters; \
             see `explain {TOKEN_MALFORMED_CODE}`"
        )
    })?;
    check_token(SUBJECT, token)?;
    Ok(token_digest(token))
}

pub(crate) fn run(args: &ServeTokenDigestArgs) -> ExitCode {
    if !args.refused.is_empty() {
        eprintln!(
            "runnel serve-token-digest takes no argument; it reads the token on standard input"
        );
        return ExitCode::from(EXIT_USAGE);
    }
    let stdin = std::io::stdin();
    if stdin.is_terminal() {
        eprintln!(
            "runnel serve-token-digest reads the token on standard input and does not take it as \
             an argument; pipe it in from your secret store"
        );
        return ExitCode::from(EXIT_USAGE);
    }
    match digest_of(stdin.lock()) {
        Ok(digest) => {
            let mut stdout = std::io::stdout().lock();
            if writeln!(stdout, "{digest}").is_err() {
                return ExitCode::from(EXIT_NOT_STARTED);
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(message) => {
            eprintln!("{message}");
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOKEN: &str = "0123456789abcdef0123456789abcdef-fixture";

    #[test]
    fn prints_the_digest_of_the_token_with_or_without_one_trailing_newline() {
        let expected = token_digest(TOKEN);
        assert!(expected.starts_with("sha256:") && expected.len() == 71);
        for input in [
            TOKEN.to_owned(),
            format!("{TOKEN}\n"),
            format!("{TOKEN}\r\n"),
        ] {
            assert_eq!(digest_of(input.as_bytes()).unwrap(), expected, "{input:?}");
        }
    }

    #[test]
    fn refuses_a_short_malformed_or_oversized_token_without_echoing_it() {
        let short = "short-fixture-token";
        let inner_newline = format!("{TOKEN}\n{TOKEN}");
        let two_newlines = format!("{TOKEN}\n\n");
        let space = format!("{TOKEN} x");
        for (input, code) in [
            (short.as_bytes().to_vec(), "RNL-SERVE-AUTH-TOKEN-TOO-SHORT"),
            (Vec::new(), "RNL-SERVE-AUTH-TOKEN-TOO-SHORT"),
            (b"\n".to_vec(), "RNL-SERVE-AUTH-TOKEN-TOO-SHORT"),
            (inner_newline.into_bytes(), "RNL-SERVE-AUTH-TOKEN-MALFORMED"),
            (two_newlines.into_bytes(), "RNL-SERVE-AUTH-TOKEN-MALFORMED"),
            (space.into_bytes(), "RNL-SERVE-AUTH-TOKEN-MALFORMED"),
            (vec![0xff; 40], "RNL-SERVE-AUTH-TOKEN-MALFORMED"),
            (
                vec![b'a'; MAX_TOKEN_BYTES as usize + 1],
                "RNL-SERVE-AUTH-TOKEN-MALFORMED",
            ),
        ] {
            let message = digest_of(input.as_slice()).unwrap_err();
            assert!(message.starts_with(code), "{message}");
            assert!(
                !message.contains(short) && !message.contains(TOKEN),
                "{message}"
            );
        }
    }
}
