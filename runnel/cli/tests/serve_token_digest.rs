//! `runnel serve-token-digest` prints the SHA-256 digest of a serve token read on standard input.
//! It never takes the token as an argument and never prints it.
use std::io::Write;
use std::process::{Command, Output, Stdio};

/// An obvious fixture, not a credential.
const TOKEN: &str = "0123456789abcdef0123456789abcdef-serve";
/// `printf %s "$TOKEN" | sha256sum`.
const TOKEN_DIGEST: &str =
    "sha256:ad86667274798dd52df5ae731ebbd44d058f5cb8831e08c72112326b9fc2eb0c";

fn digest(args: &[&str], stdin: &[u8]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .arg("serve-token-digest")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("runnel binary runs");
    // The child may exit before it reads: a refused argument does not read.
    let _ = child.stdin.take().unwrap().write_all(stdin);
    child.wait_with_output().unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[test]
fn prints_the_digest_of_the_token_read_on_standard_input() {
    for input in [
        TOKEN.to_owned(),
        format!("{TOKEN}\n"),
        format!("{TOKEN}\r\n"),
    ] {
        let output = digest(&[], input.as_bytes());
        assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
        assert_eq!(text(&output.stdout), format!("{TOKEN_DIGEST}\n"));
        assert_eq!(text(&output.stderr), "");
    }
}

#[test]
fn a_token_that_serve_would_refuse_is_refused_and_never_printed() {
    let long_enough_with_a_space = format!("{TOKEN} {TOKEN}");
    for (input, code) in [
        (
            "short-fixture-token".to_owned(),
            "RNL-SERVE-AUTH-TOKEN-TOO-SHORT",
        ),
        (String::new(), "RNL-SERVE-AUTH-TOKEN-TOO-SHORT"),
        (format!("{TOKEN}\n\n"), "RNL-SERVE-AUTH-TOKEN-MALFORMED"),
        (long_enough_with_a_space, "RNL-SERVE-AUTH-TOKEN-MALFORMED"),
    ] {
        let output = digest(&[], input.as_bytes());
        assert_eq!(output.status.code(), Some(2), "{input:?}");
        assert_eq!(text(&output.stdout), "", "{input:?}");
        let printed = text(&output.stderr);
        assert!(printed.contains(code), "{printed}");
        assert!(
            !printed.contains(TOKEN) && !printed.contains("short-fixture-token"),
            "{printed}"
        );
    }
}

#[test]
fn a_token_given_as_an_argument_is_refused_and_not_echoed() {
    for args in [
        vec![TOKEN],
        vec!["--token", TOKEN],
        vec![TOKEN, "--json"],
        vec!["--", TOKEN],
    ] {
        let output = digest(&args, TOKEN.as_bytes());
        assert_eq!(output.status.code(), Some(64), "{args:?}");
        assert_eq!(text(&output.stdout), "", "{args:?}");
        let printed = text(&output.stderr);
        assert!(printed.contains("standard input"), "{printed}");
        assert!(!printed.contains(TOKEN), "{printed}");
    }
}

#[test]
fn the_command_is_listed_and_explained_in_help() {
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["serve-token-digest", "--help"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0));
    let help = text(&output.stdout);
    assert!(help.contains("standard input"), "{help}");
    assert!(!help.contains("refused"), "{help}");
}
