//! Questions on a terminal. `connection create` asks only for a required value no flag gave (every
//! value with `--interactive`); a secret is asked as a reference, never as the secret.

/// How many times one question is asked before the command gives up.
pub(in crate::commands) const MAX_ATTEMPTS: usize = 3;

/// Where questions go and answers come from. A terminal in production, a script in tests.
pub(in crate::commands) trait Prompter {
    /// Show `question` and return the answer line without its line break, or `None` when input ended.
    fn ask(&mut self, question: &str) -> Option<String>;
    /// Show a line of information; nothing is read.
    fn tell(&mut self, line: &str);
}

/// Questions on standard error and answers from standard input, so standard output stays the command.
pub(in crate::commands) struct Terminal;

impl Prompter for Terminal {
    fn ask(&mut self, question: &str) -> Option<String> {
        use std::io::{BufRead, Write};
        eprint!("{question} ");
        let _ = std::io::stderr().flush();
        let mut line = String::new();
        match std::io::stdin().lock().read_line(&mut line) {
            Ok(0) | Err(_) => None,
            Ok(_) => Some(line.trim_end_matches(['\n', '\r']).to_owned()),
        }
    }
    fn tell(&mut self, line: &str) {
        eprintln!("{line}");
    }
}

/// A question that gives up on end of input, and after `MAX_ATTEMPTS` answers `check` refused.
pub(in crate::commands) fn ask_with_attempts<T>(
    prompter: &mut dyn Prompter,
    question: &str,
    eof_message: &str,
    mut check: impl FnMut(&str) -> Result<T, String>,
) -> Result<T, String> {
    for _ in 0..MAX_ATTEMPTS {
        let Some(answer) = prompter.ask(question) else {
            return Err(eof_message.to_owned());
        };
        match check(answer.trim()) {
            Ok(value) => return Ok(value),
            Err(reason) => prompter.tell(&format!("  {reason}")),
        }
    }
    Err(format!(
        "no valid answer to {question:?} after {MAX_ATTEMPTS} attempts"
    ))
}
