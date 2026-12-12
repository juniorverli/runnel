//! A syntax for slash-separated paths whose last segment is the version.
//!
//! The table lists the segments in order. `Literal` must equal its text and `Any` takes any
//! non-empty text. The segment before the version must be a literal (the word that precedes
//! versions). `alias_segment` names one `Any` segment that may also appear as a number when
//! the pin's value is all digits and the reference's is not. A provider that names a project
//! by number in its responses uses that alias.

use super::SecretSyntax;

/// One segment of a slash-separated reference.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Segment {
    /// The segment must equal this text.
    Literal(&'static str),
    /// The segment takes any non-empty text.
    Any,
}

/// A syntax defined by its segment table. Built as a constant by each provider.
#[derive(Clone, Copy, Debug)]
pub struct SlashPathSyntax {
    name: &'static str,
    segments: &'static [Segment],
    alias_segment: Option<usize>,
    version_literal: &'static str,
}

impl SlashPathSyntax {
    /// Build a syntax from its table. Panics at compile time for an invalid table: fewer than
    /// two segments, a version segment that is not `Any`, a literal that does not precede the
    /// version, or an alias that is not an `Any` segment before the version.
    pub const fn new(
        name: &'static str,
        segments: &'static [Segment],
        alias_segment: Option<usize>,
    ) -> Self {
        assert!(
            segments.len() >= 2,
            "a slash path needs at least two segments"
        );
        let last = segments.len() - 1;
        assert!(
            matches!(segments[last], Segment::Any),
            "the version segment must be Any"
        );
        let version_literal = match segments[last - 1] {
            Segment::Literal(literal) => literal,
            Segment::Any => panic!("the segment before the version must be a literal"),
        };
        if let Some(alias) = alias_segment {
            assert!(
                alias < last && matches!(segments[alias], Segment::Any),
                "the alias must be an Any segment before the version"
            );
        }
        Self {
            name,
            segments,
            alias_segment,
            version_literal,
        }
    }

    fn split(text: &str) -> Vec<&str> {
        text.split('/').collect()
    }

    /// Same segment count, literals equal, every `Any` non-empty.
    fn shape_matches(&self, parts: &[&str]) -> bool {
        parts.len() == self.segments.len()
            && self
                .segments
                .iter()
                .zip(parts)
                .all(|(segment, part)| match *segment {
                    Segment::Literal(literal) => *part == literal,
                    Segment::Any => !part.is_empty(),
                })
    }
}

fn all_digits(text: &str) -> bool {
    text.bytes().all(|byte| byte.is_ascii_digit())
}

/// A number: non-empty and all digits.
fn is_number(text: &str) -> bool {
    !text.is_empty() && all_digits(text)
}

/// A version that names a positive number that fits in `u64`.
fn numbered_version(text: &str) -> bool {
    all_digits(text) && text.parse::<u64>().is_ok_and(|value| value > 0)
}

impl SecretSyntax for SlashPathSyntax {
    fn name(&self) -> &'static str {
        self.name
    }

    fn parses(&self, text: &str) -> bool {
        self.shape_matches(&Self::split(text))
    }

    fn is_pinned(&self, reference: &str) -> bool {
        self.parses(reference) && reference.rsplit('/').next().is_some_and(numbered_version)
    }

    fn check_pin(&self, reference: &str, resolved: &str) -> bool {
        let count = self.segments.len();
        let pin = Self::split(resolved);
        let referenced = Self::split(reference);
        if pin.len() != count || referenced.len() != count || pin.iter().any(|part| part.is_empty())
        {
            return false;
        }
        let literals_match = self
            .segments
            .iter()
            .zip(&pin)
            .all(|(segment, part)| match *segment {
                Segment::Literal(literal) => *part == literal,
                Segment::Any => true,
            });
        let pinned_version = pin[count - 1];
        if !literals_match || !numbered_version(pinned_version) {
            return false;
        }
        // Every segment before the version is equal, except the alias: a project number in
        // the pin may stand for a project ID in the reference, and not the other way round.
        let prefix_matches = (0..count - 1).all(|index| {
            referenced[index] == pin[index]
                || (self.alias_segment == Some(index)
                    && is_number(pin[index])
                    && !is_number(referenced[index]))
        });
        // A numeric reference version names one version, and the pin must be that version.
        let referenced_version = referenced[count - 1];
        prefix_matches && !(all_digits(referenced_version) && referenced_version != pinned_version)
    }

    fn secret_of(&self, reference: &str) -> String {
        if !self.parses(reference) {
            return reference.to_owned();
        }
        let parts = Self::split(reference);
        parts[..parts.len() - 2].join("/")
    }

    fn latest(&self, reference: &str) -> String {
        if !self.parses(reference) {
            return reference.to_owned();
        }
        format!(
            "{}/{}/latest",
            self.secret_of(reference),
            self.version_literal
        )
    }
}
