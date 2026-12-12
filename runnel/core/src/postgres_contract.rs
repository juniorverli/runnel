//! Native PostgreSQL contracts shared with the source adapter.

use chrono::{DateTime, NaiveDateTime, Utc};
use serde_json::Value;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PostgresSslMode {
    #[default]
    VerifyFull,
    Disable,
}

impl PostgresSslMode {
    pub fn parse(value: Option<&Value>) -> Option<Self> {
        match value {
            None => Some(Self::VerifyFull),
            Some(Value::String(mode)) if mode == "verify-full" => Some(Self::VerifyFull),
            Some(Value::String(mode)) if mode == "disable" => Some(Self::Disable),
            _ => None,
        }
    }
}

pub fn valid_identifier(value: &str) -> bool {
    let mut bytes = value.bytes();
    value.len() <= 63
        && bytes
            .next()
            .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CursorKind {
    Incrementing,
    Datetime,
}

impl CursorKind {
    /// The parameter type for the exclusive lower bound of a native incremental query.
    pub fn sql_parameter_type(self, column_type: &str) -> Option<&'static str> {
        match (self, column_type) {
            (Self::Incrementing, "int2" | "int4" | "int8") => Some("bigint"),
            (Self::Datetime, "timestamp") => Some("timestamp"),
            (Self::Datetime, "timestamptz") => Some("timestamptz"),
            _ => None,
        }
    }

    pub fn parse_bound(self, value: &Value) -> Option<CursorValue> {
        match self {
            Self::Incrementing => value
                .as_i64()
                .or_else(|| value.as_str()?.parse().ok())
                .map(CursorValue::Integer),
            Self::Datetime => parse_datetime(value.as_str()?).map(CursorValue::Datetime),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum CursorValue {
    Integer(i64),
    Datetime(DateTime<Utc>),
}

impl CursorValue {
    /// The committed lower bound is exclusive. Values of different kinds cannot share a window.
    pub fn follows(&self, lower: &Self) -> bool {
        match (self, lower) {
            (Self::Integer(value), Self::Integer(lower)) => value > lower,
            (Self::Datetime(value), Self::Datetime(lower)) => value > lower,
            _ => false,
        }
    }
}

pub fn parse_datetime(text: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|value| value.to_utc())
        .or_else(|| {
            NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f")
                .ok()
                .map(|value| value.and_utc())
        })
}

/// JSON representation produced by PostgreSQL's row_to_json.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PostgresJsonKind {
    Any,
    Array,
    Boolean,
    Float,
    Integer,
    Number,
    Object,
    String,
}

impl PostgresJsonKind {
    /// Map built-in scalar names from pg_catalog.
    pub fn builtin(name: &str) -> Option<Self> {
        Some(match name {
            "json" | "jsonb" => Self::Any,
            "bool" => Self::Boolean,
            "int2" | "int4" | "int8" => Self::Integer,
            "float4" | "float8" => Self::Float,
            "numeric" | "oid" => Self::Number,
            "bytea" | "interval" | "time" | "timetz" | "money" | "inet" | "cidr" | "macaddr"
            | "macaddr8" | "bit" | "varbit" | "xml" | "jsonpath" | "point" | "line" | "lseg"
            | "box" | "path" | "polygon" | "circle" | "text" | "varchar" | "bpchar" | "name"
            | "uuid" | "date" | "timestamp" | "timestamptz" => Self::String,
            _ => return None,
        })
    }

    pub fn accepts(self, value: &Value) -> bool {
        value.is_null()
            || match self {
                Self::Any => true,
                Self::Array => value.is_array(),
                Self::Boolean => value.is_boolean(),
                Self::Float => value.as_f64().is_some(),
                Self::Integer => value.as_i64().is_some(),
                Self::Number => value.is_number(),
                Self::Object => value.is_object(),
                Self::String => value.is_string(),
            }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ssl_modes_require_explicit_opt_out() {
        assert_eq!(
            PostgresSslMode::parse(None),
            Some(PostgresSslMode::VerifyFull)
        );
        assert_eq!(
            PostgresSslMode::parse(Some(&json!("verify-full"))),
            Some(PostgresSslMode::VerifyFull)
        );
        assert_eq!(
            PostgresSslMode::parse(Some(&json!("disable"))),
            Some(PostgresSslMode::Disable)
        );
        for invalid in [json!("prefer"), json!("require"), json!(null), json!(false)] {
            assert_eq!(PostgresSslMode::parse(Some(&invalid)), None);
        }
    }

    #[test]
    fn cursor_column_must_fit_postgres_and_match_the_bound_type() {
        assert!(valid_identifier("_Updated_at2"));
        assert!(valid_identifier(&"x".repeat(63)));
        for invalid in ["", "1id", "a.b", "a\"b", "naïve", &"x".repeat(64)] {
            assert!(!valid_identifier(invalid));
        }
        assert_eq!(
            CursorKind::Incrementing.sql_parameter_type("int2"),
            Some("bigint")
        );
        assert_eq!(
            CursorKind::Datetime.sql_parameter_type("timestamp"),
            Some("timestamp")
        );
        assert_eq!(
            CursorKind::Datetime.sql_parameter_type("timestamptz"),
            Some("timestamptz")
        );
        assert_eq!(CursorKind::Datetime.sql_parameter_type("date"), None);
        assert_eq!(CursorKind::Incrementing.sql_parameter_type("numeric"), None);
    }

    #[test]
    fn keyset_bounds_are_typed_and_exclusive() {
        let integer = CursorKind::Incrementing;
        let lower = integer.parse_bound(&json!(i64::MIN)).unwrap();
        let upper = integer.parse_bound(&json!(i64::MAX.to_string())).unwrap();
        assert!(upper.follows(&lower));
        assert!(!lower.follows(&lower));
        assert!(!lower.follows(&upper));
        assert_eq!(integer.parse_bound(&json!("9223372036854775808")), None);
        assert_eq!(integer.parse_bound(&json!(1.5)), None);

        let datetime = CursorKind::Datetime;
        let lower = datetime.parse_bound(&json!("2026-01-02T03:04:05")).unwrap();
        let same = datetime
            .parse_bound(&json!("2026-01-02T04:04:05+01:00"))
            .unwrap();
        let next = datetime
            .parse_bound(&json!("2026-01-02T03:04:05.000001Z"))
            .unwrap();
        assert!(!same.follows(&lower));
        assert!(next.follows(&lower));
        assert!(!next.follows(&upper));
    }

    #[test]
    fn native_types_map_to_their_json_representations() {
        for (name, valid, invalid) in [
            ("int8", json!(i64::MAX), json!("42")),
            ("numeric", json!(5.25), json!("5.25")),
            ("bool", json!(true), json!(1)),
            ("timestamptz", json!("2026-01-02T03:04:05Z"), json!(5)),
            ("point", json!("(1,2)"), json!([1, 2])),
        ] {
            let kind = PostgresJsonKind::builtin(name).unwrap();
            assert!(kind.accepts(&valid));
            assert!(kind.accepts(&Value::Null));
            assert!(!kind.accepts(&invalid));
        }
        assert!(
            PostgresJsonKind::builtin("jsonb")
                .unwrap()
                .accepts(&json!([1, false]))
        );
        assert!(PostgresJsonKind::Array.accepts(&json!([1, 2])));
        assert!(PostgresJsonKind::Object.accepts(&json!({"id": 1})));
        assert_eq!(PostgresJsonKind::builtin("unknown"), None);
    }
}
