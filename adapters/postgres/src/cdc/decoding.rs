//! The text of the `test_decoding` output: the table prefix of a change, its commit position and
//! time, and the column values it lists.

use runnel_core::output_contract::{CDC_CURSOR_COLUMN, CDC_DELETED_AT_COLUMN, CDC_OP_COLUMN};
use serde_json::{Map, Value, json};

/// The change text after `table schema.table: `. The server quotes a name that is not plain
/// lower case or is a keyword, so each part is accepted bare or quoted. A quoted part doubles
/// every embedded double quote, exactly as the server's own identifier quoting does.
pub(super) fn strip_table_prefix<'a>(data: &'a str, schema: &str, table: &str) -> Option<&'a str> {
    fn part<'a>(rest: &'a str, name: &str) -> Option<&'a str> {
        let quoted = crate::quote_identifier(name);
        rest.strip_prefix(quoted.as_str())
            .or_else(|| rest.strip_prefix(name))
    }
    let rest = data.strip_prefix("table ")?;
    let rest = part(rest, schema)?.strip_prefix('.')?;
    part(rest, table)?.strip_prefix(": ")
}

/// One identifier of a decoded relation name: quoted with doubled embedded quotes, or bare up to
/// the next `.`, `,` or `:`. Returns the unquoted name and the text after it.
fn decoded_identifier(input: &str) -> Option<(String, &str)> {
    if let Some(quoted) = input.strip_prefix('"') {
        let mut name = String::new();
        let mut chars = quoted.char_indices();
        while let Some((index, ch)) = chars.next() {
            if ch != '"' {
                name.push(ch);
            } else if quoted[index + 1..].starts_with('"') {
                name.push('"');
                chars.next();
            } else {
                return Some((name, &quoted[index + 1..]));
            }
        }
        None
    } else {
        let end = input.find(['.', ',', ':'])?;
        (end > 0).then(|| (input[..end].to_owned(), &input[end..]))
    }
}

/// The change text of a `TRUNCATE` line when the table is among the relations it names.
///
/// The decoder writes one line for a statement, `table a.x, b.y: TRUNCATE: (no-flags)`, so the
/// list is read name by name; a quoted name can hold a comma. The text returned starts at
/// `TRUNCATE:` and is handled like the tuple text of the other changes.
pub(super) fn truncate_change<'a>(data: &'a str, schema: &str, table: &str) -> Option<&'a str> {
    let mut rest = data.strip_prefix("table ")?;
    let mut found = false;
    loop {
        let (relation_schema, after) = decoded_identifier(rest)?;
        let (relation_table, after) = decoded_identifier(after.strip_prefix('.')?)?;
        found |= relation_schema == schema && relation_table == table;
        if let Some(next) = after.strip_prefix(", ") {
            rest = next;
        } else {
            let change = after.strip_prefix(": ")?;
            return (found && change.starts_with("TRUNCATE:")).then_some(change);
        }
    }
}

pub(crate) fn parse_lsn_u64(lsn: &str) -> Option<u64> {
    let (hi, lo) = lsn.split_once('/')?;
    let hi = u64::from_str_radix(hi, 16).ok()?;
    let lo = u64::from_str_radix(lo, 16).ok()?;
    (hi <= u64::from(u32::MAX) && lo <= u64::from(u32::MAX)).then_some((hi << 32) | lo)
}

pub(super) fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

pub(super) fn parse_commit_timestamp(data: &str) -> Option<String> {
    let rest = data.strip_prefix("COMMIT")?;
    let (_, ts) = rest.split_once("(at ")?;
    let ts = ts.strip_suffix(')')?.trim();
    Some(ts.to_owned())
}

/// Parse one `test_decoding` tuple line after `table schema.table: `.
pub(crate) fn parse_test_decoding_change(
    rest: &str,
    lsn: &str,
    commit_ts: Option<&str>,
) -> Option<Value> {
    if rest.starts_with("TRUNCATE:") {
        // A marker row: the table was emptied at this position. It carries no column values.
        let mut obj = Map::new();
        obj.insert(CDC_OP_COLUMN.to_owned(), json!("t"));
        obj.insert(CDC_CURSOR_COLUMN.to_owned(), json!(lsn));
        obj.insert(CDC_DELETED_AT_COLUMN.to_owned(), Value::Null);
        return Some(Value::Object(obj));
    }
    let (op, cols_str) = if let Some(s) = rest.strip_prefix("INSERT: ") {
        ("c", s)
    } else if let Some(s) = rest.strip_prefix("UPDATE: ") {
        // When REPLICA IDENTITY FULL is set, `old-key: ... new-tuple: ...` appears.
        let tuple = s.split_once("new-tuple: ").map_or(s, |(_, new)| new);
        ("u", tuple)
    } else {
        let s = rest.strip_prefix("DELETE: ")?;
        ("d", s)
    };
    let mut obj = parse_decoding_columns(cols_str);
    obj.insert(CDC_OP_COLUMN.to_owned(), json!(op));
    obj.insert(CDC_CURSOR_COLUMN.to_owned(), json!(lsn));
    obj.insert(
        CDC_DELETED_AT_COLUMN.to_owned(),
        if op == "d" {
            Value::String(
                commit_ts
                    .map(str::to_owned)
                    .unwrap_or_else(|| chrono::Utc::now().to_rfc3339()),
            )
        } else {
            Value::Null
        },
    );
    Some(Value::Object(obj))
}

fn parse_decoding_columns(input: &str) -> Map<String, Value> {
    let mut out = Map::new();
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && bytes[i] == b' ' {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        // Column name up to '['
        let name_start = i;
        while i < bytes.len() && bytes[i] != b'[' {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let col_name = &input[name_start..i];
        i += 1; // skip '['
        let type_start = i;
        while i < bytes.len() && bytes[i] != b']' {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let col_type = &input[type_start..i];
        i += 1; // skip ']'
        if i >= bytes.len() || bytes[i] != b':' {
            break;
        }
        i += 1; // skip ':'
        let val = if i < bytes.len() && bytes[i] == b'\'' {
            i += 1;
            let mut text = String::new();
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        text.push('\'');
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    let ch = input[i..].chars().next().unwrap();
                    text.push(ch);
                    i += ch.len_utf8();
                }
            }
            convert_decoded_value(col_type, &text, true)
        } else {
            let val_start = i;
            while i < bytes.len() && bytes[i] != b' ' {
                i += 1;
            }
            let raw = &input[val_start..i];
            convert_decoded_value(col_type, raw, false)
        };
        out.insert(col_name.to_owned(), val);
    }
    out
}

fn convert_decoded_value(col_type: &str, raw: &str, quoted: bool) -> Value {
    if !quoted && raw == "null" {
        return Value::Null;
    }
    match col_type {
        "boolean" => match raw {
            "true" | "t" => Value::Bool(true),
            "false" | "f" => Value::Bool(false),
            _ => Value::String(raw.to_owned()),
        },
        "smallint" | "integer" | "bigint" => raw
            .parse::<i64>()
            .map_or_else(|_| Value::String(raw.to_owned()), |n| json!(n)),
        "real" | "double precision" | "numeric" => raw
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map_or_else(|| Value::String(raw.to_owned()), Value::Number),
        "json" | "jsonb" => {
            serde_json::from_str(raw).unwrap_or_else(|_| Value::String(raw.to_owned()))
        }
        _ => Value::String(raw.to_owned()),
    }
}
