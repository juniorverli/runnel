//! Pure-Rust Microsoft Excel (`.xlsx` / OOXML) decoder for the `files` source family.
//!
//! Reads standard Office Open XML workbooks using `zip` and `quick-xml`: resolves named or first
//! worksheets via `xl/workbook.xml` and `xl/_rels/workbook.xml.rels`, loads `xl/sharedStrings.xml`,
//! detects date/timestamp cell styles from `xl/styles.xml`, and enforces bounded decompression
//! limits against zip bombs.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Cursor, Read};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use chrono::{Duration, NaiveDate};
use quick_xml::events::Event;
use quick_xml::{Reader, XmlVersion};
use serde_json::Value;
use zip::ZipArchive;

use crate::columns::Declared;
use crate::decode::{DecodeBudget, DecodeError};
use crate::decode_tabular::{TableData, table_to_batches, table_to_declared_batches};
use crate::format::FormatOptions;

/// Upper bound on total decompressed XML bytes read from one `.xlsx` workbook.
const MAX_XML_UNPACK_MULTIPLIER: usize = 8;

pub(crate) fn decode_xlsx(
    bytes: Vec<u8>,
    stream: Option<&SchemaRef>,
    options: &FormatOptions,
    budget: DecodeBudget,
) -> Result<(SchemaRef, Vec<RecordBatch>), DecodeError> {
    let held = bytes.len();
    let table = parse_xlsx(&bytes, options.sheet.as_deref(), budget)?;
    table_to_batches(table, stream, held, budget)
}

pub(crate) fn decode_xlsx_declared(
    bytes: Vec<u8>,
    declared: &Declared,
    options: &FormatOptions,
    budget: DecodeBudget,
) -> Result<Vec<RecordBatch>, DecodeError> {
    let held = bytes.len();
    let table = parse_xlsx(&bytes, options.sheet.as_deref(), budget)?;
    table_to_declared_batches(table, declared, held, budget)
}

fn parse_xlsx(
    bytes: &[u8],
    requested_sheet: Option<&str>,
    budget: DecodeBudget,
) -> Result<TableData, DecodeError> {
    if bytes.len() > budget.max_bytes {
        return Err(DecodeError::Budget);
    }
    let mut archive = ZipArchive::new(Cursor::new(bytes)).map_err(|_| DecodeError::Unreadable)?;
    let xml_limit = budget
        .max_bytes
        .saturating_mul(MAX_XML_UNPACK_MULTIPLIER)
        .min(budget.memory_bytes);
    let mut unpacked_total = 0_usize;

    let sheet_path = resolve_sheet_path(
        &mut archive,
        requested_sheet,
        xml_limit,
        &mut unpacked_total,
    )?;
    let shared_strings = match read_optional_entry(
        &mut archive,
        "xl/sharedStrings.xml",
        xml_limit,
        &mut unpacked_total,
    )? {
        Some(xml) => parse_shared_strings(&xml)?,
        None => Vec::new(),
    };
    let date_styles = match read_optional_entry(
        &mut archive,
        "xl/styles.xml",
        xml_limit,
        &mut unpacked_total,
    )? {
        Some(xml) => parse_date_styles(&xml)?,
        None => BTreeSet::new(),
    };
    let sheet_xml = read_entry(&mut archive, &sheet_path, xml_limit, &mut unpacked_total)?;
    parse_worksheet(
        &sheet_xml,
        &shared_strings,
        &date_styles,
        budget.max_records,
    )
}

fn read_optional_entry(
    archive: &mut ZipArchive<Cursor<&[u8]>>,
    name: &str,
    limit: usize,
    unpacked_total: &mut usize,
) -> Result<Option<String>, DecodeError> {
    match archive.by_name(name) {
        Ok(mut entry) => read_bounded_utf8(&mut entry, limit, unpacked_total).map(Some),
        Err(zip::result::ZipError::FileNotFound) => Ok(None),
        Err(_) => Err(DecodeError::Unreadable),
    }
}

fn read_entry(
    archive: &mut ZipArchive<Cursor<&[u8]>>,
    name: &str,
    limit: usize,
    unpacked_total: &mut usize,
) -> Result<String, DecodeError> {
    let mut entry = archive.by_name(name).map_err(|_| DecodeError::Unreadable)?;
    read_bounded_utf8(&mut entry, limit, unpacked_total)
}

fn read_bounded_utf8<R: Read>(
    reader: &mut R,
    limit: usize,
    unpacked_total: &mut usize,
) -> Result<String, DecodeError> {
    let remaining = limit.saturating_sub(*unpacked_total);
    let mut buf = Vec::new();
    reader
        .take(remaining.saturating_add(1) as u64)
        .read_to_end(&mut buf)
        .map_err(|_| DecodeError::Unreadable)?;
    if buf.len() > remaining {
        return Err(DecodeError::Budget);
    }
    *unpacked_total = unpacked_total.saturating_add(buf.len());
    String::from_utf8(buf).map_err(|_| DecodeError::Unreadable)
}

fn resolve_sheet_path(
    archive: &mut ZipArchive<Cursor<&[u8]>>,
    requested_sheet: Option<&str>,
    limit: usize,
    unpacked_total: &mut usize,
) -> Result<String, DecodeError> {
    let workbook_xml = read_optional_entry(archive, "xl/workbook.xml", limit, unpacked_total)?;
    let rels_xml =
        read_optional_entry(archive, "xl/_rels/workbook.xml.rels", limit, unpacked_total)?;
    let Some(workbook_xml) = workbook_xml else {
        if requested_sheet.is_some() {
            return Err(DecodeError::Unreadable);
        }
        return Ok("xl/worksheets/sheet1.xml".to_owned());
    };
    let sheets = parse_workbook_sheets(&workbook_xml)?;
    let chosen = match requested_sheet {
        Some(wanted) => sheets
            .iter()
            .find(|(name, _)| name == wanted)
            .ok_or(DecodeError::Unreadable)?,
        None => sheets.first().ok_or(DecodeError::Unreadable)?,
    };
    if let Some(rels_xml) = rels_xml {
        let rels = parse_relationships(&rels_xml)?;
        if let Some(target) = rels.get(&chosen.1) {
            return Ok(normalize_xl_target(target));
        }
    }
    Ok("xl/worksheets/sheet1.xml".to_owned())
}

fn normalize_xl_target(target: &str) -> String {
    let trimmed = target.trim_start_matches('/');
    if trimmed.starts_with("xl/") {
        trimmed.to_owned()
    } else {
        format!("xl/{trimmed}")
    }
}

fn local_name(bytes: &[u8]) -> &[u8] {
    bytes.rsplit(|b| *b == b':').next().unwrap_or(bytes)
}

fn parse_workbook_sheets(xml: &str) -> Result<Vec<(String, String)>, DecodeError> {
    let mut reader = Reader::from_str(xml);
    let mut sheets = Vec::new();
    loop {
        match reader.read_event() {
            Ok(Event::Start(e) | Event::Empty(e)) if local_name(e.name().as_ref()) == b"sheet" => {
                let mut name = None;
                let mut rel_id = None;
                for attr in e.attributes().flatten() {
                    let key = local_name(attr.key.as_ref());
                    let val = attr
                        .normalized_value(XmlVersion::Explicit1_0)
                        .map_err(|_| DecodeError::Unreadable)?
                        .into_owned();
                    if key == b"name" {
                        name = Some(val);
                    } else if key == b"id" {
                        rel_id = Some(val);
                    }
                }
                if let (Some(name), Some(rel_id)) = (name, rel_id) {
                    sheets.push((name, rel_id));
                }
            }
            Ok(Event::Eof) => break,
            Err(_) => return Err(DecodeError::Unreadable),
            _ => {}
        }
    }
    Ok(sheets)
}

fn parse_relationships(xml: &str) -> Result<BTreeMap<String, String>, DecodeError> {
    let mut reader = Reader::from_str(xml);
    let mut rels = BTreeMap::new();
    loop {
        match reader.read_event() {
            Ok(Event::Start(e) | Event::Empty(e))
                if local_name(e.name().as_ref()) == b"Relationship" =>
            {
                let mut id = None;
                let mut target = None;
                for attr in e.attributes().flatten() {
                    let key = local_name(attr.key.as_ref());
                    let val = attr
                        .normalized_value(XmlVersion::Explicit1_0)
                        .map_err(|_| DecodeError::Unreadable)?
                        .into_owned();
                    if key == b"Id" {
                        id = Some(val);
                    } else if key == b"Target" {
                        target = Some(val);
                    }
                }
                if let (Some(id), Some(target)) = (id, target) {
                    rels.insert(id, target);
                }
            }
            Ok(Event::Eof) => break,
            Err(_) => return Err(DecodeError::Unreadable),
            _ => {}
        }
    }
    Ok(rels)
}

fn parse_shared_strings(xml: &str) -> Result<Vec<String>, DecodeError> {
    let mut reader = Reader::from_str(xml);
    let mut strings = Vec::new();
    let mut in_si = false;
    let mut in_t = false;
    let mut current = String::new();
    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => match local_name(e.name().as_ref()) {
                b"si" => {
                    in_si = true;
                    current.clear();
                }
                b"t" if in_si => in_t = true,
                _ => {}
            },
            Ok(Event::End(e)) => match local_name(e.name().as_ref()) {
                b"si" => {
                    strings.push(std::mem::take(&mut current));
                    in_si = false;
                    in_t = false;
                }
                b"t" => in_t = false,
                _ => {}
            },
            Ok(Event::Text(text)) if in_si && in_t => {
                let decoded = text.decode().map_err(|_| DecodeError::Unreadable)?;
                current.push_str(&decoded);
            }
            Ok(Event::GeneralRef(entity)) if in_si && in_t => {
                append_general_ref(&mut current, &entity)?;
            }
            Ok(Event::CData(cdata)) if in_si && in_t => {
                let decoded =
                    std::str::from_utf8(cdata.as_ref()).map_err(|_| DecodeError::Unreadable)?;
                current.push_str(decoded);
            }
            Ok(Event::Eof) => break,
            Err(_) => return Err(DecodeError::Unreadable),
            _ => {}
        }
    }
    Ok(strings)
}

fn parse_date_styles(xml: &str) -> Result<BTreeSet<usize>, DecodeError> {
    let mut reader = Reader::from_str(xml);
    let mut custom_date_fmts: BTreeSet<u32> = BTreeSet::new();
    let mut date_xf_indices: BTreeSet<usize> = BTreeSet::new();
    let mut in_cell_xfs = false;
    let mut xf_index = 0_usize;
    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => match local_name(e.name().as_ref()) {
                b"cellXfs" => in_cell_xfs = true,
                b"numFmt" => record_custom_date_fmt(&e, &mut custom_date_fmts)?,
                b"xf" if in_cell_xfs => {
                    record_date_xf(&e, xf_index, &custom_date_fmts, &mut date_xf_indices)?;
                    xf_index += 1;
                }
                _ => {}
            },
            Ok(Event::Empty(e)) => match local_name(e.name().as_ref()) {
                b"numFmt" => record_custom_date_fmt(&e, &mut custom_date_fmts)?,
                b"xf" if in_cell_xfs => {
                    record_date_xf(&e, xf_index, &custom_date_fmts, &mut date_xf_indices)?;
                    xf_index += 1;
                }
                _ => {}
            },
            Ok(Event::End(e)) if local_name(e.name().as_ref()) == b"cellXfs" => {
                in_cell_xfs = false;
            }
            Ok(Event::Eof) => break,
            Err(_) => return Err(DecodeError::Unreadable),
            _ => {}
        }
    }
    Ok(date_xf_indices)
}

fn record_custom_date_fmt(
    e: &quick_xml::events::BytesStart<'_>,
    out: &mut BTreeSet<u32>,
) -> Result<(), DecodeError> {
    let mut fmt_id = None;
    let mut code = None;
    for attr in e.attributes().flatten() {
        let key = local_name(attr.key.as_ref());
        let val = attr
            .normalized_value(XmlVersion::Explicit1_0)
            .map_err(|_| DecodeError::Unreadable)?
            .into_owned();
        if key == b"numFmtId" {
            fmt_id = val.parse::<u32>().ok();
        } else if key == b"formatCode" {
            code = Some(val);
        }
    }
    if let (Some(id), Some(code)) = (fmt_id, code)
        && looks_like_date_format(&code)
    {
        out.insert(id);
    }
    Ok(())
}

fn record_date_xf(
    e: &quick_xml::events::BytesStart<'_>,
    xf_index: usize,
    custom_date_fmts: &BTreeSet<u32>,
    out: &mut BTreeSet<usize>,
) -> Result<(), DecodeError> {
    for attr in e.attributes().flatten() {
        if local_name(attr.key.as_ref()) == b"numFmtId" {
            let val = attr
                .normalized_value(XmlVersion::Explicit1_0)
                .map_err(|_| DecodeError::Unreadable)?;
            if let Ok(id) = val.parse::<u32>()
                && (is_builtin_date_fmt(id) || custom_date_fmts.contains(&id))
            {
                out.insert(xf_index);
            }
        }
    }
    Ok(())
}

fn is_builtin_date_fmt(id: u32) -> bool {
    matches!(id, 14..=22 | 45..=47)
}

fn looks_like_date_format(code: &str) -> bool {
    let mut stripped = String::new();
    let mut in_quotes = false;
    let mut in_brackets = false;
    for ch in code.chars() {
        match ch {
            '"' => in_quotes = !in_quotes,
            '[' if !in_quotes => in_brackets = true,
            ']' if !in_quotes => in_brackets = false,
            c if !in_quotes && !in_brackets => stripped.push(c.to_ascii_lowercase()),
            _ => {}
        }
    }
    (stripped.contains("yy") || stripped.contains("dd"))
        && !stripped.contains('#')
        && !stripped.contains("0.0")
}

fn excel_serial_to_iso(serial: f64) -> Option<String> {
    if !serial.is_finite() || serial < 0.0 || serial > 2_958_465.0 {
        return None;
    }
    // Excel 1900 date system: serial 1 = 1900-01-01, serial 60 is the non-existent 1900-02-29.
    let days = serial.floor() as i64;
    let adjusted_days = if days >= 60 { days - 1 } else { days };
    let base = NaiveDate::from_ymd_opt(1899, 12, 31)?;
    let date = base.checked_add_signed(Duration::days(adjusted_days))?;
    let frac = serial - serial.floor();
    if frac.abs() < 1e-9 {
        Some(date.format("%Y-%m-%d").to_string())
    } else {
        let secs = (frac * 86_400.0).round() as i64;
        let dt = date
            .and_hms_opt(0, 0, 0)?
            .checked_add_signed(Duration::seconds(secs))?;
        Some(dt.and_utc().to_rfc3339())
    }
}

fn parse_cell_col_index(cell_ref: &str) -> Option<usize> {
    let mut col = 0_usize;
    let mut saw_letter = false;
    for b in cell_ref.bytes() {
        if b.is_ascii_alphabetic() {
            saw_letter = true;
            let digit = usize::from(b.to_ascii_uppercase() - b'A') + 1;
            col = col.checked_mul(26)?.checked_add(digit)?;
        } else {
            break;
        }
    }
    saw_letter.then(|| col - 1)
}

fn parse_worksheet(
    xml: &str,
    shared_strings: &[String],
    date_styles: &BTreeSet<usize>,
    max_records: usize,
) -> Result<TableData, DecodeError> {
    let mut reader = Reader::from_str(xml);
    let mut headers: Option<Vec<String>> = None;
    let mut rows: Vec<Vec<Value>> = Vec::new();
    let mut in_row = false;
    let mut current_row: BTreeMap<usize, Value> = BTreeMap::new();
    let mut next_col = 0_usize;

    let mut in_cell = false;
    let mut cell_col = 0_usize;
    let mut cell_type = String::new();
    let mut cell_style: Option<usize> = None;
    let mut in_v = false;
    let mut in_is = false;
    let mut in_t = false;
    let mut cell_text = String::new();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => match local_name(e.name().as_ref()) {
                b"row" => {
                    in_row = true;
                    current_row.clear();
                    next_col = 0;
                }
                b"c" if in_row => {
                    in_cell = true;
                    cell_type.clear();
                    cell_style = None;
                    cell_text.clear();
                    in_v = false;
                    in_is = false;
                    in_t = false;
                    let mut parsed_col = None;
                    for attr in e.attributes().flatten() {
                        let key = local_name(attr.key.as_ref());
                        let val = attr
                            .normalized_value(XmlVersion::Explicit1_0)
                            .map_err(|_| DecodeError::Unreadable)?
                            .into_owned();
                        match key {
                            b"r" => parsed_col = parse_cell_col_index(&val),
                            b"t" => cell_type = val,
                            b"s" => cell_style = val.parse::<usize>().ok(),
                            _ => {}
                        }
                    }
                    cell_col = parsed_col.unwrap_or(next_col);
                    next_col = cell_col + 1;
                }
                b"v" if in_cell => in_v = true,
                b"is" if in_cell => in_is = true,
                b"t" if in_cell && in_is => in_t = true,
                _ => {}
            },
            Ok(Event::End(e)) => match local_name(e.name().as_ref()) {
                b"v" => in_v = false,
                b"is" => in_is = false,
                b"t" => in_t = false,
                b"c" if in_cell => {
                    let value = decode_cell(
                        &cell_type,
                        cell_style,
                        &cell_text,
                        shared_strings,
                        date_styles,
                    );
                    if !value.is_null() {
                        current_row.insert(cell_col, value);
                    }
                    in_cell = false;
                }
                b"row" if in_row => {
                    in_row = false;
                    if current_row.is_empty() {
                        continue;
                    }
                    if headers.is_none() {
                        let max_col = *current_row.keys().max().unwrap_or(&0);
                        let mut hdrs = Vec::with_capacity(max_col + 1);
                        for idx in 0..=max_col {
                            let label = match current_row.get(&idx) {
                                Some(Value::String(s)) if !s.trim().is_empty() => {
                                    s.trim().to_owned()
                                }
                                Some(other) if !other.is_null() => other.to_string(),
                                _ => format!("column_{}", idx + 1),
                            };
                            hdrs.push(label);
                        }
                        headers = Some(hdrs);
                    } else {
                        if rows.len() >= max_records {
                            return Err(DecodeError::Budget);
                        }
                        let width = headers.as_ref().map_or(0, Vec::len);
                        let mut row_vec = Vec::with_capacity(width);
                        for idx in 0..width {
                            row_vec.push(current_row.remove(&idx).unwrap_or(Value::Null));
                        }
                        // A value to the right of the last header cell has no column to
                        // go to. The worksheet is refused so the value is not dropped.
                        if let Some((idx, _)) =
                            current_row.iter().find(|(_, value)| !is_blank_cell(value))
                        {
                            return Err(DecodeError::Mismatch(format!(
                                "data row {} holds a value in column {}, beyond the {width} header columns",
                                rows.len() + 1,
                                idx + 1,
                            )));
                        }
                        rows.push(row_vec);
                    }
                }
                _ => {}
            },
            Ok(Event::Text(text)) if in_cell && (in_v || (in_is && in_t)) => {
                let decoded = text.decode().map_err(|_| DecodeError::Unreadable)?;
                cell_text.push_str(&decoded);
            }
            Ok(Event::GeneralRef(entity)) if in_cell && (in_v || (in_is && in_t)) => {
                append_general_ref(&mut cell_text, &entity)?;
            }
            Ok(Event::CData(cdata)) if in_cell && (in_v || (in_is && in_t)) => {
                let decoded =
                    std::str::from_utf8(cdata.as_ref()).map_err(|_| DecodeError::Unreadable)?;
                cell_text.push_str(decoded);
            }
            Ok(Event::Eof) => break,
            Err(_) => return Err(DecodeError::Unreadable),
            _ => {}
        }
    }

    let headers = headers.ok_or(DecodeError::Unreadable)?;
    Ok(TableData { headers, rows })
}

/// A cell that carries no value: empty, or a string of white space only.
fn is_blank_cell(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::String(text) => text.trim().is_empty(),
        _ => false,
    }
}

fn append_general_ref(
    out: &mut String,
    entity: &quick_xml::events::BytesRef<'_>,
) -> Result<(), DecodeError> {
    if let Some(ch) = entity
        .resolve_char_ref()
        .map_err(|_| DecodeError::Unreadable)?
    {
        out.push(ch);
        return Ok(());
    }
    let name = entity.decode().map_err(|_| DecodeError::Unreadable)?;
    match name.as_ref() {
        "amp" => out.push('&'),
        "lt" => out.push('<'),
        "gt" => out.push('>'),
        "quot" => out.push('"'),
        "apos" => out.push('\''),
        _ => {
            out.push('&');
            out.push_str(&name);
            out.push(';');
        }
    }
    Ok(())
}

fn decode_cell(
    cell_type: &str,
    cell_style: Option<usize>,
    raw: &str,
    shared_strings: &[String],
    date_styles: &BTreeSet<usize>,
) -> Value {
    match cell_type {
        "s" => raw
            .trim()
            .parse::<usize>()
            .ok()
            .and_then(|idx| shared_strings.get(idx))
            .map_or(Value::Null, |s| Value::String(s.clone())),
        "inlineStr" | "str" => Value::String(raw.to_owned()),
        "b" => match raw.trim() {
            "1" | "true" | "TRUE" => Value::Bool(true),
            "0" | "false" | "FALSE" => Value::Bool(false),
            _ => Value::Null,
        },
        "e" => Value::Null,
        _ => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Value::Null;
            }
            if let Ok(num) = trimmed.parse::<f64>()
                && num.is_finite()
            {
                if cell_style.is_some_and(|s| date_styles.contains(&s))
                    && let Some(iso) = excel_serial_to_iso(num)
                {
                    return Value::String(iso);
                }
                if num.fract() == 0.0 && num >= i64::MIN as f64 && num <= i64::MAX as f64 {
                    return Value::Number((num as i64).into());
                }
                if let Some(n) = serde_json::Number::from_f64(num) {
                    return Value::Number(n);
                }
            }
            Value::String(raw.to_owned())
        }
    }
}
