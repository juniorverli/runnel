//! The value of a TDS cell as JSON, and the JSON Schema type of a column type.

use base64::Engine;
use chrono::{Duration as ChronoDuration, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime};
use serde_json::{Map, Value, json};
use tiberius::{ColumnData, Row};

pub(crate) fn mssql_type_to_json_schema(data_type: &str) -> (&'static str, Option<&'static str>) {
    match data_type.to_ascii_lowercase().as_str() {
        "bit" => ("boolean", None),
        "tinyint" | "smallint" | "int" | "bigint" => ("integer", None),
        "float" | "real" | "decimal" | "numeric" | "money" | "smallmoney" => ("number", None),
        "date" => ("string", Some("date")),
        "datetime" | "datetime2" | "smalldatetime" | "datetimeoffset" => {
            ("string", Some("date-time"))
        }
        _ => ("string", None),
    }
}

pub(crate) fn row_to_json(row: Row) -> Value {
    let names: Vec<String> = row.columns().iter().map(|c| c.name().to_owned()).collect();
    let mut obj = Map::with_capacity(names.len());
    for (name, cell) in names.into_iter().zip(row) {
        obj.insert(name, column_data_to_json(cell));
    }
    Value::Object(obj)
}

pub(super) fn column_data_to_json(cell: ColumnData<'_>) -> Value {
    match cell {
        ColumnData::U8(v) => v.map_or(Value::Null, |n| json!(n)),
        ColumnData::I16(v) => v.map_or(Value::Null, |n| json!(n)),
        ColumnData::I32(v) => v.map_or(Value::Null, |n| json!(n)),
        ColumnData::I64(v) => v.map_or(Value::Null, |n| json!(n)),
        ColumnData::F32(v) => v
            .and_then(|f| serde_json::Number::from_f64(f64::from(f)))
            .map_or(Value::Null, Value::Number),
        ColumnData::F64(v) => v
            .and_then(serde_json::Number::from_f64)
            .map_or(Value::Null, Value::Number),
        ColumnData::Bit(v) => v.map_or(Value::Null, Value::Bool),
        ColumnData::String(v) => v.map_or(Value::Null, |s| Value::String(s.into_owned())),
        ColumnData::Guid(v) => v.map_or(Value::Null, |g| Value::String(g.to_string())),
        ColumnData::Binary(v) => v.map_or(Value::Null, |b| {
            Value::String(base64::engine::general_purpose::STANDARD.encode(b.as_ref()))
        }),
        ColumnData::Numeric(v) => v.map_or(Value::Null, |n| {
            let s = n.to_string();
            s.parse::<f64>()
                .ok()
                .and_then(serde_json::Number::from_f64)
                .map_or_else(|| Value::String(s), Value::Number)
        }),
        ColumnData::Xml(v) => v.map_or(Value::Null, |x| Value::String(x.as_ref().to_string())),
        ColumnData::Date(v) => v.and_then(tds_date_to_naive).map_or(Value::Null, |d| {
            Value::String(d.format("%Y-%m-%d").to_string())
        }),
        ColumnData::Time(v) => v.and_then(tds_time_to_naive).map_or(Value::Null, |t| {
            Value::String(t.format("%H:%M:%S%.f").to_string())
        }),
        ColumnData::DateTime(v) => v.and_then(tds_datetime_to_naive).map_or(Value::Null, |dt| {
            Value::String(
                dt.and_utc()
                    .to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
            )
        }),
        ColumnData::SmallDateTime(v) => {
            v.and_then(tds_smalldatetime_to_naive)
                .map_or(Value::Null, |dt| {
                    Value::String(
                        dt.and_utc()
                            .to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
                    )
                })
        }
        ColumnData::DateTime2(v) => v
            .and_then(tds_datetime2_to_naive)
            .map_or(Value::Null, |dt| {
                Value::String(
                    dt.and_utc()
                        .to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
                )
            }),
        ColumnData::DateTimeOffset(v) => v
            .and_then(|dto| {
                let naive = tds_datetime2_to_naive(dto.datetime2())?;
                let offset = FixedOffset::east_opt(i32::from(dto.offset()) * 60)?;
                let local = naive + ChronoDuration::minutes(i64::from(dto.offset()));
                let dt = chrono::DateTime::<FixedOffset>::from_naive_utc_and_offset(naive, offset);
                let _ = local;
                Some(Value::String(
                    dt.to_utc()
                        .to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
                ))
            })
            .unwrap_or(Value::Null),
    }
}

pub(super) fn tds_date_to_naive(date: tiberius::time::Date) -> Option<NaiveDate> {
    NaiveDate::from_ymd_opt(1, 1, 1)?
        .checked_add_signed(ChronoDuration::days(i64::from(date.days())))
}

pub(super) fn tds_time_to_naive(time: tiberius::time::Time) -> Option<NaiveTime> {
    let nanos = time.increments() * 10_u64.pow(9_u32.saturating_sub(u32::from(time.scale())));
    let secs = (nanos / 1_000_000_000) as u32;
    let sub_nanos = (nanos % 1_000_000_000) as u32;
    NaiveTime::from_num_seconds_from_midnight_opt(secs, sub_nanos)
}

pub(super) fn tds_datetime_to_naive(dt: tiberius::time::DateTime) -> Option<NaiveDateTime> {
    let base = NaiveDate::from_ymd_opt(1900, 1, 1)?
        .checked_add_signed(ChronoDuration::days(i64::from(dt.days())))?;
    let millis = (i64::from(dt.seconds_fragments()) * 1000) / 300;
    base.and_hms_opt(0, 0, 0)?
        .checked_add_signed(ChronoDuration::milliseconds(millis))
}

pub(super) fn tds_smalldatetime_to_naive(
    dt: tiberius::time::SmallDateTime,
) -> Option<NaiveDateTime> {
    let base = NaiveDate::from_ymd_opt(1900, 1, 1)?
        .checked_add_signed(ChronoDuration::days(i64::from(dt.days())))?;
    base.and_hms_opt(0, 0, 0)?
        .checked_add_signed(ChronoDuration::minutes(i64::from(dt.seconds_fragments())))
}

pub(super) fn tds_datetime2_to_naive(dt: tiberius::time::DateTime2) -> Option<NaiveDateTime> {
    let date = tds_date_to_naive(dt.date())?;
    let time = tds_time_to_naive(dt.time())?;
    Some(NaiveDateTime::new(date, time))
}
