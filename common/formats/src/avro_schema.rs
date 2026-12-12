use super::*;
use crate::decimal;

pub(super) fn avro_writer_schema(json_schema: &Value) -> Result<Schema, ExecutionError> {
    Schema::parse_str(
        &serde_json::to_string(&avro_schema(json_schema)?)
            .map_err(|_| ExecutionError::Configuration)?,
    )
    .map_err(|_| ExecutionError::Configuration)
}

pub(super) fn avro_schema(schema: &Value) -> Result<Value, ExecutionError> {
    let object = schema.as_object().ok_or(ExecutionError::Configuration)?;
    if object.get("type").and_then(Value::as_str) != Some("object") {
        return Err(ExecutionError::Configuration);
    }
    let empty = serde_json::Map::new();
    let properties = match object.get("properties") {
        None => &empty,
        Some(Value::Object(properties)) => properties,
        Some(_) => return Err(ExecutionError::Configuration),
    };
    let required = required_fields(object, properties)?;
    let mut fields = Vec::new();
    for (name, property) in properties {
        if !is_identifier(name) {
            return Err(ExecutionError::Configuration);
        }
        let (kind, nullable) = unwrap_type_and_nullable(property)?;
        let field_type = avro_type_for_kind(kind, property)?;
        if required.contains(name) && !nullable {
            fields.push(json!({"name": name, "type": field_type}));
        } else {
            fields.push(json!({"name": name, "type": ["null", field_type], "default": null}));
        }
    }
    fields.push(json!({"name": runnel_core::output_contract::PAYLOAD_COLUMN, "type": "string"}));
    Ok(json!({"type": "record", "name": "runnel_record", "fields": fields}))
}

pub(super) fn required_fields(
    schema: &serde_json::Map<String, Value>,
    properties: &serde_json::Map<String, Value>,
) -> Result<BTreeSet<String>, ExecutionError> {
    let Some(required) = schema.get("required") else {
        return Ok(BTreeSet::new());
    };
    let values = required.as_array().ok_or(ExecutionError::Configuration)?;
    let mut names = BTreeSet::new();
    for value in values {
        let name = value.as_str().ok_or(ExecutionError::Configuration)?;
        if !properties.contains_key(name) || !names.insert(name.to_owned()) {
            return Err(ExecutionError::Configuration);
        }
    }
    Ok(names)
}

pub(super) fn is_identifier(name: &str) -> bool {
    let mut characters = name.chars();
    characters
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && characters.all(|character| character.is_ascii_alphanumeric() || character == '_')
}

pub(super) fn unwrap_type_and_nullable(property: &Value) -> Result<(&str, bool), ExecutionError> {
    let object = property.as_object().ok_or(ExecutionError::Configuration)?;
    let explicit_nullable = object
        .get("nullable")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    match object.get("type") {
        Some(Value::String(kind)) => Ok((kind.as_str(), explicit_nullable)),
        Some(Value::Array(items)) => {
            let mut saw_null = false;
            let mut non_null: Option<&str> = None;
            for item in items {
                let kind = item.as_str().ok_or(ExecutionError::Configuration)?;
                if kind == "null" {
                    saw_null = true;
                } else if non_null.is_some() {
                    return Err(ExecutionError::Configuration);
                } else {
                    non_null = Some(kind);
                }
            }
            let kind = non_null
                .filter(|_| saw_null)
                .ok_or(ExecutionError::Configuration)?;
            Ok((kind, true))
        }
        _ => Err(ExecutionError::Configuration),
    }
}

pub(super) fn avro_type(schema: &Value) -> Result<Value, ExecutionError> {
    let (kind, nullable) = unwrap_type_and_nullable(schema)?;
    let inner = avro_type_for_kind(kind, schema)?;
    if nullable && kind != "null" {
        Ok(json!(["null", inner]))
    } else {
        Ok(inner)
    }
}

fn avro_type_for_kind(kind: &str, schema: &Value) -> Result<Value, ExecutionError> {
    let object = schema.as_object().ok_or(ExecutionError::Configuration)?;
    if kind == "string" {
        return Ok(match object.get("format").and_then(Value::as_str) {
            Some("date") => json!({"type":"int","logicalType":"date"}),
            Some("time") => json!({"type":"long","logicalType":"time-micros"}),
            Some("date-time") => json!({"type":"long","logicalType":"timestamp-micros"}),
            _ => json!("string"),
        });
    }
    if kind == "number"
        && let Some((precision, scale)) = decimal::property_shape(schema)?
    {
        return Ok(
            json!({"type":"bytes","logicalType":"decimal","precision":precision,"scale":scale}),
        );
    }
    match kind {
        "array" => {
            if object
                .keys()
                .any(|key| key != "type" && key != "items" && key != "nullable")
            {
                return Err(ExecutionError::Configuration);
            }
            Ok(json!({
                "type": "array",
                "items": avro_type(object.get("items").ok_or(ExecutionError::Configuration)?)?
            }))
        }
        kind if matches!(kind, "null" | "boolean" | "integer" | "number" | "string") => {
            Ok(match kind {
                "null" => json!("null"),
                "boolean" => json!("boolean"),
                "integer" => json!("long"),
                "number" => json!("double"),
                _ => json!("string"),
            })
        }
        _ => Err(ExecutionError::Configuration),
    }
}

pub(super) fn json_to_avro(value: &Value, schema: &Schema) -> Result<AvroValue, ExecutionError> {
    match (value, schema) {
        (Value::Null, Schema::Null) => Ok(AvroValue::Null),
        (Value::Bool(value), Schema::Boolean) => Ok(AvroValue::Boolean(*value)),
        (Value::Number(value), Schema::Long) => value
            .as_i64()
            .map(AvroValue::Long)
            .ok_or(ExecutionError::Sink),
        (Value::Number(value), Schema::Double) => exact_number_as_f64(value)
            .map(AvroValue::Double)
            .ok_or(ExecutionError::Sink),
        (Value::Number(value), Schema::Decimal(decimal_schema)) => {
            let precision =
                u8::try_from(decimal_schema.precision.get()).map_err(|_| ExecutionError::Sink)?;
            let scale = u8::try_from(decimal_schema.scale).map_err(|_| ExecutionError::Sink)?;
            let unscaled = decimal::to_unscaled(&value.to_string(), precision, scale)
                .map_err(|_| ExecutionError::Sink)?;
            apache_avro::Decimal::new(decimal::to_twos_complement(unscaled))
                .map(AvroValue::Decimal)
                .map_err(|_| ExecutionError::Sink)
        }
        (Value::String(value), Schema::String) => Ok(AvroValue::String(value.clone())),
        (Value::String(value), Schema::Date) => parse_date(value)
            .map(AvroValue::Date)
            .ok_or(ExecutionError::Sink),
        (Value::String(value), Schema::TimeMicros) => parse_time(value)
            .map(AvroValue::TimeMicros)
            .ok_or(ExecutionError::Sink),
        (Value::String(value), Schema::TimestampMicros) => parse_timestamp(value)
            .map(AvroValue::TimestampMicros)
            .ok_or(ExecutionError::Sink),
        (Value::Array(values), Schema::Array(inner)) => values
            .iter()
            .map(|value| json_to_avro(value, &inner.items))
            .collect::<Result<Vec<_>, _>>()
            .map(AvroValue::Array),
        (Value::Object(values), Schema::Record(record)) => record
            .fields
            .iter()
            .map(|field| {
                let value = values.get(&field.name).unwrap_or(&Value::Null);
                json_to_avro(value, &field.schema).map(|value| (field.name.clone(), value))
            })
            .collect::<Result<Vec<_>, _>>()
            .map(AvroValue::Record),
        (value, Schema::Union(union)) => union
            .variants()
            .iter()
            .enumerate()
            .find_map(|(index, schema)| {
                Some(AvroValue::Union(
                    u32::try_from(index).ok()?,
                    Box::new(json_to_avro(value, schema).ok()?),
                ))
            })
            .ok_or(ExecutionError::Sink),
        _ => Err(ExecutionError::Sink),
    }
}
