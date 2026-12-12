//! The `grpc` block of a streaming stream whose form is `grpc`: the method to call, where its
//! message types come from, the request message and the call's limits.
//!
//! Everything API-specific is in the manifest. The endpoint and the metadata come from the
//! stream's own `url`, `headers` and `auth`, so the credentials, the secret rules and the host
//! rules are the ones every request has; this block adds what only a gRPC call has.
use crate::execution::{ExecutionError, GrpcSchema};
use crate::expression::{Context, Template};
use base64::Engine as _;
use serde_json::{Map, Value};
use std::{sync::Arc, time::Duration};

type Result<T> = std::result::Result<T, ExecutionError>;

/// The largest descriptor set accepted, so a wrong file is found when the manifest loads.
pub const MAX_DESCRIPTOR_BYTES: usize = 4 * 1024 * 1024;
pub const DEFAULT_CONNECT_TIMEOUT_SECONDS: u64 = 10;
pub const DEFAULT_KEEP_ALIVE_TIMEOUT_SECONDS: u64 = 20;

/// A request message in the manifest: JSON in which a string may be a template over the config.
/// A string that is exactly one expression keeps the type of its value, so a number in the
/// config stays a number in the request.
#[derive(Clone, Debug)]
enum Node {
    Literal(Value),
    Template(Template),
    Array(Vec<Node>),
    Object(Vec<(String, Node)>),
}

impl Node {
    fn parse(value: &Value, depth: usize) -> Result<Self> {
        if depth > 16 {
            return Err(ExecutionError::Configuration);
        }
        Ok(match value {
            Value::String(text) if text.contains("{{") || text.contains("{%") => {
                Self::Template(Template::parse(text)?)
            }
            Value::Array(items) => Self::Array(
                items
                    .iter()
                    .map(|item| Self::parse(item, depth + 1))
                    .collect::<Result<_>>()?,
            ),
            Value::Object(object) => Self::Object(
                object
                    .iter()
                    .map(|(key, item)| Ok((key.clone(), Self::parse(item, depth + 1)?)))
                    .collect::<Result<_>>()?,
            ),
            other => Self::Literal(other.clone()),
        })
    }

    fn render(&self, context: &Context<'_>) -> Result<Value> {
        Ok(match self {
            Self::Literal(value) => value.clone(),
            Self::Template(template) => template.value(context)?,
            Self::Array(items) => Value::Array(
                items
                    .iter()
                    .map(|item| item.render(context))
                    .collect::<Result<_>>()?,
            ),
            Self::Object(entries) => Value::Object(
                entries
                    .iter()
                    .map(|(key, item)| Ok((key.clone(), item.render(context)?)))
                    .collect::<Result<Map<_, _>>>()?,
            ),
        })
    }
}

/// Everything a stream's `grpc` block says.
#[derive(Clone, Debug)]
pub struct GrpcSettings {
    /// `package.Service/Method`.
    pub method: String,
    /// The compiled descriptor set. None while the manifest names a `descriptor_file` that the
    /// loader has not read yet; a call is refused then.
    descriptor: Option<Arc<[u8]>>,
    reflection: bool,
    message: Node,
    /// Where the resumption position goes in the request message; empty: it is not sent.
    position_field: Vec<String>,
    /// The position to send on the first start, a literal or a template over the config.
    start: Option<Template>,
    pub deadline: Option<Duration>,
    pub connect_timeout: Duration,
    pub keep_alive: Option<(Duration, Duration)>,
}

fn only(block: &Map<String, Value>, allowed: &[&str]) -> Result<()> {
    if block.keys().all(|key| allowed.contains(&key.as_str())) {
        Ok(())
    } else {
        Err(ExecutionError::Configuration)
    }
}

fn seconds(block: &Map<String, Value>, key: &str, min: u64, max: u64) -> Result<Option<Duration>> {
    let Some(value) = block.get(key) else {
        return Ok(None);
    };
    let number = value.as_u64().ok_or(ExecutionError::Configuration)?;
    if (min..=max).contains(&number) {
        Ok(Some(Duration::from_secs(number)))
    } else {
        Err(ExecutionError::Configuration)
    }
}

fn identifier(text: &str) -> bool {
    let mut chars = text.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
}

/// `package.Service/Method`: dotted identifiers, a slash, one identifier.
fn method_name(text: &str) -> bool {
    text.len() <= 256
        && text.split_once('/').is_some_and(|(service, method)| {
            identifier(method) && service.split('.').all(identifier)
        })
}

fn field_path(value: &Value) -> Result<Vec<String>> {
    value
        .as_array()
        .filter(|parts| !parts.is_empty() && parts.len() <= 16)
        .ok_or(ExecutionError::Configuration)?
        .iter()
        .map(|part| {
            part.as_str()
                .filter(|part| identifier(part) && part.len() <= 256)
                .map(str::to_owned)
                .ok_or(ExecutionError::Configuration)
        })
        .collect()
}

impl GrpcSettings {
    /// Read the `grpc` block of a streaming block (and the first position, `position.start`).
    pub fn parse(streaming: &Map<String, Value>) -> Result<Self> {
        let block = streaming
            .get("grpc")
            .and_then(Value::as_object)
            .ok_or(ExecutionError::Configuration)?;
        only(
            block,
            &[
                "method",
                "descriptor_file",
                "descriptor",
                "reflection",
                "request",
                "deadline_seconds",
                "connect_timeout_seconds",
                "keep_alive",
            ],
        )?;
        let method = block
            .get("method")
            .and_then(Value::as_str)
            .filter(|method| method_name(method))
            .ok_or(ExecutionError::Configuration)?
            .to_owned();
        let reflection = match block.get("reflection") {
            None => false,
            Some(Value::Bool(flag)) => *flag,
            Some(_) => return Err(ExecutionError::Configuration),
        };
        // Exactly one source of message types.
        let sources = [
            block.contains_key("descriptor_file") || block.contains_key("descriptor"),
            reflection,
        ];
        if sources.iter().filter(|named| **named).count() != 1
            || (block.contains_key("descriptor_file") && block.contains_key("descriptor"))
        {
            return Err(ExecutionError::Configuration);
        }
        let descriptor = match (block.get("descriptor"), block.get("descriptor_file")) {
            (Some(Value::String(encoded)), _) => {
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .map_err(|_| ExecutionError::Configuration)?;
                if bytes.is_empty() || bytes.len() > MAX_DESCRIPTOR_BYTES {
                    return Err(ExecutionError::Configuration);
                }
                Some(Arc::from(bytes))
            }
            (None, Some(Value::String(file))) if !file.is_empty() && file.len() <= 512 => None,
            (None, None) => None,
            _ => return Err(ExecutionError::Configuration),
        };
        let empty = Map::new();
        let request = match block.get("request") {
            None => &empty,
            Some(request) => request.as_object().ok_or(ExecutionError::Configuration)?,
        };
        only(request, &["message", "position_field"])?;
        let message = match request.get("message") {
            None => Node::Literal(Value::Object(Map::new())),
            Some(message @ Value::Object(_)) => Node::parse(message, 0)?,
            Some(_) => return Err(ExecutionError::Configuration),
        };
        let position_field = request
            .get("position_field")
            .map_or(Ok(Vec::new()), field_path)?;
        let start = streaming
            .get("position")
            .and_then(|position| position.get("start"))
            .and_then(Value::as_str)
            .map(Template::parse)
            .transpose()?;
        if start.is_some() && position_field.is_empty() {
            // A first position that nothing would send.
            return Err(ExecutionError::Configuration);
        }
        let keep_alive = match block.get("keep_alive") {
            None => None,
            Some(keep_alive) => {
                let keep_alive = keep_alive
                    .as_object()
                    .ok_or(ExecutionError::Configuration)?;
                only(keep_alive, &["interval_seconds", "timeout_seconds"])?;
                let interval = seconds(keep_alive, "interval_seconds", 1, 3_600)?
                    .ok_or(ExecutionError::Configuration)?;
                let timeout = seconds(keep_alive, "timeout_seconds", 1, 300)?
                    .unwrap_or(Duration::from_secs(DEFAULT_KEEP_ALIVE_TIMEOUT_SECONDS));
                Some((interval, timeout))
            }
        };
        Ok(Self {
            method,
            descriptor,
            reflection,
            message,
            position_field,
            start,
            deadline: seconds(block, "deadline_seconds", 1, 86_400)?,
            connect_timeout: seconds(block, "connect_timeout_seconds", 1, 300)?
                .unwrap_or(Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECONDS)),
            keep_alive,
        })
    }

    /// Where the call's message types come from, or an error while the descriptor file is not
    /// loaded.
    pub fn schema(&self) -> Result<GrpcSchema> {
        if self.reflection {
            Ok(GrpcSchema::Reflection)
        } else {
            self.descriptor
                .clone()
                .map(GrpcSchema::Descriptor)
                .ok_or(ExecutionError::Configuration)
        }
    }

    /// The request message: the manifest's template evaluated over `context`, with the
    /// resumption position at the declared field. `from` is the committed position; without
    /// one, `position.start` is sent, and without that the field is left out.
    pub(crate) fn request(&self, context: &Context<'_>, from: Option<&str>) -> Result<Value> {
        let mut message = self.message.render(context)?;
        let position = match from {
            Some(position) => Some(position.to_owned()),
            None => self
                .start
                .as_ref()
                .map(|start| start.render(context))
                .transpose()?
                .filter(|start| !start.is_empty()),
        };
        if let Some(position) = position
            && let Some((last, parents)) = self.position_field.split_last()
        {
            let mut at = &mut message;
            for key in parents {
                at = at
                    .as_object_mut()
                    .ok_or(ExecutionError::Configuration)?
                    .entry(key.clone())
                    .or_insert_with(|| Value::Object(Map::new()));
            }
            at.as_object_mut()
                .ok_or(ExecutionError::Configuration)?
                .insert(last.clone(), Value::String(position));
        }
        Ok(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use serde_json::json;

    fn block(value: Value) -> Map<String, Value> {
        value.as_object().cloned().unwrap_or_default()
    }

    fn streaming(grpc: Value) -> Map<String, Value> {
        block(json!({"position": {"field": ["seq"], "start": "0"}, "grpc": grpc}))
    }

    fn base() -> Value {
        json!({
            "method": "example.feed.v1.Feed/Subscribe",
            "descriptor": "AQID",
            "request": {"message": {"topic": "{{ config['topic'] }}", "limit": "{{ config['limit'] }}"}, "position_field": ["after"]}
        })
    }

    fn render(settings: &GrpcSettings, from: Option<&str>) -> Value {
        let config = block(json!({"topic": "t1", "limit": 7}));
        let empty = Map::new();
        let context = Context {
            config: &config,
            partition: &empty,
            interval: &empty,
            state: &empty,
            now: Utc::now(),
        };
        settings.request(&context, from).expect("request renders")
    }

    #[test]
    fn the_block_parses_with_its_defaults() {
        let settings = GrpcSettings::parse(&streaming(base())).expect("parses");
        assert_eq!(settings.method, "example.feed.v1.Feed/Subscribe");
        assert_eq!(settings.connect_timeout, Duration::from_secs(10));
        assert_eq!(settings.deadline, None);
        assert!(settings.keep_alive.is_none());
        assert!(matches!(settings.schema(), Ok(GrpcSchema::Descriptor(_))));
    }

    #[test]
    fn a_template_keeps_the_type_of_a_single_expression() {
        let settings = GrpcSettings::parse(&streaming(base())).expect("parses");
        assert_eq!(
            render(&settings, None),
            json!({"topic": "t1", "limit": 7, "after": "0"})
        );
    }

    #[test]
    fn the_committed_position_replaces_the_first_one() {
        let settings = GrpcSettings::parse(&streaming(base())).expect("parses");
        assert_eq!(
            render(&settings, Some("42")),
            json!({"topic": "t1", "limit": 7, "after": "42"})
        );
    }

    #[test]
    fn the_position_goes_into_a_nested_field() {
        let mut grpc = base();
        grpc["request"]["position_field"] = json!(["cursor", "after"]);
        let settings = GrpcSettings::parse(&streaming(grpc)).expect("parses");
        assert_eq!(render(&settings, Some("9"))["cursor"]["after"], json!("9"));
    }

    #[test]
    fn keep_alive_and_deadline_are_read() {
        let mut grpc = base();
        grpc["deadline_seconds"] = json!(30);
        grpc["keep_alive"] = json!({"interval_seconds": 5});
        let settings = GrpcSettings::parse(&streaming(grpc)).expect("parses");
        assert_eq!(settings.deadline, Some(Duration::from_secs(30)));
        assert_eq!(
            settings.keep_alive,
            Some((Duration::from_secs(5), Duration::from_secs(20)))
        );
    }

    #[test]
    fn exactly_one_source_of_message_types_is_required() {
        let mut both = base();
        both["reflection"] = json!(true);
        let mut neither = base();
        neither
            .as_object_mut()
            .expect("object")
            .remove("descriptor");
        for grpc in [both, neither] {
            assert!(GrpcSettings::parse(&streaming(grpc)).is_err());
        }
        let mut reflection = base();
        reflection
            .as_object_mut()
            .expect("object")
            .remove("descriptor");
        reflection["reflection"] = json!(true);
        let settings = GrpcSettings::parse(&streaming(reflection)).expect("parses");
        assert!(matches!(settings.schema(), Ok(GrpcSchema::Reflection)));
    }

    #[test]
    fn a_descriptor_file_not_yet_loaded_refuses_the_call() {
        let mut grpc = base();
        grpc.as_object_mut().expect("object").remove("descriptor");
        grpc["descriptor_file"] = json!("feed.pb");
        let settings = GrpcSettings::parse(&streaming(grpc)).expect("parses");
        assert!(settings.schema().is_err());
    }

    #[test]
    fn malformed_blocks_are_refused() {
        let cases = [
            ("method", json!("NoSlash")),
            ("method", json!("a.b/")),
            ("method", json!("a b/C")),
            ("deadline_seconds", json!(0)),
            ("connect_timeout_seconds", json!(301)),
            ("keep_alive", json!({"interval_seconds": 0})),
            ("keep_alive", json!({"timeout_seconds": 5})),
            ("descriptor", json!("not base64!")),
            ("unknown_key", json!(1)),
            ("request", json!({"message": "text"})),
            ("request", json!({"position_field": []})),
        ];
        for (key, value) in cases {
            let mut grpc = base();
            grpc[key] = value;
            assert!(
                GrpcSettings::parse(&streaming(grpc)).is_err(),
                "{key} should be refused"
            );
        }
    }

    #[test]
    fn a_start_position_needs_a_field_to_carry_it() {
        let mut grpc = base();
        grpc["request"] = json!({"message": {}});
        assert!(GrpcSettings::parse(&streaming(grpc)).is_err());
    }
}
