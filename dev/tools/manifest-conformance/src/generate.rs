//! Builds a connection and a destination document from a manifest's own spec, with dummy values,
//! so `runnel validate` can run on a real Airbyte manifest without hand edits. Required,
//! non-secret options get a plausible value; secret-looking options become secret references.
//! The first stream with a cursor (or else the first named stream) is selected.
use regex::Regex;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

const SECRET_KEY: &str =
    r"(?i)secret|password|token|private_key|api_key|apikey|credential|client_id";
const SECRET_KEY_READ: &str = r"(?i)secret|password|token|api_key|apikey|client_id";

/// Follow a `$ref` object or a `#/...` pointer string; a followed object notes the last segment of
/// the reference as `__ref`, which names a stream that has no `name` of its own.
fn resolve(manifest: &Value, node: &Value) -> Value {
    let mut node = node.clone();
    if let Some(reference) = node.get("$ref").and_then(Value::as_str).map(str::to_owned) {
        node = resolve(manifest, &Value::String(reference.clone()));
        if let Some(object) = node.as_object_mut() {
            let last = reference.rsplit('/').next().unwrap_or_default();
            object.insert("__ref".into(), last.into());
        }
    }
    while let Some(pointer) = node.as_str().and_then(|text| text.strip_prefix("#/")) {
        let mut current = Some(manifest);
        for key in pointer.split('/') {
            current = current.and_then(|value| value.get(key));
        }
        node = current.cloned().unwrap_or(Value::Null);
    }
    node
}

fn dummy(property: &Value) -> Value {
    coerce(property, raw_dummy(property))
}

/// A value of the type and the pattern the option declares: a number where the spec says text, a
/// one-item list where it says array, and text its pattern accepts.
fn coerce(property: &Value, value: Value) -> Value {
    match (property.get("type").and_then(Value::as_str), value) {
        (Some("string"), Value::Number(n)) => coerce(property, Value::String(n.to_string())),
        (Some("string"), Value::Bool(b)) => coerce(property, Value::String(b.to_string())),
        (Some("string"), Value::String(text)) => {
            let ok = property
                .get("pattern")
                .and_then(Value::as_str)
                .and_then(|p| Regex::new(p).ok())
                .is_none_or(|pattern| pattern.is_match(&text));
            if ok {
                Value::String(text)
            } else {
                json!(matching(property, &[]))
            }
        }
        (Some("integer"), Value::String(text)) => json!(text.parse::<i64>().unwrap_or(1)),
        (Some("number"), Value::String(text)) => json!(text.parse::<f64>().unwrap_or(1.0)),
        (Some("array"), value) if !value.is_array() => json!([value]),
        (_, value) => value,
    }
}

fn raw_dummy(property: &Value) -> Value {
    if let Some(first) = property.get("enum").and_then(|e| e.get(0)) {
        return first.clone();
    }
    if let Some(constant) = property.get("const") {
        return constant.clone();
    }
    if let Some(first) = property.get("examples").and_then(|e| e.get(0)) {
        // A spec often writes its example as a template (`YYYY-MM-DD`), which is not a value.
        if let Some(shape) = first.as_str().filter(|text| text.contains("YYYY")) {
            let date_time = property.get("format").and_then(Value::as_str) == Some("date-time");
            return json!(if shape.contains('T') || date_time {
                "2026-01-01T00:00:00Z"
            } else if shape.contains(':') {
                "2026-01-01 00:00:00"
            } else {
                "2026-01-01"
            });
        }
        return first.clone();
    }
    if let Some(default) = property.get("default") {
        return default.clone();
    }
    // A description that names the date shape the option takes.
    if let Some(text) = property.get("description").and_then(Value::as_str) {
        for (shape, value) in [("YYYYMMDD", "20260101"), ("YYYY-MM-DD", "2026-01-01")] {
            if text.contains(shape) {
                return json!(value);
            }
        }
    }
    match property.get("type").and_then(Value::as_str) {
        Some("integer" | "number") => json!(1),
        Some("boolean") => json!(true),
        Some("array") => json!([]),
        Some("object") => json!({}),
        _ => {
            let format = property
                .get("format")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let candidates: &[&str] = match format {
                "date" => &["2026-01-01"],
                "date-time" => &["2026-01-01T00:00:00Z"],
                f if f.contains("date") => &["2026-01-01T00:00:00Z", "2026-01-01"],
                _ => &["dummy"],
            };
            json!(matching(property, candidates))
        }
    }
}

/// The first candidate the property's `pattern` accepts, or the first one when it has none (or
/// none matches): the spec's own pattern says what a value looks like.
fn matching<'a>(property: &Value, candidates: &[&'a str]) -> &'a str {
    // Shapes real specs ask for, tried in order against the option's pattern.
    let extra = [
        "2026-01-01",
        "2026-01-01T00:00:00Z",
        "2026-01-01T00:00:00.000Z",
        "2026-01-01 00:00:00",
        "01-01-2026",
        "01/01/2026",
        "01/01/2026 00:00",
        "1700000000",
        "2000",
        "1000",
        "12345",
        // Keys that carry their kind in a prefix (Stripe-style, GoCardless-style).
        "sk_test_a1B2c3",
        "sandbox_a1B2c3",
        "live_a1B2c3",
        "dummy",
    ];
    let Some(pattern) = property
        .get("pattern")
        .and_then(Value::as_str)
        .and_then(|p| Regex::new(p).ok())
    else {
        return candidates.first().copied().unwrap_or("dummy");
    };
    candidates
        .iter()
        .chain(extra.iter())
        .find(|candidate| pattern.is_match(candidate))
        .copied()
        .unwrap_or_else(|| candidates.first().copied().unwrap_or("dummy"))
}

fn is_secret(property: &Value) -> bool {
    property
        .get("airbyte_secret")
        .is_some_and(|v| v.as_bool().unwrap_or(!v.is_null()))
}

fn required(branch: &Value) -> Vec<&str> {
    branch
        .get("required")
        .and_then(Value::as_array)
        .map(|names| names.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default()
}

/// An object option whose first `oneOf` branch holds `airbyte_secret` leaves (Airbyte's
/// `credentials`): the literal leaves go in `config`, each secret leaf becomes a dotted
/// `secrets` key, as Airbyte hydrates them by path.
fn nested_option(
    name: &str,
    key: &str,
    property: &Value,
    text: &str,
) -> Option<(Map<String, Value>, Map<String, Value>)> {
    let branch = property
        .get("oneOf")
        .and_then(|branches| branches.get(0))
        .unwrap_or(property);
    let leaves = branch.get("properties")?.as_object()?;
    if !leaves
        .values()
        .any(|leaf| leaf.is_object() && is_secret(leaf))
    {
        return None;
    }
    let required = required(branch);
    // A leaf the spec leaves optional is still supplied when the manifest reads it: a user who
    // connects the way the manifest authenticates sets it (lever-hiring's `client_secret`).
    // The manifest's own YAML may double its single quotes (`[''client_id'']`).
    let text = text.replace("''", "'");
    let read = |leaf_name: &str| {
        text.contains(&format!("['{leaf_name}']")) || text.contains(&format!("[\"{leaf_name}\"]"))
    };
    let (mut literals, mut secrets) = (Map::new(), Map::new());
    for (leaf_name, leaf) in leaves {
        if !leaf.is_object() {
            continue;
        }
        if is_secret(leaf) {
            if required.contains(&leaf_name.as_str()) || read(leaf_name) {
                secrets.insert(
                    format!("{key}.{leaf_name}"),
                    json!(format!(
                        "projects/runnel-corpus/secrets/{name}-{key}-{leaf_name}/versions/1"
                    )),
                );
            }
        } else if leaf.get("const").is_some()
            || required.contains(&leaf_name.as_str())
            || read(leaf_name)
        {
            literals.insert(leaf_name.clone(), dummy(leaf));
        }
    }
    Some((literals, secrets))
}

/// The part of a URL that names the host: what follows `://`, up to the first `/`; a URL with no
/// scheme written in front is all host until its first `/`.
fn authority(url: &str) -> String {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    rest.split('/').next().unwrap_or("").to_owned()
}

/// The value each secret reference of the connection resolves to in a smoke run: one the option's
/// own constraints accept (a pattern, a length, a format), so the run's second validation of the
/// resolved configuration against the spec has nothing to refuse. Keyed by the reference.
pub fn secret_values(manifest: &Value, connection: &Value) -> BTreeMap<String, String> {
    let spec = manifest
        .pointer("/spec/connection_specification")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let mut values = BTreeMap::new();
    let references = connection.get("secrets").and_then(Value::as_object);
    for (path, resource) in references.into_iter().flatten() {
        let Some(resource) = resource.as_str() else {
            continue;
        };
        let mut node = spec.clone();
        for part in path.split('.') {
            let next = node
                .get("properties")
                .and_then(|properties| properties.get(part))
                .cloned()
                .or_else(|| {
                    // The leaf of an `oneOf` branch.
                    node.get("oneOf")
                        .and_then(Value::as_array)
                        .and_then(|branches| {
                            branches.iter().find_map(|branch| {
                                branch.get("properties").and_then(|p| p.get(part)).cloned()
                            })
                        })
                })
                .unwrap_or_else(|| json!({}));
            node = next;
        }
        let value = match dummy(&node) {
            Value::String(text) => text,
            other => other.to_string(),
        };
        values.insert(resource.to_owned(), value);
    }
    // A secret that signs a JWT must be a private key of the algorithm's kind, or the signing
    // step ends the run before its first request. The keys are the repository's own test keys.
    let mut signing: Vec<(String, bool)> = Vec::new();
    jwt_signing_keys(manifest, &mut signing);
    for (key, rsa) in signing {
        if let Some(resource) = references
            .and_then(|references| references.get(&key))
            .and_then(Value::as_str)
        {
            let pem = if rsa { RSA_TEST_KEY } else { EC_P256_TEST_KEY };
            values.insert(resource.to_owned(), pem.to_owned());
        }
    }
    values
}

/// Private keys the signing tests of `runnel-core` already use: P-256 for `ES256`, RSA-2048 for the
/// `RS*` and `PS*` algorithms. Synthetic; they sign nothing real.
const EC_P256_TEST_KEY: &str =
    include_str!("../../../../runnel/core/tests/fixtures/jwt/jwt-ec-p256.plain.pem");
const RSA_TEST_KEY: &str =
    include_str!("../../../../runnel/core/tests/fixtures/jwt/jwt-rsa2048.plain.pem");

/// The config option each `JwtAuthenticator` signs with, read as `config['key']`, and whether its
/// algorithm needs an RSA key. Algorithms the test keys cannot serve (`HS*`, other curves) are left
/// out: a plain secret signs an `HS*` token, and the others stay as they were.
fn jwt_signing_keys(node: &Value, out: &mut Vec<(String, bool)>) {
    match node {
        Value::Object(object) => {
            if object.get("type").and_then(Value::as_str) == Some("JwtAuthenticator") {
                let algorithm = object
                    .get("algorithm")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let rsa = algorithm.starts_with("RS") || algorithm.starts_with("PS");
                let signing = rsa || algorithm == "ES256";
                let key = object
                    .get("secret_key")
                    .and_then(Value::as_str)
                    .and_then(|text| {
                        Regex::new(r#"config\[\s*['"]([^'"]+)['"]\s*\]"#)
                            .ok()
                            .and_then(|re| re.captures(text).map(|found| found[1].to_owned()))
                    });
                if let (true, Some(key)) = (signing, key) {
                    out.push((key, rsa));
                }
            }
            object
                .values()
                .for_each(|child| jwt_signing_keys(child, out));
        }
        Value::Array(items) => items.iter().for_each(|item| jwt_signing_keys(item, out)),
        _ => {}
    }
}

/// Every `path`, `url`, `url_base` or `url_path` string the manifest holds; with `hosts_only`, only
/// the `url` and `url_base` ones, which name the host.
fn url_values(node: &Value, out: &mut Vec<String>, hosts_only: bool) {
    match node {
        Value::Object(object) => {
            for (key, value) in object {
                let wanted: &[&str] = if hosts_only {
                    &["url", "url_base"]
                } else {
                    &["path", "url", "url_base", "url_path"]
                };
                match value {
                    Value::String(text) if wanted.contains(&key.as_str()) => {
                        out.push(if hosts_only {
                            authority(text)
                        } else {
                            text.clone()
                        });
                    }
                    other => url_values(other, out, hosts_only),
                }
            }
        }
        Value::Array(items) => items
            .iter()
            .for_each(|item| url_values(item, out, hosts_only)),
        _ => {}
    }
}

fn reads_key(text: &str, key: &str) -> bool {
    text.contains(&format!("config['{key}']"))
        || text.contains(&format!("config[\"{key}\"]"))
        || text.contains(&format!("config.get('{key}')"))
        || text.contains(&format!("config.{key}"))
}

/// Whether every read of the key has a fallback after it (`config['k'] or ...`,
/// `config.get('k') or ...`): the author expects it absent, so a dummy would be a value no user
/// gives (dust and claude read an optional `end_date` that way).
fn read_only_with_fallback(text: &str, key: &str) -> bool {
    let key = regex::escape(key);
    let read = format!(r#"config(?:\['{key}'\]|\["{key}"\]|\.get\('{key}'\))"#);
    let reads = regex::Regex::new(&read).map_or(0, |re| re.find_iter(text).count());
    let fallbacks =
        regex::Regex::new(&format!(r"{read}\s+or\s")).map_or(0, |re| re.find_iter(text).count());
    reads > 0 && reads == fallbacks
}

/// Whether an option is named like a date or a moment (`start_date`, `updated_since`).
fn date_like(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    ["date", "time", "since"]
        .iter()
        .any(|word| key.contains(word))
}

/// 2026-01-01 00:00:00 UTC written in the first `datetime_format` the manifest declares, the way a
/// user would type the option; the ISO form with a `Z` when it declares none.
fn date_in_manifest_format(text: &str) -> String {
    let format = regex::Regex::new(r#"datetime_format:\s*["']?([^"'\n]+?)["']?\s*\n"#)
        .ok()
        .and_then(|re| re.captures(text).map(|found| found[1].to_owned()))
        .filter(|format| format.contains('%'))
        .unwrap_or_else(|| "%Y-%m-%dT%H:%M:%SZ".to_owned());
    [
        ("%Y", "2026"),
        ("%m", "01"),
        ("%d", "01"),
        ("%H", "00"),
        ("%M", "00"),
        ("%S", "00"),
        ("%f", "000000"),
        ("%z", "+0000"),
        ("%s", "1767225600"),
    ]
    .iter()
    .fold(format, |text, (specifier, value)| {
        text.replace(specifier, value)
    })
}

/// A numeric option named like a date, when the manifest writes its dates as epoch seconds: a
/// recent epoch value. The spec's own example is often decades old, and a one-day step from it
/// overruns the request budget before the first request.
fn numeric_date(property: &Value, key: &str, text: &str) -> Option<Value> {
    let numeric = matches!(
        property.get("type").and_then(Value::as_str),
        Some("integer" | "number")
    );
    (numeric && date_like(key))
        .then(|| date_in_manifest_format(text).parse::<i64>().ok())
        .flatten()
        .map(Value::from)
}

pub struct Documents {
    pub connection: Value,
    pub destination: Value,
}

/// Build the block-form Connection document that `runnel validate --connection` reads.
///
/// The `source` block names the manifest id (resolved to `<bundle>/manifests/<id>/manifest.yaml`)
/// and holds `config` and `secrets`. The `destination` block names the compiled destination
/// manifest id and holds its adapter settings under `config`. Connection-owned output fields live
/// in `output`. Runnel composes the blocks back into the values of `documents`, so the smoke run,
/// which loads those values in process, reads the same configuration the CLI validated.
pub fn connection_document(name: &str, documents: &Documents) -> Value {
    const SOURCE_FIELDS: &[&str] = &["config", "secrets"];
    const OUTPUT_FIELDS: &[&str] = &["write_mode", "schema", "prefix"];
    let mut connection = Map::new();
    connection.insert("api_version".into(), json!("runnel/v1"));
    connection.insert("kind".into(), json!("connection"));
    let mut source = Map::new();
    source.insert("manifest".into(), json!(name));
    let mut destination = Map::new();
    let mut destination_config = Map::new();
    let mut output = Map::new();
    for (key, value) in documents.connection.as_object().into_iter().flatten() {
        if SOURCE_FIELDS.contains(&key.as_str()) {
            source.insert(key.clone(), value.clone());
        } else {
            connection.insert(key.clone(), value.clone());
        }
    }
    for (key, value) in documents.destination.as_object().into_iter().flatten() {
        if OUTPUT_FIELDS.contains(&key.as_str()) {
            output.insert(key.clone(), value.clone());
        } else if key == "type" {
            destination.insert("manifest".into(), value.clone());
        } else {
            destination_config.insert(key.clone(), value.clone());
        }
    }
    if !destination_config.is_empty() {
        destination.insert("config".into(), Value::Object(destination_config));
    }
    connection.insert("source".into(), Value::Object(source));
    connection.insert("destination".into(), Value::Object(destination));
    connection.insert("output".into(), Value::Object(output));
    Value::Object(connection)
}

/// The connection and destination documents for one manifest; `text` is the manifest's source
/// text with its backslashes removed, which the by-key reads are matched against.
#[cfg(test)]
pub fn documents(name: &str, manifest: &Value, text: &str) -> Documents {
    documents_for(name, manifest, text, None)
}

/// The declared streams that have a name, with whether each has an incremental cursor, in manifest
/// order. The names are the ones the loader reports for a stream that is left out.
pub fn named_streams(manifest: &Value) -> Vec<(String, bool)> {
    manifest
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|stream| resolve(manifest, stream))
        .filter(Value::is_object)
        .filter_map(|stream| {
            let name = stream_name(&stream)?;
            let incremental = stream
                .get("incremental_sync")
                .is_some_and(|value| !value.is_null());
            Some((name, incremental))
        })
        .collect()
}

fn stream_name(stream: &Value) -> Option<String> {
    stream
        .get("name")
        .or_else(|| stream.get("$parameters").and_then(|p| p.get("name")))
        .or_else(|| stream.get("__ref"))
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// [`documents`], selecting only among the streams in `allowed` when it is given: the streams the
/// loader keeps from a manifest with Custom components.
pub fn documents_for(
    name: &str,
    manifest: &Value,
    text: &str,
    allowed: Option<&std::collections::BTreeSet<String>>,
) -> Documents {
    let streams: Vec<Value> = manifest
        .get("streams")
        .and_then(Value::as_array)
        .map(|streams| {
            streams
                .iter()
                .map(|s| resolve(manifest, s))
                .filter(Value::is_object)
                .filter(|s| {
                    allowed
                        .is_none_or(|allowed| stream_name(s).is_some_and(|n| allowed.contains(&n)))
                })
                .collect()
        })
        .unwrap_or_default();
    let chosen = streams
        .iter()
        .find(|s| {
            stream_name(s).is_some() && s.get("incremental_sync").is_some_and(|v| !v.is_null())
        })
        .or_else(|| streams.iter().find(|s| stream_name(s).is_some()));
    let incremental =
        chosen.is_some_and(|s| s.get("incremental_sync").is_some_and(|v| !v.is_null()));
    let empty = json!({});
    let spec = manifest
        .get("spec")
        .and_then(|s| s.get("connection_specification"))
        .unwrap_or(&empty);
    let properties: Map<String, Value> = spec
        .get("properties")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let text = text.replace('\\', "");
    let (mut config, mut secrets) = (Map::new(), Map::new());
    let mut urls = Vec::new();
    url_values(manifest, &mut urls, false);
    let mut hosts = Vec::new();
    url_values(manifest, &mut hosts, true);
    let secret_key = Regex::new(SECRET_KEY).expect("static pattern");
    let secret_key_read = Regex::new(SECRET_KEY_READ).expect("static pattern");
    let address_key = Regex::new(r"(?i)(endpoint|url)\z").expect("static pattern");
    let host_key =
        Regex::new(r"(?i)\A(host|url|base_url|api_url|server|endpoint)\z").expect("static pattern");
    let secret_ref = |key: &str| {
        json!(format!(
            "projects/runnel-corpus/secrets/{name}-{key}/versions/1"
        ))
    };

    // A credentials object is always supplied, whether or not the spec requires it.
    let credential_options: Vec<&str> = properties
        .iter()
        .filter(|(key, property)| {
            property.is_object() && nested_option(name, key, property, &text).is_some()
        })
        .map(|(key, _)| key.as_str())
        .collect();
    let mut keys: Vec<&str> = required(spec);
    for key in credential_options {
        if !keys.contains(&key) {
            keys.push(key);
        }
    }
    for key in keys {
        let property = properties.get(key).cloned().unwrap_or_else(|| json!({}));
        if let Some((literals, nested)) = nested_option(name, key, &property, &text) {
            config.insert(key.into(), Value::Object(literals));
            secrets.extend(nested);
            continue;
        }
        // A value that builds a URL or a path is an identifier, not a credential Runnel can place
        // there, and an option named `*_endpoint` or `*_url` is an address, not a token.
        let read_in = |texts: &[String]| {
            texts.iter().any(|u| {
                u.contains(&format!("config['{key}']")) || u.contains(&format!("config[\"{key}\"]"))
            })
        };
        let address = address_key.is_match(key) || read_in(&urls);
        // The spec's own `airbyte_secret` makes a value a secret even in a path (the owner allowed
        // it there); in the host of `url` or `url_base` it stays an identifier.
        let secret_in_path = is_secret(&property) && !address_key.is_match(key) && !read_in(&hosts);
        if secret_in_path || (!address && (is_secret(&property) || secret_key.is_match(key))) {
            secrets.insert(key.into(), secret_ref(key));
            continue;
        }
        let plain_string = property.get("type").and_then(Value::as_str) == Some("string")
            && property.get("enum").is_none();
        let value = if host_key.is_match(key) && plain_string {
            json!("https://example.invalid")
        } else if let Some(epoch) = numeric_date(&property, key, &text) {
            epoch
        } else {
            dummy(&property)
        };
        config.insert(key.into(), value);
    }
    // The platform fills a plain option's `default` into the config as well.
    for (key, property) in &properties {
        let plain = property
            .get("default")
            .filter(|d| d.is_string() || d.is_number() || d.is_boolean());
        if let Some(default) = plain
            && !config.contains_key(key)
            && !secrets.contains_key(key)
            && !is_secret(property)
            && !secret_key.is_match(key)
        {
            config.insert(key.clone(), default.clone());
        }
    }
    // The platform fills an object option's `default` into the config.
    for (key, property) in &properties {
        if config.contains_key(key) || secrets.contains_key(key) {
            continue;
        }
        let Some(default) = property.get("default").filter(|d| d.is_object()) else {
            continue;
        };
        let mut value = default.clone();
        if let Some(inner) = default.get("properties").and_then(Value::as_object) {
            value = Value::Object(
                inner
                    .iter()
                    .map(|(k, v)| {
                        (
                            k.clone(),
                            v.get("const").cloned().unwrap_or_else(|| dummy(v)),
                        )
                    })
                    .collect(),
            );
        } else if let Some(object) = default.as_object() {
            value = Value::Object(
                object
                    .iter()
                    .map(|(k, v)| {
                        (
                            k.clone(),
                            v.get("const")
                                .filter(|_| v.is_object())
                                .cloned()
                                .unwrap_or_else(|| v.clone()),
                        )
                    })
                    .collect(),
            );
        }
        config.insert(key.clone(), value);
    }
    let is_string = |p: &Value| p.get("type").and_then(Value::as_str) == Some("string");
    // An optional credential the manifest reads by key is a reference too.
    for (key, property) in &properties {
        if config.contains_key(key)
            || secrets.contains_key(key)
            || !property.is_object()
            || !is_string(property)
        {
            continue;
        }
        if (is_secret(property) || secret_key_read.is_match(key)) && reads_key(&text, key) {
            secrets.insert(key.clone(), secret_ref(key));
        }
    }
    // An optional array option the manifest reads by key gets one plausible element.
    for (key, property) in &properties {
        if config.contains_key(key)
            || secrets.contains_key(key)
            || !property.is_object()
            || is_secret(property)
        {
            continue;
        }
        if property.get("type").and_then(Value::as_str) == Some("array")
            && reads_key(&text, key)
            && !text.contains(&format!("config.{key}"))
        {
            config.insert(
                key.clone(),
                json!([dummy(property.get("items").unwrap_or(&empty))]),
            );
        }
    }
    // A scalar option's `default`, or a comma list for a string with none (bamboo-hr splits one).
    for (key, property) in &properties {
        if config.contains_key(key) || secrets.contains_key(key) || !property.is_object() {
            continue;
        }
        let scalar = matches!(
            property.get("type").and_then(Value::as_str),
            Some("boolean" | "integer" | "number" | "string" | "array")
        );
        if !scalar
            || is_secret(property)
            || property.get("enum").is_some()
            || !reads_key(&text, key)
            || (property.get("default").is_none() && read_only_with_fallback(&text, key))
        {
            continue;
        }
        // A number or a flag with no default is supplied only when the manifest indexes it
        // (`config['k']`), which fails when the key is missing.
        let strict = text.contains(&format!("config.{key}"))
            || text.contains(&format!("config['{key}']"))
            || text.contains(&format!("config[\"{key}\"]"));
        if property.get("default").is_none() && !is_string(property) && !strict {
            continue;
        }
        let value = match property.get("default") {
            Some(default) => coerce(property, default.clone()),
            None if !is_string(property) => {
                numeric_date(property, key, &text).unwrap_or_else(|| dummy(property))
            }
            None if ["pattern", "format", "examples"]
                .iter()
                .any(|k| property.get(k).is_some()) =>
            {
                dummy(property)
            }
            None if date_like(key) => json!(date_in_manifest_format(&text)),
            // An option that names an endpoint or URL holds one.
            None if ["endpoint", "url", "uri"]
                .iter()
                .any(|word| key.contains(word)) =>
            {
                json!("https://example.com/path")
            }
            // A host or domain an option names is spliced into a URL: a plain host reads as one.
            None if ["host", "domain"].iter().any(|word| key.contains(word)) => {
                json!("example.com")
            }
            None => json!("a,b"),
        };
        config.insert(key.clone(), value);
    }
    // An object option that is one of several shapes takes the first shape, filled by its
    // properties.
    for (key, property) in &properties {
        let Some(first) = property
            .get("oneOf")
            .and_then(|variants| variants.get(0))
            .and_then(|variant| variant.get("properties"))
            .and_then(Value::as_object)
        else {
            continue;
        };
        if config
            .get(key)
            .is_some_and(|v| v.as_object().is_none_or(|o| !o.is_empty()))
        {
            continue;
        }
        let value = first
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    v.get("const").cloned().unwrap_or_else(|| dummy(v)),
                )
            })
            .collect();
        config.insert(key.clone(), Value::Object(value));
    }
    // Whatever filled a leaf, it takes the type of the option and the constant it declares.
    // A filler text where the option names a URL or a host reads as one.
    for (key, value) in &mut config {
        if value
            .as_str()
            .is_some_and(|text| text == "dummy" || text == "a,b")
        {
            let name = key.to_ascii_lowercase();
            if ["endpoint", "url", "uri"]
                .iter()
                .any(|word| name.contains(word))
            {
                *value = json!("https://example.com/path");
            } else if ["host", "domain"].iter().any(|word| name.contains(word)) {
                *value = json!("example.com");
            }
        }
    }
    for (key, value) in &mut config {
        if let Some(property) = properties.get(key).filter(|p| p.is_object()) {
            *value = match property.get("const") {
                Some(constant) => constant.clone(),
                None => coerce(property, value.clone()),
            };
        }
    }
    let mut connection = json!({
        "id": name,
        "streams": [{
            "name": chosen.and_then(stream_name).unwrap_or_else(|| "UNKNOWN".into()),
            "sync_mode": if incremental { "incremental" } else { "full_refresh" },
        }],
        "config": config,
    });
    if !secrets.is_empty() {
        connection["secrets"] = Value::Object(secrets);
    }
    Documents {
        connection,
        destination: json!({
            "type": "gcs", "bucket": "runnel-fixture", "prefix": format!("c/{name}"),
            "format": "avro", "write_mode": "append",
            "schema": {"type": "object", "additionalProperties": true},
        }),
    }
}

/// The JSON pointer of the first option of the generated `config` that its own spec refuses (a
/// wrong type, a value outside an enum or a range, a pattern that does not match), or `None`. A
/// missing required option is not reported: a secret option is supplied as a reference, not as a
/// value, so the schema cannot see it. The value itself is never returned.
pub fn config_problem(manifest: &Value, connection: &Value) -> Option<String> {
    let schema = manifest.get("spec")?.get("connection_specification")?;
    // As the CDK does: no format checker, `format` is a hint.
    let validator = jsonschema::options()
        .should_validate_formats(false)
        .build(schema)
        .ok()?;
    let config = connection.get("config")?;
    let secret_keys: Vec<&str> = connection
        .get("secrets")
        .and_then(Value::as_object)
        .map(|refs| refs.keys().filter_map(|k| k.split('.').next()).collect())
        .unwrap_or_default();
    validator.iter_errors(config).find_map(|error| {
        if matches!(
            error.kind(),
            jsonschema::error::ValidationErrorKind::Required { .. }
        ) {
            return None;
        }
        let pointer = error.instance_path().to_string();
        let first = pointer
            .trim_start_matches('/')
            .split('/')
            .next()
            .unwrap_or_default();
        if std::env::var_os("FIXTURE_DEBUG").is_some() {
            eprintln!(
                "{pointer}: {} -> {error}",
                config
                    .pointer(&pointer)
                    .map(ToString::to_string)
                    .unwrap_or_default()
            );
        }
        (!secret_keys.contains(&first)).then_some(pointer)
    })
}

/// The constraints of the option a pointer names, for local triage: type, format, pattern, enum,
/// range and default, without the free text.
pub fn spec_fragment(manifest: &Value, pointer: &str) -> String {
    let mut node = manifest
        .get("spec")
        .and_then(|s| s.get("connection_specification"))
        .cloned()
        .unwrap_or(Value::Null);
    for part in pointer.trim_start_matches('/').split('/') {
        let next = node
            .get("properties")
            .and_then(|p| p.get(part))
            .or_else(|| node.get("items").filter(|_| part.parse::<usize>().is_ok()))
            .or_else(|| {
                node.get("oneOf")
                    .and_then(Value::as_array)
                    .and_then(|branches| {
                        branches.iter().find_map(|b| b.get("properties")?.get(part))
                    })
            })
            .cloned();
        node = next.unwrap_or(Value::Null);
    }
    let keep = [
        "type",
        "format",
        "pattern",
        "enum",
        "const",
        "minimum",
        "maximum",
        "minLength",
        "maxLength",
        "default",
        "items",
        "minItems",
        "maxItems",
        "examples",
        "airbyte_secret",
    ];
    let subset: serde_json::Map<String, Value> = node
        .as_object()
        .map(|o| {
            o.iter()
                .filter(|(k, _)| keep.contains(&k.as_str()))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        })
        .unwrap_or_default();
    Value::Object(subset)
        .to_string()
        .chars()
        .take(300)
        .collect()
}
#[cfg(test)]
#[path = "../tests/unit/generate/tests.rs"]
mod tests;
