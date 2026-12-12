//! XML response decoding into the JSON shape manifests read.
use super::*;

pub(super) struct XmlNode {
    name: String,
    attributes: serde_json::Map<String, Value>,
    children: serde_json::Map<String, Value>,
    text: String,
}

pub(super) const MAX_XML_DEPTH: usize = 256;

impl XmlNode {
    fn finish(self) -> Value {
        if self.attributes.is_empty() && self.children.is_empty() {
            let text = self.text.trim();
            return if text.is_empty() {
                Value::Null
            } else {
                Value::String(text.to_owned())
            };
        }
        let mut value = self.attributes;
        value.extend(self.children);
        let text = self.text.trim();
        if !text.is_empty() {
            value.insert("#text".into(), Value::String(text.to_owned()));
        }
        Value::Object(value)
    }
}

pub(super) fn xml_name(bytes: &[u8]) -> Result<String> {
    let name = std::str::from_utf8(bytes).map_err(|_| ExecutionError::Response)?;
    let mut characters = name.chars();
    if !characters.next().is_some_and(xml_name_start)
        || characters.any(|character| !xml_name_char(character))
    {
        return Err(ExecutionError::Response);
    }
    if name.contains(':') {
        return Err(ExecutionError::Unsupported);
    }
    Ok(name.to_owned())
}

pub(super) fn xml_name_start(character: char) -> bool {
    matches!(character,
        'A'..='Z' | '_' | 'a'..='z'
        | '\u{00C0}'..='\u{00D6}' | '\u{00D8}'..='\u{00F6}'
        | '\u{00F8}'..='\u{02FF}' | '\u{0370}'..='\u{037D}'
        | '\u{037F}'..='\u{1FFF}' | '\u{200C}'..='\u{200D}'
        | '\u{2070}'..='\u{218F}' | '\u{2C00}'..='\u{2FEF}'
        | '\u{3001}'..='\u{D7FF}' | '\u{F900}'..='\u{FDCF}'
        | '\u{FDF0}'..='\u{FFFD}' | '\u{10000}'..='\u{EFFFF}')
}

pub(super) fn xml_name_char(character: char) -> bool {
    xml_name_start(character)
        || matches!(character,
            '-' | '.' | '0'..='9' | '\u{00B7}'
            | '\u{0300}'..='\u{036F}' | '\u{203F}'..='\u{2040}')
}

pub(super) fn xml_node(
    start: &quick_xml::events::BytesStart<'_>,
    decoder: quick_xml::encoding::Decoder,
) -> Result<XmlNode> {
    let name = xml_name(start.name().as_ref())?;
    let mut attributes = serde_json::Map::new();
    for attribute in start.attributes().with_checks(true) {
        let attribute = attribute.map_err(|_| ExecutionError::Response)?;
        let key = xml_name(attribute.key.as_ref())?;
        if key == "xmlns" {
            return Err(ExecutionError::Unsupported);
        }
        let value = attribute
            .decoded_and_normalized_value(quick_xml::XmlVersion::Implicit1_0, decoder)
            .map_err(|_| ExecutionError::Response)?;
        if attributes
            .insert(format!("@{key}"), Value::String(value.into_owned()))
            .is_some()
        {
            return Err(ExecutionError::Response);
        }
    }
    Ok(XmlNode {
        name,
        attributes,
        children: serde_json::Map::new(),
        text: String::new(),
    })
}

pub(super) fn xml_child(parent: &mut XmlNode, name: String, value: Value) {
    match parent.children.remove(&name) {
        None => {
            parent.children.insert(name, value);
        }
        Some(Value::Array(mut values)) => {
            values.push(value);
            parent.children.insert(name, Value::Array(values));
        }
        Some(previous) => {
            parent
                .children
                .insert(name, Value::Array(vec![previous, value]));
        }
    }
}

pub(super) fn decode_xml(body: &[u8]) -> Result<Value> {
    use quick_xml::events::Event;
    let mut reader = quick_xml::Reader::from_reader(body);
    let mut stack: Vec<XmlNode> = Vec::new();
    let mut root: Option<(String, Value)> = None;
    let mut seen_event = false;
    loop {
        let event = reader.read_event().map_err(|_| ExecutionError::Response)?;
        if matches!(&event, Event::Decl(_)) {
            if seen_event {
                return Err(ExecutionError::Response);
            }
            seen_event = true;
        } else if !matches!(&event, Event::Eof) {
            seen_event = true;
        }
        match event {
            Event::Start(start) => {
                if stack.len() >= MAX_XML_DEPTH {
                    return Err(ExecutionError::Budget);
                }
                stack.push(xml_node(&start, reader.decoder())?);
            }
            Event::Empty(start) => {
                if stack.len() >= MAX_XML_DEPTH {
                    return Err(ExecutionError::Budget);
                }
                let node = xml_node(&start, reader.decoder())?;
                let name = node.name.clone();
                let value = node.finish();
                if let Some(parent) = stack.last_mut() {
                    xml_child(parent, name, value);
                } else if root.replace((name, value)).is_some() {
                    return Err(ExecutionError::Response);
                }
            }
            Event::End(end) => {
                let node = stack.pop().ok_or(ExecutionError::Response)?;
                // A well-formed XML document must close the element that was
                // opened at this depth. Without this check `<a></b>` could be
                // accepted and silently mapped as an `a` record.
                if node.name.as_bytes() != end.name().as_ref() {
                    return Err(ExecutionError::Response);
                }
                let name = node.name.clone();
                let value = node.finish();
                if let Some(parent) = stack.last_mut() {
                    xml_child(parent, name, value);
                } else if root.replace((name, value)).is_some() {
                    return Err(ExecutionError::Response);
                }
            }
            Event::Text(text) => {
                if let Some(node) = stack.last_mut() {
                    let decoded = text
                        .xml_content(quick_xml::XmlVersion::Implicit1_0)
                        .map_err(|_| ExecutionError::Response)?;
                    let text = quick_xml::escape::unescape(&decoded)
                        .map_err(|_| ExecutionError::Response)?;
                    node.text.push_str(&text);
                } else if !text
                    .xml_content(quick_xml::XmlVersion::Implicit1_0)
                    .map_err(|_| ExecutionError::Response)?
                    .trim()
                    .is_empty()
                {
                    return Err(ExecutionError::Response);
                }
            }
            Event::CData(text) => {
                if let Some(node) = stack.last_mut() {
                    node.text.push_str(
                        &text
                            .xml_content(quick_xml::XmlVersion::Implicit1_0)
                            .map_err(|_| ExecutionError::Response)?,
                    );
                } else {
                    return Err(ExecutionError::Response);
                }
            }
            Event::GeneralRef(reference) => {
                let text = match reference
                    .resolve_char_ref()
                    .map_err(|_| ExecutionError::Response)?
                {
                    Some(character) => character,
                    None => match reference
                        .decode()
                        .map_err(|_| ExecutionError::Response)?
                        .as_ref()
                    {
                        "amp" => '&',
                        "lt" => '<',
                        "gt" => '>',
                        "quot" => '"',
                        "apos" => '\'',
                        _ => return Err(ExecutionError::Unsupported),
                    },
                };
                if let Some(node) = stack.last_mut() {
                    node.text.push(text);
                } else {
                    return Err(ExecutionError::Response);
                }
            }
            Event::DocType(_) => return Err(ExecutionError::Unsupported),
            Event::Eof => break,
            Event::Decl(_) | Event::Comment(_) | Event::PI(_) => {}
        }
    }
    if !stack.is_empty() {
        return Err(ExecutionError::Response);
    }
    let (name, value) = root.ok_or(ExecutionError::Response)?;
    Ok(Value::Object(serde_json::Map::from_iter([(name, value)])))
}
