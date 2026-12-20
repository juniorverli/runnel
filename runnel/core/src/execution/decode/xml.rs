//! XML response decoding into the JSON shape manifests read.
use super::*;
use std::collections::{HashMap, hash_map::Entry};

/// What the `xml` decoder does with a namespace prefix or a namespace declaration.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(in crate::execution) enum XmlNamespaces {
    /// A prefixed name or an `xmlns` attribute refuses the body: the decoder reads documents
    /// without namespaces only. This is the default, and what the decoder did before the mode
    /// existed.
    #[default]
    Refuse,
    /// The prefix is dropped from every element and attribute name and the `xmlns` and
    /// `xmlns:prefix` attributes are not read, so `<s:Item s:id="1">` is the record `Item` with
    /// the field `@id`. Two names that the drop makes equal refuse the body with
    /// `RNL-EXECUTION-XML-NAME-COLLISION`.
    Strip,
    /// Names are kept as written, `s:Item` and `@s:id`, and the declarations are read as the
    /// attributes `@xmlns` and `@xmlns:s`.
    Keep,
}

impl XmlNamespaces {
    /// The mode a manifest names, `None` for a word that is not one.
    pub(in crate::execution) fn parse(word: &str) -> Option<Self> {
        match word {
            "refuse" => Some(Self::Refuse),
            "strip" => Some(Self::Strip),
            "keep" => Some(Self::Keep),
            _ => None,
        }
    }
}

pub(super) struct XmlNode {
    /// The name the element has in the output.
    name: String,
    /// The name the element has in the document, which its end tag repeats.
    qualified: String,
    attributes: serde_json::Map<String, Value>,
    children: serde_json::Map<String, Value>,
    /// For each name in `children`, the written name of the first child that took it. Kept
    /// only when prefixes are stripped, to tell a repeated element from two that collide.
    written: HashMap<String, String>,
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

/// A name without a colon: the whole of an unprefixed name, or one side of a prefixed one.
fn xml_ncname(part: &str) -> bool {
    let mut characters = part.chars();
    characters.next().is_some_and(xml_name_start) && characters.all(xml_name_char)
}

/// The name as written and the name it has in the output, under `mode`. `Refuse` reads a name
/// as `xml_name` does, so that mode refuses what it always refused.
fn xml_names(bytes: &[u8], mode: XmlNamespaces) -> Result<(String, String)> {
    if mode == XmlNamespaces::Refuse {
        let name = xml_name(bytes)?;
        return Ok((name.clone(), name));
    }
    let written = std::str::from_utf8(bytes).map_err(|_| ExecutionError::Response)?;
    let (prefix, local) = match written.split_once(':') {
        Some((prefix, local)) => (Some(prefix), local),
        None => (None, written),
    };
    // A second colon is not a name character, so `a:b:c` fails the check of its local part.
    if !xml_ncname(local) || prefix.is_some_and(|prefix| !xml_ncname(prefix)) {
        return Err(ExecutionError::Response);
    }
    let output = if mode == XmlNamespaces::Strip {
        local
    } else {
        written
    };
    Ok((written.to_owned(), output.to_owned()))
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
    mode: XmlNamespaces,
) -> Result<XmlNode> {
    let (qualified, name) = xml_names(start.name().as_ref(), mode)?;
    let mut attributes = serde_json::Map::new();
    for attribute in start.attributes().with_checks(true) {
        let attribute = attribute.map_err(|_| ExecutionError::Response)?;
        let (written, key) = xml_names(attribute.key.as_ref(), mode)?;
        match mode {
            XmlNamespaces::Refuse if key == "xmlns" => return Err(ExecutionError::Unsupported),
            // A declaration binds a prefix; with the prefixes gone it has nothing to say.
            XmlNamespaces::Strip if written == "xmlns" || written.starts_with("xmlns:") => {
                continue;
            }
            _ => {}
        }
        let value = attribute
            .decoded_and_normalized_value(quick_xml::XmlVersion::Implicit1_0, decoder)
            .map_err(|_| ExecutionError::Response)?;
        if attributes
            .insert(format!("@{key}"), Value::String(value.into_owned()))
            .is_some()
        {
            // The reader refuses a name written twice, so under `Strip` this is two names
            // that the drop of their prefixes made one.
            return Err(if mode == XmlNamespaces::Strip {
                ExecutionError::XmlNameCollision
            } else {
                ExecutionError::Response
            });
        }
    }
    Ok(XmlNode {
        name,
        qualified,
        attributes,
        children: serde_json::Map::new(),
        written: HashMap::new(),
        text: String::new(),
    })
}

/// Adds a finished element to its parent. `written` is the name the element has in the
/// document: under `Strip` a child whose output name is taken by a child written otherwise
/// (`a:item` beside `b:item` or `item`) refuses the body instead of joining its array.
pub(super) fn xml_child(
    parent: &mut XmlNode,
    name: String,
    written: String,
    value: Value,
    mode: XmlNamespaces,
) -> Result<()> {
    if mode == XmlNamespaces::Strip {
        match parent.written.entry(name.clone()) {
            Entry::Occupied(first) if *first.get() != written => {
                return Err(ExecutionError::XmlNameCollision);
            }
            Entry::Occupied(_) => {}
            Entry::Vacant(slot) => {
                slot.insert(written);
            }
        }
    }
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
    Ok(())
}

pub(super) fn decode_xml(body: &[u8], mode: XmlNamespaces) -> Result<Value> {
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
                stack.push(xml_node(&start, reader.decoder(), mode)?);
            }
            Event::Empty(start) => {
                if stack.len() >= MAX_XML_DEPTH {
                    return Err(ExecutionError::Budget);
                }
                let node = xml_node(&start, reader.decoder(), mode)?;
                let name = node.name.clone();
                let written = node.qualified.clone();
                let value = node.finish();
                if let Some(parent) = stack.last_mut() {
                    xml_child(parent, name, written, value, mode)?;
                } else if root.replace((name, value)).is_some() {
                    return Err(ExecutionError::Response);
                }
            }
            Event::End(end) => {
                let node = stack.pop().ok_or(ExecutionError::Response)?;
                // A well-formed XML document must close the element that was
                // opened at this depth. Without this check `<a></b>` could be
                // accepted and silently mapped as an `a` record.
                if node.qualified.as_bytes() != end.name().as_ref() {
                    return Err(ExecutionError::Response);
                }
                let name = node.name.clone();
                let written = node.qualified.clone();
                let value = node.finish();
                if let Some(parent) = stack.last_mut() {
                    xml_child(parent, name, written, value, mode)?;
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
