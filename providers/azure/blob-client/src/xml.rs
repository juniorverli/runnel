//! Reading the XML the Blob service returns (listings and error bodies), and writing a block list.
//! The reader looks up the few elements Runnel needs; it is not a general XML parser.

/// The text of the first `<tag>` element in `xml`, with entities decoded.
pub(crate) fn text_of(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let length = xml[start..].find(&close)?;
    Some(decode(&xml[start..start + length]))
}

/// The inner XML of each `<tag>` element in `xml`, in order. Elements of the same name must not nest.
pub(crate) fn elements<'a>(xml: &'a str, tag: &str) -> Vec<&'a str> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut found = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let body = start + open.len();
        let Some(length) = rest[body..].find(&close) else {
            break;
        };
        found.push(&rest[body..body + length]);
        rest = &rest[body + length + close.len()..];
    }
    found
}

/// Decodes the five named XML entities and numeric character references. An unknown or unterminated
/// reference is kept as it is.
pub(crate) fn decode(text: &str) -> String {
    if !text.contains('&') {
        return text.to_owned();
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(index) = rest.find('&') {
        out.push_str(&rest[..index]);
        rest = &rest[index..];
        let decoded = rest
            .find(';')
            .filter(|end| *end <= 12)
            .and_then(|end| entity(&rest[1..end]).map(|character| (character, end)));
        match decoded {
            Some((character, end)) => {
                out.push(character);
                rest = &rest[end + 1..];
            }
            None => {
                out.push('&');
                rest = &rest[1..];
            }
        }
    }
    out.push_str(rest);
    out
}

fn entity(name: &str) -> Option<char> {
    match name {
        "amp" => Some('&'),
        "lt" => Some('<'),
        "gt" => Some('>'),
        "quot" => Some('"'),
        "apos" => Some('\''),
        _ => {
            let number = name.strip_prefix('#')?;
            let code = match number.strip_prefix(['x', 'X']) {
                Some(hex) => u32::from_str_radix(hex, 16).ok()?,
                None => number.parse::<u32>().ok()?,
            };
            char::from_u32(code)
        }
    }
}

/// The body of a Put Block List request: the block IDs in order, all committed as the latest.
pub(crate) fn block_list(ids: &[String]) -> String {
    let mut out = String::from("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList>");
    for id in ids {
        out.push_str("<Latest>");
        out.push_str(id);
        out.push_str("</Latest>");
    }
    out.push_str("</BlockList>");
    out
}

#[cfg(test)]
#[path = "../tests/unit/xml.rs"]
mod tests;
