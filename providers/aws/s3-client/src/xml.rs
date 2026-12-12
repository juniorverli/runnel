//! Minimal XML helpers for S3 REST API responses.

use runnel_core::commit::CommitError;
use runnel_core::execution::ExecutionError;

/// Extract the text content of the first `<tag>...</tag>` occurrence.
pub fn extract_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(unescape_xml(&xml[start..end]))
}

/// Extract all `<tag>...</tag>` blocks from an XML document.
pub fn extract_all_blocks<'a>(xml: &'a str, tag: &str) -> Vec<&'a str> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut blocks = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let after_open = &rest[start + open.len()..];
        let Some(end) = after_open.find(&close) else {
            break;
        };
        blocks.push(&after_open[..end]);
        rest = &after_open[end + close.len()..];
    }
    blocks
}

fn unescape_xml(s: &str) -> String {
    s.replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
}

/// One object entry from `ListObjectsV2`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3ObjectSummary {
    pub key: String,
    pub etag: String,
    pub size: u64,
    pub last_modified: Option<String>,
}

/// Parse `ListObjectsV2` XML response into object summaries and optional `NextContinuationToken`.
pub fn parse_list_objects_v2(
    xml: &str,
) -> Result<(Vec<S3ObjectSummary>, Option<String>), CommitError> {
    let mut items = Vec::new();
    for block in extract_all_blocks(xml, "Contents") {
        let key = extract_tag(block, "Key").ok_or(CommitError::StoreFailure)?;
        let etag = extract_tag(block, "ETag").unwrap_or_default();
        let size = extract_tag(block, "Size")
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let last_modified = extract_tag(block, "LastModified");
        items.push(S3ObjectSummary {
            key,
            etag,
            size,
            last_modified,
        });
    }
    let truncated = extract_tag(xml, "IsTruncated")
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let next_token = if truncated {
        extract_tag(xml, "NextContinuationToken").filter(|s| !s.is_empty())
    } else {
        None
    };
    Ok((items, next_token))
}

/// Parse `<UploadId>` from `CreateMultipartUpload` XML response.
pub fn parse_initiate_multipart(xml: &str) -> Result<String, ExecutionError> {
    extract_tag(xml, "UploadId").ok_or(ExecutionError::Http)
}

/// Parse `<Code>` from an S3 XML error response.
pub fn parse_error_code(xml: &str) -> Option<String> {
    extract_tag(xml, "Code")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_list_objects_v2_with_continuation() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>my-bucket</Name>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>tok-123</NextContinuationToken>
  <Contents>
    <Key>prefix/a.parquet</Key>
    <LastModified>2026-12-05T00:00:00.000Z</LastModified>
    <ETag>&quot;d41d8cd98f00b204e9800998ecf8427e&quot;</ETag>
    <Size>42</Size>
  </Contents>
</ListBucketResult>"#;
        let (items, next) = parse_list_objects_v2(xml).unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].key, "prefix/a.parquet");
        assert_eq!(items[0].etag, "\"d41d8cd98f00b204e9800998ecf8427e\"");
        assert_eq!(items[0].size, 42);
        assert_eq!(next.as_deref(), Some("tok-123"));
    }
}
