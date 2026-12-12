//! The pinned CDK's OAuth refresh-error gate, shared by validation and execution.
//!
//! Custom messages are checked as data but deliberately not retained. Provider and
//! manifest text must never enter Runnel's bounded HTTP diagnostics.
use super::oauth::OAuthIssue;
use serde_json::{Map, Value};

#[derive(Clone, Debug)]
pub(crate) struct OAuthErrorClassifier {
    statuses: Vec<u64>,
    key: String,
    values: Vec<String>,
}

impl OAuthErrorClassifier {
    /// Match only a top-level string value in a strict JSON object.
    pub(in crate::execution) fn matches(&self, status: u16, body: &[u8]) -> bool {
        self.statuses.contains(&u64::from(status))
            && crate::parse_strict_json(body).ok().is_some_and(|json| {
                json.get(&self.key)
                    .and_then(Value::as_str)
                    .is_some_and(|value| self.values.iter().any(|item| item == value))
            })
    }

    fn defined(&self) -> bool {
        !self.statuses.is_empty() || !self.key.is_empty() || !self.values.is_empty()
    }
}

fn triple(
    object: &Map<String, Value>,
    issue: OAuthIssue,
) -> std::result::Result<OAuthErrorClassifier, OAuthIssue> {
    let statuses = match object.get("refresh_token_error_status_codes") {
        None => Vec::new(),
        Some(value) => value
            .as_array()
            .ok_or(issue)?
            .iter()
            .map(|item| item.as_u64().ok_or(issue))
            .collect::<std::result::Result<_, _>>()?,
    };
    let key = match object.get("refresh_token_error_key") {
        None => String::new(),
        Some(value) => value.as_str().ok_or(issue)?.to_owned(),
    };
    let values = match object.get("refresh_token_error_values") {
        None => Vec::new(),
        Some(value) => value
            .as_array()
            .ok_or(issue)?
            .iter()
            .map(|item| item.as_str().map(str::to_owned).ok_or(issue))
            .collect::<std::result::Result<_, _>>()?,
    };
    Ok(OAuthErrorClassifier {
        statuses,
        key,
        values,
    })
}

/// Validate both locations, select the whole nonempty triple, or apply CDK defaults.
pub(crate) fn oauth_error_classifier(
    auth: &Value,
) -> std::result::Result<OAuthErrorClassifier, OAuthIssue> {
    let object = auth.as_object().ok_or(OAuthIssue::Unsupported)?;
    if let Some(messages) = object.get("refresh_token_error_messages")
        && !messages
            .as_object()
            .is_some_and(|entries| entries.values().all(Value::is_string))
    {
        return Err(OAuthIssue::Unsupported);
    }
    let primary = triple(object, OAuthIssue::Unsupported)?;
    let updater = match object.get("refresh_token_updater") {
        Some(value) => triple(
            value.as_object().ok_or(OAuthIssue::Updater)?,
            OAuthIssue::Updater,
        )?,
        None => triple(&Map::new(), OAuthIssue::Updater)?,
    };
    match (primary.defined(), updater.defined()) {
        (true, true) => Err(OAuthIssue::Unsupported),
        (true, false) => Ok(primary),
        (false, true) => Ok(updater),
        (false, false) => Ok(OAuthErrorClassifier {
            statuses: vec![400],
            key: "error".into(),
            values: vec!["invalid_grant".into(), "invalid_permissions".into()],
        }),
    }
}
