//! The semantic rules an `OAuthAuthenticator` must satisfy at validation time.
use crate::diagnostics::{Diagnostic, diagnostic};
use crate::execution::{
    OAUTH_FIELDS, OAuthForm, OAuthIssue, oauth_credential_in, oauth_credentials, oauth_endpoint_in,
    oauth_error_classifier, oauth_form, oauth_headers, oauth_scopes, oauth_templates,
    oauth_updater,
};
use serde_json::{Map, Value};
use std::collections::BTreeSet;

/// The supported `OAuthAuthenticator` forms: a `refresh_token` or
/// `client_credentials` grant against an `https` token endpoint, or a
/// pre-supplied `access_token_value`. Every credential maps to a secret
/// reference. A `refresh_token_updater` is accepted under AD-7 option (a) (see `oauth_updater`); profile assertion has its own rejection.
/// The endpoint, header, scope, body, and credential rules are the
/// compiler's own (`execution::oauth_*`), so both reach one verdict.
pub(super) fn validate_oauth(
    object: &Map<String, Value>,
    path: &str,
    secret_references: &BTreeSet<String>,
    config: &Map<String, Value>,
    errors: &mut Vec<Diagnostic>,
) {
    // A `profile_assertion` with no `use_profile_assertion` is never sent: refuse it.
    if object.contains_key("profile_assertion")
        && object.get("use_profile_assertion") != Some(&Value::Bool(true))
    {
        errors.push(diagnostic(
            "RNL-AUTH-OAUTH-PROFILE-ASSERTION",
            "source",
            path,
            "An OAuth `profile_assertion` needs `use_profile_assertion: true` and a `JwtAuthenticator`.",
        ));
    }
    const NAMED: &[&str] = &["refresh_token_updater", "profile_assertion"];
    let mut issues = Vec::new();
    if object.keys().any(|key| {
        key != "type" && !NAMED.contains(&key.as_str()) && !OAUTH_FIELDS.contains(&key.as_str())
    }) || object
        .get("send_refresh_request_as_query_params")
        .is_some_and(|v| !v.is_boolean())
        || object
            .get("token_expiry_date_format")
            .is_some_and(|v| !v.is_string())
    {
        issues.push(OAuthIssue::Unsupported);
    }
    let auth = Value::Object(object.clone());
    let mut updater_issue = false;
    match oauth_error_classifier(&auth) {
        Err(OAuthIssue::Updater) => updater_issue = true,
        Err(issue) => issues.push(issue),
        Ok(_) => {}
    }
    let is_secret = |key: &str| secret_references.contains(key);
    match oauth_form(&auth, NAMED) {
        Err(issue) => issues.push(issue),
        Ok(form) => {
            if form == OAuthForm::Assertion {
                // The JWT signed for each token request obeys every JWT rule.
                if let Err(issue) =
                    crate::execution::check_jwt(&auth["profile_assertion"], &is_secret)
                {
                    errors.push(diagnostic(
                        issue.code(),
                        "source",
                        format!("{path}/profile_assertion"),
                        issue.message(),
                    ));
                }
            }
            if matches!(form, OAuthForm::Grant { .. } | OAuthForm::Assertion) {
                issues.extend(
                    oauth_endpoint_in(
                        &auth,
                        config,
                        &crate::execution::SecretRefs::from_reference_set(secret_references),
                    )
                    .err(),
                );
                issues.extend(oauth_headers(&auth, config, &is_secret).err());
                issues.extend(oauth_scopes(&auth).err());
                issues.extend(oauth_templates(&auth, "refresh_request_body").err());
            }
            for field in oauth_credentials(&auth, form) {
                issues.extend(oauth_credential_in(&auth, field, config, &is_secret).err());
            }
            // The updater's own diagnostic points at it, as before.
            let leaf = |key: &str| {
                secret_references.contains(key)
                    && !secret_references
                        .iter()
                        .any(|other| other.strip_prefix(key).is_some_and(|r| r.starts_with('.')))
            };
            updater_issue |= oauth_updater(&auth, form, &leaf).is_err();
        }
    }
    if updater_issue {
        let issue = OAuthIssue::Updater;
        errors.push(diagnostic(
            issue.code(),
            "source",
            format!("{path}/refresh_token_updater"),
            issue.message(),
        ));
    }
    let mut reported = BTreeSet::new();
    for issue in issues {
        if reported.insert(issue.code()) {
            errors.push(diagnostic(issue.code(), "source", path, issue.message()));
        }
    }
}
