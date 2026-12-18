//! Lowering of the `auth` block: static, OAuth, signed JWT, selective and session-token authenticators.

use super::*;

pub(super) fn lower_auth(
    auth: &Value,
    path: &str,
    header_shorthand: bool,
) -> Result<Value, Diagnostic> {
    if auth.get("password").is_some_and(Value::is_null) && auth["type"] != "basic" {
        return Err(invalid(
            format!("{path}/password"),
            "Only basic auth takes a null password.",
        ));
    }
    let lowered = match auth["type"].as_str().unwrap() {
        "custom" => {
            allow_fields(auth, path, &["raw"])?;
            require_fields(auth, path, &["raw"])?;
            return Ok(auth["raw"].clone());
        }
        "session_token" => {
            allow_fields(
                auth,
                path,
                &[
                    "login",
                    "session_token_path",
                    "expiration_duration",
                    "inject",
                ],
            )?;
            require_fields(auth, path, &["login", "session_token_path", "inject"])?;
            let mut lowered = json!({
                "type": "SessionTokenAuthenticator",
                "login_requester": lower_login(&auth["login"], &format!("{path}/login"))?,
                "session_token_path": auth["session_token_path"],
                "request_authentication": lower_session_injection(
                    &auth["inject"],
                    &format!("{path}/inject"),
                )?,
            });
            copy_fields(
                auth,
                &mut lowered,
                &[("expiration_duration", "expiration_duration")],
            );
            return Ok(lowered);
        }
        "oauth2_password" => {
            allow_fields(
                auth,
                path,
                &[
                    "token_url",
                    "username",
                    "password",
                    "client_id",
                    "client_secret",
                    "scopes",
                    "refresh_request_body",
                    "access_token_name",
                    "expires_in_name",
                    "token_expiry_date_format",
                    "client_auth",
                    "token_headers",
                ],
            )?;
            require_fields(auth, path, &["token_url", "username", "password"])?;
            // The engine sends the user's name and password in the token request body.
            let mut body = auth
                .get("refresh_request_body")
                .cloned()
                .unwrap_or_else(|| json!({}));
            body["username"] = auth["username"].clone();
            body["password"] = auth["password"].clone();
            let mut lowered = json!({
                "type": "OAuthAuthenticator",
                "grant_type": "password",
                "token_refresh_endpoint": auth["token_url"],
                "refresh_request_body": body,
            });
            copy_fields(
                auth,
                &mut lowered,
                &[
                    ("client_id", "client_id"),
                    ("client_secret", "client_secret"),
                    ("scopes", "scopes"),
                    ("access_token_name", "access_token_name"),
                    ("expires_in_name", "expires_in_name"),
                    ("token_expiry_date_format", "token_expiry_date_format"),
                ],
            );
            lower_token_headers(auth, path, &mut lowered)?;
            return Ok(lowered);
        }
        "jwt" => {
            allow_fields(
                auth,
                path,
                &[
                    "type",
                    "secret_key",
                    "algorithm",
                    "header_prefix",
                    "token_duration",
                    "base64_encode_secret_key",
                    "jwt_headers",
                    "jwt_payload",
                ],
            )?;
            require_fields(auth, path, &["secret_key", "algorithm"])?;
            let mut lowered = json!({
                "type": "JwtAuthenticator",
                "secret_key": auth["secret_key"],
                "algorithm": auth["algorithm"],
            });
            copy_fields(
                auth,
                &mut lowered,
                &[
                    ("header_prefix", "header_prefix"),
                    ("token_duration", "token_duration"),
                    ("base64_encode_secret_key", "base64_encode_secret_key"),
                    ("jwt_headers", "jwt_headers"),
                    ("jwt_payload", "jwt_payload"),
                ],
            );
            return Ok(lowered);
        }
        "token_pool" => {
            allow_fields(
                auth,
                path,
                &["credentials", "header", "prefix", "default_rest_seconds"],
            )?;
            require_fields(auth, path, &["credentials"])?;
            let mut lowered = json!({
                "type": "CustomAuthenticator",
                "class_name": "runnel.ext.token_pool",
                "credentials": auth["credentials"],
            });
            copy_fields(
                auth,
                &mut lowered,
                &[
                    ("header", "header"),
                    ("prefix", "prefix"),
                    ("default_rest_seconds", "default_rest_seconds"),
                ],
            );
            return Ok(lowered);
        }
        "sigv4" => {
            allow_fields(
                auth,
                path,
                &[
                    "access_key_id",
                    "secret_access_key",
                    "session_token",
                    "region",
                    "service",
                    "content_type",
                ],
            )?;
            require_fields(
                auth,
                path,
                &["access_key_id", "secret_access_key", "region", "service"],
            )?;
            let mut lowered = json!({
                "type": "CustomAuthenticator",
                "class_name": "runnel.ext.sigv4",
            });
            copy_fields(
                auth,
                &mut lowered,
                &[
                    ("access_key_id", "access_key_id"),
                    ("secret_access_key", "secret_access_key"),
                    ("session_token", "session_token"),
                    ("region", "region"),
                    ("service", "service"),
                    ("content_type", "content_type"),
                ],
            );
            return Ok(lowered);
        }
        "hmac" => {
            allow_fields(
                auth,
                path,
                &[
                    "secret",
                    "algorithm",
                    "encoding",
                    "signature_header",
                    "timestamp_header",
                    "string_to_sign",
                ],
            )?;
            require_fields(
                auth,
                path,
                &["secret", "signature_header", "string_to_sign"],
            )?;
            let mut lowered = json!({
                "type": "CustomAuthenticator",
                "class_name": "runnel.ext.hmac",
            });
            copy_fields(
                auth,
                &mut lowered,
                &[
                    ("secret", "secret"),
                    ("algorithm", "algorithm"),
                    ("encoding", "encoding"),
                    ("signature_header", "signature_header"),
                    ("timestamp_header", "timestamp_header"),
                    ("string_to_sign", "string_to_sign"),
                ],
            );
            return Ok(lowered);
        }
        "selective" => {
            allow_fields(auth, path, &["type", "selection_path", "authenticators"])?;
            require_fields(auth, path, &["selection_path", "authenticators"])?;
            let mut lowered_map = serde_json::Map::new();
            let auths = auth["authenticators"].as_object().ok_or_else(|| {
                invalid(
                    format!("{path}/authenticators"),
                    "authenticators must be an object.",
                )
            })?;
            for (k, v) in auths {
                lowered_map.insert(
                    k.clone(),
                    lower_auth(v, &format!("{path}/authenticators/{k}"), false)?,
                );
            }
            return Ok(json!({
                "type": "SelectiveAuthenticator",
                "authenticator_selection_path": auth["selection_path"],
                "authenticators": Value::Object(lowered_map),
            }));
        }
        "none" => {
            allow_fields(auth, path, &[])?;
            json!({"type": "NoAuth"})
        }
        "bearer" | "api_key" => {
            let bearer = auth["type"] == "bearer";
            let allowed_fields: &[_] = if bearer {
                &["token", "header", "param", "prefix"]
            } else {
                &["token", "header", "param", "prefix", "body_json"]
            };
            allow_fields(auth, path, allowed_fields)?;
            require_fields(auth, path, &["token"])?;
            if bearer
                && auth.get("header").is_none()
                && auth.get("param").is_none()
                && auth.get("prefix").is_none()
            {
                return Ok(json!({"type": "BearerAuthenticator", "api_token": auth["token"]}));
            }
            let mut destinations = [
                ("header", "header"),
                ("param", "request_parameter"),
                ("body_json", "body_json"),
            ]
            .into_iter()
            .filter_map(|(field, destination)| auth.get(field).map(|value| (value, destination)));
            let destination = destinations.next();
            if destinations.next().is_some() {
                return Err(invalid(
                    path,
                    "Choose one injection destination for authentication.",
                ));
            }
            let prefix = auth["prefix"]
                .as_str()
                .unwrap_or(if bearer { "Bearer " } else { "" });
            let token = auth["token"].as_str().unwrap();
            let api_token = format!("{prefix}{token}");
            if header_shorthand {
                return Ok(json!({
                    "type": "ApiKeyAuthenticator", "api_token": api_token, "header": auth["header"]
                }));
            }
            let injection = if let Some((field, destination)) = destination {
                request_option(field, destination)
            } else if bearer {
                request_option(&json!("Authorization"), "header")
            } else {
                return Err(invalid(
                    path,
                    "API key auth requires an injection destination.",
                ));
            };
            json!({"type": "ApiKeyAuthenticator", "api_token": api_token, "inject_into": injection})
        }
        "basic" => {
            allow_fields(auth, path, &["username", "password"])?;
            require_fields(auth, path, &["username"])?;
            let mut basic = json!({"type": "BasicHttpAuthenticator", "username": auth["username"]});
            copy_fields(auth, &mut basic, &[("password", "password")]);
            basic
        }
        kind @ ("oauth2_client_credentials" | "oauth2_refresh_token") => {
            let fields = [
                "token_url",
                "client_id",
                "client_secret",
                "scopes",
                "refresh_request_body",
                "access_token_name",
                "expires_in_name",
                "token_expiry_date_format",
                "client_auth",
                "token_headers",
                "refresh_token",
                "rotate",
            ];
            let refresh = kind == "oauth2_refresh_token";
            allow_fields(
                auth,
                path,
                if refresh {
                    &fields
                } else {
                    &fields[..fields.len() - 2]
                },
            )?;
            require_fields(auth, path, &fields[..3])?;
            let mut oauth = json!({
                "type": "OAuthAuthenticator",
                "grant_type": if refresh { "refresh_token" } else { "client_credentials" },
                "token_refresh_endpoint": auth["token_url"],
                "client_id": auth["client_id"],
                "client_secret": auth["client_secret"]
            });
            if refresh {
                require_fields(auth, path, &["refresh_token"])?;
            }
            copy_fields(
                auth,
                &mut oauth,
                &[
                    ("scopes", "scopes"),
                    ("refresh_token", "refresh_token"),
                    ("refresh_request_body", "refresh_request_body"),
                    ("access_token_name", "access_token_name"),
                    ("expires_in_name", "expires_in_name"),
                    ("token_expiry_date_format", "token_expiry_date_format"),
                ],
            );
            lower_token_headers(auth, path, &mut oauth)?;
            if let Some(updater) = lower_rotation(auth, path)? {
                oauth["refresh_token_updater"] = updater;
            }
            oauth
        }
        _ => return Err(invalid(path, "Unknown authentication type.")),
    };
    Ok(lowered)
}

/// The headers of an OAuth token request: `client_auth: basic` sends the client as an HTTP Basic
/// `Authorization` header (RFC 6749 section 2.3.1) and keeps it out of the form; `token_headers`
/// adds the declared headers beside it. An `Authorization` header declared in `token_headers`
/// collides with `client_auth: basic`.
fn lower_token_headers(auth: &Value, path: &str, lowered: &mut Value) -> Result<(), Diagnostic> {
    let mut headers = serde_json::Map::new();
    if auth.get("client_auth").and_then(Value::as_str) == Some("basic") {
        require_fields(auth, path, &["client_id", "client_secret"])?;
        let client_id = sole_template_expression(&auth["client_id"], &format!("{path}/client_id"))?;
        let client_secret =
            sole_template_expression(&auth["client_secret"], &format!("{path}/client_secret"))?;
        headers.insert(
            "Authorization".into(),
            json!(format!(
                "Basic {{{{ [{client_id}, {client_secret}] | join(':') | base64encode }}}}"
            )),
        );
    }
    if let Some(extra) = auth.get("token_headers").and_then(Value::as_object) {
        if !headers.is_empty()
            && extra
                .keys()
                .any(|name| name.eq_ignore_ascii_case("authorization"))
        {
            return Err(diagnostic(
                "RNL-AUTH-OPTION-COLLISION",
                "source",
                format!("{path}/token_headers"),
                "Basic client authentication conflicts with an Authorization token header; remove the duplicate header.",
            ));
        }
        for (name, value) in extra {
            headers.insert(name.clone(), value.clone());
        }
    }
    if !headers.is_empty() {
        lowered["refresh_request_headers"] = Value::Object(headers);
    }
    Ok(())
}

/// The expression inside a template that is one `{{ ... }}` block, for `client_auth: basic` to
/// join the client ID and secret.
fn sole_template_expression<'a>(value: &'a Value, path: &str) -> Result<&'a str, Diagnostic> {
    value
        .as_str()
        .and_then(|text| text.trim().strip_prefix("{{")?.strip_suffix("}}"))
        .map(str::trim)
        .filter(|inner| !inner.is_empty() && !inner.contains(['{', '}']))
        .ok_or_else(|| {
            invalid(
                path,
                "Basic client authentication needs this field to be one config reference.",
            )
        })
}

/// `rotate` on a refresh-token grant: the response field that carries the new refresh token, and
/// the config key it replaces, which is the key the grant reads. `rotate: true` reads the field
/// `refresh_token`; `rotate: false` is no rotation.
fn lower_rotation(auth: &Value, path: &str) -> Result<Option<Value>, Diagnostic> {
    let field = match auth.get("rotate") {
        None | Some(Value::Bool(false)) => return Ok(None),
        Some(Value::Bool(true)) => "refresh_token",
        Some(rotate) => rotate
            .get("response_field")
            .and_then(Value::as_str)
            .filter(|field| !field.is_empty())
            .unwrap_or("refresh_token"),
    };
    let key = auth["refresh_token"]
        .as_str()
        .and_then(|text| crate::expression::Template::parse(text).ok())
        .and_then(|template| template.sole_config_path())
        .ok_or_else(|| {
            invalid(
                format!("{path}/rotate"),
                "Rotation needs refresh_token to be one config read.",
            )
        })?;
    Ok(Some(json!({
        "refresh_token_name": field,
        "refresh_token_config_path": key.split('.').collect::<Vec<_>>(),
    })))
}

/// The request that returns a session token, in the graph's requester form.
pub(super) fn lower_login(login: &Value, path: &str) -> Result<Value, Diagnostic> {
    allow_fields(
        login,
        path,
        &[
            "url", "base_url", "path", "method", "params", "headers", "body", "auth",
        ],
    )?;
    let mut requester = json!({"type": "HttpRequester"});
    match (login.get("url"), login.get("base_url")) {
        (Some(url), None) if login.get("path").is_none() => requester["url"] = url.clone(),
        (None, Some(base)) => requester["url_base"] = base.clone(),
        _ => {
            return Err(invalid(
                path,
                "Give the login request a complete url, or a base_url with a path.",
            ));
        }
    }
    copy_fields(
        login,
        &mut requester,
        &[
            ("path", "path"),
            ("method", "http_method"),
            ("params", "request_parameters"),
            ("headers", "request_headers"),
        ],
    );
    if let Some(body) = login.get("body") {
        let (key, value) = lower_body(body, &format!("{path}/body"))?;
        requester[key] = value;
    }
    if let Some(auth) = login.get("auth") {
        requester["authenticator"] = lower_auth(auth, &format!("{path}/auth"), false)?;
    }
    Ok(requester)
}

/// How the session token reaches the stream requests.
pub(super) fn lower_session_injection(inject: &Value, path: &str) -> Result<Value, Diagnostic> {
    let mut places = [("header", "header"), ("param", "request_parameter")]
        .into_iter()
        .filter_map(|(field, destination)| inject.get(field).map(|name| (name, destination)));
    let place = places.next();
    if places.next().is_some() || (place.is_some() == inject.get("bearer").is_some()) {
        return Err(invalid(
            path,
            "Choose one place for the session token: bearer, header or param.",
        ));
    }
    let Some((name, destination)) = place else {
        if inject.get("token").is_some() {
            return Err(invalid(
                format!("{path}/token"),
                "A bearer session token takes no token template.",
            ));
        }
        return Ok(json!({"type": "Bearer"}));
    };
    let mut lowered = json!({"type": "ApiKey", "inject_into": request_option(name, destination)});
    copy_fields(inject, &mut lowered, &[("token", "api_token")]);
    Ok(lowered)
}
