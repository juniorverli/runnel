//! The server finds optional executables by their RUNNEL_*_BIN setting or beside itself.
//! It verifies the product and release before any tool can run them.
//!
//! Runnel Enrich calls a paid model service. The server runs `runnel-enrich run` only for a pipeline that caps
//! its spend, names no endpoint but Google's Vertex origin, and has no `audio` block: see
//! [`check_enrich`].
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::confine::Refusal;

/// The executable of a companion is not beside the server, or the path given for it is not an
/// absolute path to a file, or the file does not report this product and version.
pub(crate) const UNAVAILABLE: &str = "RNL-MCP-COMPANION-UNAVAILABLE";
/// A pipeline given to `enrich_run` names a model endpoint other than Google's Vertex origin, or
/// allows a custom endpoint.
pub(crate) const ENDPOINT_REFUSED: &str = "RNL-MCP-ENDPOINT-REFUSED";
/// A pipeline given to `enrich_run` has an `audio` block. Runnel Enrich would then read the audio files
/// that the rows name, from places the Pipeline document does not name.
pub(crate) const AUDIO_REFUSED: &str = "RNL-MCP-AUDIO-REFUSED";

/// An optional executable used by the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Companion {
    Transform,
    Enrich,
    Ops,
}

impl Companion {
    pub(crate) const ALL: [Self; 3] = [Self::Transform, Self::Enrich, Self::Ops];

    fn identity(self) -> &'static runnel_runtime::companion::Tool {
        use runnel_runtime::companion::{ENRICH, RUNNEL_OPS, TRANSFORM};
        match self {
            Self::Transform => &TRANSFORM,
            Self::Enrich => &ENRICH,
            Self::Ops => &RUNNEL_OPS,
        }
    }

    pub(crate) fn name(self) -> &'static str {
        self.identity().name
    }
}

#[derive(Default)]
pub(crate) struct Executables([Option<PathBuf>; 3]);

impl Executables {
    pub(crate) fn get(&self, companion: Companion) -> Option<&Path> {
        self.0[companion as usize].as_deref()
    }

    pub(crate) fn set(&mut self, companion: Companion, path: PathBuf) {
        self.0[companion as usize] = Some(path);
    }
}

/// A missing sibling is optional. A bad operator override is a startup error.
pub(crate) fn locate(companion: Companion) -> Result<Option<PathBuf>, String> {
    let identity = companion.identity();
    let given = std::env::var_os(identity.bin_env).filter(|value| !value.is_empty());
    let current = std::env::current_exe().ok();
    match runnel_runtime::companion::locate(identity, given.clone(), current.as_deref()) {
        Ok(located) => Ok(Some(located.path)),
        Err(reason) if given.is_some() => Err(refusal(
            companion,
            &reason.lines().collect::<Vec<_>>().join(" "),
        )),
        Err(_) => Ok(None),
    }
}

pub(crate) fn install_hint(companion: Companion) -> String {
    format!(
        "Install {} from the same release beside runnel-mcp, or set {} to its absolute path.",
        companion.name(),
        companion.identity().bin_env
    )
}

/// The start-up line that refuses an executable of `companion`.
pub(crate) fn refusal(companion: Companion, reason: &str) -> String {
    format!("{UNAVAILABLE}: {reason} {}", install_hint(companion))
}

/// Whether `output`, the standard output of `<executable> --version --json`, names `companion` and
/// the version of this server.
pub(crate) fn reports_this_release(companion: Companion, output: &[u8]) -> bool {
    let Ok(identity) = serde_json::from_slice::<Value>(output) else {
        return false;
    };
    identity["product"] == companion.name() && identity["version"] == env!("CARGO_PKG_VERSION")
}

/// Refuses an `enrich_run` that could send anything outside Google's Vertex origin or read a local
/// file.
///
/// Spending is not checked here: `runnel-enrich` enforces its token limits for every caller (the stage's
/// `budget.max_tokens`, refused by `runnel-enrich validate` when missing, and the installation's
/// `RUNNEL_TOKEN_LIMIT`), so this server has no limit of its own to keep in step with them. Its
/// `audio` block, when it has one, is refused: audio files are read from the URIs of the rows,
/// which the document does not name. The model endpoint, when the document names one, must be the
/// Vertex origin of Google. A loopback endpoint is refused too: Runnel Enrich reads local files for a
/// loopback model, and a custom endpoint is refused even with `allow_custom_endpoint`. Without an
/// `endpoint` the model is the Vertex origin of the block's `location`, whose host Runnel Enrich builds
/// under `googleapis.com`.
///
/// `pipeline` is the document read with the parser `runnel` uses, and `argument` is the JSON
/// Pointer of the pipeline argument that the refusal names.
pub(crate) fn check_enrich(pipeline: &Value, argument: &str) -> Result<(), Refusal> {
    // Every Runnel Enrich stage of the document is checked, whichever one the call runs: a document that
    // holds one stage this server would not run is not run here at all.
    for stage in runnel_core::transform::stages(pipeline, runnel_core::transform::Tool::Enrich) {
        check_enrich_block(stage.id, stage.value, argument)?;
    }
    Ok(())
}

/// [`check_enrich`] for the stage `id` of the map.
fn check_enrich_block(id: &str, block: &Value, argument: &str) -> Result<(), Refusal> {
    if block.get("audio").is_some() {
        return Err(Refusal::new(
            AUDIO_REFUSED,
            argument,
            format!(
                "The stage `enrich.{id}` has an `audio` block. This server runs no pipeline with one: Runnel Enrich would read the audio files that the rows name, from places the Pipeline document does not name."
            ),
        ));
    }
    let model = block.get("model");
    if model
        .and_then(|model| model.get("allow_custom_endpoint"))
        .is_some_and(|allowed| allowed != &Value::Bool(false))
    {
        return Err(endpoint_refused(
            argument,
            &format!(
                "`enrich.{id}.model.allow_custom_endpoint` is set. This server sends model requests only to Google's Vertex origin."
            ),
        ));
    }
    match model.and_then(|model| model.get("endpoint")) {
        None => Ok(()),
        Some(Value::String(text)) if is_vertex_origin(text) => Ok(()),
        Some(_) => Err(endpoint_refused(
            argument,
            &format!(
                "`enrich.{id}.model.endpoint` is not Google's Vertex origin, such as https://us-central1-aiplatform.googleapis.com. This server sends model requests to no other origin, not even a loopback one."
            ),
        )),
    }
}

fn endpoint_refused(argument: &str, message: &str) -> Refusal {
    Refusal::new(ENDPOINT_REFUSED, argument, message)
}

/// `https://aiplatform.googleapis.com`, or the regional `https://<region>-aiplatform.googleapis.com`,
/// as an origin: no path, no user information and no port but 443. A trailing slash is allowed.
fn is_vertex_origin(text: &str) -> bool {
    let Some(rest) = text.strip_prefix("https://") else {
        return false;
    };
    let authority = rest.strip_suffix('/').unwrap_or(rest);
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (authority, None),
    };
    if !port.is_none_or(|port| port == "443") {
        return false;
    }
    host == "aiplatform.googleapis.com"
        || host
            .strip_suffix("-aiplatform.googleapis.com")
            .is_some_and(|region| {
                !region.is_empty()
                    && region.bytes().all(|byte| {
                        byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-'
                    })
            })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn an_executable_must_report_its_product_and_this_version() {
        let good = format!(
            "{{\"product\":\"runnel-transform\",\"version\":\"{}\"}}\n",
            env!("CARGO_PKG_VERSION")
        );
        assert!(reports_this_release(Companion::Transform, good.as_bytes()));
        assert!(!reports_this_release(Companion::Enrich, good.as_bytes()));
        assert!(!reports_this_release(
            Companion::Transform,
            b"runnel-transform 0.0.0\n"
        ));
        assert!(!reports_this_release(
            Companion::Transform,
            br#"{"product":"runnel-transform","version":"0.0.0"}"#
        ));
    }

    /// A pipeline with a token total and the given model.
    fn capped(model: Value) -> Value {
        json!({
            "enrich": {"a-enrich": {
                "input": {"stream": "items"},
                "budget": {"max_tokens": 1_000_000},
                "model": model
            }}
        })
    }

    #[test]
    fn spending_is_left_to_enrich_whatever_the_block_sets() {
        // The token limits are Runnel Enrich's: a block with no total is refused by `runnel-enrich validate`, not here.
        for pipeline in [
            json!({}),
            json!({"enrich": {"a-enrich": {"budget": {"max_calls_per_run": 5}}}}),
            json!({"enrich": {"a-enrich": {"budget": {"max_tokens": 3, "period": "day"}}}}),
        ] {
            assert_eq!(check_enrich(&pipeline, "/a"), Ok(()), "{pipeline}");
        }
    }

    #[test]
    fn only_the_vertex_origin_is_an_endpoint() {
        let allowed = [
            json!({}),
            json!({"endpoint": "https://aiplatform.googleapis.com"}),
            json!({"endpoint": "https://us-central1-aiplatform.googleapis.com/"}),
            json!({"endpoint": "https://aiplatform.googleapis.com", "allow_custom_endpoint": false}),
        ];
        for model in allowed {
            assert_eq!(
                check_enrich(&capped(model.clone()), "/a"),
                Ok(()),
                "{model}"
            );
        }
        let refused = [
            json!({"endpoint": "https://attacker.example"}),
            json!({"endpoint": "https://attacker.example/aiplatform.googleapis.com"}),
            json!({"endpoint": concat!("https://user", "@aiplatform.googleapis.com")}),
            json!({"endpoint": "https://aiplatform.googleapis.com:8443"}),
            json!({"endpoint": "https://us.central-aiplatform.googleapis.com"}),
            json!({"endpoint": "http://aiplatform.googleapis.com"}),
            json!({"endpoint": "http://attacker.example:8080"}),
            json!({"endpoint": "http://127.0.0.1:8080"}),
            json!({"endpoint": "http://localhost:9/"}),
            json!({"endpoint": "http://[::1]:9000"}),
            json!({"endpoint": 7}),
            json!({"endpoint": "https://aiplatform.googleapis.com", "allow_custom_endpoint": true}),
        ];
        for model in refused {
            let refusal = check_enrich(&capped(model.clone()), "/a").unwrap_err();
            assert_eq!(refusal.code, ENDPOINT_REFUSED, "{model}");
        }
    }

    #[test]
    fn a_pipeline_with_an_audio_block_is_refused_before_its_endpoint_is_judged() {
        for audio in [json!({"path": "uri"}), json!({})] {
            let pipeline = json!({
                "enrich": {"a-enrich": {"budget": {"max_tokens": 1000000}, "audio": audio}}
            });
            let refusal = check_enrich(&pipeline, "/a").unwrap_err();
            assert_eq!(refusal.code, AUDIO_REFUSED, "{audio}");
            assert_eq!(refusal.path, "/a");
        }
        let without = json!({"enrich": {"a-enrich": {"budget": {"max_tokens": 1000000}}}});
        assert_eq!(check_enrich(&without, "/a"), Ok(()));
    }

    #[test]
    fn every_stage_of_a_map_is_checked() {
        let stage = |extra: Value| {
            let mut stage = json!({"input": {"stream": "items"}, "model": {"provider": "vertex"}});
            for (key, value) in extra.as_object().unwrap() {
                stage[key] = value.clone();
            }
            stage
        };
        let plain = json!({"enrich": {"a-enrich": stage(json!({}))}});
        assert_eq!(check_enrich(&plain, "/a"), Ok(()));
        let audio = json!({"enrich": {"a-enrich": stage(json!({})), "b-enrich": stage(json!({"audio": {}}))}});
        assert_eq!(check_enrich(&audio, "/a").unwrap_err().code, AUDIO_REFUSED);
        let endpoint = json!({"enrich": {"a-enrich": stage(json!({"model": {"endpoint": "http://127.0.0.1:1"}}))}});
        assert_eq!(
            check_enrich(&endpoint, "/a").unwrap_err().code,
            ENDPOINT_REFUSED
        );
    }
}
