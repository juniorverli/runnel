//! Stream choices of `runnel connection create`.

/// One discovered stream, reduced to what a selection needs.
#[derive(Clone, Debug, PartialEq)]
pub(in crate::commands) struct Offered {
    pub(in crate::commands) name: String,
    pub(in crate::commands) namespace: Option<String>,
    pub(in crate::commands) modes: Vec<String>,
}

/// A stream chosen for the connection.
#[derive(Debug, PartialEq)]
pub(in crate::commands) struct Chosen {
    pub(in crate::commands) stream: Offered,
    pub(in crate::commands) mode: String,
}

pub(in crate::commands) fn choose_all(offered: &[Offered], default_mode: &str) -> Vec<Chosen> {
    offered
        .iter()
        .map(|stream| Chosen {
            mode: fitting_mode(stream, default_mode),
            stream: stream.clone(),
        })
        .collect()
}

/// The requested mode when the stream supports it, full refresh otherwise, so
/// `--all --mode incremental` selects incremental only where it can run.
fn fitting_mode(stream: &Offered, wanted: &str) -> String {
    if stream.modes.iter().any(|mode| mode == wanted) {
        wanted.to_owned()
    } else {
        "full_refresh".to_owned()
    }
}

pub(in crate::commands) fn choose_named(
    offered: &[Offered],
    requests: &[String],
    default_mode: &str,
) -> Result<Vec<Chosen>, String> {
    let mut chosen: Vec<Chosen> = Vec::new();
    for request in requests {
        let (name, mode) = match request.rsplit_once(':') {
            Some((name, mode)) if mode == "full_refresh" || mode == "incremental" => {
                (name, Some(mode))
            }
            _ => (request.as_str(), None),
        };
        // `NAMESPACE/NAME` picks one of several streams that share a name.
        let (namespace, bare) = match name.split_once('/') {
            Some((namespace, bare)) => (Some(namespace), bare),
            None => (None, name),
        };
        let matches: Vec<&Offered> = offered
            .iter()
            .filter(|stream| {
                stream.name == bare
                    && namespace.is_none_or(|n| stream.namespace.as_deref() == Some(n))
            })
            .collect();
        let stream = match matches.as_slice() {
            [] => {
                let known: Vec<&str> = offered.iter().map(|s| s.name.as_str()).take(8).collect();
                return Err(format!(
                    "the manifest has no stream {name:?} (for example: {known:?})"
                ));
            }
            [only] => *only,
            several => {
                let spaces: Vec<String> = several
                    .iter()
                    .map(|s| s.namespace.clone().unwrap_or_default())
                    .collect();
                return Err(format!(
                    "{bare:?} exists in several namespaces {spaces:?}; select it as NAMESPACE/{bare}"
                ));
            }
        };
        let mode = mode.unwrap_or(default_mode);
        if !stream.modes.iter().any(|supported| supported == mode) {
            return Err(format!(
                "stream {name:?} supports {:?}, not {mode:?}",
                stream.modes
            ));
        }
        if chosen.iter().any(|existing| {
            existing.stream.name == stream.name && existing.stream.namespace == stream.namespace
        }) {
            return Err(format!("stream {name:?} was selected twice"));
        }
        chosen.push(Chosen {
            stream: stream.clone(),
            mode: mode.to_owned(),
        });
    }
    Ok(chosen)
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/connection/selection/tests.rs"]
mod tests;
