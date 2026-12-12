//! `runnel connection list`: the Connection files of one bundle, read without contacting anything.
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use serde_json::{Value, json};
use std::{path::PathBuf, process::ExitCode};

#[derive(clap::Args)]
pub(super) struct ListArgs {
    /// The bundle: the directory that holds `manifests/` and `connections/`.
    #[arg(long, default_value = ".")]
    dir: PathBuf,
}

/// One Connection file, as listed.
struct Listed {
    id: String,
    source: Option<String>,
    destination: Option<String>,
    streams: Vec<String>,
    path: String,
    /// The diagnostic of a file that does not parse.
    problem: Option<String>,
}

impl Listed {
    fn to_json(&self) -> Value {
        json!({
            "id": self.id,
            "source": self.source,
            "destination": self.destination,
            "streams": self.streams,
            "path": self.path,
            "problem": self.problem,
        })
    }
}

/// The folder names under `<dir>/connections`, sorted; none when the folder is absent.
fn connection_folders(dir: &std::path::Path) -> Result<Vec<String>, String> {
    let folder = dir.join("connections");
    if !folder.is_dir() {
        return Ok(Vec::new());
    }
    let mut ids: Vec<String> = std::fs::read_dir(&folder)
        .map_err(|_| "the connections folder could not be read".to_owned())?
        .flatten()
        .filter_map(|entry| entry.file_name().to_str().map(str::to_owned))
        .collect();
    ids.sort();
    Ok(ids)
}

fn read(dir: &std::path::Path, id: &str) -> Option<Listed> {
    let relative = format!("connections/{id}/connection.yaml");
    let file = dir.join(&relative);
    if !std::fs::metadata(&file).is_ok_and(|metadata| metadata.is_file()) {
        return None;
    }
    let broken = |problem: String| Listed {
        id: id.to_owned(),
        source: None,
        destination: None,
        streams: Vec::new(),
        path: relative.clone(),
        problem: Some(problem),
    };
    let document = match runnel_core::read_document_value(&file, "connection") {
        Ok(document) => document,
        Err(failure) => return Some(broken(failure.to_string().trim_end().to_owned())),
    };
    // A block names its manifest; a Connection that links documents names a file, which is shown as is.
    let named = |key: &str| match document.get(key) {
        Some(Value::Object(block)) => block
            .get("manifest")
            .and_then(Value::as_str)
            .map(str::to_owned),
        Some(Value::String(link)) => Some(link.clone()),
        _ => None,
    };
    let streams = document
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|stream| {
            stream
                .get("name")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .collect();
    Some(Listed {
        id: document
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or(id)
            .to_owned(),
        source: named("source"),
        destination: named("destination"),
        streams,
        path: relative,
        problem: None,
    })
}

pub(super) fn run(args: &ListArgs, json: bool) -> ExitCode {
    let ids = match connection_folders(&args.dir) {
        Ok(ids) => ids,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let listed: Vec<Listed> = ids.iter().filter_map(|id| read(&args.dir, id)).collect();
    if json {
        let all: Vec<Value> = listed.iter().map(Listed::to_json).collect();
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({"schema_version": 1, "connections": all}))
                .expect("a connection list serializes")
        );
        return ExitCode::from(EXIT_SUCCESS);
    }
    println!("ID\tSOURCE\tDESTINATION\tSTREAMS\tPATH");
    for item in &listed {
        match &item.problem {
            Some(problem) => println!("{}\t-\t-\t-\t{}\t{problem}", item.id, item.path),
            None => println!(
                "{}\t{}\t{}\t{}\t{}",
                item.id,
                item.source.as_deref().unwrap_or("-"),
                item.destination.as_deref().unwrap_or("-"),
                if item.streams.is_empty() {
                    "-".to_owned()
                } else {
                    item.streams.join(",")
                },
                item.path
            ),
        }
    }
    ExitCode::from(EXIT_SUCCESS)
}
