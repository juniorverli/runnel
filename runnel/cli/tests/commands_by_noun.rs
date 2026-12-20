//! The commands by noun that
//! read (`source list|describe`, `destination list|describe`), and the removed commands that leave a
//! `RNL-COMMAND-MOVED` stub naming the new path. Golden text and `--json` of each reading command.
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn runnel(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(args)
        .current_dir(dir)
        .env_remove("RUNNEL_CONFIG_DIR")
        .output()
        .expect("runnel binary runs")
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).expect("stdout is UTF-8")
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).expect("stderr is UTF-8")
}

/// A scratch directory, removed on drop.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "runnel-noun-{name}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path.canonicalize().unwrap())
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const TICKETS: &str = "\
api_version: runnel/v1
kind: manifest
id: tickets
version: 0.2.0
config_schema:
  type: object
  additionalProperties: false
  required: [api_key, start_date]
  properties:
    api_key: {type: string, secret: true, description: API key sent in the X-Api-Key header.}
    start_date: {type: string, format: date, description: First day to read.}
    page_size: {type: integer, minimum: 1, maximum: 500, default: 100}
base_url: https://api.example.com/v1/
auth:
  type: api_key
  header: X-Api-Key
  token: \"{{ config.api_key }}\"
streams:
  - name: tickets
    path: tickets
    records_path: [data]
    primary_key: [id]
    incremental:
      cursor_field: updated_at
      format: \"%Y-%m-%d\"
      start: \"{{ config.start_date }}\"
      start_param: updated_since
      inject_into: request_parameter
    schema:
      type: object
      properties:
        id: {type: integer}
        updated_at: {type: string, format: date-time}
";

fn write(root: &Path, relative: &str, text: &str) {
    let path = root.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

fn shipped_pokeapi() -> String {
    std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources/pokeapi/0.1.0/manifest.yaml"),
    )
    .unwrap()
}

/// A bundle with a local manifest of its own and a local manifest that shadows the shipped one.
fn bundle() -> Scratch {
    let scratch = Scratch::new("bundle");
    write(&scratch.0, "manifests/tickets/manifest.yaml", TICKETS);
    write(
        &scratch.0,
        "manifests/pokeapi/manifest.yaml",
        &format!("{}# edited locally\n", shipped_pokeapi()),
    );
    scratch
}

/// The `versions` of `pokeapi` that the index of this release lists.
fn pokeapi_versions() -> Value {
    json!([{"version": "0.1.0", "min_runnel": "0.1.7", "date": "2026-12-18", "supported": true}])
}

fn json_of(output: &Output) -> Value {
    serde_json::from_str(&stdout(output))
        .unwrap_or_else(|error| panic!("{error}: {} / {}", stdout(output), stderr(output)))
}

#[test]
fn u7_t16_source_list_text_and_json() {
    let empty = Scratch::new("empty");
    let output = runnel(&empty.0, &["source", "list"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(
        stdout(&output),
        "ID\tVERSION\tKIND\tORIGIN\tPATH\tAVAILABLE\npokeapi\t0.1.0\tmanifest\tshipped\t-\t0.1.0\n"
    );
    let output = runnel(&empty.0, &["--json", "source", "list"]);
    assert_eq!(
        json_of(&output),
        json!({
            "schema_version": 1,
            "sources": [
                {"id": "pokeapi", "version": "0.1.0", "kind": "manifest", "origin": "shipped",
                 "path": null, "shadows_shipped": false, "versions": pokeapi_versions()}
            ]
        })
    );

    let bundle = bundle();
    let output = runnel(&bundle.0, &["source", "list"]);
    assert_eq!(
        stdout(&output),
        "ID\tVERSION\tKIND\tORIGIN\tPATH\tAVAILABLE\n\
         pokeapi\t0.1.0\tmanifest\tlocal (shadows shipped)\tmanifests/pokeapi/manifest.yaml\t0.1.0\n\
         tickets\t0.2.0\tmanifest\tlocal\tmanifests/tickets/manifest.yaml\t-\n"
    );
    let output = runnel(&bundle.0, &["--json", "source", "list"]);
    assert_eq!(
        json_of(&output),
        json!({
            "schema_version": 1,
            "sources": [
                {"id": "pokeapi", "version": "0.1.0", "kind": "manifest", "origin": "local",
                 "path": "manifests/pokeapi/manifest.yaml", "shadows_shipped": true,
                 "versions": pokeapi_versions()},
                {"id": "tickets", "version": "0.2.0", "kind": "manifest", "origin": "local",
                 "path": "manifests/tickets/manifest.yaml", "shadows_shipped": false,
                 "versions": []}
            ]
        })
    );
}

#[test]
fn u7_t16_a_local_copy_of_the_shipped_manifest_does_not_shadow_it() {
    let scratch = Scratch::new("copy");
    write(
        &scratch.0,
        "manifests/pokeapi/manifest.yaml",
        &shipped_pokeapi(),
    );
    let output = runnel(&scratch.0, &["--json", "source", "list"]);
    assert_eq!(
        json_of(&output)["sources"],
        json!([{"id": "pokeapi", "version": "0.1.0", "kind": "manifest", "origin": "local",
                "path": "manifests/pokeapi/manifest.yaml", "shadows_shipped": false,
                "versions": pokeapi_versions()}])
    );
}

#[test]
fn u7_t16_source_list_reads_the_bundle_that_dir_names() {
    let bundle = bundle();
    let elsewhere = Scratch::new("elsewhere");
    let output = runnel(
        &elsewhere.0,
        &[
            "--json",
            "source",
            "list",
            "--dir",
            bundle.0.to_str().unwrap(),
        ],
    );
    let ids: Vec<String> = json_of(&output)["sources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|source| source["id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ids, ["pokeapi", "tickets"]);
}

#[test]
fn u7_t16_source_describe_json_names_the_values_the_schema_asks_for() {
    let bundle = bundle();
    let output = runnel(&bundle.0, &["--json", "source", "describe", "tickets"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(
        json_of(&output),
        json!({
            "schema_version": 1,
            "role": "source",
            "id": "tickets",
            "version": "0.2.0",
            "kind": "manifest",
            "origin": "local",
            "path": "manifests/tickets/manifest.yaml",
            "streams": [{"name": "tickets", "namespace": null,
                         "sync_modes": ["full_refresh", "incremental"],
                         "primary_key": ["id"], "cursor_field": "updated_at",
                         "schema_declared": true}],
            "values": [
                {"name": "api_key", "path": "/source/secrets/api_key", "type": "string",
                 "required": true, "secret": true, "default": null, "rules": {},
                 "description": "API key sent in the X-Api-Key header.",
                 "flag": "--source-secret api_key=REFERENCE"},
                {"name": "start_date", "path": "/source/config/start_date", "type": "string",
                 "required": true, "secret": false, "default": null, "rules": {"format": "date"},
                 "description": "First day to read.",
                 "flag": "--source-value start_date=VALUE"},
                {"name": "page_size", "path": "/source/config/page_size", "type": "integer",
                 "required": false, "secret": false, "default": 100,
                 "rules": {"minimum": 1, "maximum": 500}, "description": null,
                 "flag": "--source-value page_size=VALUE"}
            ]
        })
    );
}

#[test]
fn u7_t16_source_describe_text() {
    let bundle = bundle();
    let output = runnel(&bundle.0, &["source", "describe", "tickets"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(
        stdout(&output),
        "source tickets (version 0.2.0, kind manifest, local manifests/tickets/manifest.yaml)\n\
         \n\
         streams:\n\
         \x20 tickets  sync modes: full_refresh, incremental  primary key: id  cursor field: updated_at  schema: declared\n\
         \n\
         values:\n\
         \x20 api_key  string  required  secret  --source-secret api_key=REFERENCE\n\
         \x20   API key sent in the X-Api-Key header.\n\
         \x20 start_date  string  required  --source-value start_date=VALUE  format=date\n\
         \x20   First day to read.\n\
         \x20 page_size  integer  optional  default 100  --source-value page_size=VALUE  minimum=1 maximum=500\n"
    );
}

#[test]
fn u7_t16_a_shipped_source_describes_offline() {
    let empty = Scratch::new("shipped");
    let output = runnel(&empty.0, &["--json", "source", "describe", "pokeapi"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let described = json_of(&output);
    assert_eq!(described["origin"], "shipped");
    assert_eq!(described["path"], Value::Null);
    assert_eq!(described["streams"][0]["name"], "pokemon");
    assert_eq!(described["values"][0]["name"], "page_size");
    assert_eq!(
        described["values"][0]["flag"],
        "--source-value page_size=VALUE"
    );
    assert!(
        !empty.0.join("manifests").exists(),
        "describe writes nothing"
    );
}

#[test]
fn u7_t16_an_unknown_source_id_is_refused_with_the_code() {
    let empty = Scratch::new("unknown");
    let output = runnel(&empty.0, &["source", "describe", "nothing"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(
        stderr(&output).contains("RNL-MANIFEST-NOT-FOUND"),
        "{}",
        stderr(&output)
    );
}

#[test]
fn u7_t16_destination_list_and_describe() {
    let empty = Scratch::new("destinations");
    let output = runnel(&empty.0, &["--json", "destination", "list"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let listed = json_of(&output);
    assert_eq!(listed["schema_version"], 1);
    let ids: Vec<&str> = listed["destinations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["id"].as_str().unwrap())
        .collect();
    let mut expected: Vec<String> =
        std::fs::read_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../destinations"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
    expected.sort();
    assert_eq!(ids, expected.iter().map(String::as_str).collect::<Vec<_>>());
    for entry in listed["destinations"].as_array().unwrap() {
        assert!(entry["available"].is_boolean(), "{entry}");
        assert!(entry["destination_type"].is_string(), "{entry}");
        assert!(
            ["stable", "experimental"].contains(&entry["stability"].as_str().unwrap()),
            "{entry}"
        );
        if entry["available"] == json!(false) {
            assert!(
                entry["feature"].is_string() || entry.get("feature").is_none(),
                "{entry}"
            );
        }
    }
    let text = runnel(&empty.0, &["destination", "list"]);
    assert!(
        stdout(&text).starts_with("ID\tDESTINATION TYPE\tAVAILABLE\tSTABILITY\n"),
        "{}",
        stdout(&text)
    );
    assert!(
        stdout(&text).contains("\tpubsub\t") && stdout(&text).contains("\texperimental\n"),
        "{}",
        stdout(&text)
    );
    assert!(stdout(&text).contains("\tstable\n"), "{}", stdout(&text));

    let output = runnel(&empty.0, &["--json", "destination", "describe", "local"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let described = json_of(&output);
    assert_eq!(described["role"], "destination");
    assert_eq!(described["id"], "local");
    assert_eq!(described["destination_type"], "local");
    assert_eq!(described["stability"], "stable");
    assert_eq!(
        described["write_modes"],
        json!(["append", "overwrite", "append_deduped", "overwrite_deduped"])
    );
    assert_eq!(
        described["formats"],
        json!(["parquet", "avro", "csv", "orc", "jsonl"])
    );
    assert!(described["dual_source"].is_boolean());
    assert!(described["cdc_supported"].is_boolean());
    assert!(described["available"].is_boolean());
    let values = described["values"].as_array().unwrap();
    let path = values.iter().find(|value| value["name"] == "path").unwrap();
    assert_eq!(path["path"], "/destination/config/path");
    assert_eq!(path["required"], true);
    assert_eq!(path["flag"], "--destination-value path=VALUE");
    assert_eq!(path["type"], "string");
    // Required values come first.
    let first_optional = values
        .iter()
        .position(|value| value["required"] == false)
        .unwrap();
    assert!(
        values[..first_optional]
            .iter()
            .all(|value| value["required"] == true)
    );
    assert!(
        values[first_optional..]
            .iter()
            .all(|value| value["required"] == false)
    );
}

#[test]
fn u7_t16_a_destination_secret_has_its_own_flag_and_pointer() {
    let empty = Scratch::new("postgres");
    let output = runnel(&empty.0, &["--json", "destination", "describe", "postgres"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let described = json_of(&output);
    let password = described["values"]
        .as_array()
        .unwrap()
        .iter()
        .find(|value| value["name"] == "password_secret")
        .unwrap();
    assert_eq!(password["secret"], true);
    assert_eq!(password["path"], "/destination/secrets/password_secret");
    assert_eq!(
        password["flag"],
        "--destination-secret password_secret=REFERENCE"
    );
}

#[test]
fn u7_t16_an_unknown_destination_id_is_refused_with_the_code() {
    let empty = Scratch::new("no-destination");
    let output = runnel(&empty.0, &["destination", "describe", "nothing"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(
        stderr(&output).contains("RNL-MANIFEST-NOT-FOUND"),
        "{}",
        stderr(&output)
    );
}

/// One refusal test per removed command: exit 2, the registered code, the new path.
#[test]
fn u7_t17_removed_commands_leave_a_stub_that_names_the_new_path() {
    let empty = Scratch::new("removed");
    let cases: &[(&[&str], &str)] = &[
        (
            &["destination", "spec", "--type", "gcs"],
            "RNL-COMMAND-MOVED: destination spec moved to runnel destination describe <id>\n",
        ),
        (
            &["manifest", "config-schema", "--source", "manifest.yaml"],
            "RNL-COMMAND-MOVED: manifest config-schema moved to runnel source describe <id>\n",
        ),
        (
            &["init", "--source", "pokeapi", "--destination", "local"],
            "RNL-COMMAND-MOVED: init moved to runnel pipeline create (runnel source list for --list-sources, runnel manifest import for --manifest and --openapi)\n",
        ),
        (
            &["read", "--source", "manifest.yaml", "--stream", "items"],
            "RNL-COMMAND-MOVED: read --source moved to runnel pipeline create, then runnel read --pipeline <file>\n",
        ),
        (
            &["read", "--source", "official:pokeapi"],
            "RNL-COMMAND-MOVED: read --source moved to runnel pipeline create, then runnel read --pipeline <file>\n",
        ),
        (
            &["destination", "check", "--destination", "destination.yaml"],
            "RNL-COMMAND-MOVED: destination check --destination moved to runnel destination check --pipeline <file>\n",
        ),
        (
            &["init", "--list-sources"],
            "RNL-COMMAND-MOVED: init moved to runnel pipeline create (runnel source list for --list-sources, runnel manifest import for --manifest and --openapi)\n",
        ),
    ];
    for (args, message) in cases {
        let output = runnel(&empty.0, args);
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert_eq!(stderr(&output), *message, "{args:?}");
        assert_eq!(stdout(&output), "", "{args:?}");
    }
}

/// A bundle with one Pipeline that parses and one that does not.
fn pipelines_bundle() -> Scratch {
    let scratch = Scratch::new("pipelines");
    write(
        &scratch.0,
        "pipelines/pokemon/pipeline.yaml",
        "api_version: runnel/v1\nkind: pipeline\nid: pokemon\nsource: {\"manifest\":\"pokeapi\"}\ndestination: {\"manifest\":\"local\"}\nstreams: [{\"name\":\"pokemon\",\"sync_mode\":\"full_refresh\"}]\n",
    );
    write(
        &scratch.0,
        "pipelines/broken/pipeline.yaml",
        "api_version: [\n",
    );
    write(&scratch.0, "pipelines/notes/readme.txt", "not a pipeline\n");
    scratch
}

#[test]
fn u7_t16_pipeline_list_text_and_json() {
    let empty = Scratch::new("no-pipelines");
    let output = runnel(&empty.0, &["pipeline", "list"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(stdout(&output), "ID\tSOURCE\tDESTINATION\tSTREAMS\tPATH\n");

    let scratch = pipelines_bundle();
    let output = runnel(&scratch.0, &["pipeline", "list"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let text = stdout(&output);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines[0], "ID\tSOURCE\tDESTINATION\tSTREAMS\tPATH");
    assert!(
        lines[1].starts_with("broken\t-\t-\t-\tpipelines/broken/pipeline.yaml\tRNL-"),
        "{text}"
    );
    assert_eq!(
        lines[2],
        "pokemon\tpokeapi\tlocal\tpokemon\tpipelines/pokemon/pipeline.yaml"
    );
    assert_eq!(
        lines.len(),
        3,
        "a folder with no pipeline.yaml is not listed: {text}"
    );

    let output = runnel(&scratch.0, &["--json", "pipeline", "list"]);
    let listed = json_of(&output);
    assert_eq!(listed["schema_version"], 1);
    let pipelines = listed["pipelines"].as_array().unwrap();
    assert_eq!(pipelines.len(), 2);
    assert_eq!(pipelines[0]["id"], "broken");
    assert!(
        pipelines[0]["problem"]
            .as_str()
            .unwrap()
            .starts_with("RNL-")
    );
    assert_eq!(
        pipelines[1],
        json!({
            "id": "pokemon", "source": "pokeapi", "destination": "local",
            "streams": ["pokemon"], "path": "pipelines/pokemon/pipeline.yaml",
            "problem": null
        })
    );
}

#[test]
fn u7_t16_pipeline_list_reads_the_bundle_that_dir_names() {
    let scratch = pipelines_bundle();
    let elsewhere = Scratch::new("elsewhere");
    let dir = scratch.0.to_str().unwrap();
    let output = runnel(&elsewhere.0, &["pipeline", "list", "--dir", dir]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert!(stdout(&output).contains("pokemon\tpokeapi\tlocal"));
}
