//! The `transform` block through the run path.
//!
//! An origin pipeline publishes PokeAPI-shaped rows, nested `abilities` and `types` arrays
//! included, with the real object writer. A derived pipeline with a `transform` block reads that
//! view through `runnel-view`: its input run captures the rows, Runnel Transform runs one SQL file per output
//! table, and each output table is written by a nested run of its own. Origin, derived and every
//! output share one in-memory control store, and every HTTP and object operation is in memory.
//!
//! The stage, the capture sink and the in-memory family are the `runnel-transform-cli` library's own source.
//! The nested run's writer is the test's, built the way `runner.rs` builds it.

#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

mod run_path {
    use super::fixture_pipeline;
    use chrono::{DateTime, Utc};
    use runnel_core::{
        commit::{
            self, CasResult, CommitControlPort, CommitError, LeasePolicy, ObjectRef, RunFailure,
            RunManifest, TerminalStatus, VersionedObject,
        },
        destinations::{self, DestinationRegistration, ObjectDestinationContract},
        execution::{
            CancellationPort, Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits,
            NeverCancelled, ObjectPort,
        },
    };
    use runnel_formats::{BatchLimits, ConfiguredRecordSink};
    use runnel_transform_cli::transform;
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};
    use std::{
        collections::{BTreeMap, BTreeSet},
        path::{Path, PathBuf},
        sync::{Arc, Mutex, Once},
        time::Duration,
    };
    use transform::run::{
        NestedRun, NoHttp, NoSecrets, OutputRunner, Stage, output_configurations, output_documents,
        plan_of, run_transform,
    };

    const DESTINATION_TYPE: &str = "transform-test";
    const TIMEOUT: Duration = Duration::from_secs(5);
    const MAX_BYTES: usize = 2 * 1024 * 1024;
    const ABILITIES_SQL: &str = include_str!("fixtures/transform/pokemon_abilities.sql");
    const PRIMARY_TYPE_SQL: &str = include_str!("fixtures/transform/pokemon_primary_type.sql");

    #[derive(Default)]
    struct Objects {
        objects: BTreeMap<String, VersionedObject>,
        generation: u64,
    }

    /// One in-memory store: the control state and the objects of every pipeline.
    #[derive(Clone, Default)]
    struct Memory(Arc<Mutex<Objects>>);

    impl CommitControlPort for Memory {
        fn read(
            &mut self,
            path: &str,
            _: Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            Ok(self.0.lock().unwrap().objects.get(path).cloned())
        }
        fn create_immutable(
            &mut self,
            path: &str,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, CommitError> {
            match self.compare_and_swap(path, None, bytes, timeout)? {
                CasResult::Written { generation } => Ok(generation),
                CasResult::Conflict => Err(CommitError::ConcurrentModification),
            }
        }
        fn compare_and_swap(
            &mut self,
            path: &str,
            expected: Option<u64>,
            bytes: Vec<u8>,
            _: Duration,
        ) -> Result<CasResult, CommitError> {
            let mut state = self.0.lock().unwrap();
            if state.objects.get(path).map(|object| object.generation) != expected {
                return Ok(CasResult::Conflict);
            }
            state.generation += 1;
            let generation = state.generation;
            state
                .objects
                .insert(path.into(), VersionedObject { bytes, generation });
            Ok(CasResult::Written { generation })
        }
        fn verify_output(
            &mut self,
            object: &ObjectRef,
            timeout: Duration,
        ) -> Result<(), CommitError> {
            self.read_output(object, MAX_BYTES, timeout).map(|_| ())
        }
        fn read_output(
            &mut self,
            object: &ObjectRef,
            max_bytes: usize,
            _: Duration,
        ) -> Result<Vec<u8>, CommitError> {
            let state = self.0.lock().unwrap();
            let stored = state
                .objects
                .get(&object.path)
                .ok_or(CommitError::InvalidPreparedOutput)?;
            if stored.generation != object.generation
                || stored.bytes.len() > max_bytes
                || stored.bytes.len() as u64 != object.bytes
                || hex::encode(Sha256::digest(&stored.bytes)) != object.sha256
            {
                return Err(CommitError::InvalidPreparedOutput);
            }
            Ok(stored.bytes.clone())
        }
    }

    impl ObjectPort for Memory {
        fn put(
            &mut self,
            path: &str,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, ExecutionError> {
            self.create_immutable(path, bytes, timeout)
                .map_err(|_| ExecutionError::Sink)
        }
    }

    impl runnel_iceberg::TableObjectRead for Memory {
        fn read_table_object(
            &mut self,
            path: &str,
            max_bytes: usize,
            _timeout: Duration,
        ) -> Result<Vec<u8>, ExecutionError> {
            let state = self.0.lock().unwrap();
            let stored = state.objects.get(path).ok_or(ExecutionError::Sink)?;
            if stored.bytes.len() > max_bytes {
                return Err(ExecutionError::Budget);
            }
            Ok(stored.bytes.clone())
        }
    }

    /// A control store that refuses to verify the staged objects of a commit, which fails the run's
    /// commit after its objects are written: the commit failure of one output.
    struct RefusesVerification<'a, C> {
        inner: &'a mut C,
        armed: bool,
    }

    impl<C: CommitControlPort> CommitControlPort for RefusesVerification<'_, C> {
        fn read(
            &mut self,
            path: &str,
            timeout: Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            self.inner.read(path, timeout)
        }
        fn create_immutable(
            &mut self,
            path: &str,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, CommitError> {
            self.inner.create_immutable(path, bytes, timeout)
        }
        fn compare_and_swap(
            &mut self,
            path: &str,
            expected: Option<u64>,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<CasResult, CommitError> {
            self.inner.compare_and_swap(path, expected, bytes, timeout)
        }
        fn verify_output(
            &mut self,
            object: &ObjectRef,
            timeout: Duration,
        ) -> Result<(), CommitError> {
            if self.armed {
                return Err(CommitError::StoreFailure);
            }
            self.inner.verify_output(object, timeout)
        }
        fn verify_outputs(
            &mut self,
            objects: &[ObjectRef],
            timeout: Duration,
        ) -> Result<(), CommitError> {
            if self.armed {
                return Err(CommitError::StoreFailure);
            }
            self.inner.verify_outputs(objects, timeout)
        }
        fn read_output(
            &mut self,
            object: &ObjectRef,
            max_bytes: usize,
            timeout: Duration,
        ) -> Result<Vec<u8>, CommitError> {
            self.inner.read_output(object, max_bytes, timeout)
        }
    }

    /// The origin's HTTP source: one endpoint that answers with the rows the test sets.
    struct Http {
        rows: Vec<Value>,
    }

    impl HttpPort for Http {
        fn send(
            &mut self,
            request: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            let path = request.url.split('?').next().unwrap();
            assert_eq!(path, "https://fixture.invalid/api/pokemon");
            Ok(HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: serde_json::to_vec(&json!({"records": self.rows})).unwrap(),
            })
        }
    }

    struct FixedTime;

    impl Clock for FixedTime {
        fn now(&self) -> DateTime<Utc> {
            DateTime::parse_from_rfc3339("2026-01-10T12:00:00Z")
                .unwrap()
                .with_timezone(&Utc)
        }
        fn elapsed(&self) -> Duration {
            Duration::ZERO
        }
        fn sleep(&mut self, _: Duration) {
            panic!("the bounded fixture must not retry")
        }
        fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
            Some(Box::new(FixedTime))
        }
    }

    fn lease_policy() -> LeasePolicy {
        LeasePolicy::new(
            Duration::from_secs(30),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(300),
            Duration::from_secs(10),
        )
        .unwrap()
    }

    /// A lease policy whose time to live is `ttl`: the stage bounds each query by it.
    fn lease_with_ttl(ttl: Duration) -> LeasePolicy {
        LeasePolicy::new(
            ttl,
            ttl / 3,
            Duration::from_millis(1),
            Duration::from_secs(300),
            ttl / 3,
        )
        .unwrap()
    }

    fn limits() -> Limits {
        Limits {
            requests: 32,
            pages: 32,
            records: 64,
            response_bytes: MAX_BYTES,
            total_bytes: MAX_BYTES,
            retries: 0,
            ..Limits::default()
        }
    }

    // ---- the documents -------------------------------------------------------------------------

    fn pokemon(id: i64, name: &str, abilities: &[(&str, bool)], types: &[&str]) -> Value {
        json!({
            "id": id, "name": name,
            "abilities": abilities.iter().enumerate().map(|(slot, (ability, hidden))| json!({
                "ability": {"name": ability, "url": format!("https://pokeapi.co/api/v2/ability/{slot}/")},
                "is_hidden": hidden, "slot": slot + 1,
            })).collect::<Vec<_>>(),
            "types": types.iter().enumerate().map(|(slot, kind)| json!({
                "slot": slot + 1, "type": {"name": kind, "url": format!("https://pokeapi.co/api/v2/type/{slot}/")},
            })).collect::<Vec<_>>(),
        })
    }

    fn bulbasaur() -> Value {
        pokemon(
            1,
            "bulbasaur",
            &[("overgrow", false), ("chlorophyll", true)],
            &["grass", "poison"],
        )
    }
    fn ivysaur() -> Value {
        pokemon(
            2,
            "ivysaur",
            &[("overgrow", false), ("chlorophyll", true)],
            &["grass", "poison"],
        )
    }
    fn venusaur() -> Value {
        pokemon(
            3,
            "venusaur",
            &[("overgrow", false), ("chlorophyll", true)],
            &["grass", "poison"],
        )
    }

    fn origin_schema() -> Value {
        json!({"type": "object", "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}, "required": ["id"]})
    }

    fn origin_source() -> Value {
        json!({
            "api_version": "runnel/v1",
            "kind": "manifest",
            "id": "pokemon-origin",
            "version": "0.1.0",
            "config_schema": {"type": "object", "additionalProperties": false, "properties": {}},
            "base_url": "https://fixture.invalid/api/",
            "auth": {"type": "none"},
            "check": {"stream_names": ["pokemon"]},
            "streams": [{
                "name": "pokemon",
                "path": "pokemon",
                "method": "GET",
                "records_path": ["records"],
                "schema": origin_schema(),
            }],
        })
    }

    fn origin_destination() -> Value {
        json!({
            "type": DESTINATION_TYPE, "bucket": "memory", "prefix": "origin", "format": "parquet",
            "write_mode": "append", "schema": origin_schema()
        })
    }

    fn abilities_schema() -> Value {
        json!({"type": "object", "properties": {
            "pokemon_id": {"type": "integer"}, "pokemon_name": {"type": "string"},
            "ability_name": {"type": "string"}, "is_hidden": {"type": "boolean"},
            "source_raw_id": {"type": "string"}
        }})
    }

    fn primary_type_schema() -> Value {
        json!({"type": "object", "properties": {
            "pokemon_id": {"type": "integer"}, "primary_type": {"type": "string"},
            "source_raw_id": {"type": "string"}
        }})
    }

    /// The outputs of the stage, without their schemas: [`write_derived`] adds them.
    fn stage_outputs(primary_keys: bool) -> Value {
        let key = |columns: &[&str]| {
            if primary_keys {
                json!(columns)
            } else {
                Value::Null
            }
        };
        let mut abilities = json!({"sql": "transform/pokemon_abilities.sql"});
        let mut primary_type = json!({"sql": "transform/pokemon_primary_type.sql"});
        if primary_keys {
            abilities["primary_key"] = key(&["pokemon_id", "ability_name"]);
            primary_type["primary_key"] = key(&["pokemon_id"]);
        }
        json!({"pokemon_abilities": abilities, "pokemon_primary_type": primary_type})
    }

    /// One test's world: its own pipeline IDs, its own origin bucket, its own store.
    struct World {
        name: String,
        store: Memory,
        dir: PathBuf,
    }

    impl World {
        fn origin_id(&self) -> String {
            format!("origin-{}", self.name)
        }
        fn derived_id(&self) -> String {
            format!("derived-{}", self.name)
        }
        fn output_id(&self, table: &str) -> String {
            format!("{}--{table}", self.derived_id())
        }
    }

    /// The origin opens its store through the bucket its source document names, one per test.
    static STORES: Mutex<BTreeMap<String, Memory>> = Mutex::new(BTreeMap::new());
    static REGISTER: Once = Once::new();

    fn register() {
        REGISTER.call_once(|| {
            destinations::register(DestinationRegistration {
                destination_type: DESTINATION_TYPE,
                contract: Arc::new(ObjectDestinationContract::new(DESTINATION_TYPE)),
                flags: Default::default(),
                terminal_records: None,
            })
            .unwrap();
            runnel_view::register(Arc::new(
                |origin: &runnel_view::OriginLocation| -> Result<Box<dyn CommitControlPort>, ExecutionError> {
                    STORES
                        .lock()
                        .unwrap()
                        .get(origin.name())
                        .cloned()
                        .map(|store| Box::new(store) as Box<dyn CommitControlPort>)
                        .ok_or(ExecutionError::Configuration)
                },
            ))
            .unwrap();
            transform::family::register().unwrap();
        });
    }

    fn write_files(dir: &Path, documents: &[(&str, String)]) {
        for (file, text) in documents {
            let path = dir.join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        }
    }

    fn json_text(value: &Value) -> String {
        serde_json::to_string(value).unwrap()
    }

    fn world(name: &str) -> World {
        register();
        let store = Memory::default();
        STORES
            .lock()
            .unwrap()
            .insert(format!("bucket-{name}"), store.clone());
        // The project directory is the `pipelines` folder of a bundle, so that the Pipeline
        // finds `manifests/<id>/manifest.yaml` beside it.
        let dir = std::env::temp_dir()
            .join(format!(
                "runnel-transform-run-{name}-{}",
                uuid::Uuid::new_v4()
            ))
            .join("pipelines");
        std::fs::create_dir_all(&dir).unwrap();
        World {
            name: name.to_owned(),
            store,
            dir,
        }
    }

    /// Writes the derived project: a `runnel-view` source, the pipeline with one stage over
    /// `outputs`, and the destination that declares the two output tables.
    fn write_derived(world: &World, outputs: &Value, primary_type_schema: &Value) {
        let derived = json!({
            "api_version": "runnel/v1", "kind": "runnel-view",
            "origin": {"pipeline_id": world.origin_id(), "bucket": format!("bucket-{}", world.name), "format": "parquet"},
            "streams": [{"name": "pokemon"}]
        });
        let mut outputs = outputs.clone();
        for (table, schema) in [
            ("pokemon_abilities", abilities_schema()),
            ("pokemon_primary_type", primary_type_schema.clone()),
        ] {
            // An output the test left out has no schema to give.
            if let Some(output) = outputs.get_mut(table) {
                output["schema"] = schema;
            }
        }
        let pipeline = json!({
            "api_version": "runnel/v1",
            "kind": "pipeline",
            "id": world.derived_id(),
            "source": {"manifest": "origin-view"},
            "destination": derived_destination(),
            "streams": [{"name": "pokemon", "sync_mode": "incremental"}],
            "transform": {(world.derived_id()): {
                "inputs": [{"stream": "pokemon"}],
                "outputs": outputs,
                "output": {"prefix": "derived"},
            }},
        });
        write_files(
            &world.dir,
            &[
                (VIEW_MANIFEST, json_text(&derived)),
                ("pipeline.json", json_text(&pipeline)),
                ("transform/pokemon_abilities.sql", ABILITIES_SQL.to_owned()),
                (
                    "transform/pokemon_primary_type.sql",
                    PRIMARY_TYPE_SQL.to_owned(),
                ),
            ],
        );
    }

    /// The `runnel-view` manifest of the derived project, from its `pipelines` folder. YAML reads
    /// the JSON text the tests write.
    const VIEW_MANIFEST: &str = "../manifests/origin-view/manifest.yaml";

    /// The destination block of the derived project.
    fn derived_destination() -> Value {
        json!({"manifest": DESTINATION_TYPE, "config": {"bucket": "memory", "format": "parquet"}})
    }

    /// Rewrites the destination block of the derived Pipeline.
    fn edit_destination(world: &World, edit: impl FnOnce(&mut Value)) {
        let path = world.dir.join("pipeline.json");
        let mut pipeline: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        edit(&mut pipeline["destination"]);
        std::fs::write(&path, json_text(&pipeline)).unwrap();
    }

    fn load_derived(
        world: &World,
    ) -> Result<runnel_core::ValidatedConfiguration, Vec<&'static str>> {
        runnel_core::load_pipeline(
            &world.dir.join("pipeline.json"),
            runnel_core::LoadScope::All,
            None,
        )
        .map_err(|failure| {
            for d in &failure.0 {
                eprintln!(
                    "refused: {} {} {} {}",
                    d.code, d.document, d.path, d.message
                );
            }
            failure.0.iter().map(|d| d.code).collect()
        })
    }

    /// The origin publishes `rows` as its next view object.
    fn publish_origin(world: &World, run_id: &str, rows: Vec<Value>) {
        let dir = world.dir.join("origin");
        write_files(
            &dir,
            &[
                ("source.json", json_text(&origin_source())),
                (
                    "pipeline.json",
                    json_text(
                        &json!({"id": world.origin_id(), "streams": [{"name": "pokemon", "sync_mode": "full_refresh"}]}),
                    ),
                ),
                ("destination.json", json_text(&origin_destination())),
            ],
        );
        let origin = fixture_pipeline::load(
            &dir.join("source.json"),
            &dir.join("pipeline.json"),
            &dir.join("destination.json"),
        )
        .unwrap_or_else(|error| panic!("origin admission failed: {error:?}"));
        let mut store = world.store.clone();
        let output = world.store.clone();
        let pipeline = origin.pipeline_id.clone();
        let (manifest, _) = commit::run_object_with_ports(
            &origin,
            run_id,
            "attempt",
            "worker",
            &limits(),
            |destination| {
                let selected = origin
                    .plan
                    .selected_stream_descriptors()
                    .iter()
                    .map(|stream| stream.source_index)
                    .collect::<Vec<_>>();
                ConfiguredRecordSink::new_for_selection(
                    output,
                    destination,
                    pipeline.clone(),
                    run_id.into(),
                    "attempt".into(),
                    batch_limits(),
                    &selected,
                )
            },
            &mut store,
            &mut Http { rows },
            &mut NoSecrets,
            &mut FixedTime,
            &NeverCancelled,
            lease_policy(),
        )
        .expect("the origin run starts");
        assert_eq!(manifest.status, TerminalStatus::Succeeded, "{manifest:?}");
    }

    fn batch_limits() -> BatchLimits {
        BatchLimits {
            records: 8,
            bytes: MAX_BYTES,
            upload_timeout: TIMEOUT,
        }
    }

    // ---- the run -------------------------------------------------------------------------------

    /// What the nested runs saw: the table and run ID of each, in order.
    type Invocations = Arc<Mutex<Vec<(String, String)>>>;

    /// The tables whose nested run fails its commit.
    type Faults = Arc<Mutex<BTreeSet<String>>>;

    fn nested_runner(store: &Memory, seen: &Invocations, faults: &Faults) -> OutputRunner<Memory> {
        let (objects, seen, faults) = (store.clone(), seen.clone(), faults.clone());
        Box::new(move |run: NestedRun<'_, Memory>| {
            seen.lock()
                .unwrap()
                .push((run.output.table.clone(), run.run_id.to_owned()));
            let selected = run
                .output
                .loaded
                .plan
                .selected_stream_descriptors()
                .iter()
                .map(|stream| stream.source_index)
                .collect::<Vec<_>>();
            let pipeline = run.output.pipeline_id.clone();
            let run_id = run.run_id.to_owned();
            let attempt = run.attempt_id.to_owned();
            let mut control = RefusesVerification {
                armed: faults.lock().unwrap().contains(&run.output.table),
                inner: run.control,
            };
            let (manifest, _) = commit::run_object_with_ports(
                &run.output.loaded,
                run.run_id,
                run.attempt_id,
                run.owner,
                run.limits,
                |destination| {
                    ConfiguredRecordSink::new_for_selection(
                        objects.clone(),
                        destination,
                        pipeline.clone(),
                        run_id.clone(),
                        attempt.clone(),
                        batch_limits(),
                        &selected,
                    )
                },
                &mut control,
                &mut NoHttp,
                &mut NoSecrets,
                &mut FixedTime,
                &NeverCancelled,
                lease_policy(),
            )?;
            Ok(manifest)
        })
    }

    fn stage_of(
        world: &World,
        loaded: &runnel_core::ValidatedConfiguration,
        seen: &Invocations,
        faults: &Faults,
    ) -> Stage<Memory> {
        let plan = plan_of(loaded)
            .unwrap_or_else(|failure| panic!("the block is refused: {failure:?}"))
            .expect("the pipeline has a block");
        let outputs = output_configurations(loaded, &plan).expect("the outputs load");
        Stage {
            plan,
            outputs,
            runner: nested_runner(&world.store, seen, faults),
            retry_pending: None,
            now: Box::new(|| FixedTime.now()),
            memory_bytes: transform::LIMITS.max_memory_bytes,
        }
    }

    fn run_derived_with(
        world: &World,
        loaded: &runnel_core::ValidatedConfiguration,
        stage: Stage<Memory>,
        run_id: &str,
    ) -> Result<(RunManifest, bool), RunFailure> {
        run_derived_limited(world, loaded, stage, run_id, limits())
    }

    fn run_derived_limited(
        world: &World,
        loaded: &runnel_core::ValidatedConfiguration,
        stage: Stage<Memory>,
        run_id: &str,
        limits: Limits,
    ) -> Result<(RunManifest, bool), RunFailure> {
        run_transform(
            loaded,
            stage,
            run_id,
            "attempt",
            "worker",
            &limits,
            world.store.clone(),
            &mut Http { rows: Vec::new() },
            &mut NoSecrets,
            &mut FixedTime,
            &NeverCancelled,
            lease_policy(),
        )
    }

    fn run_derived(
        world: &World,
        loaded: &runnel_core::ValidatedConfiguration,
        run_id: &str,
        seen: &Invocations,
        faults: &Faults,
    ) -> RunManifest {
        let stage = stage_of(world, loaded, seen, faults);
        let (manifest, reused) =
            run_derived_with(world, loaded, stage, run_id).expect("the run starts");
        assert!(!reused);
        manifest
    }

    fn no_faults() -> Faults {
        Arc::new(Mutex::new(BTreeSet::new()))
    }

    fn invocations() -> Invocations {
        Arc::new(Mutex::new(Vec::new()))
    }

    fn fault(faults: &Faults, table: &str, on: bool) {
        let mut faults = faults.lock().unwrap();
        if on {
            faults.insert(table.to_owned());
        } else {
            faults.remove(table);
        }
    }

    /// Every row of one output table's committed view, decoded from its parquet objects.
    fn table_rows(world: &World, table: &str) -> Vec<Value> {
        let mut store = world.store.clone();
        let key = format!(r#"[null,"{table}"]"#);
        let Some(view) =
            commit::resolve_stream_view(&mut store, &world.output_id(table), &key, TIMEOUT)
                .unwrap()
        else {
            return Vec::new();
        };
        view.objects
            .iter()
            .flat_map(|object| {
                let bytes = store.read_output(object, MAX_BYTES, TIMEOUT).unwrap();
                runnel_formats::decode_parquet_records(&bytes, MAX_BYTES, 64).unwrap()
            })
            .collect()
    }

    fn ability_keys(rows: &[Value]) -> Vec<(i64, String)> {
        let mut keys: Vec<_> = rows
            .iter()
            .map(|row| {
                (
                    row["pokemon_id"].as_i64().unwrap(),
                    row["ability_name"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        keys.sort();
        keys
    }

    fn tables_written(world: &World) -> Vec<&'static str> {
        ["pokemon_abilities", "pokemon_primary_type"]
            .into_iter()
            .filter(|table| !table_rows(world, table).is_empty())
            .collect()
    }

    // ---- a. success ----------------------------------------------------------------------------

    #[test]
    fn a_valid_block_writes_every_output_table() {
        let world = world("success");
        publish_origin(&world, "origin-1", vec![bulbasaur(), ivysaur()]);
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        let loaded = load_derived(&world).expect("the block validates");
        let seen = invocations();

        let manifest = run_derived(&world, &loaded, "derived-1", &seen, &no_faults());

        assert_eq!(manifest.status, TerminalStatus::Succeeded, "{manifest:?}");
        assert!(
            manifest.outputs.is_empty(),
            "the input stream commits no object"
        );
        assert_eq!(
            ability_keys(&table_rows(&world, "pokemon_abilities")),
            [
                (1, "chlorophyll".to_owned()),
                (1, "overgrow".to_owned()),
                (2, "chlorophyll".to_owned()),
                (2, "overgrow".to_owned())
            ]
        );
        let types = table_rows(&world, "pokemon_primary_type");
        assert_eq!(types.len(), 2, "{types:?}");
        assert!(types.iter().all(|row| row["primary_type"] == "grass"));
        let order: Vec<_> = seen
            .lock()
            .unwrap()
            .iter()
            .map(|(table, _)| table.clone())
            .collect();
        assert_eq!(order, ["pokemon_abilities", "pokemon_primary_type"]);
    }

    /// The documents of a real deployment are YAML. The block must be found in them: a run that
    /// misses it would copy the input streams as an ordinary view read and write no output table.
    #[test]
    fn a_block_in_yaml_documents_is_found_and_run() {
        let world = world("yaml-documents");
        publish_origin(&world, "origin-1", vec![bulbasaur(), ivysaur()]);
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        write_files(
            &world.dir,
            &[(
                "pipeline.yaml",
                format!(
                    "api_version: runnel/v1\nkind: pipeline\nid: {id}\nsource:\n  manifest: origin-view\ndestination:\n  manifest: {DESTINATION_TYPE}\n  config:\n    bucket: memory\n    format: parquet\nstreams:\n  - name: pokemon\n    sync_mode: incremental\ntransform:\n  {id}:\n    inputs: [{{stream: pokemon}}]\n    output: {{prefix: derived}}\n    outputs:\n      pokemon_abilities:\n        sql: transform/pokemon_abilities.sql\n        primary_key: [pokemon_id, ability_name]\n        schema: {{type: object, properties: {{pokemon_id: {{type: integer}}, pokemon_name: {{type: string}}, ability_name: {{type: string}}, is_hidden: {{type: boolean}}, source_raw_id: {{type: string}}}}}}\n      pokemon_primary_type:\n        sql: transform/pokemon_primary_type.sql\n        primary_key: [pokemon_id]\n        schema: {{type: object, properties: {{pokemon_id: {{type: integer}}, primary_type: {{type: string}}, source_raw_id: {{type: string}}}}}}\n",
                    id = world.derived_id()
                ),
            )],
        );
        let loaded = runnel_core::load_pipeline(
            &world.dir.join("pipeline.yaml"),
            runnel_core::LoadScope::All,
            None,
        )
        .expect("the YAML block validates");
        assert!(transform::run::has_block(&loaded), "the block is missed");
        let seen = invocations();

        let manifest = run_derived(&world, &loaded, "derived-1", &seen, &no_faults());

        assert_eq!(manifest.status, TerminalStatus::Succeeded, "{manifest:?}");
        assert_eq!(table_rows(&world, "pokemon_abilities").len(), 4);
        assert_eq!(table_rows(&world, "pokemon_primary_type").len(), 2);
    }

    // ---- a join across two streams, one of which has no new row ----------------------------------

    /// An origin of several streams, each a list of `{id, name}` rows at `https://fixture.invalid/api/<stream>`.
    struct MultiHttp(BTreeMap<String, Vec<Value>>);

    impl HttpPort for MultiHttp {
        fn send(
            &mut self,
            request: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            let path = request.url.split('?').next().unwrap();
            let stream = path.strip_prefix("https://fixture.invalid/api/").unwrap();
            Ok(HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: serde_json::to_vec(&json!({"records": self.0[stream]})).unwrap(),
            })
        }
    }

    /// The origin publishes one commit holding `streams`, in the order given. A stream with no rows
    /// writes no object.
    fn publish_origin_streams(world: &World, run_id: &str, streams: &[(&str, Vec<Value>)]) {
        let dir = world.dir.join("origin");
        let mut source = origin_source();
        let template = source["streams"][0].clone();
        source["streams"] = Value::Array(
            streams
                .iter()
                .map(|(name, _)| {
                    let mut stream = template.clone();
                    stream["name"] = json!(name);
                    stream["path"] = json!(name);
                    stream
                })
                .collect(),
        );
        source["check"]["stream_names"] = json!([streams[0].0]);
        write_files(
            &dir,
            &[
                ("source.json", json_text(&source)),
                (
                    "pipeline.json",
                    json_text(&json!({
                        "id": world.origin_id(),
                        "streams": streams.iter().map(|(name, _)| json!({"name": name, "sync_mode": "full_refresh"})).collect::<Vec<_>>(),
                    })),
                ),
                ("destination.json", json_text(&origin_destination())),
            ],
        );
        let origin = fixture_pipeline::load(
            &dir.join("source.json"),
            &dir.join("pipeline.json"),
            &dir.join("destination.json"),
        )
        .unwrap_or_else(|error| panic!("origin admission failed: {error:?}"));
        let mut store = world.store.clone();
        let output = world.store.clone();
        let pipeline = origin.pipeline_id.clone();
        let rows = streams
            .iter()
            .map(|(name, rows)| ((*name).to_owned(), rows.clone()))
            .collect();
        let (manifest, _) = commit::run_object_with_ports(
            &origin,
            run_id,
            "attempt",
            "worker",
            &limits(),
            |destination| {
                let selected = origin
                    .plan
                    .selected_stream_descriptors()
                    .iter()
                    .map(|stream| stream.source_index)
                    .collect::<Vec<_>>();
                ConfiguredRecordSink::new_for_selection(
                    output,
                    destination,
                    pipeline.clone(),
                    run_id.into(),
                    "attempt".into(),
                    batch_limits(),
                    &selected,
                )
            },
            &mut store,
            &mut MultiHttp(rows),
            &mut NoSecrets,
            &mut FixedTime,
            &NeverCancelled,
            lease_policy(),
        )
        .expect("the origin run starts");
        assert_eq!(manifest.status, TerminalStatus::Succeeded, "{manifest:?}");
    }

    /// A derived project over streams `pokemon` and `kind` with one output, the join of the two.
    fn write_join_derived(world: &World) {
        let source = json!({
            "api_version": "runnel/v1", "kind": "runnel-view",
            "origin": {"pipeline_id": world.origin_id(), "bucket": format!("bucket-{}", world.name), "format": "parquet"},
            "streams": [{"name": "pokemon"}, {"name": "kind"}]
        });
        let pipeline = json!({
            "api_version": "runnel/v1",
            "kind": "pipeline",
            "id": world.derived_id(),
            "source": {"manifest": "origin-view"},
            "destination": derived_destination(),
            "streams": [
                {"name": "pokemon", "sync_mode": "incremental"},
                {"name": "kind", "sync_mode": "incremental"}
            ],
            "transform": {(world.derived_id()): {
                "inputs": [{"stream": "pokemon"}, {"stream": "kind"}],
                "output": {"prefix": "derived"},
                "outputs": {"pokemon_kinds": {
                    "sql": "transform/pokemon_kinds.sql", "primary_key": ["pokemon_id"],
                    "schema": {"type": "object", "properties": {
                        "pokemon_id": {"type": "integer"}, "kind_name": {"type": "string"}
                    }},
                }},
            }},
        });
        write_files(
            &world.dir,
            &[
                (VIEW_MANIFEST, json_text(&source)),
                ("pipeline.json", json_text(&pipeline)),
                (
                    "transform/pokemon_kinds.sql",
                    "SELECT p.\"id\" AS pokemon_id, k.\"name\" AS kind_name \
                     FROM pokemon p JOIN kind k ON k.\"id\" = p.\"id\""
                        .to_owned(),
                ),
            ],
        );
    }

    /// The origin cursor of the derived pipeline, as its commit pointer holds it.
    fn origin_cursor(world: &World) -> Value {
        let mut store = world.store.clone();
        let pointer = store
            .read(&commit::pointer_path(&world.derived_id()), TIMEOUT)
            .unwrap()
            .expect("the derived pointer");
        serde_json::from_slice::<Value>(&pointer.bytes).unwrap()["cursor_states"].clone()
    }

    /// A stream with no new row in a run that has rows in another stream is an empty relation, typed
    /// with the origin schema, so a join against it plans and gives no row. The output of zero rows
    /// commits, and the origin cursor moves. A run with no new row in any stream runs no SQL.
    #[test]
    fn a_join_with_a_side_that_has_no_new_rows_runs_over_an_empty_relation() {
        let world = world("join-idle");
        write_join_derived(&world);
        let seen = invocations();

        // Both sides have rows: the join matches pokemon 1 only.
        publish_origin_streams(
            &world,
            "origin-1",
            &[
                (
                    "pokemon",
                    vec![
                        json!({"id": 1, "name": "bulbasaur"}),
                        json!({"id": 2, "name": "ivysaur"}),
                    ],
                ),
                ("kind", vec![json!({"id": 1, "name": "grass"})]),
            ],
        );
        let loaded = load_derived(&world).expect("the block validates");
        let first = run_derived(&world, &loaded, "derived-1", &seen, &no_faults());
        assert_eq!(first.status, TerminalStatus::Succeeded, "{first:?}");
        let rows = table_rows(&world, "pokemon_kinds");
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0]["kind_name"], "grass");
        let cursor_after_first = origin_cursor(&world);

        // Only `pokemon` has new rows. `kind` is idle: the join runs over an empty relation.
        publish_origin_streams(
            &world,
            "origin-2",
            &[
                ("pokemon", vec![json!({"id": 3, "name": "venusaur"})]),
                ("kind", Vec::new()),
            ],
        );
        transform::capture_details();
        let second = run_derived(&world, &loaded, "derived-2", &seen, &no_faults());
        assert_eq!(
            second.status,
            TerminalStatus::Succeeded,
            "{second:?} {:?}",
            transform::take_details()
        );
        assert_eq!(
            table_rows(&world, "pokemon_kinds").len(),
            1,
            "the join gave no new row"
        );
        assert_ne!(
            origin_cursor(&world),
            cursor_after_first,
            "the origin cursor moved"
        );
        let runs = seen.lock().unwrap().len();
        assert_eq!(runs, 2, "the empty output still ran its output run");

        // Nothing new in any stream: no SQL runs and no output run starts.
        let cursor_after_second = origin_cursor(&world);
        let third = run_derived(&world, &loaded, "derived-3", &seen, &no_faults());
        assert_eq!(third.status, TerminalStatus::Succeeded, "{third:?}");
        assert_eq!(seen.lock().unwrap().len(), runs, "no output run started");
        assert_eq!(origin_cursor(&world), cursor_after_second);
    }

    // ---- b. a SQL error ------------------------------------------------------------------------

    /// A secret-looking value in a cell of the origin must not reach any text a run produces: not the
    /// detail line printed below the diagnostic, not the diagnostic, not the run's outcome. A planning
    /// error keeps the engine's message, which names the column.
    #[test]
    fn a_sql_failure_names_its_cause_and_never_a_cell() {
        const SECRET: &str = "sk_live_9f3a1c77e0b24d58";
        let world = world("sql-secret");
        publish_origin(
            &world,
            "origin-1",
            vec![pokemon(1, SECRET, &[("overgrow", false)], &["grass"])],
        );
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        write_files(
            &world.dir,
            &[(
                "transform/pokemon_primary_type.sql",
                "SELECT CAST(\"name\" AS BIGINT) AS pokemon_id, 'grass' AS primary_type, \
                 _runnel_raw_id AS source_raw_id FROM pokemon"
                    .to_owned(),
            )],
        );
        let loaded = load_derived(&world).expect("the block validates");
        transform::capture_details();

        let manifest = run_derived(&world, &loaded, "derived-1", &Arc::default(), &no_faults());

        assert_eq!(manifest.status, TerminalStatus::Failed, "{manifest:?}");
        let details = transform::take_details().join("\n");
        assert!(details.contains("pokemon_primary_type"), "{details}");
        assert!(details.contains("cast error"), "{details}");
        assert!(!details.contains(SECRET), "{details}");
        assert!(!format!("{manifest:?}").contains(SECRET));

        // A planning error keeps the engine's message: the column it names is in the SQL, not the data.
        write_files(
            &world.dir,
            &[(
                "transform/pokemon_primary_type.sql",
                "SELECT no_such_column FROM pokemon".to_owned(),
            )],
        );
        let loaded = load_derived(&world).expect("the block validates");
        let manifest = run_derived(&world, &loaded, "derived-2", &Arc::default(), &no_faults());
        assert_eq!(manifest.status, TerminalStatus::Failed, "{manifest:?}");
        let details = transform::take_details().join("\n");
        assert!(details.contains("no_such_column"), "{details}");
        assert!(!details.contains(SECRET), "{details}");
    }

    #[test]
    fn a_sql_error_leaves_the_destination_untouched() {
        let world = world("sql-error");
        publish_origin(&world, "origin-1", vec![bulbasaur(), ivysaur()]);
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        write_files(
            &world.dir,
            &[(
                "transform/pokemon_primary_type.sql",
                "SELECT nope FROM pokemon".to_owned(),
            )],
        );
        let loaded = load_derived(&world).expect("the block validates");
        let seen = invocations();

        let manifest = run_derived(&world, &loaded, "derived-1", &seen, &no_faults());

        assert_eq!(manifest.status, TerminalStatus::Failed, "{manifest:?}");
        assert!(seen.lock().unwrap().is_empty(), "no output run started");
        assert!(tables_written(&world).is_empty());
        for table in ["pokemon_abilities", "pokemon_primary_type"] {
            let mut store = world.store.clone();
            let key = format!(r#"[null,"{table}"]"#);
            assert!(
                commit::resolve_stream_view(&mut store, &world.output_id(table), &key, TIMEOUT)
                    .unwrap()
                    .is_none(),
                "{table} has no view"
            );
        }
    }

    // ---- c. a schema error in output two ---------------------------------------------------------

    #[test]
    fn a_schema_error_in_the_second_output_leaves_the_first_uncommitted() {
        let world = world("schema-error");
        publish_origin(&world, "origin-1", vec![bulbasaur(), ivysaur()]);
        // The second output declares `primary_type` as an integer; its SQL gives text.
        let mismatched = json!({"type": "object", "properties": {
            "pokemon_id": {"type": "integer"}, "primary_type": {"type": "integer"},
            "source_raw_id": {"type": "string"}
        }});
        write_derived(&world, &stage_outputs(true), &mismatched);
        let loaded = load_derived(&world).expect("the block validates");
        let seen = invocations();

        let manifest = run_derived(&world, &loaded, "derived-1", &seen, &no_faults());

        assert_eq!(manifest.status, TerminalStatus::Failed, "{manifest:?}");
        assert!(
            seen.lock().unwrap().is_empty(),
            "the stage checks every output before the first commit"
        );
        assert!(
            tables_written(&world).is_empty(),
            "output one was not committed"
        );
    }

    // ---- d. a retry over a larger window -------------------------------------------------------

    /// The scenario: output two fails its commit after output one committed, the
    /// origin view then grows, and the retry reads the larger window. Output one is committed
    /// again; the table must keep one row per key.
    fn grown_retry(
        world: &World,
        loaded: &runnel_core::ValidatedConfiguration,
        stage: impl Fn() -> Stage<Memory>,
        faults: &Faults,
    ) {
        publish_origin(world, "origin-1", vec![bulbasaur(), ivysaur()]);
        fault(faults, "pokemon_primary_type", true);
        let (first, _) =
            run_derived_with(world, loaded, stage(), "derived-1").expect("the run starts");
        assert_eq!(first.status, TerminalStatus::Failed, "{first:?}");
        assert_eq!(
            ability_keys(&table_rows(world, "pokemon_abilities")).len(),
            4,
            "output one committed"
        );
        assert!(table_rows(world, "pokemon_primary_type").is_empty());

        publish_origin(world, "origin-2", vec![venusaur()]);
        fault(faults, "pokemon_primary_type", false);
        let (retry, _) =
            run_derived_with(world, loaded, stage(), "derived-2").expect("the retry starts");
        assert_eq!(retry.status, TerminalStatus::Succeeded, "{retry:?}");
    }

    #[test]
    fn a_retry_over_a_larger_window_adds_no_duplicate_rows() {
        let world = world("grown-retry");
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        let loaded = load_derived(&world).expect("the block validates");
        let (seen, faults) = (invocations(), no_faults());

        grown_retry(
            &world,
            &loaded,
            || stage_of(&world, &loaded, &seen, &faults),
            &faults,
        );

        let keys = ability_keys(&table_rows(&world, "pokemon_abilities"));
        let distinct: BTreeSet<_> = keys.iter().cloned().collect();
        assert_eq!(keys.len(), 6, "one row per pokemon and ability: {keys:?}");
        assert_eq!(distinct.len(), 6);
        let types = table_rows(&world, "pokemon_primary_type");
        assert_eq!(types.len(), 3, "{types:?}");
    }

    /// Mutant of the test above: the same run with output one written `append`, as it would be
    /// without a primary key to deduplicate on. The rows of the first window come back in the
    /// second, so the table holds duplicates. This is what the key prevents.
    #[test]
    fn without_deduplication_the_same_retry_duplicates_rows() {
        let world = world("grown-retry-mutant");
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        let loaded = load_derived(&world).expect("the block validates");
        let (seen, faults) = (invocations(), no_faults());
        let mutant = || {
            let mut stage = stage_of(&world, &loaded, &seen, &faults);
            for output in &mut stage.outputs {
                if output.table != "pokemon_abilities" {
                    continue;
                }
                let spec = stage
                    .plan
                    .outputs
                    .iter()
                    .find(|spec| spec.table == output.table)
                    .unwrap();
                let destination: Value = serde_json::from_slice(&loaded.destination_bytes).unwrap();
                let documents = output_documents(&output.pipeline_id, &destination, spec);
                let mut pipeline: Value = serde_json::from_slice(&documents.pipeline).unwrap();
                pipeline["output"]["write_mode"] = json!("append");
                output.loaded = runnel_core::load_pipeline_with_family(
                    &serde_json::to_vec(&pipeline).unwrap(),
                    std::path::Path::new("pipeline.json"),
                    &documents.family,
                    std::path::Path::new("source.json"),
                    runnel_runtime::derived::family::SOURCE_TYPE,
                )
                .expect("the mutant output loads");
            }
            stage
        };

        grown_retry(&world, &loaded, mutant, &faults);

        let keys = ability_keys(&table_rows(&world, "pokemon_abilities"));
        let distinct: BTreeSet<_> = keys.iter().cloned().collect();
        assert!(
            keys.len() > distinct.len(),
            "append keeps the repeated rows: {keys:?}"
        );
    }

    #[test]
    fn an_output_without_a_primary_key_is_refused_before_any_run() {
        let world = world("no-key");
        write_derived(&world, &stage_outputs(false), &primary_type_schema());
        let codes = load_derived(&world).err().expect("the block is refused");
        assert_eq!(
            codes,
            [
                "RNL-TRANSFORM-PRIMARY-KEY-REQUIRED",
                "RNL-TRANSFORM-PRIMARY-KEY-REQUIRED"
            ]
        );
    }

    // ---- the Iceberg decision ------------------------------------------------------------------

    /// Points the derived project at an Iceberg table on a REST catalog. The catalog is never
    /// opened: loading and reading the block are offline.
    fn use_iceberg_destination(world: &World) {
        edit_destination(world, |destination| {
            destination["manifest"] = json!("gcs");
            destination["config"]["bucket"] = json!("warehouse-bucket");
            destination["config"]["table"] = json!("iceberg");
            destination["config"]["iceberg"] = json!({
                "catalog": {"type": "rest", "uri": "https://catalog.example.com/api/catalog"},
                "namespace": "derived", "table": "pokemon_derived",
            });
        });
    }

    #[test]
    fn an_iceberg_destination_accepts_several_outputs() {
        runnel_gcs::register_gcs().expect("the GCS destination registers");
        runnel_iceberg::register();

        let many = world("iceberg-many");
        write_derived(&many, &stage_outputs(true), &primary_type_schema());
        use_iceberg_destination(&many);
        let loaded = load_derived(&many).expect("the pipeline loads");
        let plan = plan_of(&loaded)
            .expect("two outputs pass")
            .expect("a block");
        assert_eq!(plan.kind, transform::TargetKind::Iceberg);
        assert_eq!(plan.outputs.len(), 2);
        assert_eq!(
            output_configurations(&loaded, &plan)
                .expect("the outputs load")
                .len(),
            2
        );
    }

    // ---- failures that are known before the first commit ----------------------------------------

    /// Output two keys its rows on `pokemon_id`, and its SQL gives NULL for one of them.
    const NULL_KEY_SQL: &str = r#"SELECT CASE WHEN "id" = 2 THEN NULL ELSE "id" END AS pokemon_id,
       json_get_str(_runnel_record_json, 'types', 0, 'type', 'name') AS primary_type,
       _runnel_raw_id AS source_raw_id
FROM pokemon"#;

    /// Whether any run of one output pipeline ever started: its pointer exists.
    fn output_has_a_pointer(world: &World, table: &str) -> bool {
        let mut store = world.store.clone();
        store
            .read(&commit::pointer_path(&world.output_id(table)), TIMEOUT)
            .unwrap()
            .is_some()
    }

    #[test]
    fn a_null_primary_key_in_the_second_output_is_refused_before_the_first_commits() {
        let world = world("null-key");
        publish_origin(&world, "origin-1", vec![bulbasaur(), ivysaur()]);
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        write_files(
            &world.dir,
            &[(
                "transform/pokemon_primary_type.sql",
                NULL_KEY_SQL.to_owned(),
            )],
        );
        let loaded = load_derived(&world).expect("the block validates");
        let seen = invocations();

        let failed = run_derived(&world, &loaded, "derived-1", &seen, &no_faults());

        assert_eq!(failed.status, TerminalStatus::Failed, "{failed:?}");
        assert!(seen.lock().unwrap().is_empty(), "no output run started");
        assert!(
            tables_written(&world).is_empty(),
            "output one stayed uncommitted"
        );
        assert!(
            !output_has_a_pointer(&world, "pokemon_primary_type"),
            "no key was burned"
        );

        // The same window with the SQL fixed runs both outputs, each under its first key.
        write_files(
            &world.dir,
            &[(
                "transform/pokemon_primary_type.sql",
                PRIMARY_TYPE_SQL.to_owned(),
            )],
        );
        let loaded = load_derived(&world).expect("the block validates");
        let retried = run_derived(&world, &loaded, "derived-2", &seen, &no_faults());
        assert_eq!(retried.status, TerminalStatus::Succeeded, "{retried:?}");
        assert_eq!(seen.lock().unwrap().len(), 2);
        assert_eq!(
            tables_written(&world),
            ["pokemon_abilities", "pokemon_primary_type"]
        );
    }

    #[test]
    fn an_output_over_the_record_limit_is_refused_before_the_first_commit() {
        let world = world("row-limit");
        publish_origin(&world, "origin-1", vec![bulbasaur()]);
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        // One Pokemon gives four rows here, and the run may write three.
        let select = r#"SELECT "id" AS pokemon_id, json_get_str(_runnel_record_json, 'types', 0, 'type', 'name') AS primary_type, _runnel_raw_id AS source_raw_id FROM pokemon"#;
        let four = format!("{select} UNION ALL {select} UNION ALL {select} UNION ALL {select}");
        write_files(&world.dir, &[("transform/pokemon_primary_type.sql", four)]);
        let loaded = load_derived(&world).expect("the block validates");
        let seen = invocations();
        let stage = stage_of(&world, &loaded, &seen, &no_faults());
        let limited = Limits {
            records: 3,
            ..limits()
        };

        let (failed, _) = run_derived_limited(&world, &loaded, stage, "derived-1", limited)
            .expect("the run starts");

        assert_eq!(failed.status, TerminalStatus::Failed, "{failed:?}");
        assert!(seen.lock().unwrap().is_empty(), "no output run started");
        assert!(
            tables_written(&world).is_empty(),
            "output one stayed uncommitted"
        );
        assert!(!output_has_a_pointer(&world, "pokemon_primary_type"));
    }

    // ---- the lease during the stage ----------------------------------------------------------------

    /// A lease supervisor that logs what the stage asks of it, and answers every request for time
    /// with `answer`.
    struct LeaseLog {
        events: Vec<String>,
        asked: Vec<Duration>,
        answer: Duration,
    }

    impl runnel_core::execution::DeduplicationProgress for LeaseLog {
        fn checkpoint(&mut self) -> Result<(), ExecutionError> {
            self.events.push("checkpoint".to_owned());
            Ok(())
        }

        fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration, ExecutionError> {
            self.events.push("bound".to_owned());
            self.asked.push(requested);
            Ok(self.answer)
        }
    }

    /// `rows` Pokemon as the origin view delivers them to the stage: the unmapped fields in
    /// `_runnel_record_json`, with the control column.
    fn captured_pokemon(rows: usize) -> transform::sink::Captured {
        use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        let schema = Arc::new(Schema::new(vec![
            Field::new("_runnel_raw_id", DataType::Utf8, false),
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("_runnel_record_json", DataType::Utf8, true),
        ]));
        let payload = {
            let mut row = bulbasaur();
            row.as_object_mut().unwrap().remove("id");
            row.as_object_mut().unwrap().remove("name");
            row.to_string()
        };
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(
                (0..rows).map(|n| format!("raw-{n}")).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from((0..rows as i64).collect::<Vec<_>>())),
            Arc::new(StringArray::from(
                (0..rows)
                    .map(|n| format!("pokemon-{n}"))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(vec![payload; rows])),
        ];
        let batch = RecordBatch::try_new(schema, columns).expect("batch");
        transform::sink::Captured {
            inputs: BTreeMap::from([(
                "pokemon".to_owned(),
                transform::spool::Spooled::held(vec![batch]).expect("a relation"),
            )]),
            idle: BTreeMap::new(),
            window: "window".to_owned(),
        }
    }

    fn stage_for_direct_call(
        world: &World,
        seen: &Invocations,
    ) -> (Stage<Memory>, runnel_core::ValidatedConfiguration) {
        write_derived(world, &stage_outputs(true), &primary_type_schema());
        let loaded = load_derived(world).expect("the block validates");
        let stage = stage_of(world, &loaded, seen, &no_faults());
        (stage, loaded)
    }

    fn finish_directly(
        stage: Stage<Memory>,
        world: &World,
        captured: transform::sink::Captured,
        progress: &mut dyn runnel_core::execution::DeduplicationProgress,
        ttl: Duration,
    ) -> Result<(), ExecutionError> {
        transform::run::finish_stage(
            stage,
            captured,
            progress,
            transform::shared::SharedControl::new(world.store.clone()),
            &transform::run::StageContext {
                limits: Limits {
                    records: 100_000,
                    ..limits()
                },
                attempt_id: "attempt".to_owned(),
                owner: "worker".to_owned(),
                lease: lease_with_ttl(ttl),
                budget: Duration::from_secs(290),
                invocation_clock: Box::new(FixedTime),
                cancellation: Box::new(NeverCancelled),
                input_pipeline: world.derived_id(),
            },
        )
    }

    #[test]
    fn the_stage_renews_the_lease_before_every_query_and_output_run() {
        let world = world("lease-steps");
        let seen = invocations();
        let (stage, _loaded) = stage_for_direct_call(&world, &seen);
        let mut lease = LeaseLog {
            events: Vec::new(),
            asked: Vec::new(),
            answer: Duration::from_secs(10),
        };

        finish_directly(
            stage,
            &world,
            captured_pokemon(3),
            &mut lease,
            Duration::from_secs(30),
        )
        .expect("the stage runs");

        // Two outputs: each query and each output run is preceded by a renewal. The rows of an
        // output are converted inside its own run, a page at a time, under that run's lease.
        assert_eq!(
            lease
                .events
                .iter()
                .filter(|event| *event == "checkpoint")
                .count(),
            4,
            "{:?}",
            lease.events
        );
        // Each query is told how long it may run, from the lease's own bound.
        assert_eq!(lease.asked, [Duration::from_secs(30); 2]);
        assert_eq!(seen.lock().unwrap().len(), 2);
    }

    #[test]
    fn a_query_that_outruns_the_lease_time_stops_the_stage_before_any_commit() {
        let world = world("lease-timeout");
        let seen = invocations();
        let (stage, _loaded) = stage_for_direct_call(&world, &seen);
        // One row that fits the table, from a self join of 4000 rows: far over the few milliseconds
        // the lease leaves.
        let slow = r#"SELECT max(a."id") AS pokemon_id, max(upper(a.name || b.name)) AS primary_type, max(a._runnel_raw_id) AS source_raw_id FROM pokemon a CROSS JOIN pokemon b"#;
        write_files(
            &world.dir,
            &[("transform/pokemon_primary_type.sql", slow.to_owned())],
        );
        let loaded = load_derived(&world).expect("the block validates");
        let stage = Stage {
            plan: plan_of(&loaded).unwrap().unwrap(),
            ..stage
        };
        let mut lease = LeaseLog {
            events: Vec::new(),
            asked: Vec::new(),
            answer: Duration::from_millis(1),
        };

        let outcome = finish_directly(
            stage,
            &world,
            captured_pokemon(4_000),
            &mut lease,
            Duration::from_millis(20),
        );

        assert!(
            outcome.is_err(),
            "the stage must not pass a query it stopped"
        );
        assert!(seen.lock().unwrap().is_empty(), "no output run started");
        assert!(tables_written(&world).is_empty());
    }

    // ---- the publication after an output run -------------------------------------------------------

    /// What each output's publication was given and how long it ran, in order.
    #[derive(Clone, Default)]
    struct Spent(Arc<Mutex<Vec<(Duration, Duration)>>>);

    impl Spent {
        fn all(&self) -> Vec<(Duration, Duration)> {
            self.0.lock().unwrap().clone()
        }
    }

    /// A control store that never answers: each call waits out the whole timeout it was given and
    /// fails, as a client does that retries a refused connection until its timeout. A call that
    /// would wait past twelve seconds stops there, which is past every lease these tests use.
    struct Stuck;

    impl Stuck {
        fn wait(timeout: Duration) -> CommitError {
            std::thread::sleep(timeout.min(Duration::from_secs(12)));
            CommitError::StoreFailure
        }
    }

    impl CommitControlPort for Stuck {
        fn read(
            &mut self,
            _: &str,
            timeout: Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            Err(Self::wait(timeout))
        }
        fn create_immutable(
            &mut self,
            _: &str,
            _: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, CommitError> {
            Err(Self::wait(timeout))
        }
        fn compare_and_swap(
            &mut self,
            _: &str,
            _: Option<u64>,
            _: Vec<u8>,
            timeout: Duration,
        ) -> Result<CasResult, CommitError> {
            Err(Self::wait(timeout))
        }
    }

    /// A driver whose publication reaches a store that never answers. It asks that store, through
    /// the budget the stage gave it, for the two minutes the old fixed timeout allowed, and records
    /// the budget it got and how long it ran.
    #[derive(Clone)]
    struct Unreachable {
        spent: Spent,
    }

    impl runnel_transform_cli::runner::PublicationDriver for Unreachable {
        fn prepare_catalog<S: runnel_core::execution::SecretPort>(
            &mut self,
            _: &runnel_core::ValidatedConfiguration,
            _: &mut S,
        ) -> Result<Option<Box<dyn runnel_iceberg::IcebergCatalog + Send>>, RunFailure> {
            Ok(None)
        }

        fn publish_after_run<C: CommitControlPort>(
            &mut self,
            _: &mut C,
            _: &runnel_core::ValidatedConfiguration,
            manifest: &mut RunManifest,
            _: &str,
            _: runnel_runtime::object::EventsBefore,
            budget: runnel_runtime::budget::AfterRunBudget,
        ) {
            let got = budget
                .left()
                .expect("the stage bounds the publication of an output");
            let started = std::time::Instant::now();
            let mut store = Stuck;
            let _ = budget
                .bound(&mut store)
                .read("flat-parts/state", Duration::from_secs(120));
            self.spent.0.lock().unwrap().push((got, started.elapsed()));
            // What the production publication does when its store gave no answer in time.
            manifest.publication_warnings.push(
                "Flat parts publication pending (storage_failed). A later successful run can finish publishing the current raw view."
                    .to_owned(),
            );
        }
    }

    /// The stage of `loaded` whose output runs publish through `driver`.
    fn publishing_stage(
        world: &World,
        loaded: &runnel_core::ValidatedConfiguration,
        driver: Unreachable,
    ) -> Stage<Memory> {
        reporting_stage(world, loaded, driver, Arc::default())
    }

    /// [`publishing_stage`] whose outputs report each pending publication into `warnings`, as the
    /// production runner does.
    fn reporting_stage(
        world: &World,
        loaded: &runnel_core::ValidatedConfiguration,
        driver: Unreachable,
        warnings: Arc<Mutex<Vec<String>>>,
    ) -> Stage<Memory> {
        let plan = plan_of(loaded)
            .unwrap_or_else(|failure| panic!("the block is refused: {failure:?}"))
            .expect("the pipeline has a block");
        let outputs = output_configurations(loaded, &plan).expect("the outputs load");
        let store = world.store.clone();
        Stage {
            plan,
            outputs,
            runner: runnel_runtime::derived::publication::output_runner_reporting(
                move || Ok(store.clone()),
                Arc::new(Mutex::new(runnel_transform_cli::runner::Catalogs::new())),
                driver,
                warnings,
            ),
            retry_pending: None,
            now: Box::new(|| FixedTime.now()),
            memory_bytes: transform::LIMITS.max_memory_bytes,
        }
    }

    /// A lease supervisor that holds a lease with `window` left for work that does not renew it.
    struct Windowed {
        window: Duration,
        asked: usize,
    }

    impl runnel_core::execution::DeduplicationProgress for Windowed {
        fn checkpoint(&mut self) -> Result<(), ExecutionError> {
            Ok(())
        }

        fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration, ExecutionError> {
            Ok(requested)
        }

        fn lease_window(&mut self) -> Result<Option<Duration>, ExecutionError> {
            self.asked += 1;
            Ok(Some(self.window))
        }
    }

    #[test]
    fn each_outputs_publication_is_given_the_time_the_lease_window_leaves() {
        let world = world("publication-window");
        let seen = invocations();
        let (_, loaded) = stage_for_direct_call(&world, &seen);
        let spent = Spent::default();
        let stage = publishing_stage(
            &world,
            &loaded,
            Unreachable {
                spent: spent.clone(),
            },
        );
        let mut lease = Windowed {
            window: Duration::from_secs(1),
            asked: 0,
        };

        finish_directly(
            stage,
            &world,
            captured_pokemon(3),
            &mut lease,
            Duration::from_secs(30),
        )
        .expect("the stage runs: a publication that cannot finish is pending, not a failure");

        // Both outputs committed, and each publication ended by the window, not by the 290
        // seconds the invocation had left or the 120 the old publication allowed.
        assert_eq!(
            tables_written(&world),
            ["pokemon_abilities", "pokemon_primary_type"]
        );
        let spent = spent.all();
        assert_eq!(spent.len(), 2, "{spent:?}");
        for (given, took) in spent {
            assert!(given <= Duration::from_secs(1), "given {given:?}");
            assert!(given > Duration::from_millis(300), "given {given:?}");
            assert!(
                took <= given + Duration::from_millis(500),
                "ran {took:?} on {given:?}"
            );
        }
        assert!(lease.asked >= 2, "the window is asked before each output");
    }

    /// The stage names every output whose publication is pending, so the run result carries it.
    fn assert_each_output_reported_pending(warnings: &Arc<Mutex<Vec<String>>>) {
        let warnings = warnings.lock().unwrap().clone();
        assert_eq!(warnings.len(), 2, "one for each output: {warnings:?}");
        for table in ["pokemon_abilities", "pokemon_primary_type"] {
            assert!(
                warnings.iter().any(|warning| warning.contains(table)
                    && warning.contains("Flat parts publication pending (storage_failed)")),
                "{table} is reported pending: {warnings:?}"
            );
        }
    }

    #[test]
    fn a_publication_the_window_left_no_time_for_commits_and_is_reported_pending() {
        let world = world("publication-zero-window");
        let seen = invocations();
        let (_, loaded) = stage_for_direct_call(&world, &seen);
        let spent = Spent::default();
        let warnings: Arc<Mutex<Vec<String>>> = Arc::default();
        let stage = reporting_stage(
            &world,
            &loaded,
            Unreachable {
                spent: spent.clone(),
            },
            Arc::clone(&warnings),
        );
        let mut lease = Windowed {
            window: Duration::ZERO,
            asked: 0,
        };

        finish_directly(
            stage,
            &world,
            captured_pokemon(3),
            &mut lease,
            Duration::from_secs(30),
        )
        .expect("a zero window with a live holder is pending, not a failure");

        assert_eq!(
            tables_written(&world),
            ["pokemon_abilities", "pokemon_primary_type"]
        );
        for (given, took) in spent.all() {
            assert_eq!(given, Duration::ZERO, "no time was given");
            assert!(took < Duration::from_millis(500), "ran {took:?}");
        }
        assert_each_output_reported_pending(&warnings);
    }

    #[test]
    fn an_output_whose_publication_the_window_cut_short_is_reported_pending() {
        let world = world("publication-window-report");
        let seen = invocations();
        let (_, loaded) = stage_for_direct_call(&world, &seen);
        let warnings: Arc<Mutex<Vec<String>>> = Arc::default();
        let stage = reporting_stage(
            &world,
            &loaded,
            Unreachable {
                spent: Spent::default(),
            },
            Arc::clone(&warnings),
        );
        let mut lease = Windowed {
            window: Duration::from_secs(1),
            asked: 0,
        };

        finish_directly(
            stage,
            &world,
            captured_pokemon(3),
            &mut lease,
            Duration::from_secs(30),
        )
        .expect("the stage runs");

        assert_each_output_reported_pending(&warnings);
    }

    #[test]
    fn a_run_whose_outputs_cannot_reach_storage_commits_inside_its_lease() {
        let world = world("publication-lease");
        publish_origin(&world, "origin-1", vec![bulbasaur(), ivysaur()]);
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        let loaded = load_derived(&world).expect("the block validates");
        let spent = Spent::default();
        let stage = publishing_stage(
            &world,
            &loaded,
            Unreachable {
                spent: spent.clone(),
            },
        );
        let ttl = Duration::from_secs(4);

        // A real clock: the lease runs out in four seconds if nothing bounds the publications.
        let (manifest, reused) = run_transform(
            &loaded,
            stage,
            "derived-1",
            "attempt",
            "worker",
            &limits(),
            world.store.clone(),
            &mut Http { rows: Vec::new() },
            &mut NoSecrets,
            &mut runnel_core::execution::SystemClock::default(),
            &NeverCancelled,
            lease_with_ttl(ttl),
        )
        .expect("the run starts");

        assert!(!reused);
        assert_eq!(manifest.status, TerminalStatus::Succeeded, "{manifest:?}");
        assert_eq!(
            tables_written(&world),
            ["pokemon_abilities", "pokemon_primary_type"]
        );
        let spent = spent.all();
        assert_eq!(spent.len(), 2, "{spent:?}");
        for (given, took) in spent {
            assert!(given < ttl, "given {given:?} of a lease of {ttl:?}");
            assert!(took < ttl, "ran {took:?} against a lease of {ttl:?}");
        }
    }

    #[test]
    fn the_retry_of_an_output_committed_earlier_is_bounded_by_the_lease_window() {
        let world = world("publication-retry");
        let seen = invocations();
        let (stage, loaded) = stage_for_direct_call(&world, &seen);
        // The first stage commits both outputs.
        finish_directly(
            stage,
            &world,
            captured_pokemon(3),
            &mut LeaseLog {
                events: Vec::new(),
                asked: Vec::new(),
                answer: Duration::from_secs(10),
            },
            Duration::from_secs(30),
        )
        .expect("the first stage runs");

        // The second finds each output committed and retries its publication with what is left.
        let remaining: Arc<Mutex<Vec<Duration>>> = Arc::default();
        let log = remaining.clone();
        let mut stage = stage_of(&world, &loaded, &seen, &no_faults());
        stage.retry_pending = Some(Box::new(move |_, _, _, _, left, _| {
            log.lock().unwrap().push(left);
        }));
        let mut lease = Windowed {
            window: Duration::from_secs(2),
            asked: 0,
        };
        finish_directly(
            stage,
            &world,
            captured_pokemon(3),
            &mut lease,
            Duration::from_secs(30),
        )
        .expect("the second stage runs");

        let remaining = remaining.lock().unwrap().clone();
        assert_eq!(remaining.len(), 2, "{remaining:?}");
        assert!(
            remaining.iter().all(|left| *left <= Duration::from_secs(2)),
            "the retry is given the lease window, not the invocation's time: {remaining:?}"
        );
    }

    // ---- the run deadline of the output runs ---------------------------------------------------------

    /// A clock the test moves on. Forks of it share one elapsed time, as a worker clock does.
    #[derive(Clone)]
    struct SpentClock(Arc<Mutex<Duration>>);

    impl SpentClock {
        fn at(elapsed: Duration) -> Self {
            Self(Arc::new(Mutex::new(elapsed)))
        }

        fn spend(&self, by: Duration) {
            *self.0.lock().unwrap() += by;
        }
    }

    impl Clock for SpentClock {
        fn now(&self) -> DateTime<Utc> {
            FixedTime.now()
        }
        fn elapsed(&self) -> Duration {
            *self.0.lock().unwrap()
        }
        fn sleep(&mut self, _: Duration) {
            panic!("the bounded fixture must not retry")
        }
        fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
            Some(Box::new(self.clone()))
        }
    }

    /// A clock whose worker view is refused, so an output run could not share its deadline.
    struct NoForkClock;

    impl Clock for NoForkClock {
        fn now(&self) -> DateTime<Utc> {
            FixedTime.now()
        }
        fn elapsed(&self) -> Duration {
            Duration::ZERO
        }
        fn sleep(&mut self, _: Duration) {
            panic!("the bounded fixture must not retry")
        }
    }

    /// A cancellation signal whose worker view is refused, so an output run could not be cancelled.
    struct NoForkCancellation;

    impl CancellationPort for NoForkCancellation {
        fn is_cancelled(&self) -> bool {
            false
        }
    }

    /// The run deadline, in seconds, that each nested run was handed, in the order they start.
    type Deadlines = Arc<Mutex<Vec<u64>>>;

    /// A nested runner that records the run deadline it is handed, moves `clock` on by `spend` as an
    /// output run of that length would, and then commits the way `nested_runner` does.
    fn timed_runner(
        store: &Memory,
        deadlines: &Deadlines,
        clock: &SpentClock,
        spend: Duration,
    ) -> OutputRunner<Memory> {
        let mut commit = nested_runner(store, &invocations(), &no_faults());
        let (deadlines, clock) = (deadlines.clone(), clock.clone());
        Box::new(move |run: NestedRun<'_, Memory>| {
            deadlines
                .lock()
                .unwrap()
                .push(run.lease_policy.run_deadline.as_secs());
            clock.spend(spend);
            commit(run)
        })
    }

    fn stage_around(
        loaded: &runnel_core::ValidatedConfiguration,
        runner: OutputRunner<Memory>,
    ) -> Stage<Memory> {
        let plan = plan_of(loaded)
            .unwrap_or_else(|failure| panic!("the block is refused: {failure:?}"))
            .expect("the pipeline has a block");
        let outputs = output_configurations(loaded, &plan).expect("the outputs load");
        Stage {
            plan,
            outputs,
            runner,
            retry_pending: None,
            now: Box::new(|| FixedTime.now()),
            memory_bytes: transform::LIMITS.max_memory_bytes,
        }
    }

    /// Runs the input run with `clock` and `cancellation`, under the 300-second `lease_policy()`.
    fn run_with<K: CancellationPort>(
        world: &World,
        loaded: &runnel_core::ValidatedConfiguration,
        runner: OutputRunner<Memory>,
        clock: &mut impl Clock,
        cancellation: &K,
    ) -> Result<(RunManifest, bool), RunFailure> {
        run_transform(
            loaded,
            stage_around(loaded, runner),
            "run-1",
            "attempt",
            "worker",
            &limits(),
            world.store.clone(),
            &mut Http { rows: Vec::new() },
            &mut NoSecrets,
            clock,
            cancellation,
            lease_policy(),
        )
    }

    /// Two outputs of an origin with two rows, over a block whose outputs are both written.
    fn two_outputs(name: &str) -> (World, runnel_core::ValidatedConfiguration) {
        let world = world(name);
        publish_origin(&world, "origin-1", vec![bulbasaur(), ivysaur()]);
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        let loaded = load_derived(&world).expect("the block validates");
        (world, loaded)
    }

    /// An output pipeline as 0.1.7 left it: a commit pointer that holds a view and no version
    /// record, which reads as output contract version 2.
    fn write_version_two_output(world: &World, table: &str) {
        let mut store = world.store.clone();
        let output = world.output_id(table);
        let part = ObjectRef {
            path: format!("raw/{output}/{table}/part-0.parquet"),
            generation: 1,
            sha256: "3".repeat(64),
            bytes: 10,
            records: 1,
        };
        let pointer = commit::CommitPointer {
            schema_version: commit::POINTER_SCHEMA_VERSION,
            streams: [(
                commit::stream_key(None, table),
                commit::StreamView {
                    identity: runnel_core::mapping::OutputIdentity {
                        schema: "1".repeat(64),
                        format: "2".repeat(64),
                    },
                    objects: vec![part],
                    segments: Vec::new(),
                    previous_identities: Vec::new(),
                    identity_reset: false,
                },
            )]
            .into(),
            ..commit::CommitPointer::default()
        };
        let written = store
            .compare_and_swap(
                &commit::pointer_path(&output),
                None,
                serde_json::to_vec(&pointer).unwrap(),
                TIMEOUT,
            )
            .unwrap();
        assert!(matches!(written, CasResult::Written { .. }));
    }

    #[test]
    fn an_output_still_on_version_two_refuses_the_run_before_any_output_commits() {
        let (world, loaded) = two_outputs("output-version-two");
        // The second output is on version 2; the first has never run. The first would commit
        // before the second output's own check, so the refusal has to come before both.
        write_version_two_output(&world, "pokemon_primary_type");
        let seen = invocations();
        let stage = stage_of(&world, &loaded, &seen, &no_faults());

        let refused = run_derived_with(&world, &loaded, stage, "derived-1");

        assert!(
            matches!(
                refused,
                Err(RunFailure::Execution(commit::MIGRATION_REQUIRED))
            ),
            "{refused:?}"
        );
        assert!(seen.lock().unwrap().is_empty(), "no output run started");
        // Only the other output is read back: the faked output holds a part that is no real object, so
        // its view is not resolvable, and the refusal must come before the first output anyway.
        assert!(
            table_rows(&world, "pokemon_abilities").is_empty(),
            "the output on version 3 stayed uncommitted"
        );
        assert!(!output_has_a_pointer(&world, "pokemon_abilities"));
        // Nothing was recorded: the stage's own pipeline is still new and the output still reads
        // as version 2, so `runnel-ops migrate` finds both as they were.
        let mut store = world.store.clone();
        assert_eq!(
            commit::read_data_version(&mut store, &loaded.pipeline_id, TIMEOUT).unwrap(),
            commit::DataVersion::New
        );
        assert_eq!(
            commit::read_data_version(
                &mut store,
                &world.output_id("pokemon_primary_type"),
                TIMEOUT
            )
            .unwrap(),
            commit::DataVersion::Version(2)
        );
    }

    #[test]
    fn each_output_run_is_handed_the_deadline_the_invocation_has_left() {
        let (world, loaded) = two_outputs("deadline-left");
        let (deadlines, clock) = (
            Arc::new(Mutex::new(Vec::new())),
            SpentClock::at(Duration::ZERO),
        );
        let runner = timed_runner(&world.store, &deadlines, &clock, Duration::from_secs(100));

        let (manifest, reused) =
            run_with(&world, &loaded, runner, &mut clock.clone(), &NeverCancelled)
                .expect("the run starts");

        assert!(!reused);
        assert_eq!(manifest.status, TerminalStatus::Succeeded, "{manifest:?}");
        // The run deadline is 300 s and its commit reserves 10 s. The first output starts with 290 s
        // left. The second starts after the first spent 100 s, with 190 s left.
        assert_eq!(*deadlines.lock().unwrap(), [290, 190]);
    }

    #[test]
    fn a_run_whose_time_cannot_cover_every_output_is_refused_before_the_first_commit() {
        let (world, loaded) = two_outputs("deadline-short");
        // 285 of the 290 work seconds are gone: 5 s are left, and two outputs need 20 s each.
        let (deadlines, clock) = (
            Arc::new(Mutex::new(Vec::new())),
            SpentClock::at(Duration::from_secs(285)),
        );
        let runner = timed_runner(&world.store, &deadlines, &clock, Duration::ZERO);

        let (manifest, _) = run_with(&world, &loaded, runner, &mut clock.clone(), &NeverCancelled)
            .expect("the run starts");

        assert_eq!(manifest.status, TerminalStatus::Failed, "{manifest:?}");
        assert!(deadlines.lock().unwrap().is_empty(), "no output run starts");
        assert!(tables_written(&world).is_empty(), "no output commits");
    }

    #[test]
    fn a_run_that_runs_out_between_outputs_stops_before_the_next_output_commits() {
        let (world, loaded) = two_outputs("deadline-between");
        // 245 work seconds are gone: 45 s are left, enough for both outputs at their minimum. The
        // first output takes 30 s, which leaves 15 s for the second: less than one output needs.
        let (deadlines, clock) = (
            Arc::new(Mutex::new(Vec::new())),
            SpentClock::at(Duration::from_secs(245)),
        );
        let runner = timed_runner(&world.store, &deadlines, &clock, Duration::from_secs(30));

        let (manifest, _) = run_with(&world, &loaded, runner, &mut clock.clone(), &NeverCancelled)
            .expect("the run starts");

        assert_eq!(manifest.status, TerminalStatus::Failed, "{manifest:?}");
        assert_eq!(*deadlines.lock().unwrap(), [45], "one output run starts");
        assert_eq!(tables_written(&world).len(), 1, "one output commits");
    }

    #[test]
    fn a_clock_that_cannot_be_forked_refuses_the_transform_before_any_commit() {
        let (world, loaded) = two_outputs("clock-no-fork");
        let (deadlines, clock) = (
            Arc::new(Mutex::new(Vec::new())),
            SpentClock::at(Duration::ZERO),
        );
        let runner = timed_runner(&world.store, &deadlines, &clock, Duration::ZERO);

        let failure = run_with(&world, &loaded, runner, &mut NoForkClock, &NeverCancelled)
            .expect_err("the transform is refused");

        assert_eq!(failure.safe_code(), "RNL-TRANSFORM-WORKER-UNAVAILABLE");
        assert!(deadlines.lock().unwrap().is_empty(), "no output run starts");
        assert!(tables_written(&world).is_empty(), "no output commits");
    }

    #[test]
    fn a_cancellation_that_cannot_be_forked_refuses_the_transform_before_any_commit() {
        let (world, loaded) = two_outputs("cancel-no-fork");
        let (deadlines, clock) = (
            Arc::new(Mutex::new(Vec::new())),
            SpentClock::at(Duration::ZERO),
        );
        let runner = timed_runner(&world.store, &deadlines, &clock, Duration::ZERO);

        let failure = run_with(&world, &loaded, runner, &mut FixedTime, &NoForkCancellation)
            .expect_err("the transform is refused");

        assert_eq!(failure.safe_code(), "RNL-TRANSFORM-WORKER-UNAVAILABLE");
        assert!(deadlines.lock().unwrap().is_empty(), "no output run starts");
        assert!(tables_written(&world).is_empty(), "no output commits");
    }

    // ---- the output key covers the output's definition ---------------------------------------------

    #[test]
    fn an_edited_output_sql_is_not_skipped_as_already_committed() {
        let world = world("edited-sql");
        publish_origin(&world, "origin-1", vec![bulbasaur(), ivysaur()]);
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        let loaded = load_derived(&world).expect("the block validates");
        let (seen, faults) = (invocations(), no_faults());

        // Output two fails its commit, after output one committed.
        fault(&faults, "pokemon_primary_type", true);
        let failed = run_derived(&world, &loaded, "derived-1", &seen, &faults);
        assert_eq!(failed.status, TerminalStatus::Failed, "{failed:?}");
        assert_eq!(
            ability_keys(&table_rows(&world, "pokemon_abilities")).len(),
            4
        );
        assert!(
            table_rows(&world, "pokemon_abilities")
                .iter()
                .any(|row| row["is_hidden"] == json!(false))
        );
        seen.lock().unwrap().clear();

        // The operator edits output one's SQL: every ability is hidden now. The window is the same.
        fault(&faults, "pokemon_primary_type", false);
        let edited = ABILITIES_SQL.replace("json_get_bool(ability, 'is_hidden')", "true");
        assert_ne!(edited, ABILITIES_SQL);
        write_files(&world.dir, &[("transform/pokemon_abilities.sql", edited)]);
        let loaded = load_derived(&world).expect("the block validates");
        let retried = run_derived(&world, &loaded, "derived-2", &seen, &faults);

        assert_eq!(retried.status, TerminalStatus::Succeeded, "{retried:?}");
        let tables: Vec<_> = seen
            .lock()
            .unwrap()
            .iter()
            .map(|(table, _)| table.clone())
            .collect();
        assert_eq!(
            tables,
            ["pokemon_abilities", "pokemon_primary_type"],
            "both outputs ran"
        );
        assert!(
            table_rows(&world, "pokemon_abilities")
                .iter()
                .all(|row| row["is_hidden"] == json!(true)),
            "the edited SQL wrote its rows"
        );
        assert_eq!(
            ability_keys(&table_rows(&world, "pokemon_abilities")).len(),
            4
        );
    }

    // ---- the output pipeline id belongs to one transform ----------------------------------------

    #[test]
    fn an_output_pipeline_id_that_a_plain_pipeline_already_uses_is_refused() {
        let world = world("id-in-use");
        publish_origin(&world, "origin-1", vec![bulbasaur(), ivysaur()]);
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        // A plain pipeline already named like the first output's, `<derived>--pokemon_abilities`.
        let mut store = world.store.clone();
        store
            .create_immutable(
                &commit::pointer_path(&world.output_id("pokemon_abilities")),
                serde_json::to_vec(&commit::CommitPointer::empty()).unwrap(),
                TIMEOUT,
            )
            .unwrap();
        let loaded = load_derived(&world).expect("the block validates");
        let seen = invocations();

        let failed = run_derived(&world, &loaded, "derived-1", &seen, &no_faults());

        assert_eq!(failed.status, TerminalStatus::Failed, "{failed:?}");
        assert!(seen.lock().unwrap().is_empty(), "no output run started");
        assert!(!output_has_a_pointer(&world, "pokemon_primary_type"));
    }

    #[test]
    fn an_output_pipeline_id_another_transform_owns_is_refused() {
        let world = world("id-owned");
        publish_origin(&world, "origin-1", vec![bulbasaur(), ivysaur()]);
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        let mut store = world.store.clone();
        store
            .create_immutable(
                &transform::run::owner_marker_path(&world.output_id("pokemon_primary_type")),
                br#"{"input_pipeline":"another-transform"}"#.to_vec(),
                TIMEOUT,
            )
            .unwrap();
        let loaded = load_derived(&world).expect("the block validates");
        let seen = invocations();

        let failed = run_derived(&world, &loaded, "derived-1", &seen, &no_faults());

        assert_eq!(failed.status, TerminalStatus::Failed, "{failed:?}");
        assert!(seen.lock().unwrap().is_empty(), "no output run started");
        assert!(tables_written(&world).is_empty());
    }

    #[test]
    fn a_run_marks_its_output_pipeline_ids_and_runs_again_over_them() {
        let world = world("id-marked");
        publish_origin(&world, "origin-1", vec![bulbasaur(), ivysaur()]);
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        let loaded = load_derived(&world).expect("the block validates");
        let seen = invocations();

        let first = run_derived(&world, &loaded, "derived-1", &seen, &no_faults());
        assert_eq!(first.status, TerminalStatus::Succeeded, "{first:?}");
        let mut store = world.store.clone();
        let marker = store
            .read(
                &transform::run::owner_marker_path(&world.output_id("pokemon_abilities")),
                TIMEOUT,
            )
            .unwrap()
            .expect("the output id is marked");
        let owner: Value = serde_json::from_slice(&marker.bytes).unwrap();
        assert_eq!(owner["input_pipeline"], world.derived_id());

        // Its own marker does not refuse it: a later window runs.
        publish_origin(&world, "origin-2", vec![venusaur()]);
        let second = run_derived(&world, &loaded, "derived-2", &seen, &no_faults());
        assert_eq!(second.status, TerminalStatus::Succeeded, "{second:?}");
    }

    // ---- values the destination would lose -----------------------------------------------------------

    #[test]
    fn a_nan_in_an_output_column_is_refused_instead_of_written_as_null() {
        let world = world("nan");
        publish_origin(&world, "origin-1", vec![bulbasaur(), ivysaur()]);
        let with_ratio = json!({"type": "object", "properties": {
            "pokemon_id": {"type": "integer"}, "primary_type": {"type": "string"},
            "source_raw_id": {"type": "string"}, "ratio": {"type": "number"}
        }});
        write_derived(&world, &stage_outputs(true), &with_ratio);
        let nan = r#"SELECT "id" AS pokemon_id, json_get_str(_runnel_record_json, 'types', 0, 'type', 'name') AS primary_type, _runnel_raw_id AS source_raw_id, CAST('NaN' AS DOUBLE) AS ratio FROM pokemon"#;
        write_files(
            &world.dir,
            &[("transform/pokemon_primary_type.sql", nan.to_owned())],
        );
        let loaded = load_derived(&world).expect("the block validates");
        let seen = invocations();

        let failed = run_derived(&world, &loaded, "derived-1", &seen, &no_faults());

        assert_eq!(failed.status, TerminalStatus::Failed, "{failed:?}");
        assert!(seen.lock().unwrap().is_empty(), "no output run started");
        assert!(tables_written(&world).is_empty());
    }

    // ---- the memory budget ----------------------------------------------------------------------------

    #[test]
    fn origin_rows_over_the_memory_budget_are_spooled_and_the_run_commits() {
        let world = world("memory");
        publish_origin(&world, "origin-1", vec![bulbasaur(), ivysaur()]);
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        let loaded = load_derived(&world).expect("the block validates");
        let seen = invocations();
        // A budget no origin batch fits. The run keeps its rows in spool files, so the budget
        // bounds the working memory of a query and not the rows read: before the run streamed,
        // this run stopped with `RNL-TRANSFORM-LIMIT-EXCEEDED` and wrote nothing.
        let stage = Stage {
            memory_bytes: 1_000,
            ..stage_of(&world, &loaded, &seen, &no_faults())
        };

        let (succeeded, _) =
            run_derived_with(&world, &loaded, stage, "derived-1").expect("the run starts");

        assert_eq!(succeeded.status, TerminalStatus::Succeeded, "{succeeded:?}");
        assert_eq!(seen.lock().unwrap().len(), 2, "both output runs ran");
        assert_eq!(
            tables_written(&world),
            ["pokemon_abilities", "pokemon_primary_type"]
        );
    }

    #[test]
    fn without_a_spool_origin_rows_over_the_memory_budget_stop_the_stage_before_any_output() {
        let world = world("memory-held");
        let seen = invocations();
        let (stage, _loaded) = stage_for_direct_call(&world, &seen);
        let stage = Stage {
            memory_bytes: 1_000,
            ..stage
        };
        let mut lease = LeaseLog {
            events: Vec::new(),
            asked: Vec::new(),
            answer: Duration::from_secs(10),
        };
        // The stage called with no spool holds its outputs in memory, against the budget.
        let error = finish_directly(
            stage,
            &world,
            captured_pokemon(64),
            &mut lease,
            Duration::from_secs(30),
        )
        .expect_err("the outputs pass the budget");

        assert!(matches!(error, ExecutionError::Configuration), "{error:?}");
        assert!(seen.lock().unwrap().is_empty(), "no output run started");
        assert!(tables_written(&world).is_empty());
    }

    // ---- the SQL files stay in the pipeline directory --------------------------------------------

    #[cfg(unix)]
    #[test]
    fn a_sql_symlink_that_leaves_the_pipeline_directory_is_refused() {
        let world = world("symlink");
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        // The SQL file is a link to a file outside the project; another is a link inside it.
        let outside =
            std::env::temp_dir().join(format!("runnel-outside-{}.sql", uuid::Uuid::new_v4()));
        std::fs::write(&outside, ABILITIES_SQL).unwrap();
        let link = world.dir.join("transform/pokemon_abilities.sql");
        std::fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink(&outside, &link).unwrap();
        let loaded = load_derived(&world).expect("the block validates");

        let refusal = plan_of(&loaded).err().expect("the link is refused");
        assert_eq!(refusal.0[0].code, "RNL-TRANSFORM-SQL-UNREADABLE");
        assert_eq!(
            refusal.0[0].path,
            "/transform/outputs/pokemon_abilities/sql"
        );

        // A link that stays inside the directory is read.
        std::fs::remove_file(&link).unwrap();
        std::fs::write(world.dir.join("transform/shared.sql"), ABILITIES_SQL).unwrap();
        std::os::unix::fs::symlink(world.dir.join("transform/shared.sql"), &link).unwrap();
        assert!(plan_of(&loaded).is_ok());
        let _ = std::fs::remove_file(outside);
    }

    // ---- e. the origin cursor ------------------------------------------------------------------

    #[test]
    fn the_origin_cursor_advances_only_after_every_output_committed() {
        let world = world("cursor");
        publish_origin(&world, "origin-1", vec![bulbasaur(), ivysaur()]);
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        let loaded = load_derived(&world).expect("the block validates");
        let (seen, faults) = (invocations(), no_faults());

        // Output two fails its commit: the run fails and the cursor stays.
        fault(&faults, "pokemon_primary_type", true);
        let failed = run_derived(&world, &loaded, "derived-1", &seen, &faults);
        assert_eq!(failed.status, TerminalStatus::Failed, "{failed:?}");
        assert_eq!(tables_written(&world), ["pokemon_abilities"]);
        let first: Vec<_> = seen.lock().unwrap().drain(..).collect();
        assert_eq!(first.len(), 2);

        // The next run reads the same increment again: output one is already committed under its
        // key, so only output two runs, under the next number of its window.
        fault(&faults, "pokemon_primary_type", false);
        let retried = run_derived(&world, &loaded, "derived-2", &seen, &faults);
        assert_eq!(retried.status, TerminalStatus::Succeeded, "{retried:?}");
        let second: Vec<_> = seen.lock().unwrap().drain(..).collect();
        assert_eq!(second.len(), 1, "{second:?}");
        assert_eq!(second[0].0, "pokemon_primary_type");
        assert_ne!(
            second[0].1, first[1].1,
            "the failed key is final: the retry takes the next one"
        );
        assert_eq!(
            tables_written(&world),
            ["pokemon_abilities", "pokemon_primary_type"]
        );

        // Every output committed, so the cursor moved: nothing is left to read.
        let idle = run_derived(&world, &loaded, "derived-3", &seen, &faults);
        assert_eq!(idle.status, TerminalStatus::Succeeded, "{idle:?}");
        assert!(
            seen.lock().unwrap().is_empty(),
            "no new rows, no output run"
        );
    }

    // ---- the `runnel-transform run` command, in process -----------------------------------------------------

    use runnel_transform_cli::command::{
        self, Collect, RunArgs, StoreDestination, Stores, logical_run_id,
    };

    /// The stores of `runnel-transform run` in memory: the control state and the objects of every pipeline
    /// share the one store, as the tests above share it.
    struct MemoryStores(Memory);

    impl Stores for MemoryStores {
        type Control = Memory;
        type Objects = Memory;

        fn control(
            &self,
            _destination: StoreDestination<'_>,
            bucket: &str,
            _prefix: &str,
        ) -> Result<Memory, &'static str> {
            assert_eq!(
                bucket, "derived-bucket",
                "the control store is the destination bucket"
            );
            Ok(self.0.clone())
        }

        fn objects(
            &self,
            _destination: StoreDestination<'_>,
            bucket: &str,
        ) -> Box<dyn Fn() -> Result<Memory, &'static str>> {
            assert_eq!(
                bucket, "derived-bucket",
                "the objects go to the destination bucket"
            );
            let store = self.0.clone();
            Box::new(move || Ok(store.clone()))
        }
    }

    /// Points the derived project at a GCS destination, the one `runnel-transform run` runs.
    fn use_gcs_destination(world: &World) {
        edit_destination(world, |destination| {
            destination["manifest"] = json!("gcs");
            destination["config"]["bucket"] = json!("derived-bucket");
        });
    }

    /// Adds `field` to the destination block of the derived Pipeline (or to the `output` of its
    /// stage when the Pipeline owns the field).
    fn add_to_destination(world: &World, field: &str, value: Value) {
        if runnel_core::documents::PIPELINE_OWNED_DESTINATION_FIELDS.contains(&field) {
            let path = world.dir.join("pipeline.json");
            let mut pipeline: Value =
                serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            pipeline["transform"][world.derived_id()]["output"][field] = value;
            std::fs::write(&path, json_text(&pipeline)).unwrap();
        } else if field.ends_with("_secret") {
            edit_destination(world, |destination| destination["secrets"][field] = value);
        } else {
            edit_destination(world, |destination| destination["config"][field] = value);
        }
    }

    fn transform_args(world: &World, key: Option<&str>, json: bool) -> RunArgs {
        RunArgs {
            pipeline: Some(world.dir.join("pipeline.json")),
            idempotency_key: key.map(str::to_owned),
            json,
            ..RunArgs::default()
        }
    }

    /// Runs `runnel-transform run` for `world` and returns its exit code and what it printed.
    fn transform_run(world: &World, args: &RunArgs) -> (u8, Collect) {
        transform_run_with(world, args, &NeverCancelled)
    }

    fn transform_run_with<K: CancellationPort>(
        world: &World,
        args: &RunArgs,
        cancellation: &K,
    ) -> (u8, Collect) {
        let mut console = Collect::default();
        let code = command::execute(
            args,
            &MemoryStores(world.store.clone()),
            cancellation,
            &mut console,
        );
        (code, console)
    }

    /// The JSON object a stream of the console holds.
    fn json_of(text: &str) -> Value {
        serde_json::from_str(text.trim()).unwrap_or_else(|error| panic!("{error}: {text:?}"))
    }

    /// A project that is ready for `runnel-transform run`: the origin published two rows, the derived project
    /// has the two-output block, and its destination is GCS.
    fn transform_world(name: &str) -> World {
        let world = world(name);
        publish_origin(&world, "origin-1", vec![bulbasaur(), ivysaur()]);
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        use_gcs_destination(&world);
        world
    }

    #[test]
    fn transform_run_writes_every_output_table_and_prints_the_run_result() {
        let world = transform_world("transform-happy");

        let (code, console) = transform_run(&world, &transform_args(&world, Some("key-1"), true));

        assert_eq!(code, 0, "{}", console.stderr);
        let result = json_of(&console.stdout);
        assert_eq!(result["status"], "succeeded", "{result}");
        assert_eq!(result["reused"], false);
        assert_eq!(
            result["run_id"],
            logical_run_id(&world.derived_id(), "key-1"),
            "the run ID is the UUID v5 of the pipeline and the key"
        );
        assert_eq!(
            result["run_record"],
            format!(
                "gs://derived-bucket/derived/_runnel/control/{}",
                commit::run_manifest_path(&world.derived_id(), result["run_id"].as_str().unwrap())
            )
        );
        // The shape of `runnel run`'s result for a GCS destination.
        assert_eq!(
            result["outputs"],
            json!([]),
            "the input run commits no object"
        );
        assert_eq!(result["bigquery_outputs"], json!([]));
        assert_eq!(result["duckdb_outputs"], json!([]));
        assert!(result["error_code"].is_null());
        assert!(
            result.get("idempotency_key").is_none(),
            "a given key is not echoed"
        );
        // Both output tables are committed, deduplicated, under the output pipelines.
        assert_eq!(
            tables_written(&world),
            ["pokemon_abilities", "pokemon_primary_type"]
        );
        assert_eq!(table_rows(&world, "pokemon_primary_type").len(), 2);
        assert!(output_has_a_pointer(&world, "pokemon_abilities"));
        assert!(output_has_a_pointer(&world, "pokemon_primary_type"));
    }

    #[test]
    fn transform_run_prints_lines_for_a_person_and_a_generated_key_when_none_is_given() {
        let world = transform_world("transform-text");

        let (code, console) = transform_run(&world, &transform_args(&world, None, false));

        assert_eq!(code, 0, "{}", console.stderr);
        assert!(console.stdout.contains(": succeeded"), "{}", console.stdout);
        assert!(
            console.stdout.contains("Idempotency key: "),
            "{}",
            console.stdout
        );
        assert!(
            console.stdout.contains("Run record: gs://derived-bucket/"),
            "{}",
            console.stdout
        );
    }

    #[test]
    fn transform_run_returns_the_stored_outcome_for_the_same_idempotency_key() {
        let world = transform_world("transform-reuse");
        let args = transform_args(&world, Some("key-reuse"), true);
        let (code, first) = transform_run(&world, &args);
        assert_eq!(code, 0, "{}", first.stderr);
        let first = json_of(&first.stdout);
        let written = table_rows(&world, "pokemon_abilities").len();

        let (code, second) = transform_run(&world, &args);

        assert_eq!(code, 0, "{}", second.stderr);
        let second = json_of(&second.stdout);
        assert_eq!(second["reused"], true, "{second}");
        assert_eq!(second["run_id"], first["run_id"]);
        assert_eq!(second["status"], "succeeded");
        assert_eq!(table_rows(&world, "pokemon_abilities").len(), written);
        // Another key reads what is new: nothing, because the cursor moved, so no output run starts.
        let (code, third) = transform_run(&world, &transform_args(&world, Some("key-next"), true));
        assert_eq!(code, 0, "{}", third.stderr);
        let third = json_of(&third.stdout);
        assert_eq!(third["status"], "succeeded", "{third}");
        assert_eq!(third["reused"], false);
        assert_eq!(third["idle"], true, "{third}");
        assert!(third["run_record"].is_null(), "{third}");
        assert_ne!(third["run_id"], first["run_id"]);
        assert_eq!(table_rows(&world, "pokemon_abilities").len(), written);
        // Idle outer `runnel-transform run` writes no terminal record, run record, or history entry.
        let idle_run_id = third["run_id"].as_str().unwrap();
        let derived_pointer = {
            let guard = world.store.0.lock().unwrap();
            assert!(
                guard.objects.keys().all(|path| !path.contains(idle_run_id)),
                "idle outer run {idle_run_id} must write no record or manifest: {:?}",
                guard
                    .objects
                    .keys()
                    .filter(|path| path.contains(idle_run_id))
                    .collect::<Vec<_>>()
            );
            guard
                .objects
                .get(&format!(
                    "pipelines/{}/commit-pointer.json",
                    world.derived_id()
                ))
                .cloned()
        }
        .expect("outer commit pointer after first run");
        let pointer = commit::decode_pointer(&derived_pointer.bytes).unwrap();
        assert!(
            pointer
                .history
                .iter()
                .all(|entry| entry.run_id != idle_run_id),
            "idle outer run must not append a history entry: {:?}",
            pointer.history
        );
        assert!(pointer.active_run.is_none());
    }

    #[test]
    fn transform_run_uses_scaled_writer_buffer_limit_under_256_mib_budget() {
        use clap::Parser;

        #[derive(Parser)]
        struct Probe {
            #[command(flatten)]
            resources: runnel_runtime::resources::ResourceArgs,
        }

        let world = transform_world("transform-256-mib");
        let resources = Probe::try_parse_from(["probe", "--memory-limit-bytes", "75497472"])
            .unwrap()
            .resources;
        let mut loaded = runnel_runtime::load::load_pipeline(
            Some(&world.dir.join("pipeline.json")),
            command::register,
        )
        .unwrap();
        resources.apply(&mut loaded.plan, 1).unwrap();
        let plan = plan_of(&loaded).unwrap().unwrap();
        let outputs = output_configurations(&loaded, &plan).unwrap();
        assert_eq!(
            outputs[0].loaded.plan.resources().memory_bytes,
            72 * 1024 * 1024,
            "output configuration must inherit the 72 MiB outer run budget"
        );
        assert_eq!(
            runnel_formats::buffer_limit_for_run_budget(
                outputs[0].loaded.plan.resources().memory_bytes
            ),
            36 * 1024 * 1024
        );
        assert!(runnel_runtime::object::sink_buffer_limit(&outputs[0].loaded) <= 36 * 1024 * 1024);

        let mut args = transform_args(&world, Some("key-256-mib"), true);
        args.resources = resources;

        let (code, console) = transform_run(&world, &args);
        assert_eq!(code, 0, "{}", console.stderr);
        assert_eq!(tables_written(&world).len(), 2);
    }

    #[test]
    fn transform_run_refuses_a_pipeline_without_a_transform_block_and_points_to_runnel_run() {
        // A plain Runnel pipeline, as `runnel run` would run it: a declarative source and a GCS
        // destination.
        let world = world("transform-no-block");
        write_files(
            &world.dir,
            &[
                (
                    "../manifests/origin-source/manifest.yaml",
                    json_text(&origin_source()),
                ),
                (
                    "pipeline.json",
                    json_text(&json!({
                        "api_version": "runnel/v1",
                        "kind": "pipeline",
                        "id": world.origin_id(),
                        "source": {"manifest": "origin-source"},
                        "destination": {
                            "manifest": "gcs",
                            "config": {"bucket": "derived-bucket", "format": "parquet"},
                        },
                        "streams": [{"name": "pokemon", "sync_mode": "full_refresh"}],
                        "output": {
                            "write_mode": "append",
                            "schema": origin_schema(),
                        },
                    })),
                ),
            ],
        );
        let args = RunArgs {
            pipeline: Some(world.dir.join("pipeline.json")),
            idempotency_key: Some("key".to_owned()),
            json: true,
            ..RunArgs::default()
        };

        let (code, console) = transform_run(&world, &args);

        assert_eq!(code, 2);
        // A failed `--json` run prints its error document on stdout and the code as text on stderr.
        assert!(
            console.stderr.starts_with("configuration_invalid\n"),
            "{}",
            console.stderr
        );
        let failure = json_of(&console.stdout);
        assert_eq!(failure["code"], "configuration_invalid");
        let diagnostic = &failure["diagnostics"][0];
        assert_eq!(diagnostic["code"], "RNL-TRANSFORM-STAGE-REQUIRED");
        assert_eq!(diagnostic["path"], "/transform");
        assert!(
            diagnostic["message"]
                .as_str()
                .unwrap()
                .contains("runnel run")
        );
        assert!(tables_written(&world).is_empty());
    }

    #[test]
    fn transform_run_refuses_a_destination_without_an_object_store_before_any_effect() {
        let world = world("transform-not-gcs");
        publish_origin(&world, "origin-1", vec![bulbasaur()]);
        write_derived(&world, &stage_outputs(true), &primary_type_schema());

        let (code, console) = transform_run(&world, &transform_args(&world, Some("key"), false));

        assert_eq!(code, 2);
        assert!(
            console
                .stderr
                .contains("RNL-DESTINATION-OPERATION-UNSUPPORTED"),
            "{}",
            console.stderr
        );
        assert!(tables_written(&world).is_empty());
    }

    #[test]
    fn transform_run_refuses_domain_events_without_the_events_feature() {
        if runnel_runtime::EVENTS_COMPILED {
            return;
        }
        let world = transform_world("transform-events");
        add_to_destination(
            &world,
            "events",
            json!({"topic": "projects/example-project/topics/survey-events", "source": "urn:runnel:example-org:pipelines:example-pipeline", "key": "{{ record['pokemon_id'] }}"}),
        );

        let (code, console) = transform_run(&world, &transform_args(&world, Some("key"), true));

        assert_eq!(code, 2, "{}", console.stderr);
        let failure = json_of(&console.stdout);
        assert_eq!(failure["code"], "configuration_invalid");
        let codes: Vec<&str> = failure["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .map(|diagnostic| diagnostic["code"].as_str().unwrap())
            .collect();
        assert_eq!(codes, ["RNL-DESTINATION-EVENTS-NOT-COMPILED"], "{failure}");
        assert!(tables_written(&world).is_empty(), "nothing ran");
    }

    #[test]
    fn transform_run_refuses_iceberg_catalogs_offline_without_the_iceberg_feature() {
        if runnel_runtime::ICEBERG_COMPILED {
            return;
        }
        for (name, catalog) in [
            (
                "transform-iceberg-rest",
                json!({"type": "rest", "uri": "https://catalog.example.com/api/catalog"}),
            ),
            (
                "transform-iceberg-biglake",
                json!({
                    "type": "biglake",
                    "uri": "https://biglake.googleapis.com/iceberg/v1/restcatalog",
                    "warehouse": "bl://projects/example-project/catalogs/example",
                }),
            ),
        ] {
            let world = world(name);
            publish_origin(&world, "origin-1", vec![bulbasaur()]);
            let mut single = stage_outputs(true);
            single
                .as_object_mut()
                .unwrap()
                .remove("pokemon_primary_type");
            write_derived(&world, &single, &primary_type_schema());
            use_gcs_destination(&world);
            add_to_destination(&world, "table", json!("iceberg"));
            add_to_destination(
                &world,
                "iceberg",
                json!({
                    "catalog": catalog,
                    "namespace": "derived",
                    "table": "pokemon_abilities",
                }),
            );

            let (code, console) = transform_run(&world, &transform_args(&world, Some("key"), true));

            assert_eq!(code, 2, "{name}: {}", console.stderr);
            let failure = json_of(&console.stdout);
            assert_eq!(
                failure["code"], "configuration_invalid",
                "{name}: {failure}"
            );
            let codes: Vec<&str> = failure["diagnostics"]
                .as_array()
                .unwrap()
                .iter()
                .map(|diagnostic| diagnostic["code"].as_str().unwrap())
                .collect();
            assert_eq!(
                codes,
                ["RNL-DESTINATION-ICEBERG-NOT-COMPILED"],
                "{name}: {failure}"
            );
            assert!(tables_written(&world).is_empty(), "{name}: nothing ran");
        }
    }

    /// The exit codes `runnel run` gives, for the cases a transform has: `2` for a run that could not
    /// start, `3` for one that failed, `4` for one that was cancelled, `0` otherwise.
    #[test]
    fn transform_run_exits_with_the_codes_of_runnel_run() {
        // A key the run refuses, and a deadline under the 20 seconds the core accepts: 2.
        let world = transform_world("transform-exit-start");
        let (code, console) =
            transform_run(&world, &transform_args(&world, Some("has a space"), true));
        assert_eq!(
            (code, console.stdout.trim(), console.stderr.trim()),
            (
                2,
                r#"{"code":"RNL-RUN-IDEMPOTENCY-KEY-INVALID","hint":"Pass a key in that form, or leave it out to have one generated.","retry_class":"unknown","retryable":true}"#,
                "RNL-RUN-IDEMPOTENCY-KEY-INVALID\nAction: Pass a key in that form, or leave it out to have one generated.\nRun `runnel explain RNL-RUN-IDEMPOTENCY-KEY-INVALID` for what this code means."
            )
        );
        assert!(tables_written(&world).is_empty());

        // A SQL error fails the run after it started: the manifest is failed, and the code is 3.
        let failing = transform_world("transform-exit-failed");
        write_files(
            &failing.dir,
            &[(
                "transform/pokemon_primary_type.sql",
                "SELECT no_such_column FROM pokemon".to_owned(),
            )],
        );
        let (code, console) = transform_run(&failing, &transform_args(&failing, Some("key"), true));
        assert_eq!(code, 3, "{}", console.stderr);
        let result = json_of(&console.stdout);
        assert_eq!(result["status"], "failed", "{result}");
        assert_eq!(result["outputs"], json!([]));
        assert!(tables_written(&failing).is_empty());

        // A cancellation that is already set stops the run: 4.
        let cancelled = transform_world("transform-exit-cancelled");
        let (code, console) = transform_run_with(
            &cancelled,
            &transform_args(&cancelled, Some("key"), true),
            &Cancelled,
        );
        assert_eq!(code, 4, "{} {}", console.stdout, console.stderr);
        assert!(tables_written(&cancelled).is_empty());
    }

    /// A cancellation signal that is set, with a worker view that is set too.
    struct Cancelled;

    impl CancellationPort for Cancelled {
        fn is_cancelled(&self) -> bool {
            true
        }
        fn fork_for_worker(&self) -> Option<Box<dyn CancellationPort + Send>> {
            Some(Box::new(Cancelled))
        }
    }

    #[cfg(any(feature = "events", feature = "iceberg"))]
    mod publication_harness {
        use super::*;
        #[cfg(feature = "iceberg")]
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use runnel_transform_cli::runner::PublicationDriver;

        #[cfg(feature = "events")]
        #[derive(Clone, Default)]
        pub struct FakePublisher {
            pub order: Arc<Mutex<Vec<&'static str>>>,
            pub messages: Arc<Mutex<Vec<(String, Value)>>>,
            pub fail: Arc<Mutex<bool>>,
        }

        #[cfg(feature = "events")]
        impl FakePublisher {
            pub fn new(order: Arc<Mutex<Vec<&'static str>>>) -> Self {
                Self {
                    order,
                    ..Self::default()
                }
            }

            pub fn keys(&self) -> Vec<String> {
                self.messages
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|(_, payload)| payload["key"].as_str().unwrap().to_owned())
                    .collect()
            }
        }

        #[cfg(feature = "events")]
        impl runnel_core::events::EventPublisher for FakePublisher {
            fn limits(&self) -> runnel_core::events::PublishLimits {
                runnel_core::events::PublishLimits {
                    max_messages: 1000,
                    max_bytes: 10 * 1024 * 1024,
                    request_overhead: 16,
                }
            }

            fn encoded_bytes(&self, message: &runnel_core::events::EventMessage) -> usize {
                message.payload.len() + 32
            }

            fn publish(
                &mut self,
                topic: &str,
                messages: &[runnel_core::events::EventMessage],
            ) -> Result<(), runnel_core::events::PublishFailure> {
                if *self.fail.lock().unwrap() {
                    self.order.lock().unwrap().push("events_publish_failed");
                    return Err(runnel_core::events::PublishFailure::Unavailable);
                }
                self.order.lock().unwrap().push("events_publish");
                let mut recorded = self.messages.lock().unwrap();
                for message in messages {
                    let payload: Value =
                        serde_json::from_slice(&message.payload).expect("event payload json");
                    recorded.push((topic.to_owned(), payload));
                }
                Ok(())
            }
        }

        #[cfg(feature = "iceberg")]
        #[derive(Clone, Default)]
        pub struct FakeCatalog {
            pub order: Arc<Mutex<Vec<&'static str>>>,
            /// Metadata by Iceberg table name, so several outputs get their own table.
            pub tables: Arc<Mutex<std::collections::BTreeMap<String, Value>>>,
            pub fail_commit: Arc<Mutex<bool>>,
            pub commits: Arc<Mutex<Vec<Value>>>,
        }

        #[cfg(feature = "iceberg")]
        impl FakeCatalog {
            pub fn new(order: Arc<Mutex<Vec<&'static str>>>) -> Self {
                Self {
                    order,
                    ..Self::default()
                }
            }
        }

        #[cfg(feature = "iceberg")]
        impl runnel_iceberg::rest::CatalogHttpPort for FakeCatalog {
            fn send(
                &mut self,
                method: runnel_iceberg::rest::CatalogMethod,
                url: &str,
                _token: Option<&runnel_iceberg::rest::BearerToken>,
                body: Option<Vec<u8>>,
                _content_type: &str,
                _timeout: Duration,
            ) -> Result<runnel_iceberg::rest::CatalogHttpResponse, runnel_iceberg::CatalogError>
            {
                use runnel_iceberg::rest::{CatalogHttpResponse, CatalogMethod};
                let body_value: Option<Value> = body
                    .as_ref()
                    .and_then(|bytes| serde_json::from_slice(bytes).ok());
                let table_name = url
                    .split("/tables/")
                    .nth(1)
                    .and_then(|rest| rest.split(['/', '?']).next())
                    .filter(|name| !name.is_empty())
                    .map(str::to_owned)
                    .or_else(|| {
                        body_value
                            .as_ref()
                            .and_then(|body| body.get("name"))
                            .and_then(Value::as_str)
                            .map(str::to_owned)
                    })
                    .unwrap_or_else(|| "pokemon_abilities".to_owned());
                let metadata_loc = format!(
                    "gs://derived-bucket/warehouse/{table_name}/metadata/00000.metadata.json"
                );
                let reply = |status: u16, value: Value| CatalogHttpResponse {
                    status,
                    body: serde_json::to_vec(&value).unwrap(),
                };
                if method == CatalogMethod::Get && url.contains("/v1/config") {
                    return Ok(reply(200, json!({"overrides": {"prefix": "prefix-1"}})));
                }
                let mut tables = self.tables.lock().unwrap();
                let table_path = format!("/namespaces/derived/tables/{table_name}");
                Ok(match method {
                    CatalogMethod::Get if url.ends_with(&table_path) => {
                        match tables.get(&table_name) {
                            Some(metadata) => reply(
                                200,
                                json!({"metadata-location": metadata_loc, "metadata": metadata}),
                            ),
                            None => reply(404, json!({})),
                        }
                    }
                    CatalogMethod::Post if url.ends_with("/namespaces") => reply(200, json!({})),
                    CatalogMethod::Post if url.ends_with("/namespaces/derived/tables") => {
                        let mut schema = body_value
                            .as_ref()
                            .and_then(|body| body.get("schema"))
                            .cloned()
                            .unwrap_or_else(|| json!({"fields": []}));
                        if let Some(fields) = schema.get_mut("fields").and_then(Value::as_array_mut)
                        {
                            for (index, field) in fields.iter_mut().enumerate() {
                                field["id"] = json!(index + 1);
                            }
                        }
                        schema["schema-id"] = json!(0);
                        let last_column = schema["fields"].as_array().map_or(0, Vec::len);
                        let metadata = json!({
                            "format-version": 2,
                            "table-uuid": "7a0c5bd8",
                            "location": "gs://derived-bucket/warehouse/pokemon_abilities",
                            "last-sequence-number": 0,
                            "last-column-id": last_column,
                            "refs": {},
                            "current-schema-id": 0,
                            "schemas": [schema],
                        });
                        tables.insert(table_name.clone(), metadata.clone());
                        reply(
                            200,
                            json!({"metadata-location": metadata_loc, "metadata": metadata}),
                        )
                    }
                    CatalogMethod::Post if url.ends_with(&table_path) => {
                        if *self.fail_commit.lock().unwrap() {
                            self.order.lock().unwrap().push("iceberg_commit_failed");
                            return Ok(reply(
                                500,
                                json!({"error": {"message": "catalog unavailable", "type": "InternalServerError", "code": 500}}),
                            ));
                        }
                        self.order.lock().unwrap().push("iceberg_commit");
                        if let Some(body) = body_value.clone() {
                            self.commits.lock().unwrap().push(body);
                        }
                        if let (Some(metadata), Some(updates)) = (
                            tables.get_mut(&table_name),
                            body_value
                                .as_ref()
                                .and_then(|body| body["updates"].as_array()),
                        ) {
                            for update in updates {
                                match update["action"].as_str() {
                                    Some("add-snapshot") => {
                                        if !metadata["snapshots"].is_array() {
                                            metadata["snapshots"] = json!([]);
                                        }
                                        metadata["snapshots"]
                                            .as_array_mut()
                                            .unwrap()
                                            .push(update["snapshot"].clone());
                                    }
                                    Some("set-snapshot-ref") => {
                                        let name = update["ref-name"]
                                            .as_str()
                                            .unwrap_or("main")
                                            .to_owned();
                                        metadata["refs"][name] = json!({
                                            "snapshot-id": update["snapshot-id"],
                                            "type": update["type"],
                                        });
                                    }
                                    _ => {}
                                }
                            }
                        }
                        reply(200, json!({"metadata-location": metadata_loc}))
                    }
                    _ => reply(404, json!({})),
                })
            }
        }

        #[derive(Clone)]
        pub struct FakePublication {
            #[cfg(feature = "iceberg")]
            pub objects: Memory,
            #[cfg(feature = "iceberg")]
            pub catalog: FakeCatalog,
            #[cfg(feature = "events")]
            pub publisher: FakePublisher,
        }

        impl PublicationDriver for FakePublication {
            fn prepare_catalog<S: runnel_core::execution::SecretPort>(
                &mut self,
                loaded: &runnel_core::ValidatedConfiguration,
                secrets: &mut S,
            ) -> Result<Option<Box<dyn runnel_iceberg::IcebergCatalog + Send>>, RunFailure>
            {
                #[cfg(feature = "iceberg")]
                {
                    runnel_runtime::object::prepare_iceberg_catalog_with(
                        loaded,
                        secrets,
                        self.catalog.clone(),
                    )
                }
                #[cfg(not(feature = "iceberg"))]
                {
                    runnel_runtime::object::prepare_iceberg_catalog(loaded, secrets)
                }
            }

            fn publish_after_run<C: CommitControlPort>(
                &mut self,
                control: &mut C,
                loaded: &runnel_core::ValidatedConfiguration,
                manifest: &mut RunManifest,
                run_id: &str,
                events_before: runnel_runtime::object::EventsBefore,
                _budget: runnel_runtime::budget::AfterRunBudget,
            ) {
                #[cfg(all(feature = "events", feature = "iceberg"))]
                runnel_runtime::object::publish_after_run_with(
                    control,
                    loaded,
                    manifest,
                    run_id,
                    events_before,
                    &mut self.objects,
                    &mut self.publisher,
                );
                #[cfg(all(feature = "events", not(feature = "iceberg")))]
                runnel_runtime::object::publish_after_run_with_publisher(
                    control,
                    loaded,
                    manifest,
                    run_id,
                    events_before,
                    &mut self.publisher,
                );
                #[cfg(all(feature = "iceberg", not(feature = "events")))]
                runnel_runtime::object::publish_after_run_with_iceberg_objects(
                    control,
                    loaded,
                    manifest,
                    run_id,
                    events_before,
                    &mut self.objects,
                );
            }
        }

        pub fn transform_run_pub(
            world: &World,
            args: &RunArgs,
            publication: FakePublication,
        ) -> (u8, Collect) {
            let mut console = Collect::default();
            let code = command::execute_with(
                args,
                &MemoryStores(world.store.clone()),
                &NeverCancelled,
                &mut console,
                publication,
            );
            (code, console)
        }

        pub fn single_abilities_world(name: &str) -> World {
            let world = world(name);
            publish_origin(&world, "origin-1", vec![bulbasaur()]);
            let mut single = stage_outputs(true);
            single
                .as_object_mut()
                .unwrap()
                .remove("pokemon_primary_type");
            write_derived(&world, &single, &primary_type_schema());
            use_gcs_destination(&world);
            world
        }

        #[cfg(feature = "events")]
        pub fn add_events_to_destination(world: &World) {
            add_to_destination(
                world,
                "events",
                json!({
                    "topic": "projects/example-project/topics/ability-events",
                    "source": "urn:runnel:example-org:pipelines:example-pipeline",
                    "key": "{{ record['pokemon_id'] }}-{{ record['ability_name'] }}",
                }),
            );
        }

        #[cfg(feature = "iceberg")]
        pub fn add_iceberg_to_destination(world: &World) {
            add_to_destination(world, "table", json!("iceberg"));
            add_to_destination(
                world,
                "iceberg",
                json!({
                    "catalog": {"type": "rest", "uri": "https://catalog.example.com/api/catalog"},
                    "namespace": "derived",
                    "table": "pokemon_abilities",
                    "table_location": "gs://derived-bucket/warehouse/pokemon_abilities",
                }),
            );
        }

        #[cfg(feature = "iceberg")]
        pub fn parquet_field_ids(world: &World) -> Vec<(String, i32)> {
            let mut store = world.store.clone();
            let view = commit::resolve_stream_view(
                &mut store,
                &world.output_id("pokemon_abilities"),
                r#"[null,"pokemon_abilities"]"#,
                TIMEOUT,
            )
            .unwrap()
            .expect("the output has a view");
            let first = view.objects.first().expect("an output parquet object");
            let bytes = store.read_output(first, MAX_BYTES, TIMEOUT).unwrap();
            let probe = world.dir.join("field-ids.parquet");
            std::fs::write(&probe, &bytes).unwrap();
            let reader = SerializedFileReader::new(std::fs::File::open(&probe).unwrap()).unwrap();
            let schema = reader.metadata().file_metadata().schema_descr();
            (0..schema.num_columns())
                .map(|idx| {
                    let col = schema.column(idx);
                    let info = col.self_type().get_basic_info();
                    assert!(
                        info.has_id(),
                        "column {} missing PARQUET:field_id",
                        col.name()
                    );
                    (col.name().to_owned(), info.id())
                })
                .collect()
        }
    }

    #[cfg(feature = "events")]
    #[test]
    fn transform_run_publishes_domain_events_for_new_keys_only_and_skips_reused_key() {
        use publication_harness::*;
        let world = single_abilities_world("pub-delta");
        add_events_to_destination(&world);
        let order = Arc::new(Mutex::new(Vec::new()));
        let publisher = FakePublisher::new(Arc::clone(&order));
        let publication = FakePublication {
            #[cfg(feature = "iceberg")]
            objects: world.store.clone(),
            #[cfg(feature = "iceberg")]
            catalog: FakeCatalog::default(),
            publisher: publisher.clone(),
        };

        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-1"), true),
            publication.clone(),
        );
        assert_eq!(code, 0, "{}", console.stderr);
        let first = json_of(&console.stdout);
        assert_eq!(first["status"], "succeeded", "{first}");
        let mut keys_after_first = publisher.keys();
        keys_after_first.sort();
        assert_eq!(keys_after_first, ["1-chlorophyll", "1-overgrow"]);
        assert_eq!(*order.lock().unwrap(), ["events_publish"]);

        // Reusing the same idempotency key retries pending publications (covered separately), and
        // when nothing is pending it publishes nothing new and emits no extra publish call.
        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-1"), true),
            publication.clone(),
        );
        assert_eq!(code, 0, "{}", console.stderr);
        let reused_first = json_of(&console.stdout);
        assert_eq!(reused_first["reused"], true, "{reused_first}");
        assert!(reused_first.get("published").is_none(), "{reused_first}");
        assert!(
            reused_first.get("publication_warnings").is_none(),
            "{reused_first}"
        );
        assert_eq!(publisher.keys().len(), 2);
        assert_eq!(*order.lock().unwrap(), ["events_publish"]);

        // Next origin commit includes bulbasaur (overlap) and ivysaur (new): only new keys go out.
        publish_origin(&world, "origin-2", vec![bulbasaur(), ivysaur()]);
        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-2"), true),
            publication.clone(),
        );
        assert_eq!(code, 0, "{}", console.stderr);
        let mut all_keys = publisher.keys();
        all_keys.sort();
        assert_eq!(
            all_keys,
            ["1-chlorophyll", "1-overgrow", "2-chlorophyll", "2-overgrow",]
        );

        // Reusing key-2 once caught up also publishes nothing new.
        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-2"), true),
            publication,
        );
        assert_eq!(code, 0, "{}", console.stderr);
        assert_eq!(json_of(&console.stdout)["reused"], true);
        assert_eq!(publisher.keys().len(), 4);
        assert_eq!(*order.lock().unwrap(), ["events_publish", "events_publish"]);
    }

    #[cfg(feature = "events")]
    #[test]
    fn transform_run_retries_pending_events_on_idle_run_and_reports_published_in_json() {
        use publication_harness::*;
        let world = single_abilities_world("pub-idle-retry");
        add_events_to_destination(&world);
        let order = Arc::new(Mutex::new(Vec::new()));
        let publisher = FakePublisher::new(Arc::clone(&order));
        *publisher.fail.lock().unwrap() = true;
        let publication = FakePublication {
            #[cfg(feature = "iceberg")]
            objects: world.store.clone(),
            #[cfg(feature = "iceberg")]
            catalog: FakeCatalog::default(),
            publisher: publisher.clone(),
        };

        // Run 1 commits outputs, but publisher failure leaves events pending at the null cursor.
        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-1"), true),
            publication.clone(),
        );
        assert_eq!(code, 0, "{}", console.stderr);
        assert!(publisher.keys().is_empty());
        let cursor_path =
            runnel_core::events::event_cursor_path(&world.output_id("pokemon_abilities"));
        let cursor_before = world
            .store
            .clone()
            .read(&cursor_path, TIMEOUT)
            .unwrap()
            .expect("baseline cursor written before commit");
        let cursor_before_json: Value = serde_json::from_slice(&cursor_before.bytes).unwrap();
        assert!(
            cursor_before_json["run_id"].is_null(),
            "{cursor_before_json}"
        );

        // Clear publisher fault and run with a new idempotency key when origin has no new rows (idle).
        *publisher.fail.lock().unwrap() = false;
        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-idle-retry"), true),
            publication.clone(),
        );
        assert_eq!(code, 0, "{}", console.stderr);
        let idle = json_of(&console.stdout);
        assert_eq!(idle["idle"], true, "{idle}");
        assert_eq!(
            idle["published"],
            json!({"iceberg_snapshots": 0, "events": 2}),
            "{idle}"
        );
        let mut keys = publisher.keys();
        keys.sort();
        assert_eq!(keys, ["1-chlorophyll", "1-overgrow"]);
        let cursor_after = world
            .store
            .clone()
            .read(&cursor_path, TIMEOUT)
            .unwrap()
            .expect("cursor updated");
        let cursor_after_json: Value = serde_json::from_slice(&cursor_after.bytes).unwrap();
        assert!(
            cursor_after_json["run_id"].is_string(),
            "{cursor_after_json}"
        );

        // A further idle run publishes nothing.
        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-idle-clean"), true),
            publication,
        );
        assert_eq!(code, 0, "{}", console.stderr);
        let second_idle = json_of(&console.stdout);
        assert_eq!(second_idle["idle"], true, "{second_idle}");
        assert!(second_idle.get("published").is_none(), "{second_idle}");
        assert_eq!(publisher.keys().len(), 2);
    }

    #[cfg(feature = "iceberg")]
    #[test]
    fn transform_run_writes_field_ids_and_retries_pending_iceberg_snapshot_on_idle_run() {
        use publication_harness::*;
        let world = single_abilities_world("pub-iceberg-only");
        add_iceberg_to_destination(&world);
        let order = Arc::new(Mutex::new(Vec::new()));
        let catalog = FakeCatalog::new(Arc::clone(&order));
        *catalog.fail_commit.lock().unwrap() = true;
        let publication = FakePublication {
            objects: world.store.clone(),
            catalog: catalog.clone(),
            #[cfg(feature = "events")]
            publisher: FakePublisher::new(Arc::clone(&order)),
        };

        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-1"), true),
            publication.clone(),
        );
        assert_eq!(code, 0, "{}", console.stderr);
        let field_ids = parquet_field_ids(&world);
        assert!(!field_ids.is_empty());
        assert_eq!(*order.lock().unwrap(), ["iceberg_commit_failed"]);
        assert!(catalog.commits.lock().unwrap().is_empty());

        *catalog.fail_commit.lock().unwrap() = false;
        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-idle-retry"), true),
            publication.clone(),
        );
        assert_eq!(code, 0, "{}", console.stderr);
        let idle = json_of(&console.stdout);
        assert_eq!(idle["idle"], true, "{idle}");
        assert_eq!(
            idle["published"],
            json!({"iceberg_snapshots": 1, "events": 0}),
            "{idle}"
        );
        assert_eq!(catalog.commits.lock().unwrap().len(), 1);

        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-idle-clean"), true),
            publication,
        );
        assert_eq!(code, 0, "{}", console.stderr);
        let second_idle = json_of(&console.stdout);
        assert_eq!(second_idle["idle"], true, "{second_idle}");
        assert!(second_idle.get("published").is_none(), "{second_idle}");
        assert_eq!(catalog.commits.lock().unwrap().len(), 1);
    }

    #[cfg(feature = "iceberg")]
    #[test]
    fn transform_run_commits_two_iceberg_outputs_and_a_replay_does_not_duplicate() {
        use publication_harness::*;
        let world = world("iceberg-many-publication");
        publish_origin(&world, "origin-1", vec![bulbasaur()]);
        write_derived(&world, &stage_outputs(true), &primary_type_schema());
        use_gcs_destination(&world);
        add_iceberg_to_destination(&world);
        let order = Arc::new(Mutex::new(Vec::new()));
        let catalog = FakeCatalog::new(Arc::clone(&order));
        let publication = FakePublication {
            objects: world.store.clone(),
            catalog: catalog.clone(),
            #[cfg(feature = "events")]
            publisher: FakePublisher::new(Arc::clone(&order)),
        };

        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-1"), true),
            publication.clone(),
        );
        assert_eq!(code, 0, "{}", console.stderr);
        assert_eq!(json_of(&console.stdout)["status"], "succeeded");
        assert_eq!(catalog.commits.lock().unwrap().len(), 2);
        assert_eq!(*order.lock().unwrap(), ["iceberg_commit", "iceberg_commit"]);

        // The same idempotency key reuses both output runs; no second snapshot is published.
        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-1"), true),
            publication,
        );
        assert_eq!(code, 0, "{}", console.stderr);
        assert_eq!(json_of(&console.stdout)["reused"], true);
        assert_eq!(catalog.commits.lock().unwrap().len(), 2);
        assert_eq!(*order.lock().unwrap(), ["iceberg_commit", "iceberg_commit"]);
    }

    #[cfg(all(feature = "events", feature = "iceberg"))]
    #[test]
    fn transform_run_writes_field_ids_and_publishes_iceberg_snapshot_before_events() {
        use publication_harness::*;
        let world = single_abilities_world("pub-iceberg-order");
        add_events_to_destination(&world);
        add_iceberg_to_destination(&world);
        let order = Arc::new(Mutex::new(Vec::new()));
        let catalog = FakeCatalog::new(Arc::clone(&order));
        let publisher = FakePublisher::new(Arc::clone(&order));
        let publication = FakePublication {
            objects: world.store.clone(),
            catalog: catalog.clone(),
            publisher: publisher.clone(),
        };

        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-1"), true),
            publication,
        );
        assert_eq!(code, 0, "{}", console.stderr);
        assert_eq!(json_of(&console.stdout)["status"], "succeeded");
        let field_ids = parquet_field_ids(&world);
        assert!(!field_ids.is_empty());
        assert_eq!(*order.lock().unwrap(), ["iceberg_commit", "events_publish"]);
        assert_eq!(catalog.commits.lock().unwrap().len(), 1);
        let metadata = catalog
            .tables
            .lock()
            .unwrap()
            .get("pokemon_abilities")
            .cloned()
            .expect("table metadata");
        assert!(
            metadata["refs"]["main"]["snapshot-id"].is_i64(),
            "{metadata}"
        );
        let mut keys = publisher.keys();
        keys.sort();
        assert_eq!(keys, ["1-chlorophyll", "1-overgrow"]);
    }

    #[cfg(all(feature = "events", feature = "iceberg"))]
    #[test]
    fn transform_run_blocks_events_on_iceberg_failure_and_idle_run_recovers_both() {
        use publication_harness::*;
        let world = single_abilities_world("pub-iceberg-blocks-events");
        add_events_to_destination(&world);
        add_iceberg_to_destination(&world);
        let order = Arc::new(Mutex::new(Vec::new()));
        let catalog = FakeCatalog::new(Arc::clone(&order));
        *catalog.fail_commit.lock().unwrap() = true;
        let publisher = FakePublisher::new(Arc::clone(&order));
        let publication = FakePublication {
            objects: world.store.clone(),
            catalog: catalog.clone(),
            publisher: publisher.clone(),
        };

        // Run 1: Iceberg commit fails, so snapshot stays pending and events are NOT published.
        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-1"), true),
            publication.clone(),
        );
        assert_eq!(code, 0, "{}", console.stderr);
        assert_eq!(*order.lock().unwrap(), ["iceberg_commit_failed"]);
        assert!(publisher.keys().is_empty(), "events must wait for Iceberg");

        // Recover Iceberg catalog and run an idle run: snapshot publishes first, then events.
        *catalog.fail_commit.lock().unwrap() = false;
        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-idle"), true),
            publication.clone(),
        );
        assert_eq!(code, 0, "{}", console.stderr);
        let idle = json_of(&console.stdout);
        assert_eq!(idle["idle"], true, "{idle}");
        assert_eq!(
            idle["published"],
            json!({"iceberg_snapshots": 1, "events": 2}),
            "{idle}"
        );
        assert_eq!(
            *order.lock().unwrap(),
            ["iceberg_commit_failed", "iceberg_commit", "events_publish"]
        );
        let mut keys = publisher.keys();
        keys.sort();
        assert_eq!(keys, ["1-chlorophyll", "1-overgrow"]);

        // Subsequent idle run sees both caught up and publishes nothing.
        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-idle-2"), true),
            publication,
        );
        assert_eq!(code, 0, "{}", console.stderr);
        let second_idle = json_of(&console.stdout);
        assert_eq!(second_idle["idle"], true, "{second_idle}");
        assert!(second_idle.get("published").is_none(), "{second_idle}");
        assert_eq!(catalog.commits.lock().unwrap().len(), 1);
        assert_eq!(publisher.keys().len(), 2);
    }

    #[cfg(all(feature = "events", feature = "iceberg"))]
    #[test]
    fn transform_idle_run_does_not_publish_events_for_an_interleaved_uncovered_commit() {
        use publication_harness::*;
        use runnel_iceberg::rest::{
            BearerToken, CatalogHttpPort, CatalogHttpResponse, CatalogMethod,
        };
        use std::sync::atomic::{AtomicBool, Ordering};

        #[derive(Clone)]
        struct HookCatalog {
            inner: FakeCatalog,
            arm_on_load: Arc<AtomicBool>,
            armed: Arc<AtomicBool>,
        }

        impl CatalogHttpPort for HookCatalog {
            fn send(
                &mut self,
                method: CatalogMethod,
                url: &str,
                token: Option<&BearerToken>,
                body: Option<Vec<u8>>,
                content_type: &str,
                timeout: Duration,
            ) -> Result<CatalogHttpResponse, runnel_iceberg::CatalogError> {
                let response = self
                    .inner
                    .send(method, url, token, body, content_type, timeout)?;
                if method == CatalogMethod::Get
                    && url.ends_with("/namespaces/derived/tables/pokemon_abilities")
                    && self.arm_on_load.swap(false, Ordering::SeqCst)
                {
                    self.armed.store(true, Ordering::SeqCst);
                }
                Ok(response)
            }
        }

        /// The action a hook runs once, shared between the control and the test body.
        type FireHook = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

        #[derive(Clone)]
        struct HookControl {
            inner: Memory,
            watch_path: String,
            armed: Arc<AtomicBool>,
            fire: FireHook,
        }

        impl CommitControlPort for HookControl {
            fn read(
                &mut self,
                path: &str,
                timeout: Duration,
            ) -> Result<Option<VersionedObject>, CommitError> {
                if path == self.watch_path
                    && self.armed.swap(false, Ordering::SeqCst)
                    && let Some(fire) = self.fire.lock().unwrap().take()
                {
                    fire();
                }
                self.inner.read(path, timeout)
            }
            fn create_immutable(
                &mut self,
                path: &str,
                bytes: Vec<u8>,
                timeout: Duration,
            ) -> Result<u64, CommitError> {
                self.inner.create_immutable(path, bytes, timeout)
            }
            fn compare_and_swap(
                &mut self,
                path: &str,
                expected: Option<u64>,
                bytes: Vec<u8>,
                timeout: Duration,
            ) -> Result<CasResult, CommitError> {
                self.inner.compare_and_swap(path, expected, bytes, timeout)
            }
            fn verify_output(
                &mut self,
                object: &ObjectRef,
                timeout: Duration,
            ) -> Result<(), CommitError> {
                self.inner.verify_output(object, timeout)
            }
            fn read_output(
                &mut self,
                object: &ObjectRef,
                max_bytes: usize,
                timeout: Duration,
            ) -> Result<Vec<u8>, CommitError> {
                self.inner.read_output(object, max_bytes, timeout)
            }
        }

        struct HookStores {
            inner: Memory,
            control: HookControl,
        }

        impl runnel_transform_cli::command::Stores for HookStores {
            type Control = HookControl;
            type Objects = Memory;
            fn control(
                &self,
                _destination: StoreDestination<'_>,
                bucket: &str,
                _prefix: &str,
            ) -> Result<Self::Control, &'static str> {
                assert_eq!(bucket, "derived-bucket");
                Ok(self.control.clone())
            }
            fn objects(
                &self,
                _destination: StoreDestination<'_>,
                bucket: &str,
            ) -> Box<dyn Fn() -> Result<Self::Objects, &'static str>> {
                assert_eq!(bucket, "derived-bucket");
                let store = self.inner.clone();
                Box::new(move || Ok(store.clone()))
            }
        }

        #[derive(Clone)]
        struct HookDriver {
            objects: Memory,
            catalog: HookCatalog,
            publisher: FakePublisher,
        }

        impl runnel_transform_cli::runner::PublicationDriver for HookDriver {
            fn prepare_catalog<S: runnel_core::execution::SecretPort>(
                &mut self,
                loaded: &runnel_core::ValidatedConfiguration,
                secrets: &mut S,
            ) -> Result<Option<Box<dyn runnel_iceberg::IcebergCatalog + Send>>, RunFailure>
            {
                runnel_runtime::object::prepare_iceberg_catalog_with(
                    loaded,
                    secrets,
                    self.catalog.clone(),
                )
            }

            fn publish_after_run<C: CommitControlPort>(
                &mut self,
                control: &mut C,
                loaded: &runnel_core::ValidatedConfiguration,
                manifest: &mut RunManifest,
                run_id: &str,
                events_before: runnel_runtime::object::EventsBefore,
                _budget: runnel_runtime::budget::AfterRunBudget,
            ) {
                runnel_runtime::object::publish_after_run_with(
                    control,
                    loaded,
                    manifest,
                    run_id,
                    events_before,
                    &mut self.objects,
                    &mut self.publisher,
                );
            }
        }

        let world = Arc::new(single_abilities_world("pub-iceberg-interleave"));
        add_events_to_destination(&world);
        add_iceberg_to_destination(&world);
        let order = Arc::new(Mutex::new(Vec::new()));
        let catalog = FakeCatalog::new(Arc::clone(&order));
        let publisher = FakePublisher::new(Arc::clone(&order));
        *publisher.fail.lock().unwrap() = true;
        let publication = FakePublication {
            objects: world.store.clone(),
            catalog: catalog.clone(),
            publisher: publisher.clone(),
        };

        // Run 1: R1 (`bulbasaur`) commits and gets its Iceberg snapshot; events stay pending.
        let (code, console) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-1"), true),
            publication.clone(),
        );
        assert_eq!(code, 0, "{}", console.stderr);
        assert!(publisher.keys().is_empty());

        // Recover publisher; run Process B idle while Process A commits uncovered R2 (`ivysaur`).
        *publisher.fail.lock().unwrap() = false;
        let arm_on_load = Arc::new(AtomicBool::new(true));
        let armed = Arc::new(AtomicBool::new(false));
        let fail_catalog = FakeCatalog {
            order: Arc::clone(&order),
            tables: Arc::clone(&catalog.tables),
            fail_commit: Arc::new(Mutex::new(true)),
            commits: Arc::clone(&catalog.commits),
        };
        let fail_publisher = FakePublisher::new(Arc::clone(&order));
        *fail_publisher.fail.lock().unwrap() = true;
        let world_for_a = Arc::clone(&world);
        let args_a = transform_args(&world, Some("key-a"), true);
        let pub_a = FakePublication {
            objects: world.store.clone(),
            catalog: fail_catalog,
            publisher: fail_publisher,
        };
        let fire: FireHook = Arc::new(Mutex::new(Some(Box::new(move || {
            publish_origin(&world_for_a, "origin-2", vec![ivysaur()]);
            let (code, console) = transform_run_pub(&world_for_a, &args_a, pub_a);
            assert_eq!(code, 0, "{}", console.stderr);
        }))));

        let stores = HookStores {
            inner: world.store.clone(),
            control: HookControl {
                inner: world.store.clone(),
                watch_path: format!(
                    "pipelines/{}/commit-pointer.json",
                    world.output_id("pokemon_abilities")
                ),
                armed: Arc::clone(&armed),
                fire,
            },
        };
        let driver = HookDriver {
            objects: world.store.clone(),
            catalog: HookCatalog {
                inner: catalog.clone(),
                arm_on_load,
                armed,
            },
            publisher: publisher.clone(),
        };
        let mut console_b = Collect::default();
        let code = runnel_transform_cli::command::execute_with(
            &transform_args(&world, Some("key-idle"), true),
            &stores,
            &NeverCancelled,
            &mut console_b,
            driver,
        );
        assert_eq!(code, 0, "{}", console_b.stderr);
        let mut keys = publisher.keys();
        keys.sort();
        assert_eq!(
            keys,
            ["1-chlorophyll", "1-overgrow"],
            "events for uncovered interleaved commit R2 must not be published before R2's Iceberg snapshot"
        );
    }

    #[cfg(all(feature = "events", feature = "iceberg"))]
    #[test]
    fn transform_recovery_run_retries_pending_publication_on_key_done() {
        use publication_harness::*;
        use std::sync::atomic::{AtomicBool, Ordering};

        #[derive(Clone)]
        struct FailOuterCommitControl {
            inner: Memory,
            derived_pointer_path: String,
            fail_next_commit_cas: Arc<AtomicBool>,
        }

        impl CommitControlPort for FailOuterCommitControl {
            fn read(
                &mut self,
                path: &str,
                timeout: Duration,
            ) -> Result<Option<VersionedObject>, CommitError> {
                self.inner.read(path, timeout)
            }
            fn create_immutable(
                &mut self,
                path: &str,
                bytes: Vec<u8>,
                timeout: Duration,
            ) -> Result<u64, CommitError> {
                self.inner.create_immutable(path, bytes, timeout)
            }
            fn compare_and_swap(
                &mut self,
                path: &str,
                expected: Option<u64>,
                bytes: Vec<u8>,
                timeout: Duration,
            ) -> Result<CasResult, CommitError> {
                if path == self.derived_pointer_path
                    && self.fail_next_commit_cas.load(Ordering::SeqCst)
                    && commit::decode_pointer(&bytes)
                        .is_ok_and(|pointer| !pointer.history.is_empty())
                {
                    return Err(CommitError::StoreFailure);
                }
                self.inner.compare_and_swap(path, expected, bytes, timeout)
            }
            fn verify_output(
                &mut self,
                object: &ObjectRef,
                timeout: Duration,
            ) -> Result<(), CommitError> {
                self.inner.verify_output(object, timeout)
            }
            fn read_output(
                &mut self,
                object: &ObjectRef,
                max_bytes: usize,
                timeout: Duration,
            ) -> Result<Vec<u8>, CommitError> {
                self.inner.read_output(object, max_bytes, timeout)
            }
        }

        struct FailOuterStores {
            inner: Memory,
            control: FailOuterCommitControl,
        }

        impl runnel_transform_cli::command::Stores for FailOuterStores {
            type Control = FailOuterCommitControl;
            type Objects = Memory;
            fn control(
                &self,
                _destination: StoreDestination<'_>,
                bucket: &str,
                _prefix: &str,
            ) -> Result<Self::Control, &'static str> {
                assert_eq!(bucket, "derived-bucket");
                Ok(self.control.clone())
            }
            fn objects(
                &self,
                _destination: StoreDestination<'_>,
                bucket: &str,
            ) -> Box<dyn Fn() -> Result<Self::Objects, &'static str>> {
                assert_eq!(bucket, "derived-bucket");
                let store = self.inner.clone();
                Box::new(move || Ok(store.clone()))
            }
        }

        #[derive(Clone)]
        struct SkipPublishOnceDriver {
            inner: FakePublication,
            skip_once: Arc<AtomicBool>,
            fail_outer_cas: Arc<AtomicBool>,
        }

        impl runnel_transform_cli::runner::PublicationDriver for SkipPublishOnceDriver {
            fn prepare_catalog<S: runnel_core::execution::SecretPort>(
                &mut self,
                loaded: &runnel_core::ValidatedConfiguration,
                secrets: &mut S,
            ) -> Result<Option<Box<dyn runnel_iceberg::IcebergCatalog + Send>>, RunFailure>
            {
                self.inner.prepare_catalog(loaded, secrets)
            }

            fn publish_after_run<C: CommitControlPort>(
                &mut self,
                control: &mut C,
                loaded: &runnel_core::ValidatedConfiguration,
                manifest: &mut RunManifest,
                run_id: &str,
                events_before: runnel_runtime::object::EventsBefore,
                budget: runnel_runtime::budget::AfterRunBudget,
            ) {
                if self.skip_once.swap(false, Ordering::SeqCst) {
                    // Simulate crash right after output commits and before its publication or outer commit.
                    self.fail_outer_cas.store(true, Ordering::SeqCst);
                    return;
                }
                self.inner.publish_after_run(
                    control,
                    loaded,
                    manifest,
                    run_id,
                    events_before,
                    budget,
                );
            }
        }

        let world = single_abilities_world("pub-key-done");
        add_events_to_destination(&world);
        add_iceberg_to_destination(&world);
        let order = Arc::new(Mutex::new(Vec::new()));
        let catalog = FakeCatalog::new(Arc::clone(&order));
        let publisher = FakePublisher::new(Arc::clone(&order));
        let publication = FakePublication {
            objects: world.store.clone(),
            catalog: catalog.clone(),
            publisher: publisher.clone(),
        };

        // Run 1: Output commits, crash happens before publication and outer commit.
        let fail_outer_cas = Arc::new(AtomicBool::new(false));
        let stores = FailOuterStores {
            inner: world.store.clone(),
            control: FailOuterCommitControl {
                inner: world.store.clone(),
                derived_pointer_path: format!(
                    "pipelines/{}/commit-pointer.json",
                    world.derived_id()
                ),
                fail_next_commit_cas: Arc::clone(&fail_outer_cas),
            },
        };
        let crash_driver = SkipPublishOnceDriver {
            inner: publication.clone(),
            skip_once: Arc::new(AtomicBool::new(true)),
            fail_outer_cas,
        };
        let mut console1 = Collect::default();
        let code1 = runnel_transform_cli::command::execute_with(
            &transform_args(&world, Some("key-1"), true),
            &stores,
            &NeverCancelled,
            &mut console1,
            crash_driver,
        );
        assert_eq!(code1, 3, "{}", console1.stderr);
        assert_eq!(catalog.commits.lock().unwrap().len(), 0);
        assert!(publisher.keys().is_empty());

        // Run 2 recovers the outer window (`Key::Done` on the already-committed output) and commits non-idle.
        let (code2, console2) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-2"), true),
            publication,
        );
        assert_eq!(code2, 0, "{}", console2.stderr);
        let out2 = json_of(&console2.stdout);
        assert_eq!(out2["status"], "succeeded", "{out2}");
        assert!(out2.get("idle").is_none(), "{out2}");
        assert_eq!(
            catalog.commits.lock().unwrap().len(),
            1,
            "Key::Done branch must retry the output's pending Iceberg snapshot"
        );
        let mut keys = publisher.keys();
        keys.sort();
        assert_eq!(
            keys,
            ["1-chlorophyll", "1-overgrow"],
            "Key::Done branch must retry the output's pending events"
        );
    }

    #[cfg(all(feature = "events", feature = "iceberg"))]
    #[test]
    fn transform_rerun_with_same_idempotency_key_retries_pending_publications() {
        use publication_harness::*;
        let world = single_abilities_world("pub-reuse-retry");
        add_events_to_destination(&world);
        add_iceberg_to_destination(&world);
        let order = Arc::new(Mutex::new(Vec::new()));
        let catalog = FakeCatalog::new(Arc::clone(&order));
        *catalog.fail_commit.lock().unwrap() = true;
        let publisher = FakePublisher::new(Arc::clone(&order));
        let publication = FakePublication {
            objects: world.store.clone(),
            catalog: catalog.clone(),
            publisher: publisher.clone(),
        };

        // Run 1: Output commits and outer run commits `key-1`, while Iceberg fails (leaving both pending).
        let (code1, console1) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-1"), true),
            publication.clone(),
        );
        assert_eq!(code1, 0, "{}", console1.stderr);
        assert_eq!(catalog.commits.lock().unwrap().len(), 0);
        assert!(publisher.keys().is_empty());

        // Recover catalog and re-run with the SAME idempotency key `key-1` (reused manifest).
        *catalog.fail_commit.lock().unwrap() = false;
        let (code2, console2) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-1"), true),
            publication.clone(),
        );
        assert_eq!(code2, 0, "{}", console2.stderr);
        let out2 = json_of(&console2.stdout);
        assert_eq!(out2["status"], "succeeded", "{out2}");
        assert_eq!(
            catalog.commits.lock().unwrap().len(),
            1,
            "reused key must retry the pending Iceberg snapshot"
        );
        let mut keys = publisher.keys();
        keys.sort();
        assert_eq!(
            keys,
            ["1-chlorophyll", "1-overgrow"],
            "reused key must retry pending domain events once Iceberg succeeds"
        );

        // Another rerun with `key-1` finds nothing left pending and publishes nothing new.
        let (code3, console3) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-1"), true),
            publication,
        );
        assert_eq!(code3, 0, "{}", console3.stderr);
        assert_eq!(catalog.commits.lock().unwrap().len(), 1);
        assert_eq!(publisher.keys().len(), 2);
    }

    #[cfg(feature = "events")]
    #[test]
    fn transform_idle_retry_isolates_first_output_failure_and_retries_second_output() {
        use publication_harness::*;
        use std::sync::atomic::{AtomicBool, Ordering};

        #[derive(Clone)]
        struct FailOutputReadControl {
            inner: Memory,
            fail_path: String,
            armed: Arc<AtomicBool>,
        }

        impl CommitControlPort for FailOutputReadControl {
            fn read(
                &mut self,
                path: &str,
                timeout: Duration,
            ) -> Result<Option<VersionedObject>, CommitError> {
                if path == self.fail_path && self.armed.load(Ordering::SeqCst) {
                    return Err(CommitError::StoreFailure);
                }
                self.inner.read(path, timeout)
            }
            fn create_immutable(
                &mut self,
                path: &str,
                bytes: Vec<u8>,
                timeout: Duration,
            ) -> Result<u64, CommitError> {
                self.inner.create_immutable(path, bytes, timeout)
            }
            fn compare_and_swap(
                &mut self,
                path: &str,
                expected: Option<u64>,
                bytes: Vec<u8>,
                timeout: Duration,
            ) -> Result<CasResult, CommitError> {
                self.inner.compare_and_swap(path, expected, bytes, timeout)
            }
            fn verify_output(
                &mut self,
                object: &ObjectRef,
                timeout: Duration,
            ) -> Result<(), CommitError> {
                self.inner.verify_output(object, timeout)
            }
            fn read_output(
                &mut self,
                object: &ObjectRef,
                max_bytes: usize,
                timeout: Duration,
            ) -> Result<Vec<u8>, CommitError> {
                self.inner.read_output(object, max_bytes, timeout)
            }
        }

        struct FailOutputStores {
            inner: Memory,
            control: FailOutputReadControl,
        }

        impl runnel_transform_cli::command::Stores for FailOutputStores {
            type Control = FailOutputReadControl;
            type Objects = Memory;
            fn control(
                &self,
                _destination: StoreDestination<'_>,
                bucket: &str,
                _prefix: &str,
            ) -> Result<Self::Control, &'static str> {
                assert_eq!(bucket, "derived-bucket");
                Ok(self.control.clone())
            }
            fn objects(
                &self,
                _destination: StoreDestination<'_>,
                bucket: &str,
            ) -> Box<dyn Fn() -> Result<Self::Objects, &'static str>> {
                assert_eq!(bucket, "derived-bucket");
                let store = self.inner.clone();
                Box::new(move || Ok(store.clone()))
            }
        }

        let world = transform_world("pub-retry-isolate");
        add_to_destination(
            &world,
            "events",
            json!({
                "topic": "projects/example-project/topics/derived-events",
                "source": "urn:runnel:example-org:pipelines:example-pipeline",
                "key": "{{ record['pokemon_id'] }}",
            }),
        );
        let order = Arc::new(Mutex::new(Vec::new()));
        let publisher = FakePublisher::new(Arc::clone(&order));
        *publisher.fail.lock().unwrap() = true;
        let publication = FakePublication {
            #[cfg(feature = "iceberg")]
            objects: world.store.clone(),
            #[cfg(feature = "iceberg")]
            catalog: FakeCatalog::default(),
            publisher: publisher.clone(),
        };

        // Run 1 commits both outputs (`pokemon_abilities` and `pokemon_primary_type`) with events pending.
        let (code1, console1) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-1"), true),
            publication.clone(),
        );
        assert_eq!(code1, 0, "{}", console1.stderr);
        assert!(publisher.keys().is_empty());

        // Recover publisher, but fail store reads for the first output's retry only.
        *publisher.fail.lock().unwrap() = false;
        let armed = Arc::new(AtomicBool::new(true));
        let stores = FailOutputStores {
            inner: world.store.clone(),
            control: FailOutputReadControl {
                inner: world.store.clone(),
                fail_path: format!(
                    "pipelines/{}/commit-pointer.json",
                    world.output_id("pokemon_abilities")
                ),
                armed: Arc::clone(&armed),
            },
        };
        let mut console_idle = Collect::default();
        let code_idle = runnel_transform_cli::command::execute_with(
            &transform_args(&world, Some("key-idle"), true),
            &stores,
            &NeverCancelled,
            &mut console_idle,
            publication.clone(),
        );
        assert_eq!(code_idle, 0, "{}", console_idle.stderr);
        let idle = json_of(&console_idle.stdout);
        assert_eq!(idle["status"], "succeeded", "{idle}");
        assert_eq!(idle["idle"], true, "{idle}");
        assert_eq!(
            idle["published"],
            json!({"iceberg_snapshots": 0, "events": 2}),
            "{idle}"
        );
        let warnings = idle["publication_warnings"]
            .as_array()
            .expect("publication_warnings array in result");
        assert_eq!(warnings.len(), 1, "{idle}");
        assert!(
            warnings[0].as_str().unwrap().contains("pokemon_abilities"),
            "{idle}"
        );
        let mut keys_partial = publisher.keys();
        keys_partial.sort();
        assert_eq!(
            keys_partial,
            vec!["1", "2"],
            "second output (pokemon_primary_type) must still be retried"
        );

        // Once the first output's store recovers, a later idle run publishes its 4 pending events.
        armed.store(false, Ordering::SeqCst);
        let (code_recover, console_recover) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-idle-2"), true),
            publication,
        );
        assert_eq!(code_recover, 0, "{}", console_recover.stderr);
        assert_eq!(publisher.keys().len(), 6);
    }

    #[cfg(feature = "events")]
    #[test]
    fn transform_retry_honors_cancellation_and_remaining_deadline_with_exit_code_zero() {
        use publication_harness::*;
        use std::sync::atomic::{AtomicBool, Ordering};

        #[derive(Clone)]
        struct TriggerOnCursorReadControl {
            inner: Memory,
            trigger_path: String,
            flag: Arc<AtomicBool>,
        }

        impl CommitControlPort for TriggerOnCursorReadControl {
            fn read(
                &mut self,
                path: &str,
                timeout: Duration,
            ) -> Result<Option<VersionedObject>, CommitError> {
                if path == self.trigger_path {
                    self.flag.store(true, Ordering::SeqCst);
                }
                self.inner.read(path, timeout)
            }
            fn create_immutable(
                &mut self,
                path: &str,
                bytes: Vec<u8>,
                timeout: Duration,
            ) -> Result<u64, CommitError> {
                self.inner.create_immutable(path, bytes, timeout)
            }
            fn compare_and_swap(
                &mut self,
                path: &str,
                expected: Option<u64>,
                bytes: Vec<u8>,
                timeout: Duration,
            ) -> Result<CasResult, CommitError> {
                self.inner.compare_and_swap(path, expected, bytes, timeout)
            }
            fn verify_output(
                &mut self,
                object: &ObjectRef,
                timeout: Duration,
            ) -> Result<(), CommitError> {
                self.inner.verify_output(object, timeout)
            }
            fn read_output(
                &mut self,
                object: &ObjectRef,
                max_bytes: usize,
                timeout: Duration,
            ) -> Result<Vec<u8>, CommitError> {
                self.inner.read_output(object, max_bytes, timeout)
            }
        }

        struct FlippedCancellation(Arc<AtomicBool>);
        impl CancellationPort for FlippedCancellation {
            fn is_cancelled(&self) -> bool {
                self.0.load(Ordering::SeqCst)
            }
            fn fork_for_worker(&self) -> Option<Box<dyn CancellationPort + Send>> {
                Some(Box::new(Self(Arc::clone(&self.0))))
            }
        }

        struct FlippedExpiredClock {
            now: DateTime<Utc>,
            expired: Arc<AtomicBool>,
        }
        impl Clock for FlippedExpiredClock {
            fn now(&self) -> DateTime<Utc> {
                self.now
            }
            fn elapsed(&self) -> Duration {
                if self.expired.load(Ordering::SeqCst) {
                    Duration::from_secs(60)
                } else {
                    Duration::ZERO
                }
            }
            fn sleep(&mut self, _: Duration) {}
            fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
                Some(Box::new(Self {
                    now: self.now,
                    expired: Arc::clone(&self.expired),
                }))
            }
        }

        let world = single_abilities_world("pub-retry-budget");
        add_events_to_destination(&world);
        let order = Arc::new(Mutex::new(Vec::new()));
        let publisher = FakePublisher::new(Arc::clone(&order));
        *publisher.fail.lock().unwrap() = true;
        let publication = FakePublication {
            #[cfg(feature = "iceberg")]
            objects: world.store.clone(),
            #[cfg(feature = "iceberg")]
            catalog: FakeCatalog::default(),
            publisher: publisher.clone(),
        };

        // Run 1 commits `pokemon_abilities` with events left pending.
        let (code1, console1) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-1"), true),
            publication.clone(),
        );
        assert_eq!(code1, 0, "{}", console1.stderr);
        assert!(publisher.keys().is_empty());

        *publisher.fail.lock().unwrap() = false;
        runnel_transform_cli::command::register();
        let loaded = load_derived(&world).expect("valid transform config");
        let limits = Limits::default();
        let out_pointer = format!(
            "pipelines/{}/commit-pointer.json",
            world.output_id("pokemon_abilities")
        );

        // Cancelled right as retry reads the output pointer: skips publication, keeps exit 0, warns.
        let cancelled = Arc::new(AtomicBool::new(false));
        let control_cancel = TriggerOnCursorReadControl {
            inner: world.store.clone(),
            trigger_path: out_pointer.clone(),
            flag: Arc::clone(&cancelled),
        };
        let store_cancel = world.store.clone();
        let (manifest_cancel, _) = runnel_transform_cli::runner::run_transform_pipeline_with(
            runnel_transform_cli::runner::Invocation {
                loaded: &loaded,
                run_id: "idle-cancel",
                attempt_id: "a-cancel",
                owner: "test",
                limits: &limits,
                deadline_seconds: 60,
                memory_bytes: runnel_runtime::resources::transform_memory_bytes(),
            },
            control_cancel,
            move || Ok(store_cancel.clone()),
            &mut NoHttp,
            &mut NoSecrets,
            &mut FixedTime,
            &FlippedCancellation(cancelled),
            publication.clone(),
        )
        .expect("committed/idle result keeps exit 0");
        assert_eq!(manifest_cancel.status, TerminalStatus::Succeeded);
        let json_cancel =
            runnel_runtime::result::run_result_value_with(&manifest_cancel, false, None, |_| None);
        assert!(
            json_cancel["publication_warnings"]
                .as_array()
                .is_some_and(|w| !w.is_empty()),
            "cancelled retry records a pending warning: {json_cancel}"
        );
        assert!(publisher.keys().is_empty());

        // Deadline exhausted right as retry starts: skips publication, keeps exit 0, warns.
        let expired = Arc::new(AtomicBool::new(false));
        let control_deadline = TriggerOnCursorReadControl {
            inner: world.store.clone(),
            trigger_path: out_pointer,
            flag: Arc::clone(&expired),
        };
        let store_deadline = world.store.clone();
        let (manifest_deadline, _) = runnel_transform_cli::runner::run_transform_pipeline_with(
            runnel_transform_cli::runner::Invocation {
                loaded: &loaded,
                run_id: "idle-deadline",
                attempt_id: "a-deadline",
                owner: "test",
                limits: &limits,
                deadline_seconds: 60,
                memory_bytes: runnel_runtime::resources::transform_memory_bytes(),
            },
            control_deadline,
            move || Ok(store_deadline.clone()),
            &mut NoHttp,
            &mut NoSecrets,
            &mut FlippedExpiredClock {
                now: FixedTime.now(),
                expired,
            },
            &NeverCancelled,
            publication.clone(),
        )
        .expect("deadline-bounded retry keeps exit 0");
        assert_eq!(manifest_deadline.status, TerminalStatus::Succeeded);
        let json_deadline =
            runnel_runtime::result::run_result_value_with(&manifest_deadline, false, None, |_| {
                None
            });
        assert!(
            json_deadline["publication_warnings"]
                .as_array()
                .is_some_and(|w| !w.is_empty()),
            "deadline-exhausted retry records a pending warning: {json_deadline}"
        );
        assert!(publisher.keys().is_empty());

        // With deadline and without cancellation, retry succeeds cleanly.
        let (code_ok, console_ok) = transform_run_pub(
            &world,
            &transform_args(&world, Some("key-ok"), true),
            publication,
        );
        assert_eq!(code_ok, 0, "{}", console_ok.stderr);
        assert_eq!(publisher.keys().len(), 2);
    }

    // ---- the output contract of the stage's outputs ---------------------------------------------------

    use runnel_core::output_contract::{
        COLUMN_PREFIX, CONTRACT_VERSION, CONTROL_COLUMNS, LogicalType, PAYLOAD,
        VERSION_METADATA_KEY,
    };

    /// The pipelines `runnel-transform run` writes for `world`: the stage's own (the input run) and one
    /// per output table.
    fn stage_pipelines(world: &World) -> Vec<String> {
        vec![
            world.derived_id(),
            world.output_id("pokemon_abilities"),
            world.output_id("pokemon_primary_type"),
        ]
    }

    /// What the control store says the data of `pipeline` was written under.
    fn data_version(world: &World, pipeline: &str) -> commit::DataVersion {
        commit::read_data_version(&mut world.store.clone(), pipeline, TIMEOUT)
            .expect("the version is readable")
    }

    /// Makes the data of `pipelines` what the release before the version record left: the version
    /// record is removed and the commit pointer, which holds the committed view, stays.
    fn make_version_2(world: &World, pipelines: &[String]) {
        let mut state = world.store.0.lock().unwrap();
        for pipeline in pipelines {
            let record = commit::output_contract_version_path(pipeline, CONTRACT_VERSION);
            assert!(
                state.objects.remove(&record).is_some(),
                "the run recorded no contract version for {pipeline}"
            );
        }
        drop(state);
        for pipeline in pipelines {
            assert_eq!(
                data_version(world, pipeline),
                commit::DataVersion::Version(2),
                "{pipeline}"
            );
        }
    }

    /// Every object of the store with its generation and bytes.
    fn snapshot(world: &World) -> BTreeMap<String, (u64, Vec<u8>)> {
        world
            .store
            .0
            .lock()
            .unwrap()
            .objects
            .iter()
            .map(|(path, object)| (path.clone(), (object.generation, object.bytes.clone())))
            .collect()
    }

    /// The bytes of every part of one output table's committed view.
    fn committed_parts(world: &World, table: &str) -> Vec<Vec<u8>> {
        let mut store = world.store.clone();
        let key = format!(r#"[null,"{table}"]"#);
        let view = commit::resolve_stream_view(&mut store, &world.output_id(table), &key, TIMEOUT)
            .unwrap()
            .expect("the output table committed");
        view.objects
            .iter()
            .map(|object| store.read_output(object, MAX_BYTES, TIMEOUT).unwrap())
            .collect()
    }

    /// The columns of a Parquet part with their Arrow types, and the contract version its footer
    /// records.
    fn part_footer(bytes: &[u8]) -> (Vec<(String, arrow::datatypes::DataType)>, Option<String>) {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let path = std::env::temp_dir().join(format!(
            "runnel-stage-contract-{}.parquet",
            uuid::Uuid::new_v4()
        ));
        std::fs::write(&path, bytes).unwrap();
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap()).unwrap();
        let columns = builder
            .schema()
            .fields()
            .iter()
            .map(|field| (field.name().clone(), field.data_type().clone()))
            .collect();
        let version = builder
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .and_then(|values| {
                values
                    .iter()
                    .find(|value| value.key == VERSION_METADATA_KEY)
            })
            .and_then(|value| value.value.clone());
        std::fs::remove_file(&path).unwrap();
        (columns, version)
    }

    #[test]
    fn transform_run_refuses_a_destination_on_contract_version_2_and_writes_nothing() {
        let world = transform_world("transform-v2");
        let (code, first) = transform_run(&world, &transform_args(&world, Some("key-1"), true));
        assert_eq!(code, 0, "{}", first.stderr);
        let pipelines = stage_pipelines(&world);
        for pipeline in &pipelines {
            assert_eq!(
                data_version(&world, pipeline),
                commit::DataVersion::Version(CONTRACT_VERSION),
                "{pipeline}"
            );
        }

        // The destination as the release before the version record left it, with a window the next
        // run would write.
        make_version_2(&world, &pipelines);
        publish_origin(&world, "origin-2", vec![venusaur()]);
        let before = snapshot(&world);
        let rows_before = table_rows(&world, "pokemon_abilities").len();

        let (code, console) = transform_run(&world, &transform_args(&world, Some("key-2"), true));

        assert_ne!(code, 0, "{}", console.stdout);
        let failure = json_of(&console.stdout);
        assert_eq!(failure["code"], commit::MIGRATION_REQUIRED, "{failure}");
        assert!(
            failure["hint"]
                .as_str()
                .is_some_and(|hint| hint.contains("runnel-ops migrate")),
            "the refusal names the command: {failure}"
        );
        assert_eq!(snapshot(&world), before, "a refused run wrote");
        assert_eq!(table_rows(&world, "pokemon_abilities").len(), rows_before);
    }

    #[test]
    fn transform_run_commits_no_row_to_an_output_pipeline_on_contract_version_2() {
        let world = transform_world("transform-v2-outputs");
        let (code, first) = transform_run(&world, &transform_args(&world, Some("key-1"), true));
        assert_eq!(code, 0, "{}", first.stderr);

        // Only the outputs are behind: the stage's own pipeline is current. The run reads the version
        // of every output pipeline before it reads the origin (`run_derived`), so it is refused with
        // the code before any output run starts.
        let outputs = [
            world.output_id("pokemon_abilities"),
            world.output_id("pokemon_primary_type"),
        ];
        make_version_2(&world, &outputs);
        assert_eq!(
            data_version(&world, &world.derived_id()),
            commit::DataVersion::Version(CONTRACT_VERSION)
        );
        publish_origin(&world, "origin-2", vec![venusaur()]);
        let before = snapshot(&world);
        let abilities = table_rows(&world, "pokemon_abilities");
        let primary_types = table_rows(&world, "pokemon_primary_type");

        let (code, console) = transform_run(&world, &transform_args(&world, Some("key-2"), true));

        assert_ne!(code, 0, "{}", console.stdout);
        let result = json_of(&console.stdout);
        assert_eq!(result["code"], commit::MIGRATION_REQUIRED, "{result}");
        assert_eq!(table_rows(&world, "pokemon_abilities"), abilities);
        assert_eq!(table_rows(&world, "pokemon_primary_type"), primary_types);
        let own = format!("{}--", world.derived_id());
        let written: Vec<_> = snapshot(&world)
            .into_iter()
            .filter(|(path, value)| path.contains(&own) && before.get(path) != Some(value))
            .map(|(path, _)| path)
            .collect();
        assert!(written.is_empty(), "a refused output run wrote {written:?}");
        // Still version 2: the refusal records nothing either.
        for output in &outputs {
            assert_eq!(
                data_version(&world, output),
                commit::DataVersion::Version(2),
                "{output}"
            );
        }
    }

    #[test]
    fn transform_outputs_carry_the_six_control_columns_and_record_the_contract_version() {
        use arrow::datatypes::{DataType, TimeUnit};
        let world = transform_world("transform-columns");
        let (code, console) = transform_run(&world, &transform_args(&world, Some("key-1"), true));
        assert_eq!(code, 0, "{}", console.stderr);

        // The stage's own pipeline and every output pipeline record the version, as an extractor
        // destination does.
        for pipeline in stage_pipelines(&world) {
            assert_eq!(
                data_version(&world, &pipeline),
                commit::DataVersion::Version(CONTRACT_VERSION),
                "{pipeline}"
            );
            assert!(
                world.store.0.lock().unwrap().objects.contains_key(
                    &commit::output_contract_version_path(&pipeline, CONTRACT_VERSION)
                ),
                "no version record for {pipeline}"
            );
        }

        let mut contract = CONTROL_COLUMNS.to_vec();
        contract.push(PAYLOAD);
        let mut contract_names: Vec<&str> = contract.iter().map(|column| column.name).collect();
        contract_names.sort_unstable();
        assert_eq!(contract_names.len(), 6, "the contract has six columns");
        for (table, declared) in [
            (
                "pokemon_abilities",
                &["pokemon_id", "ability_name", "is_hidden"][..],
            ),
            ("pokemon_primary_type", &["pokemon_id", "primary_type"][..]),
        ] {
            let parts = committed_parts(&world, table);
            assert!(!parts.is_empty(), "{table} has no part");
            for part in parts {
                let (columns, version) = part_footer(&part);
                assert_eq!(
                    version.as_deref(),
                    Some(CONTRACT_VERSION.to_string().as_str()),
                    "{table}: the part's footer records the contract version"
                );
                let type_of = |name: &str| {
                    columns
                        .iter()
                        .find(|(column, _)| column == name)
                        .map(|(_, data_type)| data_type)
                        .unwrap_or_else(|| panic!("{table} has no column {name}: {columns:?}"))
                };
                for column in &contract {
                    let found = type_of(column.name);
                    let as_contract = match column.logical_type {
                        LogicalType::Text | LogicalType::Json => matches!(found, DataType::Utf8),
                        LogicalType::Timestamp => {
                            matches!(found, DataType::Timestamp(TimeUnit::Microsecond, _))
                        }
                        LogicalType::Integer => matches!(found, DataType::Int64),
                    };
                    assert!(
                        as_contract,
                        "{table}: {} is {found:?}, the contract says {}",
                        column.name,
                        column.logical_type.as_str()
                    );
                }
                for name in declared {
                    type_of(name);
                }
                // The writer adds these six under the prefix and no other.
                let mut prefixed: Vec<&str> = columns
                    .iter()
                    .map(|(name, _)| name.as_str())
                    .filter(|name| name.starts_with(COLUMN_PREFIX))
                    .collect();
                prefixed.sort_unstable();
                assert_eq!(prefixed, contract_names, "{table}");
            }
        }
    }
}
