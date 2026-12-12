//! The same matrix cell, run through the executor in this process.
//!
//! The scripted provider is an in-memory port, so there is no socket and no second process: the
//! counting allocator gives the run's heap peak, the outcome is the exact error variant (a
//! process reports every refusal as `execution_failed`), and the control store counts what the
//! run asked it for. It reads the same `MX_*` variables as `matrix_cell`; `MX_INSTANCE_MIB`
//! (default 512) picks the profile's run budget and `MX_BUDGET_BYTES` overrides it.

use super::*;
use runnel_core::execution::{HttpStreamResponse, Limits};

/// The scripted provider as an in-memory port: it answers as the TLS provider does.
struct MatrixApi {
    cell: Arc<Cell>,
    origin: String,
    first_id: usize,
}

impl MatrixApi {
    fn answer(&self, request: &HttpRequest) -> (BTreeMap<String, String>, Vec<u8>) {
        let started = Instant::now();
        let target = request.url.strip_prefix(&self.origin).expect("the origin");
        let body = answer_target(&self.cell, self.first_id, target);
        INPROC_PROVIDER_MICROS.fetch_add(started.elapsed().as_micros() as usize, Ordering::SeqCst);
        match body {
            Body::Whole(body) => (BTreeMap::new(), body.to_vec()),
            Body::Headed(headers, body) => (headers.into_iter().collect(), body.to_vec()),
            Body::Pieces(_) => unreachable!("the matrix provider answers whole pages"),
        }
    }
}

impl HttpPort for MatrixApi {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let (headers, body) = self.answer(request);
        Ok(HttpResponse {
            status: 200,
            headers,
            body,
        })
    }

    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        let (headers, body) = self.answer(request);
        Ok(HttpStreamResponse {
            status: 200,
            headers,
            body: Box::new(std::io::Cursor::new(body)),
        })
    }

    fn streams_bodies(&self) -> bool {
        true
    }
}

/// One cell through the executor in this process: the heap peak above the baseline, the exact
/// outcome, the records, the run's own memory counters and what it asked the control store for.
#[test]
#[ignore = "matrix workload: run with --ignored --exact matrix::inprocess::matrix_inprocess"]
fn matrix_inprocess() {
    let _serial = serial();
    object_fixtures::register_objects();
    let cell = Arc::new(Cell::from_env());
    let origin = "https://matrix.invalid".to_owned();
    let source = matrix_source(&cell, &origin);
    let documents = write_documents(&cell, "matrix-inprocess", &source);
    let mut loaded = fixture_connection::load(&documents[0], &documents[1], &documents[2])
        .expect("the cell's configuration validates");
    let mib = cell.instance_mib.unwrap_or(512);
    let mut resources = gate_resources(&gate_profile_for_mib(mib));
    if let Some(budget) = cell.budget_bytes {
        resources.memory_bytes = budget;
    }
    loaded.plan.set_resources(resources).unwrap();
    let limits = Limits {
        requests: 10_000,
        pages: 10_000,
        records: 1_000_000,
        total_bytes: 16 * 1024 * MIB,
        response_bytes: 32 * MIB,
        partitions: 10_000,
        ..Limits::default()
    };
    let store = MemoryStore::default();
    let mut http = MatrixApi {
        cell: Arc::clone(&cell),
        origin,
        first_id: 0,
    };
    let started = Instant::now();
    let outcome = try_commit_run(&cell.label(), &loaded, &store, &mut http, &limits);
    let wall = started.elapsed().as_secs_f64();
    let (control_reads, control_cas) = {
        let state = store.0.lock().unwrap();
        (state.control_reads, state.control_cas)
    };
    let seconds = |micros: &AtomicUsize| micros.load(Ordering::SeqCst) as f64 / 1e6;
    let (provider_s, metering_s, sink_s) = (
        seconds(&INPROC_PROVIDER_MICROS),
        seconds(&METERING_MICROS),
        seconds(&SINK_PAGE_MICROS),
    );
    let summary = match &outcome {
        Ok(run) => format!(
            "outcome=committed records={} output_records={} heap_peak_mib={:.1} \
             estimate_peak_mib={:.1} estimate_waits={} estimate_rejections={} streamed_pages={} \
             buffered_pages={}",
            run.records,
            run.output_records,
            run.peak_bytes as f64 / MIB as f64,
            run.memory.peak_bytes as f64 / MIB as f64,
            run.memory.waits,
            run.memory.rejections,
            run.memory.streamed_pages,
            run.memory.buffered_pages,
        ),
        Err(refused) => format!(
            "outcome=refused error={:?} heap_peak_mib={:.1}",
            refused.error,
            refused.peak_bytes as f64 / MIB as f64
        ),
    };
    println!(
        "\nmatrix-inproc-result cell=[{}] {summary} wall_s={wall:.1} control_reads={control_reads} \
         control_cas={control_cas} provider_s={provider_s:.1} metering_s={metering_s:.1} \
         sink_page_s={sink_s:.1} product_s={:.1}",
        cell.label(),
        wall - provider_s - metering_s
    );
}
