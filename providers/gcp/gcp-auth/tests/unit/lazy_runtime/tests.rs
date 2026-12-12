use super::*;

fn named_runtime(name: &str) -> tokio::runtime::Runtime {
    builder()
        .thread_name(name)
        .build()
        .expect("test runtime builds")
}

/// Blocking-pool threads take the builder's thread name, so the name shows which runtime ran it.
async fn blocking_thread_name() -> Option<String> {
    tokio::task::spawn_blocking(|| std::thread::current().name().map(str::to_owned))
        .await
        .expect("blocking task completes")
}

#[test]
fn get_builds_once_and_returns_the_same_runtime() {
    let mut lazy = LazyRuntime::default();
    let first = std::ptr::from_ref(lazy.get().expect("first get builds"));
    let second = std::ptr::from_ref(lazy.get().expect("second get reuses"));
    assert!(std::ptr::eq(first, second));
}

#[test]
fn take_then_restore_keeps_the_same_runtime() {
    let mut lazy = LazyRuntime::default();
    let first = std::ptr::from_ref(lazy.get().expect("get builds"));
    let runtime = lazy.take().expect("take moves the runtime out");
    lazy.restore(runtime);
    let again = std::ptr::from_ref(lazy.get().expect("get after restore reuses"));
    assert!(std::ptr::eq(first, again));
}

#[test]
fn with_runtime_is_used_without_building() {
    let mut lazy = LazyRuntime::with_runtime(named_runtime("injected-runtime"));
    let name = lazy
        .get()
        .expect("get returns the injected runtime")
        .block_on(blocking_thread_name());
    assert_eq!(name.as_deref(), Some("injected-runtime"));
}

#[test]
fn a_taken_runtime_runs_block_on() {
    let mut lazy = LazyRuntime::default();
    let runtime = lazy.take().expect("take builds when absent");
    assert_eq!(runtime.block_on(async { 7 }), 7);
}
