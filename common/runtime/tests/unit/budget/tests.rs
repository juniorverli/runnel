use super::*;
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, ListedObject, ObjectRef, VersionedObject,
};
use std::sync::{Arc, Mutex};

#[test]
fn a_budget_without_a_bound_gives_every_call_its_own_timeout() {
    let budget = AfterRunBudget::unbounded();
    assert_eq!(budget.left(), None);
    assert!(!budget.is_exhausted());
    assert_eq!(
        budget.timeout(Duration::from_secs(120)),
        Some(Duration::from_secs(120))
    );
}

#[test]
fn a_call_gets_the_smaller_of_its_timeout_and_what_is_left() {
    let budget = AfterRunBudget::within(Duration::from_secs(30));
    let left = budget.left().expect("a bound");
    assert!(left <= Duration::from_secs(30) && left > Duration::from_secs(25));
    assert!(budget.timeout(Duration::from_secs(120)).unwrap() <= Duration::from_secs(30));
    assert_eq!(
        budget.timeout(Duration::from_secs(5)),
        Some(Duration::from_secs(5))
    );
}

#[test]
fn a_budget_with_nothing_left_starts_no_call() {
    let budget = AfterRunBudget::within(Duration::ZERO);
    assert!(budget.is_exhausted());
    assert_eq!(budget.timeout(Duration::from_secs(120)), None);
    assert!(AfterRunBudget::until(Instant::now()).is_exhausted());
}

/// A window the clock cannot hold is no window at all. It used to become no bound, so a
/// publication that was meant to be bounded ran with every call on its own timeout.
#[test]
fn a_window_beyond_the_clock_is_spent_not_unbounded() {
    let budget = AfterRunBudget::within(Duration::MAX);
    assert!(budget.deadline().is_some(), "the budget keeps a bound");
    assert!(budget.is_exhausted());
    assert_eq!(budget.timeout(Duration::from_secs(120)), None);
}

/// What a store was asked, as `(call, timeout)`.
#[derive(Clone, Default)]
struct Calls(Arc<Mutex<Vec<(&'static str, Duration)>>>);

impl Calls {
    fn record(&self, call: &'static str, timeout: Duration) {
        self.0.lock().unwrap().push((call, timeout));
    }

    fn all(&self) -> Vec<(&'static str, Duration)> {
        self.0.lock().unwrap().clone()
    }
}

/// A control store that answers every call and says what it was asked.
struct Recording(Calls);

impl CommitControlPort for Recording {
    fn object_namespace(&self) -> Option<&str> {
        Some("namespace")
    }

    fn read(&mut self, _: &str, timeout: Duration) -> Result<Option<VersionedObject>, CommitError> {
        self.0.record("read", timeout);
        Ok(None)
    }

    fn create_immutable(
        &mut self,
        _: &str,
        _: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.0.record("create_immutable", timeout);
        Ok(1)
    }

    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.0.record("compare_and_swap", timeout);
        Ok(CasResult::Written { generation: 1 })
    }

    fn verify_output(&mut self, _: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.0.record("verify_output", timeout);
        Ok(())
    }

    fn verify_outputs(&mut self, _: &[ObjectRef], timeout: Duration) -> Result<(), CommitError> {
        self.0.record("verify_outputs", timeout);
        Ok(())
    }

    fn collects_objects(&self) -> bool {
        true
    }

    fn list_objects(
        &mut self,
        _: &str,
        _: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        self.0.record("list_objects", timeout);
        Ok(Vec::new())
    }

    fn delete_object_generation(
        &mut self,
        _: &str,
        _: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.0.record("delete_object_generation", timeout);
        Ok(true)
    }

    fn read_output(
        &mut self,
        _: &ObjectRef,
        _: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.0.record("read_output", timeout);
        Ok(Vec::new())
    }
}

fn an_object() -> ObjectRef {
    ObjectRef {
        path: "p".to_owned(),
        generation: 1,
        sha256: String::new(),
        bytes: 0,
        records: 0,
    }
}

/// Every call of the control port, so that a store a publication reaches through the budget keeps
/// the meaning its own methods give it (a method left out would fall back to the trait's default).
fn every_call(port: &mut impl CommitControlPort, timeout: Duration) {
    let long = timeout;
    port.read("a", long).unwrap();
    port.create_immutable("a", Vec::new(), long).unwrap();
    port.compare_and_swap("a", None, Vec::new(), long).unwrap();
    port.verify_output(&an_object(), long).unwrap();
    port.verify_outputs(&[an_object()], long).unwrap();
    port.list_objects("a", 10, long).unwrap();
    assert!(port.delete_object_generation("a", 1, long).unwrap());
    port.read_output(&an_object(), 10, long).unwrap();
}

#[test]
fn the_control_port_keeps_every_method_and_clamps_each_timeout() {
    let calls = Calls::default();
    let mut store = Recording(calls.clone());
    let budget = AfterRunBudget::within(Duration::from_secs(10));
    let mut port = budget.bound(&mut store);

    assert_eq!(port.object_namespace(), Some("namespace"));
    assert!(port.collects_objects());
    every_call(&mut port, Duration::from_secs(120));

    let calls = calls.all();
    assert_eq!(
        calls.iter().map(|(call, _)| *call).collect::<Vec<_>>(),
        [
            "read",
            "create_immutable",
            "compare_and_swap",
            "verify_output",
            "verify_outputs",
            "list_objects",
            "delete_object_generation",
            "read_output"
        ]
    );
    assert!(
        calls
            .iter()
            .all(|(_, timeout)| *timeout <= Duration::from_secs(10)),
        "{calls:?}"
    );
}

#[test]
fn the_control_port_fails_a_call_with_nothing_left_without_reaching_the_store() {
    let calls = Calls::default();
    let mut store = Recording(calls.clone());
    let budget = AfterRunBudget::within(Duration::ZERO);
    let mut port = budget.bound(&mut store);

    assert_eq!(
        port.read("a", Duration::from_secs(120)),
        Err(CommitError::StoreFailure)
    );
    assert_eq!(
        port.compare_and_swap("a", None, Vec::new(), Duration::from_secs(120)),
        Err(CommitError::StoreFailure)
    );
    assert!(calls.all().is_empty(), "the store was not reached");
}

#[test]
fn an_unbounded_budget_leaves_the_calls_as_they_were() {
    let calls = Calls::default();
    let mut store = Recording(calls.clone());
    let mut port = AfterRunBudget::unbounded().bound(&mut store);

    every_call(&mut port, Duration::from_secs(120));

    assert!(
        calls
            .all()
            .iter()
            .all(|(_, timeout)| *timeout == Duration::from_secs(120))
    );
}

/// A catalog, an object store and a table reader that answer with an error and say what timeout
/// they were given.
struct Remote(Calls);

impl runnel_iceberg::IcebergCatalog for Remote {
    fn ensure_namespace(
        &mut self,
        _: &str,
        timeout: Duration,
    ) -> Result<(), runnel_iceberg::CatalogError> {
        self.0.record("ensure_namespace", timeout);
        Ok(())
    }

    fn load_table(
        &mut self,
        _: &str,
        _: &str,
        timeout: Duration,
    ) -> Result<Option<runnel_iceberg::LoadedTable>, runnel_iceberg::CatalogError> {
        self.0.record("load_table", timeout);
        Ok(None)
    }

    fn create_table(
        &mut self,
        _: &str,
        _: &str,
        _: Option<&str>,
        _: &serde_json::Value,
        _: &serde_json::Value,
        timeout: Duration,
    ) -> Result<runnel_iceberg::LoadedTable, runnel_iceberg::CatalogError> {
        self.0.record("create_table", timeout);
        Err(runnel_iceberg::CatalogError::NotFound)
    }

    fn commit(
        &mut self,
        _: &str,
        _: &str,
        _: Vec<serde_json::Value>,
        _: Vec<serde_json::Value>,
        timeout: Duration,
    ) -> Result<runnel_iceberg::CommitOutcome, runnel_iceberg::CatalogError> {
        self.0.record("commit", timeout);
        Err(runnel_iceberg::CatalogError::Conflict)
    }
}

impl runnel_core::execution::ObjectPort for Remote {
    fn put(
        &mut self,
        _: &str,
        _: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, runnel_core::execution::ExecutionError> {
        self.0.record("put", timeout);
        Ok(1)
    }
}

impl runnel_iceberg::TableObjectRead for Remote {
    fn read_table_object(
        &mut self,
        _: &str,
        _: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, runnel_core::execution::ExecutionError> {
        self.0.record("read_table_object", timeout);
        Ok(Vec::new())
    }
}

#[test]
fn the_catalog_and_the_object_ports_clamp_each_timeout_and_refuse_when_nothing_is_left() {
    use runnel_core::execution::ObjectPort;
    use runnel_iceberg::{IcebergCatalog, TableObjectRead};
    let calls = Calls::default();
    let mut remote = Remote(calls.clone());
    let budget = AfterRunBudget::within(Duration::from_secs(10));
    {
        let mut catalog = budget.bound(&mut remote);
        catalog
            .ensure_namespace("n", Duration::from_secs(120))
            .unwrap();
        catalog
            .load_table("n", "t", Duration::from_secs(120))
            .unwrap();
        let _ = catalog.commit("n", "t", Vec::new(), Vec::new(), Duration::from_secs(120));
        let _ = catalog.create_table(
            "n",
            "t",
            None,
            &serde_json::Value::Null,
            &serde_json::Value::Null,
            Duration::from_secs(120),
        );
    }
    budget
        .bound(&mut remote)
        .put("p", Vec::new(), Duration::from_secs(120))
        .unwrap();
    budget
        .bound(&mut remote)
        .read_table_object("p", 10, Duration::from_secs(120))
        .unwrap();
    let seen = calls.all();
    assert_eq!(seen.len(), 6, "{seen:?}");
    assert!(
        seen.iter()
            .all(|(_, timeout)| *timeout <= Duration::from_secs(10)),
        "{seen:?}"
    );

    let none = AfterRunBudget::within(Duration::ZERO);
    assert_eq!(
        none.bound(&mut remote)
            .load_table("n", "t", Duration::from_secs(120)),
        Err(runnel_iceberg::CatalogError::Deadline)
    );
    assert!(
        none.bound(&mut remote)
            .put("p", Vec::new(), Duration::from_secs(120))
            .is_err()
    );
    assert!(
        none.bound(&mut remote)
            .read_table_object("p", 10, Duration::from_secs(120))
            .is_err()
    );
    assert_eq!(calls.all().len(), 6, "the remote was not reached");

    // An owned catalog, as the one a run carries from before it ran.
    let owned: Box<dyn IcebergCatalog + Send> = Box::new(Remote(Calls::default()));
    assert_eq!(
        none.bound(owned)
            .load_table("n", "t", Duration::from_secs(1)),
        Err(runnel_iceberg::CatalogError::Deadline)
    );
}

#[cfg(feature = "events")]
mod events {
    use super::*;
    use runnel_core::events::{EventMessage, EventPublisher, PublishFailure, PublishLimits};

    /// A publisher that records the deadline it was asked to keep during each call.
    #[derive(Default)]
    struct Publisher {
        sent: usize,
        deadline: Option<Instant>,
        during: Vec<Option<Instant>>,
    }

    impl EventPublisher for Publisher {
        fn limits(&self) -> PublishLimits {
            PublishLimits {
                max_messages: 10,
                max_bytes: 1024,
                request_overhead: 0,
            }
        }

        fn encoded_bytes(&self, _: &EventMessage) -> usize {
            1
        }

        fn publish(&mut self, _: &str, _: &[EventMessage]) -> Result<(), PublishFailure> {
            self.sent += 1;
            self.during.push(self.deadline);
            Ok(())
        }

        fn stop_by(&mut self, deadline: Option<Instant>) {
            self.deadline = deadline;
        }
    }

    #[test]
    fn a_publisher_is_asked_to_keep_the_deadline_during_each_call_and_not_after() {
        let mut publisher = Publisher::default();
        let budget = AfterRunBudget::within(Duration::from_secs(10));

        budget.bound(&mut publisher).publish("topic", &[]).unwrap();

        assert_eq!(publisher.sent, 1);
        assert_eq!(publisher.during, [budget.deadline()]);
        assert_eq!(
            publisher.deadline, None,
            "the bound is lifted after the call"
        );
    }

    #[test]
    fn a_publisher_with_no_time_left_is_not_called() {
        let mut publisher = Publisher::default();
        let budget = AfterRunBudget::within(Duration::ZERO);

        assert_eq!(
            budget.bound(&mut publisher).publish("topic", &[]),
            Err(PublishFailure::Transport)
        );
        assert_eq!(publisher.sent, 0);
    }
}
