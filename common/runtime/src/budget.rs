//! The time the publication after a run may take.
//!
//! A run that nests other runs (a derived output) publishes each output's flat parts, Iceberg
//! snapshot and events while the outer run still holds its lease, and nothing renews that lease
//! meanwhile. The publication therefore gets an [`AfterRunBudget`]: a deadline that ends before the
//! lease does, with the margin the checkpoint publication keeps. Every storage call of the
//! publication goes through [`Bounded`], which clamps the call's timeout to what is left of the
//! budget and fails the call, as a storage failure does, once nothing is left. The publication
//! then ends as pending, and the next run finishes it.
use std::time::{Duration, Instant};

/// The reason a publication names when its budget ran out before it started. Every publication
/// (flat parts, Iceberg snapshot, events) names it, so it lives here and not in one of them.
pub const BUDGET_EXHAUSTED: &str = "deadline_exceeded";

/// A deadline for the publications that follow one run, shared by all of them: flat parts, Iceberg
/// snapshot and events draw on what is left, in that order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AfterRunBudget {
    deadline: Option<Instant>,
}

impl AfterRunBudget {
    /// No bound: the publication follows a run that holds no lease any more, so each call keeps its
    /// own timeout.
    pub const fn unbounded() -> Self {
        Self { deadline: None }
    }

    /// A budget of `left`, counted from now. A time the clock cannot represent is no real window:
    /// the budget is then spent already, so the publication ends as pending and never runs without
    /// a bound. A caller that means "no bound" says [`Self::unbounded`].
    pub fn within(left: Duration) -> Self {
        let now = Instant::now();
        Self {
            deadline: Some(now.checked_add(left).unwrap_or(now)),
        }
    }

    /// A budget that ends at `deadline`.
    pub const fn until(deadline: Instant) -> Self {
        Self {
            deadline: Some(deadline),
        }
    }

    /// The instant the budget ends, `None` when it has no bound.
    pub const fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// What is left, `None` when the budget has no bound.
    pub fn left(&self) -> Option<Duration> {
        self.deadline
            .map(|deadline| deadline.saturating_duration_since(Instant::now()))
    }

    /// Whether nothing is left. A budget with no bound is never exhausted.
    pub fn is_exhausted(&self) -> bool {
        self.left().is_some_and(|left| left.is_zero())
    }

    /// The timeout of one call that asked for `requested`: no more than what is left. `None` when
    /// nothing is left, and the call must not start.
    pub fn timeout(&self, requested: Duration) -> Option<Duration> {
        match self.left() {
            None => Some(requested),
            Some(left) => Some(left.min(requested)).filter(|timeout| !timeout.is_zero()),
        }
    }

    /// `store`, with every call it makes bounded by this budget.
    pub fn bound<S>(&self, store: S) -> Bounded<S> {
        Bounded {
            store,
            budget: *self,
        }
    }
}

/// A port whose calls end by a budget: each call's timeout is the smaller of its own and what is
/// left, and a call made with nothing left fails without reaching the port.
pub struct Bounded<S> {
    pub(crate) store: S,
    pub(crate) budget: AfterRunBudget,
}

mod ports {
    use super::Bounded;
    use runnel_core::commit::{
        CasResult, CommitControlPort, CommitError, ListedObject, ObjectRef, VersionedObject,
    };
    use std::time::Duration;

    impl<S> Bounded<S> {
        pub(super) fn commit_timeout(&self, requested: Duration) -> Result<Duration, CommitError> {
            self.budget
                .timeout(requested)
                .ok_or(CommitError::StoreFailure)
        }
    }

    impl<C: CommitControlPort + ?Sized> CommitControlPort for Bounded<&mut C> {
        fn object_namespace(&self) -> Option<&str> {
            self.store.object_namespace()
        }

        fn read(
            &mut self,
            path: &str,
            timeout: Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            let timeout = self.commit_timeout(timeout)?;
            self.store.read(path, timeout)
        }

        fn create_immutable(
            &mut self,
            path: &str,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, CommitError> {
            let timeout = self.commit_timeout(timeout)?;
            self.store.create_immutable(path, bytes, timeout)
        }

        fn compare_and_swap(
            &mut self,
            path: &str,
            expected_generation: Option<u64>,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<CasResult, CommitError> {
            let timeout = self.commit_timeout(timeout)?;
            self.store
                .compare_and_swap(path, expected_generation, bytes, timeout)
        }

        fn verify_output(
            &mut self,
            object: &ObjectRef,
            timeout: Duration,
        ) -> Result<(), CommitError> {
            let timeout = self.commit_timeout(timeout)?;
            self.store.verify_output(object, timeout)
        }

        fn output_verification_batch_size(&self) -> usize {
            self.store.output_verification_batch_size()
        }

        fn verify_outputs(
            &mut self,
            objects: &[ObjectRef],
            timeout: Duration,
        ) -> Result<(), CommitError> {
            let timeout = self.commit_timeout(timeout)?;
            self.store.verify_outputs(objects, timeout)
        }

        fn collects_objects(&self) -> bool {
            self.store.collects_objects()
        }

        fn list_objects(
            &mut self,
            prefix: &str,
            max_objects: usize,
            timeout: Duration,
        ) -> Result<Vec<ListedObject>, CommitError> {
            let timeout = self.commit_timeout(timeout)?;
            self.store.list_objects(prefix, max_objects, timeout)
        }

        fn delete_object_generation(
            &mut self,
            path: &str,
            generation: u64,
            timeout: Duration,
        ) -> Result<bool, CommitError> {
            let timeout = self.commit_timeout(timeout)?;
            self.store
                .delete_object_generation(path, generation, timeout)
        }

        fn read_output(
            &mut self,
            object: &ObjectRef,
            max_bytes: usize,
            timeout: Duration,
        ) -> Result<Vec<u8>, CommitError> {
            let timeout = self.commit_timeout(timeout)?;
            self.store.read_output(object, max_bytes, timeout)
        }
    }
}

#[cfg(feature = "gcs")]
mod published {
    use super::Bounded;
    use runnel_core::commit::{CommitError, ObjectRef, StagedListing};
    use runnel_gcs::flat_parts::PublishedObjectPort;
    use std::time::Duration;

    impl<D: PublishedObjectPort + ?Sized> PublishedObjectPort for Bounded<&mut D> {
        fn copy_create_only(
            &mut self,
            source: &ObjectRef,
            name: &str,
            timeout: Duration,
        ) -> Result<Option<u64>, CommitError> {
            let timeout = self.commit_timeout(timeout)?;
            self.store.copy_create_only(source, name, timeout)
        }

        fn holds_exactly(
            &mut self,
            name: &str,
            bytes: u64,
            sha256: &str,
            timeout: Duration,
        ) -> Result<bool, CommitError> {
            let timeout = self.commit_timeout(timeout)?;
            self.store.holds_exactly(name, bytes, sha256, timeout)
        }

        fn list_published(
            &mut self,
            prefix: &str,
            max_objects: usize,
            timeout: Duration,
        ) -> Result<Vec<StagedListing>, CommitError> {
            let timeout = self.commit_timeout(timeout)?;
            self.store.list_published(prefix, max_objects, timeout)
        }

        fn delete_published(
            &mut self,
            name: &str,
            generation: u64,
            timeout: Duration,
        ) -> Result<bool, CommitError> {
            let timeout = self.commit_timeout(timeout)?;
            self.store.delete_published(name, generation, timeout)
        }

        fn read_published(
            &mut self,
            name: &str,
            generation: u64,
            max_bytes: usize,
            timeout: Duration,
        ) -> Result<Option<Vec<u8>>, CommitError> {
            let timeout = self.commit_timeout(timeout)?;
            self.store
                .read_published(name, generation, max_bytes, timeout)
        }

        fn put_create_only(
            &mut self,
            name: &str,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, CommitError> {
            let timeout = self.commit_timeout(timeout)?;
            self.store.put_create_only(name, bytes, timeout)
        }
    }
}

mod iceberg {
    use super::Bounded;
    use runnel_core::execution::{ExecutionError, ObjectPort};
    use runnel_iceberg::{
        CatalogError, CommitOutcome, IcebergCatalog, LoadedTable, TableObjectRead,
    };
    use serde_json::Value;
    use std::time::Duration;

    impl<O: ObjectPort + ?Sized> ObjectPort for Bounded<&mut O> {
        fn put(
            &mut self,
            path: &str,
            data: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, ExecutionError> {
            let timeout = self
                .budget
                .timeout(timeout)
                .ok_or(ExecutionError::Deadline)?;
            self.store.put(path, data, timeout)
        }

        fn file_sinks(
            &self,
        ) -> Option<std::sync::Arc<dyn runnel_core::execution::FileSinkProvider>> {
            self.store.file_sinks()
        }
    }

    impl<O: TableObjectRead + ?Sized> TableObjectRead for Bounded<&mut O> {
        fn read_table_object(
            &mut self,
            path: &str,
            max_bytes: usize,
            timeout: Duration,
        ) -> Result<Vec<u8>, ExecutionError> {
            let timeout = self
                .budget
                .timeout(timeout)
                .ok_or(ExecutionError::Deadline)?;
            self.store.read_table_object(path, max_bytes, timeout)
        }
    }

    impl<K: IcebergCatalog + ?Sized> IcebergCatalog for Bounded<&mut K> {
        fn ensure_namespace(
            &mut self,
            namespace: &str,
            timeout: Duration,
        ) -> Result<(), CatalogError> {
            let timeout = self.catalog_timeout(timeout)?;
            self.store.ensure_namespace(namespace, timeout)
        }

        fn load_table(
            &mut self,
            namespace: &str,
            table: &str,
            timeout: Duration,
        ) -> Result<Option<LoadedTable>, CatalogError> {
            let timeout = self.catalog_timeout(timeout)?;
            self.store.load_table(namespace, table, timeout)
        }

        fn create_table(
            &mut self,
            namespace: &str,
            table: &str,
            location: Option<&str>,
            schema: &Value,
            partition_spec: &Value,
            timeout: Duration,
        ) -> Result<LoadedTable, CatalogError> {
            let timeout = self.catalog_timeout(timeout)?;
            self.store
                .create_table(namespace, table, location, schema, partition_spec, timeout)
        }

        fn commit(
            &mut self,
            namespace: &str,
            table: &str,
            requirements: Vec<Value>,
            updates: Vec<Value>,
            timeout: Duration,
        ) -> Result<CommitOutcome, CatalogError> {
            let timeout = self.catalog_timeout(timeout)?;
            self.store
                .commit(namespace, table, requirements, updates, timeout)
        }
    }

    /// A catalog the bound owns, such as the one a run carries from before it ran.
    impl<K: IcebergCatalog + ?Sized> IcebergCatalog for Bounded<Box<K>> {
        fn ensure_namespace(
            &mut self,
            namespace: &str,
            timeout: Duration,
        ) -> Result<(), CatalogError> {
            Bounded {
                store: &mut *self.store,
                budget: self.budget,
            }
            .ensure_namespace(namespace, timeout)
        }

        fn load_table(
            &mut self,
            namespace: &str,
            table: &str,
            timeout: Duration,
        ) -> Result<Option<LoadedTable>, CatalogError> {
            Bounded {
                store: &mut *self.store,
                budget: self.budget,
            }
            .load_table(namespace, table, timeout)
        }

        fn create_table(
            &mut self,
            namespace: &str,
            table: &str,
            location: Option<&str>,
            schema: &Value,
            partition_spec: &Value,
            timeout: Duration,
        ) -> Result<LoadedTable, CatalogError> {
            Bounded {
                store: &mut *self.store,
                budget: self.budget,
            }
            .create_table(namespace, table, location, schema, partition_spec, timeout)
        }

        fn commit(
            &mut self,
            namespace: &str,
            table: &str,
            requirements: Vec<Value>,
            updates: Vec<Value>,
            timeout: Duration,
        ) -> Result<CommitOutcome, CatalogError> {
            Bounded {
                store: &mut *self.store,
                budget: self.budget,
            }
            .commit(namespace, table, requirements, updates, timeout)
        }
    }

    impl<S> Bounded<S> {
        fn catalog_timeout(&self, requested: Duration) -> Result<Duration, CatalogError> {
            self.budget.timeout(requested).ok_or(CatalogError::Deadline)
        }
    }
}

#[cfg(feature = "events")]
mod events {
    use super::Bounded;
    use runnel_core::events::{EventMessage, EventPublisher, PublishFailure, PublishLimits};

    impl<P: EventPublisher + ?Sized> EventPublisher for Bounded<&mut P> {
        fn limits(&self) -> PublishLimits {
            self.store.limits()
        }

        fn encoded_bytes(&self, message: &EventMessage) -> usize {
            self.store.encoded_bytes(message)
        }

        fn publish(
            &mut self,
            topic: &str,
            messages: &[EventMessage],
        ) -> Result<(), PublishFailure> {
            if self.budget.is_exhausted() {
                return Err(PublishFailure::Transport);
            }
            self.store.stop_by(self.budget.deadline());
            let outcome = self.store.publish(topic, messages);
            self.store.stop_by(None);
            outcome
        }

        fn stop_by(&mut self, deadline: Option<std::time::Instant>) {
            self.store.stop_by(deadline);
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/budget/tests.rs"]
mod tests;
