use super::*;
/// The committed pointer a fault rewrites: the in-memory store and the GCS store both read it.
pub trait PointerRead {
    fn pointer(&self) -> CommitPointer;
}
impl PointerRead for Store {
    fn pointer(&self) -> CommitPointer {
        Store::pointer(self)
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    None,
    Verify,
    VerifyTransient,
    LostReply,
    Fence,
    Cancel,
}
#[derive(Clone)]
pub struct Faults<S = Store> {
    pub store: S,
    state: Arc<Mutex<(Fault, bool)>>,
    cancelled: Arc<AtomicBool>,
}
impl<S> Faults<S> {
    pub fn new(store: S) -> Self {
        Self {
            store,
            state: Arc::new(Mutex::new((Fault::None, false))),
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }
    pub fn arm(&self, fault: Fault) {
        *self.state.lock().unwrap() = (fault, false);
        self.cancelled.store(false, Ordering::Relaxed);
    }
    pub fn triggered(&self) -> bool {
        self.state.lock().unwrap().0 == Fault::None
    }
}
impl<S> CancellationPort for Faults<S> {
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed)
    }
}
impl<S: ObjectPort> ObjectPort for Faults<S> {
    fn put(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        let generation = self.store.put(path, bytes, timeout)?;
        let mut state = self.state.lock().unwrap();
        state.1 = true;
        if state.0 == Fault::Cancel {
            state.0 = Fault::None;
            self.cancelled.store(true, Ordering::Relaxed);
        }
        Ok(generation)
    }
}
impl<S: CommitControlPort + PointerRead> CommitControlPort for Faults<S> {
    fn object_namespace(&self) -> Option<&str> {
        self.store.object_namespace()
    }
    fn read(&mut self, p: &str, t: Duration) -> Result<Option<VersionedObject>, CommitError> {
        self.store.read(p, t)
    }
    fn create_immutable(&mut self, p: &str, b: Vec<u8>, t: Duration) -> Result<u64, CommitError> {
        self.store.create_immutable(p, b, t)
    }
    fn compare_and_swap(
        &mut self,
        p: &str,
        g: Option<u64>,
        b: Vec<u8>,
        t: Duration,
    ) -> Result<CasResult, CommitError> {
        let publication = p.ends_with("/commit-pointer.json")
            && decode_pointer(&b)
                .is_ok_and(|pointer| pointer.active_run.is_none() && !pointer.streams.is_empty());
        let fault = {
            let mut state = self.state.lock().unwrap();
            if publication && state.1 && matches!(state.0, Fault::LostReply | Fault::Fence) {
                std::mem::replace(&mut state.0, Fault::None)
            } else {
                Fault::None
            }
        };
        if fault == Fault::Fence {
            let mut pointer = self.store.pointer();
            let active = pointer.active_run.as_mut().unwrap();
            active.owner = "other".into();
            active.fence += 1;
            pointer.fencing_epoch = active.fence;
            if !matches!(
                self.store
                    .compare_and_swap(p, g, serde_json::to_vec(&pointer).unwrap(), t)?,
                CasResult::Written { .. }
            ) {
                return Err(CommitError::StoreFailure);
            }
            return Ok(CasResult::Conflict);
        }
        let result = self.store.compare_and_swap(p, g, b, t)?;
        if fault == Fault::LostReply {
            Err(CommitError::StoreFailure)
        } else {
            Ok(result)
        }
    }
    fn verify_output(&mut self, o: &ObjectRef, t: Duration) -> Result<(), CommitError> {
        let mut state = self.state.lock().unwrap();
        if state.1 && matches!(state.0, Fault::Verify | Fault::VerifyTransient) {
            let fault = state.0;
            state.0 = Fault::None;
            return Err(if fault == Fault::Verify {
                CommitError::InvalidPreparedOutput
            } else {
                CommitError::StoreFailure
            });
        }
        drop(state);
        self.store.verify_output(o, t)
    }
    fn read_output(
        &mut self,
        o: &ObjectRef,
        max: usize,
        t: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.store.read_output(o, max, t)
    }
}
