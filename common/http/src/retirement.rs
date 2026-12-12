//! Bounded, process-wide retirement of reqwest blocking clients. Dropping a
//! client may wait for reqwest's runtime and a stuck system DNS lookup; the
//! request path must never perform that wait on cache eviction.
use std::sync::{Arc, OnceLock, mpsc};
use std::time::Duration;

const RETIREMENT_QUEUE: usize = 8;

#[derive(Clone)]
pub(crate) struct Retirement(mpsc::SyncSender<Arc<reqwest::blocking::Client>>);

impl Retirement {
    pub(crate) fn global() -> Option<Self> {
        static RETIREMENT: OnceLock<Option<Retirement>> = OnceLock::new();
        RETIREMENT.get_or_init(|| Self::start(|| {})).clone()
    }

    fn start(mut before_drop: impl FnMut() + Send + 'static) -> Option<Self> {
        let (sender, receiver) =
            mpsc::sync_channel::<Arc<reqwest::blocking::Client>>(RETIREMENT_QUEUE);
        std::thread::Builder::new()
            .name("runnel-http-client-retirement".into())
            .spawn(move || {
                while let Ok(client) = receiver.recv() {
                    before_drop();
                    // Request/stream pins ensure the worker owns the final
                    // handle, even if eviction overlaps an active request.
                    while Arc::strong_count(&client) > 1 {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    drop(client);
                }
            })
            .ok()?;
        Some(Self(sender))
    }

    /// Return ownership on saturation or worker failure; callers must restore
    /// the client to the cache rather than dropping it on their own thread.
    pub(crate) fn try_retire(
        &self,
        client: Arc<reqwest::blocking::Client>,
    ) -> Result<(), Arc<reqwest::blocking::Client>> {
        self.0.try_send(client).map_err(|error| match error {
            mpsc::TrySendError::Full(client) | mpsc::TrySendError::Disconnected(client) => client,
        })
    }

    #[cfg(test)]
    pub(crate) fn with_hook(hook: impl FnMut() + Send + 'static) -> Self {
        Self::start(hook).expect("retirement worker")
    }
}
