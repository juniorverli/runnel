//! A current-thread Tokio runtime that is built on first use and then reused by one adapter.

/// The runtime for one adapter, built the first time an adapter needs to block on a future.
#[derive(Default)]
pub struct LazyRuntime(Option<tokio::runtime::Runtime>);

/// The runtime could not be built. Each caller maps this to its own error variant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LazyRuntimeError;

impl LazyRuntime {
    /// Use a runtime the caller already built; nothing is built later.
    pub fn with_runtime(runtime: tokio::runtime::Runtime) -> Self {
        Self(Some(runtime))
    }

    /// Builds a current-thread runtime with all drivers enabled on first use, then reuses it.
    pub fn get(&mut self) -> Result<&tokio::runtime::Runtime, LazyRuntimeError> {
        if self.0.is_none() {
            self.0 = Some(build()?);
        }
        self.0.as_ref().ok_or(LazyRuntimeError)
    }

    /// Builds if absent, then moves the runtime out. Callers need `&mut self` of their owner
    /// inside the async block, so they take the runtime and give it back with `restore`.
    pub fn take(&mut self) -> Result<tokio::runtime::Runtime, LazyRuntimeError> {
        match self.0.take() {
            Some(runtime) => Ok(runtime),
            None => build(),
        }
    }

    /// Puts back a runtime moved out by `take`.
    pub fn restore(&mut self, runtime: tokio::runtime::Runtime) {
        self.0 = Some(runtime);
    }
}

fn builder() -> tokio::runtime::Builder {
    tokio::runtime::Builder::new_current_thread()
}

fn build() -> Result<tokio::runtime::Runtime, LazyRuntimeError> {
    builder().enable_all().build().map_err(|_| LazyRuntimeError)
}

#[cfg(test)]
#[path = "../tests/unit/lazy_runtime/tests.rs"]
mod tests;
