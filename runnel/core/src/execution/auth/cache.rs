//! One token acquisition per declaration and run, shared by all stream/window workers.
use super::Token;
use crate::execution::{ExecutionError, Result};
use chrono::{DateTime, Utc};
use std::{
    collections::BTreeMap,
    sync::{Arc, Condvar, Mutex, MutexGuard},
    time::Duration,
};

#[derive(Clone, Copy)]
pub(in crate::execution) struct AuthReceipt {
    id: usize,
    generation: u64,
}

pub(in crate::execution) enum CachedAuthorization {
    Ready(Option<AuthReceipt>),
    RefreshRequired,
}

#[derive(Clone, Default)]
pub(in crate::execution) struct TokenCache(Arc<Shared>);

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    changed: Condvar,
    /// The run state of each token pool, by declaration.
    pools: Mutex<BTreeMap<usize, super::PoolRun>>,
}

#[derive(Default)]
struct State {
    entries: BTreeMap<usize, Entry>,
    next_generation: u64,
}

enum Entry {
    Fetching(u64),
    Ready(u64, Token),
    Failed(ExecutionError),
}

pub(super) enum Acquisition {
    Ready(Token, AuthReceipt),
    Fetch(Fetch),
    Wait(u64),
}

pub(super) struct Fetch {
    cache: TokenCache,
    receipt: AuthReceipt,
    completed: bool,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl TokenCache {
    /// The run state of the token pools, shared by every worker of the run.
    pub(super) fn pools(&self) -> MutexGuard<'_, BTreeMap<usize, super::PoolRun>> {
        self.0
            .pools
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(super) fn ready(&self, id: usize, now: DateTime<Utc>) -> Option<(Token, AuthReceipt)> {
        match self.0.lock().entries.get(&id) {
            Some(Entry::Ready(generation, token)) if token.fresh(now) => Some((
                token.clone(),
                AuthReceipt {
                    id,
                    generation: *generation,
                },
            )),
            _ => None,
        }
    }

    pub(super) fn acquire(&self, id: usize, now: DateTime<Utc>) -> Result<Acquisition> {
        let mut state = self.0.lock();
        match state.entries.get(&id) {
            Some(Entry::Ready(generation, token)) if token.fresh(now) => {
                return Ok(Acquisition::Ready(
                    token.clone(),
                    AuthReceipt {
                        id,
                        generation: *generation,
                    },
                ));
            }
            Some(Entry::Fetching(generation)) => return Ok(Acquisition::Wait(*generation)),
            Some(Entry::Failed(error)) => return Err(error.clone()),
            _ => {}
        }
        state.next_generation = state
            .next_generation
            .checked_add(1)
            .ok_or(ExecutionError::Budget)?;
        let generation = state.next_generation;
        state.entries.insert(id, Entry::Fetching(generation));
        Ok(Acquisition::Fetch(Fetch {
            cache: self.clone(),
            receipt: AuthReceipt { id, generation },
            completed: false,
        }))
    }

    /// Recheck the observed generation while holding the condition variable's mutex, so a
    /// completed owner cannot leave a waiter sleeping after a lost notification.
    pub(super) fn wait(&self, id: usize, generation: u64, timeout: Duration) {
        let state = self.0.lock();
        if matches!(state.entries.get(&id), Some(Entry::Fetching(current)) if *current == generation)
        {
            drop(
                self.0
                    .changed
                    .wait_timeout(state, timeout)
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            );
        }
    }

    pub(super) fn invalidate(&self, receipt: AuthReceipt) {
        let mut state = self.0.lock();
        if matches!(state.entries.get(&receipt.id), Some(Entry::Ready(generation, _)) if *generation == receipt.generation)
        {
            state.entries.remove(&receipt.id);
            self.0.changed.notify_all();
        }
    }
}

impl Fetch {
    pub(super) fn complete(mut self, result: Result<Token>) -> Result<(Token, AuthReceipt)> {
        let entry = match &result {
            Ok(token) => Entry::Ready(self.receipt.generation, token.clone()),
            Err(error) => Entry::Failed(error.clone()),
        };
        self.cache.0.lock().entries.insert(self.receipt.id, entry);
        self.completed = true;
        self.cache.0.changed.notify_all();
        result.map(|token| (token, self.receipt))
    }
}

impl Drop for Fetch {
    fn drop(&mut self) {
        if !self.completed {
            // A panicked owner must wake peers and fail the run rather than leave a permanent
            // in-process wait, or let a second owner repeat an uncertain exchange.
            self.cache
                .0
                .lock()
                .entries
                .insert(self.receipt.id, Entry::Failed(ExecutionError::Concurrency));
            self.cache.0.changed.notify_all();
        }
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/auth/cache/tests.rs"]
mod tests;
