//! Billed usage independent of the derived output commit.

use std::sync::{Arc, Mutex, PoisonError};

use chrono::NaiveDate;
use runnel_core::commit::CommitControlPort;
use runnel_enrich::{
    CacheKey, CachedResult, Charge, CreateOutcome, Period, ResultCache, SpendRecorder, StopReason,
};
use serde::{Deserialize, Serialize};

use crate::store::{ResultStore, local_results};

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
pub(crate) struct Spend {
    pub usd: f64,
    pub tokens: u64,
}

impl Spend {
    pub(crate) fn add(&mut self, other: Self) {
        self.usd += other.usd;
        self.tokens = self.tokens.saturating_add(other.tokens);
    }
}

fn prefix(connection: &str, day: NaiveDate) -> String {
    format!("enrich/{connection}/spend/dt={day}/")
}

/// The name prefix of the records that fall in the period `at` belongs to. Records are always
/// written under the UTC day of the attempt, so a month is the days that start with its year and
/// month, and a total without a period is every day.
fn period_prefix(connection: &str, period: Option<Period>, at: NaiveDate) -> String {
    match period {
        Some(Period::Day) => prefix(connection, at),
        Some(Period::Month) => format!("enrich/{connection}/spend/dt={}-", at.format("%Y-%m")),
        None => format!("enrich/{connection}/spend/"),
    }
}

/// Actual billed dollars and tokens recorded for this connection on the given UTC day.
pub fn spent_on<C: CommitControlPort>(
    store: &ResultStore<C>,
    connection: &str,
    day: NaiveDate,
) -> Result<(f64, u64), String> {
    spent_in(store, connection, Some(Period::Day), day)
}

/// Actual billed dollars and tokens recorded for this connection in the period (a UTC day or month,
/// or all time when there is none) that `at` belongs to. A cached result that a later run reuses
/// adds nothing: its usage was recorded when it was billed.
pub fn spent_in<C: CommitControlPort>(
    store: &ResultStore<C>,
    connection: &str,
    period: Option<Period>,
    at: NaiveDate,
) -> Result<(f64, u64), String> {
    let prefix = period_prefix(connection, period, at);
    let mut total = Spend::default();
    let mut account = |path: &str, bytes: &[u8]| {
        let spend: Spend =
            serde_json::from_slice(bytes).map_err(|_| format!("{path} is not a spend record"))?;
        if !spend.usd.is_finite() || spend.usd < 0.0 {
            return Err(format!("{path} contains an invalid cost"));
        }
        total.add(spend);
        Ok(())
    };
    for path in store.list_objects(&prefix)? {
        let text = store
            .read_object(&path)?
            .ok_or_else(|| format!("{path} is missing"))?;
        account(&path, text.as_bytes())?;
    }
    if let Some(local) = &store.local_paid {
        local
            .visit(&prefix, |path| {
                let bytes = local
                    .read(&path)?
                    .ok_or_else(|| std::io::Error::other(format!("{path} is missing")))?;
                account(&path, &bytes).map_err(std::io::Error::other)
            })
            .map_err(|error| error.to_string())?;
    }
    Ok((total.usd, total.tokens))
}

impl From<Charge> for Spend {
    fn from(charge: Charge) -> Self {
        Self {
            usd: charge.cost_usd,
            tokens: charge
                .usage
                .input_tokens
                .saturating_add(charge.usage.billed_output_tokens().unwrap_or(0)),
        }
    }
}

/// GCS keeps one cumulative record per online attempt. The local store groups billed usage with
/// the result entries it paid for.
pub(crate) struct Journal<C> {
    store: Arc<ResultStore<C>>,
    connection: String,
    day: NaiveDate,
    path: String,
    state: Mutex<(Spend, Option<u64>)>,
    concurrent: bool,
}

impl<C: CommitControlPort> Journal<C> {
    pub fn new(
        store: Arc<ResultStore<C>>,
        connection: &str,
        day: NaiveDate,
        attempt: &str,
        concurrent: bool,
    ) -> Self {
        Self {
            store,
            connection: connection.to_owned(),
            day,
            path: format!("{}attempt-{attempt}", prefix(connection, day)),
            concurrent,
            state: Mutex::default(),
        }
    }

    /// What this connection has paid in the period the journal's day belongs to.
    pub fn spent_in(&self, period: Option<Period>) -> Result<(f64, u64), String> {
        spent_in(&self.store, &self.connection, period, self.day)
    }
}

impl<C: CommitControlPort> SpendRecorder for Journal<C> {
    fn record(&self, charge: Charge) -> Result<(), String> {
        if let Some(local) = &self.store.local_paid {
            return local.put(
                Vec::new(),
                Some((self.path.clone(), charge.into())),
                self.concurrent,
            );
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let (mut spend, generation) = *state;
        spend.add(charge.into());
        let text = serde_json::to_string(&spend).map_err(|error| error.to_string())?;
        let generation = self
            .store
            .swap_object(&format!("{}.json", self.path), generation, &text)?
            .ok_or_else(|| format!("another writer changed {}", self.path))?;
        *state = (spend, Some(generation));
        Ok(())
    }

    fn record_with_results(
        &self,
        charge: Charge,
        cache: &dyn ResultCache,
        entries: &[(CacheKey, CachedResult)],
    ) -> Result<(), StopReason> {
        if let Some(local) = &self.store.local_paid {
            if entries.is_empty() {
                return self.record(charge).map_err(StopReason::Spend);
            }
            let records = match local_results(entries) {
                Ok(records) => records,
                Err(error) => {
                    self.record(charge).map_err(StopReason::Spend)?;
                    return Err(StopReason::Cache(error.0));
                }
            };
            return local
                .put(
                    records,
                    Some((self.path.clone(), charge.into())),
                    self.concurrent,
                )
                .map_err(StopReason::Cache);
        }
        let cached = cache.put_many(entries);
        self.record(charge).map_err(StopReason::Spend)?;
        cached.map_err(|error| StopReason::Cache(error.0))
    }
}

/// A batch job is a provider attempt. A repeated collection sees the same create-only record.
/// `true` when this call wrote it.
pub(crate) fn record_batch<C: CommitControlPort>(
    store: &ResultStore<C>,
    connection: &str,
    day: NaiveDate,
    job: &str,
    spend: Spend,
) -> Result<bool, String> {
    let path = format!("{}batch-{job}.json", prefix(connection, day));
    let text = serde_json::to_string(&spend).map_err(|error| error.to_string())?;
    store
        .create_object(&path, &text)
        .map(|outcome| outcome == CreateOutcome::Created)
}

#[cfg(test)]
#[path = "../tests/unit/spend/tests.rs"]
mod tests;
