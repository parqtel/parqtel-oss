//! Per-principal shares of the scan slots and of concurrent queries.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Hands each principal the semaphore its queries share.
pub struct ScanShares {
    per_principal: usize,
    /// Held weakly: a principal with no query running costs one dead entry
    /// until the next principal arrives.
    held: Mutex<HashMap<String, Weak<Semaphore>>>,
}

impl ScanShares {
    /// `per_principal` of 0 sets no limit.
    pub fn new(per_principal: usize) -> Self {
        Self {
            // `Semaphore::new` panics above this; no process has that many slots.
            per_principal: per_principal.min(Semaphore::MAX_PERMITS),
            held: Mutex::default(),
        }
    }

    pub fn of(&self, principal: &str) -> Option<Arc<Semaphore>> {
        if self.per_principal == 0 {
            return None;
        }
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(share) = held.get(principal).and_then(Weak::upgrade) {
            return Some(share);
        }
        held.retain(|_, share| share.strong_count() > 0);
        let share = Arc::new(Semaphore::new(self.per_principal));
        held.insert(principal.to_owned(), Arc::downgrade(&share));
        Some(share)
    }

    /// Waits for one of `principal`'s permits, when there is a limit.
    pub async fn permit(&self, principal: Option<&str>) -> Option<OwnedSemaphorePermit> {
        self.of(principal?)?.acquire_owned().await.ok()
    }

    /// A memory budget for one of `principal`'s queries, when there is a limit.
    pub fn memory(
        &self,
        principal: Option<&str>,
    ) -> Option<Arc<parqtel_core::storage::scanner::QueryMemory>> {
        let share = self.of(principal?)?;
        Some(parqtel_core::storage::scanner::QueryMemory::new(share))
    }

    /// Runs `query` within `principal`'s share, when there is a limit and a
    /// principal to apply it to.
    pub async fn run<F: std::future::Future>(
        &self,
        principal: Option<&str>,
        query: F,
    ) -> F::Output {
        match principal.and_then(|principal| self.of(principal)) {
            Some(share) => parqtel_core::storage::scanner::with_scan_share(share, query).await,
            None => query.await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_principal_keeps_one_share_and_idle_ones_are_forgotten() {
        let shares = ScanShares::new(2);
        let (first, again) = (shares.of("a"), shares.of("a"));
        assert!(first.iter().zip(&again).all(|(x, y)| Arc::ptr_eq(x, y)));
        drop((first, again));
        let _b = shares.of("b");
        let held = shares.held.lock().unwrap_or_else(PoisonError::into_inner);
        assert_eq!(held.keys().collect::<Vec<_>>(), ["b"]);
        drop(held);
        assert!(ScanShares::new(0).of("a").is_none());
        assert!(ScanShares::new(usize::MAX).of("a").is_some());
    }
}
