//! In-memory catalog store with fault injection.

use std::io;
use std::sync::{Mutex, MutexGuard, PoisonError};

use super::{Catalog, CatalogError, CatalogStore};
use crate::error::IoOp;

/// A [`CatalogStore`] kept in memory, for tests of the packages that build on
/// the catalog contract.
///
/// [`fail_next_publish`](Self::fail_next_publish) makes the next publication
/// fail with an I/O error and keep the previous catalog, as a failed atomic
/// publication does.
///
/// ```
/// use knotrel_storage::catalog::{Catalog, CatalogStore, MemoryCatalogStore};
/// let store = MemoryCatalogStore::new();
/// assert!(store.load()?.is_empty());
/// store.publish(&Catalog::new())?;
/// assert_eq!(store.publications(), 1);
/// # Ok::<(), knotrel_storage::catalog::CatalogError>(())
/// ```
#[derive(Debug, Default)]
pub struct MemoryCatalogStore {
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    catalog: Catalog,
    publications: u64,
    fail_publish: Option<io::ErrorKind>,
}

impl MemoryCatalogStore {
    /// A store with no published catalog.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Makes the next [`publish`](CatalogStore::publish) fail with an I/O
    /// error of `kind`; the previous catalog stays published.
    pub fn fail_next_publish(&self, kind: io::ErrorKind) {
        self.lock().fail_publish = Some(kind);
    }

    /// Number of successful publications.
    #[must_use]
    pub fn publications(&self) -> u64 {
        self.lock().publications
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // Every mutation replaces whole values, so the state stays valid.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl CatalogStore for MemoryCatalogStore {
    fn load(&self) -> Result<Catalog, CatalogError> {
        Ok(self.lock().catalog.clone())
    }

    fn publish(&self, catalog: &Catalog) -> Result<(), CatalogError> {
        let mut state = self.lock();
        if let Some(kind) = state.fail_publish.take() {
            return Err(CatalogError::Io {
                op: IoOp::Rename,
                kind,
            });
        }
        state.catalog = catalog.clone();
        state.publications += 1;
        Ok(())
    }
}
