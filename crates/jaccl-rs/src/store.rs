//! Bootstrap key-value stores: how the members of a
//! [`ChannelSet`](crate::ChannelSet) find each other and agree on an outcome.
//!
//! A [`Store`] is the one thing to implement to bring your own bootstrap (a
//! launcher, a shared file, etcd, Redis): `set` and `try_get`. Provided:
//! [`ScopedStore`] (key prefixes), [`MemoryStore`] (in-process) and
//! [`TcpStore`] (a small server one member hosts, which detects lost
//! members).

pub mod codec;
mod tcp;

use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::Duration;

pub use self::tcp::{TcpStore, TcpStoreHost};

use crate::cancel::SetupContext;
use crate::error::{Error, Result};

/// The first and longest pause of the default [`Store::wait_any`] polling.
const POLL_FIRST: Duration = Duration::from_millis(1);
const POLL_LONGEST: Duration = Duration::from_millis(50);

/// A bootstrap key-value store, scoped to one setup attempt.
///
/// # Contract
///
/// - **Bounded:** every operation returns promptly once `cx` is cancelled
///   ([`Error::Cancelled`]) or its deadline passes ([`Error::TimedOut`]).
/// - **Create-only and atomic:** a key is created once and never changes.
///   Of two participants setting it with different values, exactly one
///   succeeds; the other gets [`Error::Protocol`] and nothing changes.
///   Setting it again with the same value succeeds (a retry). This is the
///   one compare-and-swap channel sets rely on (etcd's create-only
///   transaction, or Redis `SET NX`, provide it).
/// - **Visible:** once `set` returns, the value is visible to every later
///   `try_get` or `wait_any`, from any participant.
/// - **Acknowledgements may be lost:** a failed `set` may still have taken
///   effect.
/// - **Loss (optional):** a store that detects lost participants creates
///   `lost/{id}` when one departs uncleanly, after fencing it: from then on
///   nothing more from that participant can appear. It never fails
///   operations because of a loss. Without loss detection, a lost
///   participant is noticed only at the deadline.
pub trait Store: Send + Sync {
    /// Creates `key` with `value`; see the [contract](Store#contract).
    fn set(&self, key: &str, value: &[u8], cx: &SetupContext) -> Result<()>;

    /// `key`'s value, if set.
    fn try_get(&self, key: &str, cx: &SetupContext) -> Result<Option<Vec<u8>>>;

    /// Waits until any of `keys` is set; returns its index and value.
    ///
    /// The default polls [`try_get`](Self::try_get), sleeping 1 ms and
    /// backing off to 50 ms, capped by the time left.
    fn wait_any(&self, keys: &[&str], cx: &SetupContext) -> Result<(usize, Vec<u8>)> {
        let mut pause = POLL_FIRST;
        loop {
            for (index, key) in keys.iter().enumerate() {
                if let Some(value) = self.try_get(key, cx)? {
                    return Ok((index, value));
                }
            }
            let left = cx.remaining()?;
            thread::sleep(left.map_or(pause, |left| left.min(pause)));
            pause = (pause * 2).min(POLL_LONGEST);
        }
    }

    /// This participant is done with the attempt: `clean` once its outcome
    /// is final, else an early exit, which a store that detects loss treats
    /// as one. The default does nothing.
    fn leave(&self, clean: bool) {
        let _ = clean;
    }

    /// The member id and attempt generation this store is bound to, for a
    /// store that's one member's own session (a [`TcpStore`]); a channel
    /// set checks it matches. The default is `None`: not bound.
    fn session(&self) -> Option<(u64, u64)> {
        None
    }
}

impl<S: Store + ?Sized> Store for &S {
    fn set(&self, key: &str, value: &[u8], cx: &SetupContext) -> Result<()> {
        (**self).set(key, value, cx)
    }
    fn try_get(&self, key: &str, cx: &SetupContext) -> Result<Option<Vec<u8>>> {
        (**self).try_get(key, cx)
    }
    fn wait_any(&self, keys: &[&str], cx: &SetupContext) -> Result<(usize, Vec<u8>)> {
        (**self).wait_any(keys, cx)
    }
    fn leave(&self, clean: bool) {
        (**self).leave(clean);
    }
    fn session(&self) -> Option<(u64, u64)> {
        (**self).session()
    }
}

/// Prefixes every key, so attempts sharing a store (retries, or several
/// sets) never see each other's keys. Use a fresh scope per attempt.
///
/// Don't wrap a [`TcpStore`]: it's already scoped to one attempt, and the
/// `lost/` keys its host writes aren't prefixed.
#[derive(Clone, Debug)]
pub struct ScopedStore<S> {
    inner: S,
    prefix: String,
    /// A phase shares membership and loss detection with its parent.
    phase: bool,
}

impl<S: Store> ScopedStore<S> {
    /// `inner` with every key prefixed by `prefix`.
    pub fn new(inner: S, prefix: impl Into<String>) -> Self {
        Self {
            inner,
            prefix: prefix.into(),
            phase: false,
        }
    }

    /// Scope a phase within a membership owned by the caller.
    pub(crate) fn phase(inner: S, prefix: &str) -> Self {
        Self {
            phase: true,
            ..Self::new(inner, prefix)
        }
    }

    fn key(&self, key: &str) -> String {
        if self.phase && key.starts_with("lost/") {
            return key.into();
        }
        format!("{}{key}", self.prefix)
    }
}

impl<S: Store> Store for ScopedStore<S> {
    fn set(&self, key: &str, value: &[u8], cx: &SetupContext) -> Result<()> {
        self.inner.set(&self.key(key), value, cx)
    }
    fn try_get(&self, key: &str, cx: &SetupContext) -> Result<Option<Vec<u8>>> {
        self.inner.try_get(&self.key(key), cx)
    }
    fn wait_any(&self, keys: &[&str], cx: &SetupContext) -> Result<(usize, Vec<u8>)> {
        let keys: Vec<String> = keys.iter().map(|key| self.key(key)).collect();
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        self.inner.wait_any(&keys, cx)
    }
    fn leave(&self, clean: bool) {
        if !self.phase {
            self.inner.leave(clean);
        }
    }
}

/// An in-process store, shared by cloning: for tests, and for channel sets
/// among threads of one process. It doesn't detect lost participants.
#[derive(Clone, Debug, Default)]
pub struct MemoryStore(Arc<Shared>);

#[derive(Debug, Default)]
struct Shared {
    keys: Mutex<HashMap<String, Vec<u8>>>,
    changed: Condvar,
}

/// How often a blocked [`MemoryStore::wait_any`] rechecks its context.
const MEMORY_RECHECK: Duration = Duration::from_millis(5);

impl MemoryStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, Vec<u8>>> {
        self.0.keys.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Store for MemoryStore {
    fn set(&self, key: &str, value: &[u8], cx: &SetupContext) -> Result<()> {
        cx.remaining()?;
        let mut keys = self.lock();
        match keys.get(key) {
            Some(existing) if existing == value => Ok(()),
            Some(_) => Err(Error::Protocol(format!(
                "store key {key} exists with a different value"
            ))),
            None => {
                keys.insert(key.to_owned(), value.to_vec());
                drop(keys);
                self.0.changed.notify_all();
                Ok(())
            }
        }
    }

    fn try_get(&self, key: &str, cx: &SetupContext) -> Result<Option<Vec<u8>>> {
        cx.remaining()?;
        Ok(self.lock().get(key).cloned())
    }

    fn wait_any(&self, keys: &[&str], cx: &SetupContext) -> Result<(usize, Vec<u8>)> {
        let mut stored = self.lock();
        loop {
            if let Some(found) = keys
                .iter()
                .enumerate()
                .find_map(|(index, key)| Some((index, stored.get(*key)?.clone())))
            {
                return Ok(found);
            }
            let left = cx.remaining()?;
            let wait = left.map_or(MEMORY_RECHECK, |left| left.min(MEMORY_RECHECK));
            stored = self
                .0
                .changed
                .wait_timeout(stored, wait)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

#[cfg(test)]
mod tests;
