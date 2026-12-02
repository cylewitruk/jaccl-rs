//! Failure domains: channels that share their fate, so a fault on any one
//! aborts the rest.

use core::fmt;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::cancel::Failure;
use crate::error::{Error, Result};

/// Channels whose fate is shared: the first fault on any member (an abort,
/// a timeout, a failed transfer, a lost peer, or a drain that timed out)
/// aborts every other member, and each member's peer hears it. A clean
/// close just leaves the domain.
///
/// Channels join through [`ChannelBuilder::failure_domain`](crate::ChannelBuilder::failure_domain)
/// or [`ChannelSetBuilder::failure_domain`](crate::ChannelSetBuilder::failure_domain)
/// once they're connected (a set's, once it commits). Clones share one
/// domain. By default a channel is in no domain: its faults are its own.
#[derive(Clone, Default)]
pub struct FailureDomain(Arc<Inner>);

#[derive(Default)]
struct Inner {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    fault: Option<String>,
    members: HashMap<u64, (Arc<Failure>, String)>,
    next: u64,
}

impl fmt::Debug for FailureDomain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.0.lock();
        f.debug_struct("FailureDomain")
            .field("fault", &state.fault)
            .field("members", &state.members.len())
            .finish()
    }
}

impl State {
    /// Latches `reason` as the domain's first fault; returns the members to
    /// abort (all but `from`). `None` once the domain already faulted.
    fn fault(&mut self, from: Option<u64>, reason: &str) -> Option<Vec<Arc<Failure>>> {
        if self.fault.is_some() {
            return None;
        }
        self.fault = Some(reason.to_owned());
        Some(
            self.members
                .iter()
                .filter(|(id, _)| Some(**id) != from)
                .map(|(_, (failure, _))| Arc::clone(failure))
                .collect(),
        )
    }
}

/// Aborts `targets`, without holding the domain's lock.
fn abort_all(targets: Vec<Arc<Failure>>, reason: &str) {
    for failure in targets {
        failure.abort(&format!("the failure domain faulted: {reason}"));
    }
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Latches `reason` (the first fault only) and aborts every member but
    /// `from`, without holding the domain's lock. A member that left is ignored: its late
    /// hook can't fault the domain.
    fn fault(&self, from: Option<u64>, reason: &str) {
        let targets = {
            let mut state = self.lock();
            if from.is_some_and(|id| !state.members.contains_key(&id)) {
                return;
            }
            state.fault(from, reason)
        };
        if let Some(targets) = targets {
            abort_all(targets, reason);
        }
    }
}

impl FailureDomain {
    /// An empty domain, not faulted.
    pub fn new() -> Self {
        Self::default()
    }

    /// Aborts every member for `reason`, and every channel that joins
    /// later. Does nothing once the domain faulted.
    pub fn abort(&self, reason: &str) {
        self.0.fault(None, reason);
    }

    /// Fails with the domain's first fault, if any.
    pub fn check(&self) -> Result<()> {
        match &self.0.lock().fault {
            Some(reason) => Err(Error::Aborted(format!(
                "the failure domain faulted: {reason}"
            ))),
            None => Ok(()),
        }
    }
}

/// Joins a channel's `failure` (its peer named `peer`) to `domain`: a
/// membership the channel owns. The hook is installed before the channel's
/// own latch is checked, so a fault it already had is replayed into the
/// domain; a domain that already faulted aborts it at once.
pub fn join(domain: &FailureDomain, failure: &Arc<Failure>, peer: &str) -> Membership {
    let (id, faulted) = {
        let mut state = domain.0.lock();
        let id = state.next;
        state.next += 1;
        state
            .members
            .insert(id, (Arc::clone(failure), peer.to_owned()));
        (id, state.fault.clone())
    };
    let inner = Arc::clone(&domain.0);
    let label = peer.to_owned();
    failure.set_hook(Some(Arc::new(move |reason: &str| {
        inner.fault(Some(id), &format!("{label} faulted: {reason}"));
    })));
    match (faulted, failure.reason()) {
        (Some(reason), _) => failure.abort(&format!("the failure domain faulted: {reason}")),
        (None, Some(reason)) => domain
            .0
            .fault(Some(id), &format!("{peer} faulted: {reason}")),
        (None, None) => {}
    }
    Membership {
        domain: Arc::clone(&domain.0),
        failure: Arc::clone(failure),
        id,
    }
}

/// A channel's membership in a domain. Dropping it leaves: the hook is
/// removed and the domain forgets the member, so a late fault (through a
/// stale abort handle, say) never reaches the domain.
pub struct Membership {
    domain: Arc<Inner>,
    failure: Arc<Failure>,
    id: u64,
}

impl Drop for Membership {
    fn drop(&mut self) {
        // A fault latched while this channel was a member counts, even if
        // its hook hasn't run yet (its thread may be held up telling the
        // peer): the domain hears it here, under the same lock that removes
        // the member. A fault latched later finds no member and is ignored.
        let (targets, reason) = {
            let mut state = self.domain.lock();
            let peer = state.members.remove(&self.id).map(|(_, peer)| peer);
            let reason = self
                .failure
                .reason()
                .map(|reason| format!("{} faulted: {reason}", peer.unwrap_or_default()));
            let targets = reason
                .as_deref()
                .and_then(|reason| state.fault(Some(self.id), reason));
            (targets, reason)
        };
        self.failure.set_hook(None);
        if let (Some(targets), Some(reason)) = (targets, reason) {
            abort_all(targets, &reason);
        }
    }
}

#[cfg(test)]
mod tests;
