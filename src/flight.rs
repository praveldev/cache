//! One computation for callers that ask for one key at the same time.

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
};

use pravel::Bytes;
use tokio::sync::{self, watch};

/// What is computed. The two kinds do not wait for each other, so that a handler whose answer is being cached can
/// use `wrap` with the same key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Kind {
    /// A value of `wrap`.
    Value,
    /// An answer of the interceptor.
    Answer,
}

/// What the members of a flight see.
#[derive(Default)]
struct State {
    /// Whether a member computes for the others.
    leading: bool,
    /// How often a computation ended without a value to share.
    failures: u64,
    /// The computed value.
    value: Option<Bytes>,
}

/// The computation of one key.
struct Flight {
    state: watch::Sender<State>,
    /// Held while a member stores, so that `del` can wait for it.
    gate: sync::Mutex<()>,
    /// Set when the key was removed or written: nothing computed here may be stored any more.
    stale: AtomicBool,
}

/// A flight in the map, with the number of its members.
struct Slot {
    flight: Arc<Flight>,
    members: usize,
}

/// The computations that run.
#[derive(Default)]
pub(crate) struct Flights {
    slots: Mutex<HashMap<(Kind, String), Slot>>,
}

/// What a member has to do.
pub(crate) enum Turn {
    /// Compute for all.
    Lead,
    /// Take the value another member computed.
    Share(Bytes),
    /// Compute for itself, because the computation it waited for gave nothing to share.
    Alone,
}

/// A caller that takes part in a computation. Dropping it gives up the lead, so that another takes it.
pub(crate) struct Member<'a> {
    flights: &'a Flights,
    key: (Kind, String),
    flight: Arc<Flight>,
    leading: bool,
    /// The failures before this member joined.
    failed_before: u64,
}

impl Flights {
    /// Locks the map. Poison is ignored: the map stays usable.
    fn slots(&self) -> MutexGuard<'_, HashMap<(Kind, String), Slot>> {
        self.slots.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Joins the computation of `key`, starting one when there is none.
    pub(crate) fn join(&self, kind: Kind, key: &str) -> Member<'_> {
        let key = (kind, key.to_owned());
        let mut slots = self.slots();
        let slot = slots.entry(key.clone()).or_insert_with(|| Slot {
            flight: Arc::new(Flight {
                state: watch::Sender::new(State::default()),
                gate: sync::Mutex::new(()),
                stale: AtomicBool::new(false),
            }),
            members: 0,
        });
        slot.members += 1;
        let flight = slot.flight.clone();
        let failed_before = flight.state.borrow().failures;
        drop(slots);
        Member {
            flights: self,
            key,
            flight,
            leading: false,
            failed_before,
        }
    }

    /// Takes the computations of `key`, or all, out of the map and forbids them to store. Returns once none of them
    /// is storing.
    pub(crate) async fn invalidate(&self, key: Option<&str>) {
        let removed: Vec<Arc<Flight>> = {
            let mut slots = self.slots();
            let removed: Vec<Slot> = match key {
                Some(key) => [Kind::Value, Kind::Answer]
                    .into_iter()
                    .filter_map(|kind| slots.remove(&(kind, key.to_owned())))
                    .collect(),
                None => slots.drain().map(|(_, slot)| slot).collect(),
            };
            let flights = removed.into_iter().map(|slot| slot.flight);
            flights
                .inspect(|flight| flight.stale.store(true, Ordering::Release))
                .collect()
        };
        for flight in removed {
            drop(flight.gate.lock().await);
        }
    }

    /// Returns how many computations are in the map.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.slots().len()
    }
}

impl Member<'_> {
    /// Waits until this member knows what to do.
    pub(crate) async fn turn(&mut self) -> Turn {
        let mut changes = self.flight.state.subscribe();
        loop {
            let mut turn = None;
            let failed_before = self.failed_before;
            self.flight.state.send_if_modified(|state| {
                if let Some(value) = &state.value {
                    turn = Some(Turn::Share(value.clone()));
                } else if state.failures > failed_before {
                    turn = Some(Turn::Alone);
                } else if !state.leading {
                    state.leading = true;
                    turn = Some(Turn::Lead);
                    return true;
                }
                false
            });
            if let Some(turn) = turn {
                self.leading = matches!(turn, Turn::Lead);
                return turn;
            }
            // The sender lives as long as this member, so the wait cannot fail.
            if changes.changed().await.is_err() {
                return Turn::Alone;
            }
        }
    }

    /// Gives the others the value, or `None` when there is nothing to share. Does nothing unless this member leads.
    pub(crate) fn publish(&mut self, value: Option<Bytes>) {
        if !std::mem::take(&mut self.leading) {
            return;
        }
        self.flight.state.send_modify(|state| {
            state.leading = false;
            match value {
                Some(value) => state.value = Some(value),
                None => state.failures += 1,
            }
        });
    }

    /// Returns the right to store what was computed, or `None` when the key was removed or written meanwhile.
    pub(crate) async fn store_permit(&self) -> Option<sync::MutexGuard<'_, ()>> {
        let permit = self.flight.gate.lock().await;
        (!self.flight.stale.load(Ordering::Acquire)).then_some(permit)
    }
}

impl Drop for Member<'_> {
    /// Gives up the lead and leaves; the last member removes the computation.
    fn drop(&mut self) {
        if self.leading {
            self.flight.state.send_modify(|state| state.leading = false);
        }
        let mut slots = self.flights.slots();
        if let Some(slot) = slots.get_mut(&self.key)
            && Arc::ptr_eq(&slot.flight, &self.flight)
        {
            slot.members -= 1;
            if slot.members == 0 {
                slots.remove(&self.key);
            }
        }
    }
}
