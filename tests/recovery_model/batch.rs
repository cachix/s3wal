//! Two independent keys with identical data. A completed key preceding
//! them in the input shifts both provisional indices by one. The prefix
//! containing that completed key is outside the three modeled slots.
use std::collections::{HashSet, VecDeque};

const KEYS: [usize; 2] = [0, 1];
const SLOTS: usize = 3;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Upload {
    Other,
    Solo(usize),
    Pair,
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
enum Receipt {
    #[default]
    Missing,
    Pending {
        slot: usize,
        // A solo move replaces both upload identities and drops membership.
        member: Option<usize>,
    },
    Done {
        slot: usize,
        index: usize,
    },
    Archived {
        slot: usize,
        index: usize,
    },
}

fn solo(slot: usize) -> Receipt {
    Receipt::Pending { slot, member: None }
}

fn group(slot: usize, index: usize) -> Receipt {
    Receipt::Pending {
        slot,
        member: Some(index),
    }
}

#[derive(Clone, Debug, Default, Eq, Hash, PartialEq)]
struct State {
    history: Vec<Upload>,
    first: usize,
    orphan: Option<Upload>,
    receipts: [Receipt; 2],
    // Each group move proposes a fresh pair of receipts. The previous
    // versions are the preconditions for the two independent updates.
    previous: Option<usize>,
    target: usize,
    // Only the publisher can retain this evidence across collection.
    published_pair: Option<usize>,
    // Key 0 can read provisional index 1 before the pair is corrected.
    held_provisional: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Protocol {
    Normal,
    SkipCompletion,
    IgnoreSoloWinner,
    AllowPartialMove,
    IgnoreReceiptEtag,
}

impl State {
    fn update(&self, key: usize, receipt: Receipt) -> Self {
        let mut next = self.clone();
        next.receipts[key] = receipt;
        next
    }

    fn successors(&self, protocol: Protocol, mut emit: impl FnMut(Self)) {
        use Receipt::*;
        use Upload::*;
        let tail = self.history.len();
        let free = self.orphan.is_none() && tail < SLOTS;
        if let Some(upload) = self.orphan {
            let mut next = self.clone();
            next.history.push(upload);
            next.orphan = None;
            if upload == Pair {
                // Recovery by a helper (or a lost reply) leaves the same
                // durable state as an acknowledged group publication.
                emit(next.clone());
                next.published_pair = Some(tail);
            }
            emit(next);
        } else if free {
            emit(Self {
                orphan: Some(Other),
                ..self.clone()
            });
        }

        if self.first < tail {
            // Recover each winning member independently. Retirement waits
            // for all of them, including when a peer archives one mid-scan.
            let slot = self.first;
            let mut ready = true;
            for key in KEYS {
                let index = match self.history[slot] {
                    Pair => key,
                    Solo(k) if k == key => 0,
                    _ => continue,
                };
                if !matches!(self.receipts[key], Done { .. } | Archived { .. }) {
                    ready = false;
                    if matches!(self.receipts[key], Pending { slot: s, .. } if s == slot) {
                        emit(self.update(key, Done { slot, index }));
                    }
                }
            }
            if ready || protocol == Protocol::SkipCompletion {
                emit(Self {
                    first: self.first + 1,
                    ..self.clone()
                });
            }
        }
        for key in KEYS {
            self.retry(key, &mut emit);
            if let Some(slot) = self.published_pair {
                if self.receipts[key] == group(slot, key) {
                    emit(self.update(key, Done { slot, index: key }));
                }
            }
        }

        // A stale member index can name a different record with identical
        // bytes. Conditional completion must reject the old receipt ETag.
        if self.receipts[0] == group(0, 1) && !self.held_provisional {
            emit(Self {
                held_provisional: true,
                ..self.clone()
            });
        }
        if self.held_provisional
            && self.first == 0
            && self.history.first() == Some(&Pair)
            && (self.receipts[0] == group(0, 1) || protocol == Protocol::IgnoreReceiptEtag)
        {
            emit(self.update(0, Done { slot: 0, index: 1 }));
        }
        self.propose(protocol, &mut emit);
    }

    // A retry can start between any two receipt updates. A solo claim
    // uses the member's original slot even before its index is corrected.
    fn retry(&self, key: usize, emit: &mut impl FnMut(Self)) {
        use Receipt::*;
        use Upload::*;
        let tail = self.history.len();
        match self.receipts[key] {
            Missing if tail < SLOTS => emit(self.update(key, solo(tail))),
            Done { slot, index } => emit(self.update(key, Archived { slot, index })),
            Pending { slot, .. } if slot == tail && self.orphan.is_none() => {
                emit(Self {
                    orphan: Some(Solo(key)),
                    ..self.clone()
                });
            }
            Pending { slot, member } if (self.first..tail).contains(&slot) => {
                let index = match self.history[slot] {
                    Solo(owner) if owner == key => Some(0),
                    Pair => member,
                    _ => None,
                };
                match index {
                    Some(index) if index < KEYS.len() => {
                        emit(self.update(key, Done { slot, index }))
                    }
                    None if tail < SLOTS => emit(self.update(key, solo(tail))),
                    _ => {}
                }
            }
            Pending { slot, .. } if slot < self.first && tail < SLOTS => {
                emit(self.update(key, solo(tail)));
            }
            _ => {}
        }
    }

    fn propose(&self, protocol: Protocol, emit: &mut impl FnMut(Self)) {
        use Receipt::*;
        use Upload::*;
        let tail = self.history.len();
        for key in KEYS {
            let current = self.receipts[key];
            let expected = self.previous.map_or(Missing, |old| group(old, key));
            if current == expected {
                // Initial claims use input indices. A displaced group
                // already knows the final order and corrects them on move.
                let index = key + usize::from(self.previous.is_none());
                emit(self.update(key, group(self.target, index)));
            }
            if self.previous.is_none()
                && current == group(0, key + 1)
                && !self.receipts.contains(&Missing)
            {
                emit(self.update(key, group(0, key)));
            }
        }

        let saved = KEYS.map(|k| self.receipts[k] == group(self.target, k));
        let partial = self.previous.is_some()
            && saved.contains(&true)
            && self.receipts.contains(&solo(self.target));
        if !saved.iter().all(|ok| *ok) && !(partial && protocol == Protocol::AllowPartialMove) {
            return;
        }
        if self.target == tail && self.orphan.is_none() {
            emit(Self {
                orphan: Some(Pair),
                ..self.clone()
            });
        } else if (self.first..tail).contains(&self.target) && tail < SLOTS {
            let winner = self.history[self.target];
            if winner == Other
                || (matches!(winner, Solo(_)) && protocol == Protocol::IgnoreSoloWinner)
            {
                emit(Self {
                    previous: Some(self.target),
                    target: tail,
                    ..self.clone()
                });
            }
        }
    }
}

#[derive(Default, Debug, PartialEq)]
struct Violations {
    retired_winner: Option<State>,
    duplicate: Option<State>,
    wrong_position: Option<State>,
    lost_member: Option<State>,
}

fn explore(protocol: Protocol) -> Violations {
    use Receipt::*;
    use Upload::*;
    let mut failures = Violations::default();
    let mut seen = HashSet::from([State::default()]);
    let mut queue = VecDeque::from([State::default()]);
    while let Some(state) = queue.pop_front() {
        for key in KEYS {
            // Derive the expected position from publication history alone.
            let mut positions = state
                .history
                .iter()
                .enumerate()
                .filter_map(|(slot, upload)| match *upload {
                    Pair => Some((slot, key)),
                    Solo(k) if k == key => Some((slot, 0)),
                    _ => None,
                });
            let winner = positions.next();
            if positions.next().is_some() {
                failures.duplicate.get_or_insert_with(|| state.clone());
            }
            if let Done { slot, index } | Archived { slot, index } = state.receipts[key] {
                if winner != Some((slot, index)) {
                    failures.wrong_position.get_or_insert_with(|| state.clone());
                }
            } else if let Some((slot, index)) = winner {
                if slot < state.first {
                    failures.retired_winner.get_or_insert_with(|| state.clone());
                }
                let matches = match state.history[slot] {
                    Pair => state.receipts[key] == group(slot, index),
                    Solo(_) => matches!(state.receipts[key], Pending { slot: s, .. } if s == slot),
                    Other => unreachable!(),
                };
                if !matches {
                    failures.lost_member.get_or_insert_with(|| state.clone());
                }
            }
        }
        state.successors(protocol, |next| {
            if seen.insert(next.clone()) {
                queue.push_back(next);
            }
        });
    }
    eprintln!("Batch {protocol:?} checked {} states", seen.len());
    // Require a partial move, a split recovery and a half-completed batch.
    assert!(seen
        .iter()
        .any(|s| s.receipts == [group(1, 0), group(0, 1)]));
    assert!(seen.iter().any(|s| s.history == [Other, Solo(1), Solo(0)]
        && s.receipts == [Done { slot: 2, index: 0 }, Done { slot: 1, index: 0 }]));
    for proof in [None, Some(1)] {
        let half = seen
            .iter()
            .find(|s| {
                s.history == [Other, Pair]
                    && s.first == 1
                    && s.published_pair == proof
                    && s.receipts == [group(1, 0), Archived { slot: 1, index: 1 }]
            })
            .unwrap();
        let mut completed = false;
        half.successors(protocol, |s| {
            completed |= s.receipts[0] == Done { slot: 1, index: 0 };
        });
        assert!(completed);
        if protocol == Protocol::Normal {
            assert!(seen.iter().any(|s| s.history == [Other, Pair]
                && s.first == 2
                && s.published_pair == proof
                && s.receipts == [Done { slot: 1, index: 0 }, Archived { slot: 1, index: 1 }]));
        }
    }
    failures
}

#[test]
fn independent_keys_keep_their_own_positions() {
    assert_eq!(explore(Protocol::Normal), Violations::default());
}

#[test]
fn moving_a_solo_winner_can_duplicate_it() {
    assert!(explore(Protocol::IgnoreSoloWinner).duplicate.is_some());
}

#[test]
fn uploading_after_a_partial_move_can_duplicate_a_member() {
    assert!(explore(Protocol::AllowPartialMove).duplicate.is_some());
}

#[test]
fn stale_index_can_return_the_other_members_position() {
    assert!(explore(Protocol::IgnoreReceiptEtag)
        .wrong_position
        .is_some());
}

#[test]
fn retiring_a_partial_batch_can_duplicate_its_pending_member() {
    let v = explore(Protocol::SkipCompletion);
    assert!(v.retired_winner.is_some());
    assert!(v.duplicate.is_some());
}
