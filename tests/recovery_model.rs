//! Bounded executable specification for docs/recovery.md.
//! The simulation and S3 suites exercise the implementation. Here we enumerate
//! interleavings of the abstract protocol, independent of the Rust scheduler.
#[path = "recovery_model/batch.rs"]
mod batch;

use std::collections::{HashSet, VecDeque};

const SLOTS: usize = 2;
type Slot = usize;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Upload {
    Key,
    Other, // Same record bytes and timestamp, different upload identity.
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Receipt {
    Pending(Slot),
    Done(Slot),
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
enum Client {
    #[default]
    Start,
    Claim(Slot),
    CheckArchive(Slot),
    Put(Slot),
    ReadPublished(Slot),
    Move {
        from: Slot,
        to: Slot,
    },
    Complete(Slot),
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
struct State {
    // Ghost history keeps the original winners even after physical deletion.
    history: [Option<Upload>; SLOTS],
    objects: [Option<Upload>; SLOTS],
    first: Slot,
    receipt: Option<Receipt>,
    archived: Option<Slot>,
    clients: [Client; 2],
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Protocol {
    Normal,
    SkipCompletion,
    SkipArchiveCheck,
    SkipRetentionCheck,
}

impl State {
    fn tail(&self) -> Slot {
        self.history.iter().take_while(|x| x.is_some()).count()
    }

    fn check(&self, violations: &mut Violations) -> bool {
        let tail = self.tail();
        assert!(self.first <= tail, "{self:?}");
        assert_eq!(
            self.objects[self.first..tail],
            self.history[self.first..tail]
        );
        let mut winners = self
            .history
            .iter()
            .enumerate()
            .filter_map(|(i, u)| (*u == Some(Upload::Key)).then_some(i));
        let winner = winners.next();
        if winners.next().is_some() {
            violations.duplicate.get_or_insert(*self);
            return false;
        }
        let done = match self.receipt {
            Some(Receipt::Done(at)) => Some(at),
            _ => None,
        };
        if [done, self.archived]
            .into_iter()
            .flatten()
            .any(|slot| Some(slot) != winner)
        {
            violations.wrong_receipt.get_or_insert(*self);
            return false;
        }
        if let Some(slot) = winner {
            if slot < self.first && done.is_none() && self.archived.is_none() {
                violations.retired_winner.get_or_insert(*self);
            }
            if self.archived.is_none()
                && done.is_none()
                && self.receipt != Some(Receipt::Pending(slot))
            {
                // Keep exploring to see whether losing the claim permits another publication.
                violations.lost_claim.get_or_insert(*self);
            }
        }
        true
    }

    fn successors(self, protocol: Protocol, mut emit: impl FnMut(Self)) {
        use Client::*;
        use Receipt::*;
        let tail = self.tail();

        // Any writer can publish the next object, including an orphan.
        // A stale manifest CAS has no effect, so only model successful CASes.
        if tail < SLOTS {
            if let Some(upload) = self.objects[tail] {
                let mut next = self;
                next.history[tail] = Some(upload);
                emit(next);
            }
        }
        // A competing ordinary PUT can also arrive late at a retired path.
        for slot in 0..=tail.min(SLOTS - 1) {
            if self.objects[slot].is_none() {
                let mut next = self;
                next.objects[slot] = Some(Upload::Other);
                emit(next);
            }
        }
        // Any permitted cursor advance. Retiring a slot and deleting its
        // bytes are separate steps. A crash can leave either state on disk.
        // Retire only once the winning claim has a durable answer.
        // GC can help a crashed client complete it while the slot is live.
        if self.first < tail
            && self.history[self.first] == Some(Upload::Key)
            && self.archived.is_none()
            && self.receipt == Some(Pending(self.first))
        {
            emit(Self {
                receipt: Some(Done(self.first)),
                ..self
            });
        }
        if self.first < tail
            && (protocol == Protocol::SkipCompletion
                || self.history[self.first] != Some(Upload::Key)
                || self.archived == Some(self.first)
                || self.receipt == Some(Done(self.first)))
        {
            emit(Self {
                first: self.first + 1,
                ..self
            });
        }
        for slot in 0..self.first {
            if self.objects[slot].is_some() {
                let mut next = self;
                next.objects[slot] = None;
                emit(next);
            }
        }
        // Publishing the archive precedes retiring the receipt row.
        if let Some(Done(slot)) = self.receipt {
            if self.archived.is_none() {
                emit(Self {
                    archived: Some(slot),
                    ..self
                });
            }
        }
        if self.archived.is_some() && self.receipt.is_some() {
            emit(Self {
                receipt: None,
                ..self
            });
        }

        for (i, client) in self.clients.into_iter().enumerate() {
            // Crash, lost reply or failed precondition. Outstanding requests
            // that eventually arrive are represented by delaying their step.
            let mut next = self;
            next.clients[i] = Start;
            if client != Start {
                emit(next);
            }
            match client {
                Start => {
                    // A claim can race compaction even if a receipt exists.
                    if self.archived.is_none() && tail < SLOTS {
                        next.clients[i] = Claim(tail);
                        emit(next);
                    }
                    if let Some(Pending(s)) = self.receipt {
                        next.clients[i] = CheckArchive(s);
                        emit(next);
                    }
                }
                Claim(s) if self.receipt.is_none() => {
                    next.receipt = Some(Pending(s));
                    next.clients[i] = CheckArchive(s);
                    emit(next);
                }
                CheckArchive(s)
                    if self.archived.is_none() || protocol == Protocol::SkipArchiveCheck =>
                {
                    if s == tail {
                        next.clients[i] = Put(s);
                        emit(next);
                    } else if s >= self.first {
                        next.clients[i] = ReadPublished(s);
                        emit(next);
                    } else if tail < SLOTS {
                        // A delayed claim can arrive after retirement. Its
                        // exact pending row is still the CAS precondition.
                        next.clients[i] = Move { from: s, to: tail };
                        emit(next);
                    }
                }
                Put(s) if self.objects[s].is_none() => {
                    next.objects[s] = Some(Upload::Key);
                    emit(next);
                }
                ReadPublished(s) if s >= self.first || protocol == Protocol::SkipRetentionCheck => {
                    match self.objects[s] {
                        Some(Upload::Key) => next.clients[i] = Complete(s),
                        Some(Upload::Other) if tail < SLOTS => {
                            next.clients[i] = Move { from: s, to: tail };
                        }
                        _ => continue,
                    }
                    emit(next);
                }
                // A pending receipt moves strictly forward until completion.
                // Before archival its slot identifies its version. A recreated
                // receipt after archival cannot match an earlier ETag.
                Move { from, to }
                    if self.archived.is_none() && self.receipt == Some(Pending(from)) =>
                {
                    next.receipt = Some(Pending(to));
                    emit(next);
                }
                Complete(s) if self.archived.is_none() && self.receipt == Some(Pending(s)) => {
                    next.receipt = Some(Done(s));
                    emit(next);
                }
                _ => {}
            }
        }
    }
}

#[derive(Debug, Default, PartialEq)]
struct Violations {
    retired_winner: Option<State>,
    duplicate: Option<State>,
    lost_claim: Option<State>,
    wrong_receipt: Option<State>,
}

fn explore(protocol: Protocol) -> Violations {
    let mut violations = Violations::default();
    let initial = State::default();
    let mut seen = HashSet::from([initial]);
    let mut queue = VecDeque::from([initial]);
    while let Some(state) = queue.pop_front() {
        if !state.check(&mut violations) {
            continue;
        }
        state.successors(protocol, |next| {
            if seen.insert(next) {
                queue.push_back(next);
            }
        });
    }
    // Ensure the model reaches publication behind a competitor, followed
    // by both compaction and collection.
    assert!(seen
        .iter()
        .any(|s| s.history == [Some(Upload::Other), Some(Upload::Key)]
            && s.archived == Some(1)
            && s.first == 2
            && s.objects == [None; SLOTS]));
    eprintln!("{protocol:?} checked {} states", seen.len());
    violations
}

#[test]
fn publication_and_receipt_safety() {
    assert_eq!(explore(Protocol::Normal), Violations::default());
}

#[test]
fn omitting_archive_check_can_duplicate_a_key() {
    assert!(explore(Protocol::SkipArchiveCheck).duplicate.is_some());
}

#[test]
fn trusting_retired_objects_can_misidentify_the_winner() {
    let violations = explore(Protocol::SkipRetentionCheck);
    assert!(violations.wrong_receipt.is_some());
    // Winning rows are already fenced by completion. A recreated object
    // can still make a losing client report a false success.
}

#[test]
fn retiring_before_completion_allows_a_duplicate() {
    let v = explore(Protocol::SkipCompletion);
    assert!(v.retired_winner.is_some());
    assert!(v.duplicate.is_some());
}
