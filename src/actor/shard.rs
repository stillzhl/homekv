//! A single Tellus mailbox serializes commands, incoming merges and change
//! reads for one local replica. Network I/O never runs inside the actor.
use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroUsize;
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tellus::{
    Actor, ActorConfig, ActorContext, ActorSystem, AskError, Control, Incoming, MailboxCapacity,
    ReplyTo, Unstashed, Untimed,
};

use crate::data_model::{DataCommand, ShardData};
use crate::data_plane::Status;
use crate::data_plane_runtime::HandlerResponseV2;

pub(super) const PAGE_RECORDS: usize = 128;
pub(super) const PAGE_BYTES: usize = 256 * 1024;
const ASK_TIMEOUT: Duration = Duration::from_secs(2);

/// Order is part of the replicated format. Clock is per key, not wall time.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(super) struct Stamp {
    pub tick: u64,
    pub writer: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Record {
    pub stamp: Stamp,
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
}

impl Record {
    fn wins(&self, stamp: Stamp, value: Option<&[u8]>) -> bool {
        // Volatile restart can reuse a stamp. Never break ties by arrival order.
        (self.stamp, self.value.is_none(), self.value.as_deref()) > (stamp, value.is_none(), value)
    }
}

#[derive(Default)]
pub(super) struct Page {
    pub through: u64,
    pub records: Vec<Record>,
}

#[derive(Default)]
struct State {
    data: ShardData,
    versions: HashMap<Arc<[u8]>, (Stamp, u64)>,
    // Only the latest revision per key is needed. A rewrite moves it to
    // the tail, even if a peer has already acknowledged the old revision.
    changes: BTreeMap<u64, Arc<[u8]>>,
    revision: u64,
}

impl State {
    fn remember(&mut self, key: Arc<[u8]>, stamp: Stamp) {
        self.revision += 1;
        if let Some((_, old)) = self.versions.insert(key.clone(), (stamp, self.revision)) {
            self.changes.remove(&old);
        }
        self.changes.insert(self.revision, key);
    }

    fn execute(&mut self, writer: u64, op: DataCommand) -> HandlerResponseV2 {
        let write = if op.is_read_only() {
            None
        } else {
            let tick = self
                .versions
                .get(op.key())
                .map_or(0, |(stamp, _)| stamp.tick);
            let Some(tick) = tick.checked_add(1) else {
                return HandlerResponseV2::empty(Status::InternalError);
            };
            if self.revision == u64::MAX {
                return HandlerResponseV2::empty(Status::InternalError);
            }
            Some((Arc::from(op.key()), Stamp { tick, writer }))
        };
        match self.data.apply_command(0, None, op) {
            Ok(reply) => {
                // A delete of a locally absent key still creates a tombstone.
                if let Some((key, stamp)) = write {
                    self.remember(key, stamp);
                }
                HandlerResponseV2::ok_data(reply)
            }
            Err(err) => HandlerResponseV2::domain_error(err),
        }
    }

    fn merge(&mut self, record: Record) -> bool {
        if let Some(&(stamp, _)) = self.versions.get(record.key.as_slice()) {
            if !record.wins(stamp, self.data.get_bytes(&record.key)) {
                return true;
            }
        }
        if self.revision == u64::MAX {
            return false;
        }
        self.remember(Arc::from(record.key.as_slice()), record.stamp);
        match record.value {
            Some(value) => self.data.put_bytes_raw(record.key, value),
            None => {
                self.data.delete_raw(&record.key);
            }
        }
        true
    }

    fn page(&self, after: u64) -> Page {
        let mut page = Page::default();
        let mut bytes = 0;
        for (&revision, key) in self
            .changes
            .range((Excluded(after), Unbounded))
            .take(PAGE_RECORDS)
        {
            let value = self.data.get_bytes(key);
            bytes += key.len() + value.map_or(0, <[u8]>::len);
            // A single legal value can exceed the normal page budget.
            if bytes > PAGE_BYTES && !page.records.is_empty() {
                break;
            }
            page.records.push(Record {
                stamp: self.versions[key].0,
                key: key.to_vec(),
                value: value.map(<[u8]>::to_vec),
            });
            page.through = revision;
        }
        page
    }
}

enum Message {
    Execute(DataCommand, ReplyTo<HandlerResponseV2>),
    Merge(Vec<Record>, ReplyTo<bool>),
    ReadAfter(u64, ReplyTo<Page>),
}

struct Owner {
    writer: u64,
    revision: Arc<AtomicU64>,
}

impl Actor for Owner {
    type Message = Message;
    type State = State;
    type Timers = Untimed;
    type Stash = Unstashed;
    type Error = !;

    fn init(&self, _: &ActorContext<Message>) -> Result<State, Self::Error> {
        Ok(State::default())
    }

    fn receive(
        &self,
        _: &ActorContext<Message>,
        incoming: Incoming<Message>,
        mut state: State,
    ) -> Result<Control<State>, Self::Error> {
        if let Incoming::Message(message) = incoming {
            match message {
                Message::Execute(op, reply) => {
                    let response = state.execute(self.writer, op);
                    self.revision.store(state.revision, Ordering::Release);
                    reply.reply(response);
                }
                Message::Merge(records, reply) => {
                    let merged = records.into_iter().all(|record| state.merge(record));
                    self.revision.store(state.revision, Ordering::Release);
                    reply.reply(merged);
                }
                Message::ReadAfter(after, reply) => reply.reply(state.page(after)),
            }
        }
        Ok(Control::Continue(state))
    }
}

pub(super) struct Replica {
    system: ActorSystem<Message>,
    revision: Arc<AtomicU64>,
}

impl Replica {
    pub fn new(writer: u64) -> Self {
        let revision = Arc::new(AtomicU64::new(0));
        let config = ActorConfig::default()
            .with_mailbox_capacity(MailboxCapacity::Bounded(NonZeroUsize::new(256).unwrap()));
        let system = ActorSystem::with_config(
            Owner {
                writer,
                revision: revision.clone(),
            },
            config,
        );
        Self { system, revision }
    }

    pub async fn execute(&self, op: DataCommand) -> HandlerResponseV2 {
        self.system
            .root()
            .ask(ASK_TIMEOUT, |reply| Message::Execute(op, reply))
            .await
            .unwrap_or_else(|err| {
                HandlerResponseV2::empty(match err {
                    AskError::MailboxFull => Status::Overloaded,
                    _ => Status::ClosedOrUnavailable,
                })
            })
    }

    pub async fn merge(&self, records: Vec<Record>) -> Result<bool, AskError> {
        self.system
            .root()
            .ask(ASK_TIMEOUT, |reply| Message::Merge(records, reply))
            .await
    }

    pub fn revision(&self) -> u64 {
        self.revision.load(Ordering::Acquire)
    }

    pub async fn page(&self, after: u64) -> Result<Page, AskError> {
        self.system
            .root()
            .ask(ASK_TIMEOUT, |reply| Message::ReadAfter(after, reply))
            .await
    }
}

impl Drop for Replica {
    fn drop(&mut self) {
        self.system.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(tick: u64, writer: u64, value: Option<u8>) -> Record {
        Record {
            stamp: Stamp { tick, writer },
            key: vec![1],
            value: value.map(|v| vec![v]),
        }
    }

    fn join(left: &Record, right: &Record) -> Record {
        let mut state = State::default();
        assert!(state.merge(left.clone()));
        assert!(state.merge(right.clone()));
        state.page(0).records.pop().unwrap()
    }

    #[test]
    fn merge_is_idempotent_commutative_and_associative_including_stamp_reuse() {
        let states = [
            record(1, 1, Some(1)),
            record(1, 1, Some(2)),
            record(1, 1, None),
            record(1, 2, Some(0)),
            record(2, 1, None),
            record(3, 1, Some(1)),
        ];
        for a in &states {
            assert_eq!(join(a, a), *a);
            for b in &states {
                assert_eq!(join(a, b), join(b, a));
                for c in &states {
                    assert_eq!(join(&join(a, b), c), join(a, &join(b, c)));
                }
            }
        }
    }

    #[test]
    fn repair_coalesces_changes_and_pages_without_skipping_a_rewrite() {
        let mut state = State::default();
        for i in 0..=PAGE_RECORDS {
            let mut item = record(1, 1, Some(1));
            item.key = vec![i as u8];
            assert!(state.merge(item));
        }
        let first = state.page(0);
        assert_eq!(first.records.len(), PAGE_RECORDS);
        assert!(state.merge(record(2, 1, None)));
        assert!(state.merge(record(1, 1, Some(1))));
        assert_eq!(state.changes.len(), PAGE_RECORDS + 1);
        let next = state.page(first.through);
        assert_eq!(next.records.len(), 2);
        assert_eq!(next.records[1], record(2, 1, None));
        assert!(state.page(next.through).records.is_empty());

        let mut big = record(3, 2, None);
        big.value = Some(vec![1; PAGE_BYTES + 1]);
        assert!(state.merge(big));
        assert!(state.merge(Record {
            key: vec![2],
            ..record(4, 1, None)
        }));
        let one = state.page(next.through);
        assert_eq!(one.records.len(), 1);
        assert_eq!(state.page(one.through).records.len(), 1);
    }
}
