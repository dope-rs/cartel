use crate::{
    port::{Instance, Port, requests},
    protocol::encode,
    protocol::scram::{
        self,
        kdf::{Entry, KdfKey, Work},
    },
};
use cartel_core::frame::Sensitivity;
use dope::{
    core::driver::route::{self, table::conn::Capacity},
    manifold::{
        client::conn,
        network::conn::egress::{NonEmpty, metadata},
    },
};
use o3::{
    alloc,
    base::{cell::region, num::bounded},
    buffer::write::{Commit, SpareExt as _},
    depot::{
        self, array,
        queue::{At, round::values},
    },
    mem,
};
use zeroize::Zeroizing;

const CACHE_SIZE: usize = 2;
const KDF_LANES: usize = 4;
const ENTRIES: usize = KDF_LANES + CACHE_SIZE;
type Index = array::Index<ENTRIES>;
type Waiter<'a, 'd, const ID: u8> =
    At<'a, values::Values<Member<'d, ID>, 1, { ENTRIES + 1 }>, values::Slot>;

fn lane(index: Option<Index>) -> bounded::raw::U32<0, 6> {
    index.map_or(bounded::raw::U32::exact::<6>(), Index::into_u32)
}

#[derive(Default)]
struct Cache {
    slots: [Option<Index>; CACHE_SIZE],
    second: bool,
}

struct Coordinator {
    entries: [mem::raw::Storage<Entry>; ENTRIES],
    cache: Cache,
}

impl Coordinator {
    fn select(&mut self, key: &KdfKey, password: Option<&[u8]>) -> Option<Index> {
        for index in self.cache.slots.iter().copied().flatten() {
            if let Some(entry) = index.get(&self.entries).get()
                && &entry.key == key
            {
                return Some(index);
            }
        }
        let mut empty = None;
        let mut active = 0;
        for index in Index::iter() {
            if self.cache.slots.contains(&Some(index)) {
                continue;
            }
            let Some(entry) = index.get(&self.entries).get() else {
                empty = Some(index);
                continue;
            };
            if &entry.key == key {
                return Some(index);
            }
            active += usize::from(matches!(entry.work, Work::Computing(_)));
        }
        let password = password?;
        if active == KDF_LANES {
            return None;
        }
        let index = match empty {
            Some(index) => index,
            None => self.cache.slots[usize::from(self.cache.second)]
                .take()
                .or_else(|| self.cache.slots[usize::from(!self.cache.second)].take())?,
        };
        Entry::begin(index.get_mut(&mut self.entries), key, password);
        Some(index)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Member<'d, const ID: u8> {
    owner: conn::Id<'d, route::KeyTag<ID>>,
    job: Option<Index>,
}

pub(crate) struct Grant<'a, 'd, const ID: u8>(Waiter<'a, 'd, ID>, Member<'d, ID>);

pub(crate) struct Handshake<'a, 'd, const ID: u8>(Waiter<'a, 'd, ID>);

impl<'a, 'd, const ID: u8> Grant<'a, 'd, ID> {
    pub(crate) fn publish(self) -> Handshake<'a, 'd, ID> {
        self.0.write(self.1);
        Handshake(self.0)
    }
}

pub(crate) struct Scram<'d, const ID: u8> {
    waiters: values::Values<Member<'d, ID>, 1, { ENTRIES + 1 }>,
    state: region::Value<region::Identity<'d>, Coordinator>,
}

impl<'d, const ID: u8> Scram<'d, ID> {
    pub(crate) fn try_new(
        cap: Capacity,
        proof: region::Identity<'d>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            waiters: values::Values::try_fixed(cap.entries().get())?,
            state: proof.bind(Coordinator {
                entries: [const { mem::raw::Storage::new(()) }; ENTRIES],
                cache: Cache::default(),
            }),
        })
    }

    pub(crate) fn try_entry(
        &self,
        owner: conn::Id<'d, route::KeyTag<ID>>,
    ) -> Result<Grant<'_, 'd, ID>, depot::Bounds> {
        let waiter = self.waiters.try_slot(owner.index().into_usize())?;
        Ok(Grant(waiter, Member { owner, job: None }))
    }

    fn front(&self, index: Option<Index>) -> Option<conn::Id<'d, route::KeyTag<ID>>> {
        self.waiters
            .lane(lane(index))
            .front()
            .map(|front| front.owner)
    }

    pub(crate) fn cancel(
        &self,
        slot: &Handshake<'_, 'd, ID>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<conn::Id<'d, route::KeyTag<ID>>> {
        let waiter = &slot.0;
        let member = waiter.get()?;
        let front = self.front(member.job) == Some(member.owner);
        let state = token.borrow_mut(&self.state);
        self.release::<false>(waiter, member, front, state).0
    }

    fn release<const READY: bool>(
        &self,
        waiter: &Waiter<'_, 'd, ID>,
        member: Member<'d, ID>,
        front: bool,
        state: &mut Coordinator,
    ) -> (Option<conn::Id<'d, route::KeyTag<ID>>>, bool) {
        waiter.take();
        if let Some(index) = member.job {
            let next = self.front(Some(index));
            if next.is_none() {
                let vacant = if READY
                    || matches!(
                        index.get(&state.entries).get(),
                        Some(Entry {
                            work: Work::Ready(_),
                            ..
                        })
                    ) {
                    let cache = &mut state.cache;
                    let previous = cache.slots[usize::from(cache.second)].replace(index);
                    cache.second = !cache.second;
                    previous
                } else {
                    Some(index)
                };
                if let Some(vacant) = vacant {
                    *vacant.get_mut(&mut state.entries) = mem::raw::Storage::new(());
                }
                return (self.front(None), false);
            }
            return (front.then_some(next).flatten(), true);
        }
        (front.then(|| self.front(None)).flatten(), false)
    }

    pub(crate) fn drive<I: Instance>(
        port: &Port<'d, I, ID>,
        sink: &metadata::Queue<'_, 'd, crate::RequestFrame<'d>>,
        token: &mut region::Token<region::Identity<'d>>,
        session: &mut scram::Scram<'_, 'd, ID>,
    ) -> Result<(), crate::Error> {
        let Some(derive) = session.deriving() else {
            return Ok(());
        };
        let shared = &port.shared;
        let runtime = &shared.scram;
        let waiter = &session.slot.0;
        let Some(mut member) = waiter.get() else {
            return Ok(());
        };
        let state = token.borrow_mut(&runtime.state);
        let (index, was_head) = match member.job {
            Some(index) => (index, false),
            None => {
                let front = runtime.front(None);
                let first = front == Some(member.owner);
                let allowed =
                    (front.is_none() || first).then_some(shared.database.password().as_bytes());
                let Some(index) = state.select(derive.key(), allowed) else {
                    waiter.lane(lane(None)).attach();
                    return Ok(());
                };
                (index, first)
            }
        };
        let Some(entry) = index.get_mut(&mut state.entries).get_mut() else {
            unreachable!("entry")
        };
        let (keys, front, done) = match entry.work {
            Work::Computing(ref mut kdf) => {
                if member.job.is_none() {
                    member.job = Some(index);
                    waiter.lane(lane(Some(index))).push(member);
                    if was_head && let Some(next) = runtime.front(None) {
                        shared.wake(next);
                    }
                }
                if runtime.front(Some(index)) != Some(member.owner) {
                    return Ok(());
                }
                let Some(salted) = kdf.advance() else {
                    shared.wake(member.owner);
                    return Ok(());
                };
                let mut inner = Zeroizing::new(scram::IV);
                let mut outer = Zeroizing::new(scram::IV);
                scram::hmac(salted, &mut inner, &mut outer);
                (entry.work.complete(&inner, &outer), true, true)
            }
            Work::Ready(ref keys) => {
                let front = if member.job.is_some() {
                    runtime.front(member.job) == Some(member.owner)
                } else {
                    was_head
                };
                (keys, front, false)
            }
        };
        let result = Self::try_final(port, derive, keys);
        let (next, more) = runtime.release::<true>(waiter, member, front, state);
        if let Some(next) = next {
            shared.wake(next);
        }
        if done
            && more
            && let Some(next) = runtime.front(None)
        {
            shared.wake(next);
        }
        let (frame, sign) = result?;
        session.await_final(sign);
        requests::try_insert(sink, token, frame)
    }

    fn try_final<I: Instance>(
        port: &Port<'d, I, ID>,
        derive: &scram::Deriving,
        keys: &scram::Keys,
    ) -> Result<(NonEmpty<crate::RequestFrame<'d>>, scram::Signature), crate::Error> {
        let mut frame = port.requests.control(Sensitivity::Secret)?;
        let mut out = encode::Writer::new(frame.item_mut().spare());
        let result = out.sasl_final(derive, keys);
        Commit::commit(out.0);
        let sign = result?;
        Ok((NonEmpty::try_new(crate::RequestFrame::Owned(frame))?, sign))
    }
}
