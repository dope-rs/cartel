use crate::{
    port::{ready, sessions::Shared},
    protocol::scram::{
        self,
        kdf::{Entry, KdfKey, Work},
    },
};
use dope::{
    core::driver::route::{self, table::conn::Capacity},
    manifold::client::conn,
};
use o3::{
    alloc,
    base::{cell::region, num::bounded},
    depot::{
        self, array, capacity,
        queue::{indexed::shared, links, round::values},
    },
    mem,
};
use zeroize::Zeroizing;

const CACHE_ENTRIES: usize = 2;
const KDF_LANES: usize = 4;
const ENTRIES: usize = KDF_LANES + CACHE_ENTRIES;
type Index = array::Index<ENTRIES>;
type Waiter<'a, 'd, const ID: u8> = values::Slot<'a, Member<'d, ID>, 1, { ENTRIES + 1 }>;

fn lane(index: Option<Index>) -> bounded::raw::U32<0, 6> {
    index.map_or(bounded::raw::U32::exact::<6>(), Index::into_u32)
}

#[derive(Default)]
struct Cache {
    slots: [Option<Index>; CACHE_ENTRIES],
    second: bool,
}

struct Coordinator {
    entries: [mem::raw::Storage<Entry>; ENTRIES],
    cache: Cache,
}

impl Coordinator {
    fn select(&mut self, key: &KdfKey, password: Option<&[u8]>) -> Option<Index> {
        for index in self.cache.slots.iter().copied().flatten() {
            // SAFETY: only a completed resident enters the cache, and eviction removes the index first.
            if &unsafe { index.get(&self.entries).project() }.key == key {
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
    ) -> Result<links::Index, shared::Bounds> {
        let waiter = self.waiters.try_slot(owner.index().into_usize())?;
        waiter.write(Member { owner, job: None });
        Ok(waiter.index())
    }

    fn waiter(
        source: depot::raw::Proof<(&Self, links::Index), capacity::Physical>,
    ) -> (&Self, Waiter<'_, 'd, ID>) {
        let (runtime, slot) = source.into_inner();
        // SAFETY: the supplied slot was admitted by this runtime's waiter storage.
        (
            runtime,
            values::Values::slot(unsafe { depot::raw::Proof::new((&runtime.waiters, slot)) }),
        )
    }

    fn front(&self, index: Option<Index>) -> Option<conn::Id<'d, route::KeyTag<ID>>> {
        self.waiters
            .lane(lane(index))
            .front()
            .map(|front| front.1.owner)
    }

    pub(crate) fn poll<'r, P: ready::Policy>(
        source: depot::raw::Proof<(&'r Self, links::Index), capacity::Physical>,
        key: &KdfKey,
        password: &[u8],
        token: &'r mut region::Token<region::Identity<'d>>,
        shared: &Shared<'d, ID, P>,
    ) -> Option<&'r scram::Keys> {
        let (runtime, waiter) = Self::waiter(source);
        let mut member = waiter.get()?;
        let state = token.borrow_mut(&runtime.state);
        let (index, was_head) = match member.job {
            Some(index) => (index, false),
            None => {
                let front = runtime.front(None);
                let first = front == Some(member.owner);
                let allowed = (front.is_none() || first).then_some(password);
                let Some(index) = state.select(key, allowed) else {
                    // SAFETY: get retained this member, and selection leaves the waiter storage untouched.
                    unsafe {
                        values::Snapshot::insert(depot::raw::Proof::new(&waiter.lane(lane(None))))
                    };
                    return None;
                };
                (index, first)
            }
        };
        let rows = state.entries.as_mut_ptr();
        // SAFETY: selection initializes this bounded slot, or a live job lane already retains it.
        let entry = unsafe { (*rows.add(index.index())).project_mut() };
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
                    return None;
                }
                let Some(salted) = kdf.advance() else {
                    shared.wake(member.owner);
                    return None;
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
                (Some(keys), front, false)
            }
        };
        // SAFETY: the live region retains all rows. A completed job may evict only a different,
        // already cached slot. A cache hit has no job membership and evicts nothing.
        let (next, more) =
            unsafe { runtime.release::<true>(&waiter, member, front, rows, &mut state.cache) };
        if let Some(next) = next {
            shared.wake(next);
        }
        if done
            && more
            && let Some(next) = runtime.front(None)
        {
            shared.wake(next);
        }
        keys
    }

    pub(crate) fn cancel(
        source: depot::raw::Proof<(&Self, links::Index), capacity::Physical>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<conn::Id<'d, route::KeyTag<ID>>> {
        let (runtime, waiter) = Self::waiter(source);
        let member = waiter.get()?;
        let front = runtime.front(member.job) == Some(member.owner);
        let state = token.borrow_mut(&runtime.state);
        // SAFETY: this exclusive region loan has no outstanding job or key loan.
        unsafe {
            runtime.release::<false>(
                &waiter,
                member,
                front,
                state.entries.as_mut_ptr(),
                &mut state.cache,
            )
        }
        .0
    }

    unsafe fn release<const READY: bool>(
        &self,
        waiter: &Waiter<'_, 'd, ID>,
        member: Member<'d, ID>,
        front: bool,
        rows: *mut mem::raw::Storage<Entry>,
        cache: &mut Cache,
    ) -> (Option<conn::Id<'d, route::KeyTag<ID>>>, bool) {
        waiter.take();
        if let Some(index) = member.job {
            let next = self.front(Some(index));
            if next.is_none() {
                let vacant = if READY
                    || matches!(
                        unsafe { (*rows.add(index.index())).project() }.work,
                        Work::Ready(_)
                    ) {
                    let previous = cache.slots[usize::from(cache.second)].replace(index);
                    cache.second = !cache.second;
                    previous
                } else {
                    Some(index)
                };
                if let Some(vacant) = vacant {
                    // SAFETY: the released computation or evicted cached slot has no surviving borrower.
                    unsafe { *rows.add(vacant.index()) = mem::raw::Storage::new(()) };
                }
                return (self.front(None), false);
            }
            return (front.then_some(next).flatten(), true);
        }
        (front.then(|| self.front(None)).flatten(), false)
    }
}
