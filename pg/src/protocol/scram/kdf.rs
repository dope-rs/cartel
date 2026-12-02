use crate::protocol::runtime::{Shared, ready};
use crate::protocol::scram::{self, secret32};
use dope::{
    core::driver::{route, route::table::conn::Capacity},
    manifold::client::conn,
};
use o3::{
    alloc,
    base::{cell::region, num::bounded},
    depot::{
        array, capacity,
        queue::{indexed::shared, links, round::values},
        raw::Proof,
    },
};
use sha2::block_api::compress256;
use std::{iter, mem, num};
use zeroize::Zeroizing;

const ITERATIONS_PER_POLL: u32 = 256;
const MIN_ITERATIONS: u32 = 4_096;
const MAX_ITERATIONS: u32 = 100_000;
const CACHE_ENTRIES: usize = 2;
const KDF_LANES: usize = 4;
const ENTRIES: usize = KDF_LANES + CACHE_ENTRIES;
type Index = array::Index<ENTRIES>;

#[inline]
fn lane(index: Option<Index>) -> bounded::raw::U32<0, 6> {
    index.map_or(bounded::raw::U32::exact::<6>(), Index::into_u32)
}

#[derive(PartialEq, Eq)]
pub(in crate::protocol) struct KdfKey {
    pub(super) first: secret32::Secret32,
    pub(super) iterations: bounded::raw::NonZeroU32<MIN_ITERATIONS, MAX_ITERATIONS>,
}

pub(super) fn try_iterations(
    rounds: num::NonZero<u32>,
) -> Result<bounded::raw::NonZeroU32<MIN_ITERATIONS, MAX_ITERATIONS>, crate::Error> {
    bounded::raw::NonZeroU32::new(rounds.get()).ok_or(crate::Error::ScramIterations {
        actual: rounds.get(),
        minimum: MIN_ITERATIONS,
        maximum: MAX_ITERATIONS,
    })
}

struct Kdf {
    prf: [Zeroizing<[u32; 8]>; 2],
    previous: secret32::Secret32,
    output: secret32::Secret32,
    remaining: u32,
}

impl Kdf {
    fn advance(&mut self) -> Option<&[u8; 32]> {
        let rounds = self.remaining.min(ITERATIONS_PER_POLL);
        let mut block = Zeroizing::new([0u8; 64]);
        let mut state = Zeroizing::new([0u32; 8]);
        block[..32].copy_from_slice(self.previous.as_array());
        scram::pad(&mut state, &mut block, 96);
        for _ in 0..rounds {
            for seed in &self.prf {
                *state = **seed;
                compress256(&mut state, std::slice::from_ref(&*block));
                scram::write_state(&state, &mut block.as_chunks_mut::<32>().0[0]);
            }
            for (output, word) in iter::zip(
                self.output.as_array_mut().as_chunks_mut::<4>().0,
                state.iter(),
            ) {
                *output = (u32::from_be_bytes(*output) ^ *word).to_be_bytes();
            }
        }
        self.previous.as_array_mut().copy_from_slice(&block[..32]);
        self.remaining -= rounds;
        (self.remaining == 0).then(|| self.output.as_array())
    }
}

#[repr(u8)]
#[derive(Clone, Copy)]
enum Phase {
    Empty = 0,
    Computing = Active::Computing as u8,
    Ready = Active::Ready as u8,
}

#[repr(u8)]
#[derive(Clone, Copy)]
enum Active {
    Computing = 1,
    Ready = 2,
}

union Value {
    computing: mem::ManuallyDrop<Kdf>,
    ready: mem::ManuallyDrop<scram::Keys>,
}

struct Entry {
    phase: Phase,
    key: mem::MaybeUninit<KdfKey>,
    value: mem::MaybeUninit<Value>,
}

impl Default for Entry {
    fn default() -> Self {
        Self {
            phase: Phase::Empty,
            key: mem::MaybeUninit::uninit(),
            value: mem::MaybeUninit::uninit(),
        }
    }
}

#[derive(Default)]
struct Coordinator {
    entries: [Entry; ENTRIES],
    cached: [Option<Index>; CACHE_ENTRIES],
    second: bool,
}

impl Coordinator {
    fn select(&mut self, key: &KdfKey, password: Option<&[u8]>) -> Option<Index> {
        for index in self.cached.iter().copied().flatten() {
            if index
                .get(&self.entries)
                .key()
                .is_some_and(|stored| stored == key)
            {
                return Some(index);
            }
        }
        let mut empty = None;
        let mut computing = 0;
        for index in Index::iter() {
            if self.cached.contains(&Some(index)) {
                continue;
            }
            let entry = index.get(&self.entries);
            let Some(stored) = entry.key() else {
                empty = Some(index);
                continue;
            };
            if stored == key {
                return Some(index);
            }
            computing += usize::from(matches!(entry.phase, Phase::Computing));
        }
        let password = password?;
        if computing == KDF_LANES {
            return None;
        }
        let index = match empty {
            Some(index) => index,
            None => self.cached[usize::from(self.second)]
                .take()
                .or_else(|| self.cached[usize::from(!self.second)].take())?,
        };
        index.get_mut(&mut self.entries).begin(key, password);
        Some(index)
    }

    fn cache(&mut self, index: Index) {
        let previous = self.cached[usize::from(self.second)].replace(index);
        self.second = !self.second;
        if let Some(previous) = previous {
            previous.get_mut(&mut self.entries).clear();
        }
    }
}

impl Entry {
    fn key(&self) -> Option<&KdfKey> {
        match self.phase {
            Phase::Empty => None,
            Phase::Computing | Phase::Ready => Some(unsafe { self.key.assume_init_ref() }),
        }
    }

    fn begin(&mut self, key: &KdfKey, password: &[u8]) {
        self.clear();
        let owned = self.key.write(KdfKey {
            first: secret32::Secret32::new([0; 32]),
            iterations: key.iterations,
        });
        let value = self.value.write(Value {
            computing: mem::ManuallyDrop::new(Kdf {
                prf: [Zeroizing::new(scram::IV), Zeroizing::new(scram::IV)],
                previous: secret32::Secret32::new([0; 32]),
                output: secret32::Secret32::new([0; 32]),
                remaining: key.iterations.get() - 1,
            }),
        });
        self.phase = Phase::Computing;
        let kdf = unsafe { &mut *value.computing };
        let [inner, outer] = &mut kdf.prf;
        scram::hmac(password, inner, outer);
        for output in [&mut owned.first, &mut kdf.previous, &mut kdf.output] {
            output.as_array_mut().copy_from_slice(key.first.as_array());
        }
    }

    fn clear(&mut self) {
        let phase = mem::replace(&mut self.phase, Phase::Empty);
        match phase {
            Phase::Empty => {}
            Phase::Computing => unsafe {
                self.key.assume_init_drop();
                mem::ManuallyDrop::drop(&mut self.value.assume_init_mut().computing);
            },
            Phase::Ready => unsafe {
                self.key.assume_init_drop();
                mem::ManuallyDrop::drop(&mut self.value.assume_init_mut().ready);
            },
        }
    }

    // SAFETY: select returned this initialized entry, or its live job lane retains it.
    unsafe fn active(&self) -> Active {
        unsafe { std::ptr::read(std::ptr::from_ref(&self.phase).cast::<Active>()) }
    }

    // SAFETY: the caller just matched Computing under the same exclusive region loan.
    unsafe fn complete(&mut self, inner: &[u32; 8], outer: &[u32; 8]) {
        unsafe { mem::ManuallyDrop::drop(&mut self.value.assume_init_mut().computing) };
        let value = self.value.write(Value {
            ready: mem::ManuallyDrop::new(scram::Keys {
                client: secret32::Secret32::new([0; 32]),
                stored: secret32::Secret32::new([0; 32]),
                server: secret32::Secret32::new([0; 32]),
            }),
        });
        self.phase = Phase::Ready;
        let keys = unsafe { &mut *value.ready };
        keys.write(inner, outer);
    }
}

impl Drop for Entry {
    fn drop(&mut self) {
        self.clear();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Member<'d, const ID: u8> {
    owner: conn::Id<'d, route::KeyTag<ID>>,
    job: Option<Index>,
}

pub(crate) struct Runtime<'d, const ID: u8> {
    waiters: values::Values<Member<'d, ID>, 1, { ENTRIES + 1 }>,
    state: region::Value<region::Identity<'d>, Coordinator>,
}

impl<'d, const ID: u8> Runtime<'d, ID> {
    pub(crate) fn try_new(
        cap: Capacity,
        proof: region::Identity<'d>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            waiters: values::Values::try_fixed(cap.entries().get())?,
            state: proof.bind(Coordinator::default()),
        })
    }

    pub(in crate::protocol) fn try_entry(
        &self,
        owner: conn::Id<'d, route::KeyTag<ID>>,
    ) -> Result<links::Index, shared::Bounds> {
        let waiter = self.waiters.try_slot(owner.index().into_usize())?;
        waiter.write(Member { owner, job: None });
        Ok(waiter.index())
    }

    fn front(&self, index: Option<Index>) -> Option<conn::Id<'d, route::KeyTag<ID>>> {
        self.waiters
            .lane(lane(index))
            .front()
            .map(|(_, member)| member.owner)
    }

    pub(in crate::protocol) fn poll<'r, P: ready::Policy>(
        source: Proof<(&'r Self, links::Index), capacity::Physical>,
        key: &KdfKey,
        password: &[u8],
        token: &'r mut region::Token<region::Identity<'d>>,
        shared: &Shared<'d, ID, P>,
    ) -> Option<&'r scram::Keys> {
        let (runtime, slot) = source.into_inner();
        // SAFETY: the same runtime admitted this physical waiter index.
        let waiter = values::Values::slot(unsafe { Proof::new((&runtime.waiters, slot)) });
        let mut member = waiter.get()?;
        let coordinator = token.borrow_mut(&runtime.state);
        let index = match member.job {
            Some(index) => index,
            None => {
                let front = runtime.front(None);
                let admission = front
                    .is_none_or(|front| front == member.owner)
                    .then_some(password);
                let Some(index) = coordinator.select(key, admission) else {
                    // SAFETY: get retained this live member and no callback or mutation intervened.
                    unsafe { values::Snapshot::insert(Proof::new(&waiter.lane(lane(None)))) };
                    return None;
                };
                index
            }
        };
        let entry = std::ptr::from_mut(index.get_mut(&mut coordinator.entries));
        // SAFETY: a live job retains its entry; select initializes before returning.
        let completed = match unsafe { (&*entry).active() } {
            Active::Computing => {
                if member.job.is_none() {
                    let front = runtime.front(None) == Some(member.owner);
                    member.job = Some(index);
                    waiter.lane(lane(Some(index))).push(member);
                    if front && let Some(next) = runtime.front(None) {
                        shared.wake_connection(next);
                    }
                }
                if runtime.front(Some(index)) != Some(member.owner) {
                    return None;
                }
                let kdf = unsafe { &mut *(*entry).value.assume_init_mut().computing };
                let Some(salted) = kdf.advance() else {
                    shared.wake_connection(member.owner);
                    return None;
                };
                let mut inner = Zeroizing::new(scram::IV);
                let mut outer = Zeroizing::new(scram::IV);
                scram::hmac(salted, &mut inner, &mut outer);
                unsafe { (&mut *entry).complete(&inner, &outer) };
                true
            }
            Active::Ready => false,
        };
        let (next, remaining) = runtime.release(&waiter, member, coordinator);
        if let Some(next) = next {
            shared.wake_connection(next);
        }
        if completed
            && remaining
            && let Some(next) = runtime.front(None)
        {
            shared.wake_connection(next);
        }
        // SAFETY: release retains this Ready entry (as live or cached); only a distinct
        // previous cache entry can be cleared. The region loan prevents later reuse.
        Some(unsafe {
            &*index
                .get(&coordinator.entries)
                .value
                .assume_init_ref()
                .ready
        })
    }

    pub(in crate::protocol) fn cancel(
        source: Proof<(&Self, links::Index), capacity::Physical>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<conn::Id<'d, route::KeyTag<ID>>> {
        let (runtime, slot) = source.into_inner();
        let waiter = values::Values::slot(unsafe { Proof::new((&runtime.waiters, slot)) });
        let member = waiter.get()?;
        runtime
            .release(&waiter, member, token.borrow_mut(&runtime.state))
            .0
    }

    fn release(
        &self,
        waiter: &values::Slot<'_, Member<'d, ID>, 1, { ENTRIES + 1 }>,
        member: Member<'d, ID>,
        coordinator: &mut Coordinator,
    ) -> (Option<conn::Id<'d, route::KeyTag<ID>>>, bool) {
        let front = self.front(member.job) == Some(member.owner);
        waiter.take();
        if let Some(index) = member.job {
            let next = self.front(Some(index));
            if next.is_none() {
                if matches!(index.get(&coordinator.entries).phase, Phase::Ready) {
                    coordinator.cache(index);
                } else {
                    index.get_mut(&mut coordinator.entries).clear();
                }
                return (self.front(None), false);
            }
            return (front.then_some(next).flatten(), true);
        }
        (front.then(|| self.front(None)).flatten(), false)
    }
}

const _: () = assert!(mem::size_of::<KdfKey>() == 36);
