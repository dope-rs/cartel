use crate::{
    api::{
        self,
        results::{
            Row,
            group::{Failure, Outcome},
        },
    },
    port::replies::{self, ReplyFailure, groups::Ledger},
    reply::Error,
};
use cartel_core::reply::{self, recv::groups::Members, usage::Counted};
use o3::{base::cell::region, mem::slot};
use std::{
    cell::Cell,
    mem::{ManuallyDrop, MaybeUninit},
    ptr,
};

type Command<'p, 'd, T> = Outcome<Row<'p, 'd, T>, ReplyFailure<'d>>;
type Receiver<'p, 'd> = reply::raw::Receiver<
    &'p reply::raw::Arena<'d, crate::ReplyRow<'d>, Counted, ReplyFailure<'d>, replies::Tag<'d>>,
>;
// SAFETY: both views retain their non-padding bytes when a failure is moved.
#[repr(C)]
union Slots<R, E, const N: usize> {
    rows: ManuallyDrop<[MaybeUninit<R>; N]>,
    outcomes: ManuallyDrop<[MaybeUninit<Outcome<R, E>>; N]>,
}

#[repr(C)]
pub(super) struct Rows<R, E, const N: usize> {
    slots: Slots<R, E, N>,
    prefix: usize,
}

impl<R, E, const N: usize> Rows<R, E, N> {
    pub(super) fn iter(&self) -> impl ExactSizeIterator<Item = Outcome<&R, &E>> {
        (0..N).map(|i| match self.prefix {
            usize::MAX => Outcome::Unobserved,
            // SAFETY: collect initialized the packed rows and the remaining original outcomes.
            k if i < k => {
                Outcome::Completed(unsafe { self.slots.rows.get_unchecked(i).assume_init_ref() })
            }
            _ => unsafe { self.slots.outcomes.get_unchecked(i).assume_init_ref() }.as_ref(),
        })
    }
}

pub(in crate::api) struct Collected<'o, 'p, 'd, T, const N: usize, const ID: u8> {
    place: &'o mut MaybeUninit<Failure<'p, 'd, T, N, ID>>,
    prefix: usize,
}

impl<'o, 'p, 'd, T, const N: usize, const ID: u8> Collected<'o, 'p, 'd, T, N, ID> {
    /// # Safety
    /// Failed admission owns the initialized output loan and consumes it once.
    pub(in crate::api) unsafe fn reject(
        output: &MaybeUninit<&'o mut MaybeUninit<Failure<'p, 'd, T, N, ID>>>,
        error: Error<'d, ID>,
    ) -> slot::Occupied<'o, Failure<'p, 'd, T, N, ID>> {
        Self {
            place: unsafe { output.assume_init_read() },
            prefix: usize::MAX,
        }
        .failure(Ledger::empty(), None, Some(error))
    }

    /// # Safety
    /// Terminal observation owns the initialized output loan and consumes it once.
    pub(in crate::api) unsafe fn collect(
        output: &MaybeUninit<&'o mut MaybeUninit<Failure<'p, 'd, T, N, ID>>>,
        commands: Members<impl Iterator<Item = Receiver<'p, 'd>>, N>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Self {
        let place = unsafe { output.assume_init_read() };
        let base = place.as_mut_ptr();
        let rows = base.cast::<Cell<MaybeUninit<Row<'p, 'd, T>>>>();
        let outcomes = base.cast::<Cell<MaybeUninit<Command<'p, 'd, T>>>>();
        let mut commands = commands.into_iter().enumerate();
        let prefix = loop {
            let Some((index, command)) = commands.next() else {
                return Self { place, prefix: N };
            };
            // SAFETY: the nested repr(C) first fields start here. Members supplies N indices; observe writes one destination.
            let result =
                unsafe { command.observe(token, &*rows.add(index), &*outcomes.add(index)) };
            command.retire();
            if result.is_break() {
                break index;
            }
        };
        for (index, command) in commands {
            // SAFETY: each remaining tagged slot follows the packed prefix and is written once.
            let tail = unsafe { &*outcomes.add(index) };
            let _ = command.observe(token, tail, tail);
            command.retire();
        }
        Self { place, prefix }
    }

    pub(in crate::api) fn finish(
        self,
        notes: Ledger<'p>,
        sync: Option<Result<(), Error<'d, ID>>>,
        cause: Option<Error<'d, ID>>,
    ) -> api::Group<'o, 'p, 'd, T, N, ID> {
        if self.prefix == N && matches!(sync, Some(Ok(()))) && cause.is_none() && notes.is_empty() {
            // SAFETY: the packed array starts at the caller's address, and all N rows are initialized.
            return Ok(unsafe {
                slot::raw::Vacant::new(&mut *self.place.as_mut_ptr().cast()).assume_init()
            });
        }
        Err(self.failure(notes, sync, cause))
    }

    fn failure(
        self,
        notes: Ledger<'p>,
        sync: Option<Result<(), Error<'d, ID>>>,
        cause: Option<Error<'d, ID>>,
    ) -> slot::Occupied<'o, Failure<'p, 'd, T, N, ID>> {
        let dest = self.place.as_mut_ptr();
        // SAFETY: slots is always valid as uninitialized storage. Prefix selects its live values.
        unsafe {
            ptr::addr_of_mut!((*dest).rows.prefix).write(self.prefix);
            ptr::addr_of_mut!((*dest).diagnostics).write(notes);
            ptr::addr_of_mut!((*dest).sync).write(sync);
            ptr::addr_of_mut!((*dest).cause).write(cause);
            slot::raw::Vacant::new(self.place).assume_init()
        }
    }
}

impl<R, E, const N: usize> Drop for Rows<R, E, N> {
    fn drop(&mut self) {
        if self.prefix != usize::MAX {
            // SAFETY: these disjoint ranges contain the packed rows and the remaining outcomes.
            unsafe {
                (*self.slots.rows)
                    .get_unchecked_mut(..self.prefix)
                    .assume_init_drop();
                (*self.slots.outcomes)
                    .get_unchecked_mut(self.prefix..)
                    .assume_init_drop();
            }
        }
    }
}
