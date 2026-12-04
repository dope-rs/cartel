//! Outcomes of an explicitly synchronized group of PostgreSQL commands.

use crate::{
    api::{self, results::Row},
    port::replies::{self, ReplyFailure},
    reply::{Error, group::Ledger, server},
};
use cartel_core::reply::{self, recv::groups::Members, usage::Counted};
use o3::{
    base::cell::region,
    mem::{rc, slot},
};
use std::{
    cell::Cell,
    mem::{ManuallyDrop, MaybeUninit},
    ptr,
    task::Poll,
};

/// What was established for one command before the group stopped.
///
/// A completed command does not establish that its transaction committed. The
/// group's synchronization result and diagnostics must also be considered.
#[derive(Debug)]
pub enum Outcome<T, E> {
    Completed(T),
    Failed(E),
    /// No command completion was observed before this exact connection or
    /// capacity failure was published to its response order.
    Interrupted(E),
    /// The group's diagnostics contain the exact server error for this command.
    Server,
    /// ReadyForQuery proved that PostgreSQL skipped this command after an error.
    Skipped,
    /// No command completion or protocol-proven skip was observed.
    Unobserved,
}

impl<T, E> Outcome<T, E> {
    pub(super) fn as_ref(&self) -> Outcome<&T, &E> {
        match self {
            Self::Completed(row) => Outcome::Completed(row),
            Self::Failed(error) => Outcome::Failed(error),
            Self::Interrupted(error) => Outcome::Interrupted(error),
            Self::Server => Outcome::Server,
            Self::Skipped => Outcome::Skipped,
            Self::Unobserved => Outcome::Unobserved,
        }
    }
}

/// The protocol event to which a retained server diagnostic belongs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Position {
    Command(usize),
    Sync,
    Recovery,
    Connection,
    Unknown,
}

/// A view borrowed from the group's retained diagnostic storage.
#[derive(Debug)]
pub struct Diagnostic<'a> {
    pub position: Position,
    pub fields: server::Fields<'a>,
}

impl<'d, T> From<Poll<Option<ReplyFailure<'d>>>> for Outcome<T, ReplyFailure<'d>> {
    fn from(reply: Poll<Option<ReplyFailure<'d>>>) -> Self {
        let cause = match reply {
            Poll::Ready(Some(cause)) => cause,
            Poll::Ready(None) => return Self::Failed(ReplyFailure::Failed(crate::Error::NotFound)),
            Poll::Pending => return Self::Unobserved,
        };
        match cause {
            error @ replies::ReplyFailure::Server(_) => Self::Failed(error),
            replies::ReplyFailure::GroupServer => Self::Server,
            replies::ReplyFailure::Failed(crate::Error::Skipped) => Self::Skipped,
            error @ replies::ReplyFailure::Failed(_) => Self::Interrupted(error),
        }
    }
}

impl<T> From<rc::Error> for Outcome<T, replies::ReplyFailure<'_>> {
    fn from(cause: rc::Error) -> Self {
        Self::Failed(replies::ReplyFailure::Failed(crate::Error::ResponseRetain(
            cause,
        )))
    }
}

impl<'p, 'd, T> From<crate::Node<'p, 'd>> for Outcome<Row<'p, 'd, T>, ReplyFailure<'d>> {
    fn from(node: crate::Node<'p, 'd>) -> Self {
        Self::Completed(Row::from(node))
    }
}

/// Every observed outcome and diagnostic from one unsuccessful Sync group.
///
/// `cause` retains admission, capacity, timeout or transport failures alongside
/// command and server failures, even when all commands completed before timeout.
pub struct Failure<'port, 'd, T, const N: usize, const ID: u8 = 0> {
    slots: Slots<Row<'port, 'd, T>, ReplyFailure<'d>, N>,
    prefix: usize,
    diagnostics: Ledger<'port>,
    sync: Option<Result<(), Error<'d, ID>>>,
    cause: Option<Error<'d, ID>>,
}

impl<'port, 'd, T, const N: usize, const ID: u8> Failure<'port, 'd, T, N, ID> {
    pub fn outcomes(
        &self,
    ) -> impl ExactSizeIterator<Item = Outcome<&Row<'port, 'd, T>, &ReplyFailure<'d>>> {
        (0..N).map(|i| match self.prefix {
            usize::MAX => Outcome::Unobserved,
            // SAFETY: collect initialized the packed rows and the remaining original outcomes.
            k if i < k => {
                Outcome::Completed(unsafe { self.slots.rows.get_unchecked(i).assume_init_ref() })
            }
            _ => unsafe { self.slots.outcomes.get_unchecked(i).assume_init_ref() }.as_ref(),
        })
    }

    pub fn outcome(&self, index: usize) -> Option<Outcome<&Row<'port, 'd, T>, &ReplyFailure<'d>>> {
        self.outcomes().nth(index)
    }

    pub fn diagnostics(&self) -> &Ledger<'port> {
        &self.diagnostics
    }

    pub fn sync(&self) -> Option<&Result<(), Error<'d, ID>>> {
        self.sync.as_ref()
    }

    /// A failure that ended admission or the caller's wait, including timeout.
    /// Any failure already posted to the Sync response remains separately available.
    pub fn cause(&self) -> Option<&Error<'d, ID>> {
        self.cause.as_ref()
    }

    /// Borrows the first exact server diagnostic associated with this command.
    pub fn diagnostic(&self, index: usize) -> Option<server::Fields<'_>> {
        self.diagnostics
            .iter()
            .find(|entry| entry.position == Position::Command(index))
            .map(|entry| entry.fields)
    }
}

type Command<'p, 'd, T> = Outcome<Row<'p, 'd, T>, ReplyFailure<'d>>;
type Receiver<'p, 'd> = reply::raw::Receiver<
    &'p reply::raw::Arena<'d, replies::Row<'d>, Counted, ReplyFailure<'d>, replies::Tag<'d>>,
>;
// SAFETY: both views retain their non-padding bytes when a failure is moved.
#[repr(C)]
union Slots<R, E, const N: usize> {
    rows: ManuallyDrop<[MaybeUninit<R>; N]>,
    outcomes: ManuallyDrop<[MaybeUninit<Outcome<R, E>>; N]>,
}

pub(in crate::api) struct Collected<'o, 'p, 'd, T, const N: usize, const ID: u8> {
    place: &'o mut MaybeUninit<Failure<'p, 'd, T, N, ID>>,
    prefix: usize,
}

impl<'o, 'p, 'd, T, const N: usize, const ID: u8> Collected<'o, 'p, 'd, T, N, ID> {
    pub(in crate::api) fn empty(place: &'o mut MaybeUninit<Failure<'p, 'd, T, N, ID>>) -> Self {
        Self {
            place,
            prefix: usize::MAX,
        }
    }

    pub(in crate::api) fn collect(
        place: &'o mut MaybeUninit<Failure<'p, 'd, T, N, ID>>,
        commands: Members<impl Iterator<Item = Receiver<'p, 'd>>, N>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Self {
        let base = unsafe { ptr::addr_of_mut!((*place.as_mut_ptr()).slots) };
        let mut prefix = N;
        for (i, command) in commands.into_iter().enumerate() {
            // SAFETY: Members transfers exactly N entries. The packed rows end before the outcome suffix.
            unsafe {
                let tail = &*base.cast::<Cell<MaybeUninit<Command<'p, 'd, T>>>>().add(i);
                if prefix == N {
                    let row = &*base.cast::<Cell<MaybeUninit<Row<'p, 'd, T>>>>().add(i);
                    if command.observe(token, row, tail).is_break() {
                        prefix = i;
                    }
                } else {
                    let _ = command.observe(token, tail, tail);
                }
            }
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
        let dest = self.place.as_mut_ptr();
        if self.prefix == N && matches!(sync, Some(Ok(()))) && cause.is_none() && notes.is_empty() {
            // SAFETY: all N rows occupy the packed prefix and the backing has no destructor.
            let rows = unsafe {
                &mut *ptr::addr_of_mut!((*dest).slots).cast::<MaybeUninit<[Row<'p, 'd, T>; N]>>()
            };
            return Ok(unsafe { slot::raw::Vacant::new(rows).assume_init() });
        }
        // SAFETY: slots is always valid as uninitialized storage. Prefix selects its live values.
        unsafe {
            ptr::addr_of_mut!((*dest).prefix).write(self.prefix);
            ptr::addr_of_mut!((*dest).diagnostics).write(notes);
            ptr::addr_of_mut!((*dest).sync).write(sync);
            ptr::addr_of_mut!((*dest).cause).write(cause);
            Err(slot::raw::Vacant::new(self.place).assume_init())
        }
    }
}

impl<T, const N: usize, const ID: u8> Drop for Failure<'_, '_, T, N, ID> {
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
